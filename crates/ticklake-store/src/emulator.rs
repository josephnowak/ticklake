//! An S3 emulator in memory, with scripted faults: the store of unit tests, of the conformance
//! scenarios and, behind a random wrapper, of the simulator.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use serde::Deserialize;
use ticklake_core::{Error, Result};
use tokio::sync::watch;

use crate::{
    Condition, ETag, MIN_PART_BYTES, Object, ObjectMeta, ObjectStore, Upload, Uploads, check_key, check_parts,
    check_prefix, check_range,
};

/// Operations as faults name them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Op {
    Get,
    GetRange,
    Head,
    Put,
    PutIfAbsent,
    PutIfMatch,
    List,
    Delete,
    CreateUpload,
    UploadPart,
    CompleteUpload,
    ListUploads,
    AbortUpload,
}

impl Op {
    pub fn mutates(self) -> bool {
        !matches!(self, Self::Get | Self::GetRange | Self::Head | Self::List | Self::ListUploads)
    }

    fn of_put(condition: &Condition) -> Self {
        match condition {
            Condition::Always => Self::Put,
            Condition::Absent => Self::PutIfAbsent,
            Condition::Match(_) => Self::PutIfMatch,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FaultKind {
    /// A transient failure: nothing applies.
    Error,
    /// The request is lost: nothing applies, and the client cannot know it.
    Drop,
    /// The request applies and its response is lost.
    TimeoutAfterSuccess,
    /// The request is delivered twice, and the client sees the second outcome.
    Duplicate,
    /// A competitor writes the key just before.
    Race,
    /// The request waits first.
    Slow,
    /// The process dies before the request applies. The call never returns (`MemoryStore::crashes`).
    CrashBefore,
    /// The process dies after the request applied.
    CrashAfter,
}

/// Changes what matching calls do: those of `op` (or of any) whose key starts with `key_prefix`.
/// The first `skip` pass, and the next `times` fire (`None`: all of them).
#[derive(Clone, Debug)]
pub struct FaultRule {
    pub kind: FaultKind,
    pub op: Option<Op>,
    pub key_prefix: String,
    pub skip: u32,
    pub times: Option<u32>,
    pub delay: Duration,
    pub race_data: Bytes,
}

impl FaultRule {
    pub fn new(kind: FaultKind, op: Op) -> Self {
        Self {
            kind,
            op: Some(op),
            key_prefix: String::new(),
            skip: 0,
            times: Some(1),
            delay: Duration::ZERO,
            race_data: Bytes::from_static(b"race"),
        }
    }

    fn fires(&mut self, op: Op, key: &str) -> bool {
        if self.times == Some(0) || self.op.is_some_and(|own| own != op) || !key.starts_with(&self.key_prefix) {
            return false;
        }
        if self.skip > 0 {
            self.skip -= 1;
            return false;
        }
        if let Some(times) = &mut self.times {
            *times -= 1;
        }
        true
    }
}

/// Tells when the process "died" inside a call of the store. A dead process runs no more code, so
/// such a call never returns, and nobody can catch the crash and go on by mistake. Whoever runs the
/// process waits here, and then drops its tasks.
#[derive(Clone, Debug)]
pub struct Crash(watch::Receiver<u64>);

impl Crash {
    /// Wait for the next crash after the last one this handle saw.
    pub async fn wait(&mut self) {
        if self.0.changed().await.is_err() {
            std::future::pending::<()>().await; // the store is gone, and with it every crash
        }
    }
}

#[derive(Debug, Default)]
struct State {
    objects: BTreeMap<String, Object>,
    uploads: BTreeMap<Upload, Vec<Bytes>>,
    next_upload: u64,
    faults: Vec<FaultRule>,
}

/// Clones share the same objects.
#[derive(Clone)]
pub struct MemoryStore {
    state: Arc<Mutex<State>>,
    crashes: watch::Sender<u64>,
    honours_conditions: bool,
    min_part: usize,
}

/// Without what is in it.
impl std::fmt::Debug for MemoryStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MemoryStore")
    }
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryStore {
    pub fn new() -> Self {
        Self {
            state: Arc::default(),
            crashes: watch::Sender::new(0),
            honours_conditions: true,
            min_part: MIN_PART_BYTES,
        }
    }

    /// Multipart parts of any size, so that tests stay small.
    pub fn with_small_parts(mut self) -> Self {
        self.min_part = 1;
        self
    }

    /// An S3-compatible store that takes conditions and ignores them.
    pub fn ignoring_conditions(mut self) -> Self {
        self.honours_conditions = false;
        self
    }

    /// Rules are tried in the order they were added, and one fires per call.
    pub fn inject(&self, rule: FaultRule) -> Result<()> {
        let needs_mutation = matches!(rule.kind, FaultKind::Duplicate | FaultKind::Race);
        if rule.times == Some(0) || (needs_mutation && !rule.op.is_some_and(Op::mutates)) {
            return Err(Error::invalid("a fault fires at least once, and a race or duplicate needs a mutation"));
        }
        self.lock().faults.push(rule);
        Ok(())
    }

    pub fn crashes(&self) -> Crash {
        Crash(self.crashes.subscribe())
    }

    /// Every key, past all faults: for assertions.
    pub fn keys(&self) -> Vec<String> {
        self.lock().objects.keys().cloned().collect()
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn call<T>(&self, op: Op, key: &str, action: impl Fn(&mut State) -> Result<T>) -> Result<T> {
        let fault = self.lock().faults.iter_mut().find_map(|rule| rule.fires(op, key).then(|| rule.clone()));
        let run = || action(&mut self.lock());
        let Some(rule) = fault else { return run() };
        let lost = || {
            let message = format!("injected lost response of {op:?} {key:?}");
            if op.mutates() { Error::UnknownOutcome(message) } else { Error::Storage(message) }
        };
        match rule.kind {
            FaultKind::Error => Err(Error::Storage(format!("injected error of {op:?} {key:?}"))),
            FaultKind::Drop => Err(lost()),
            FaultKind::TimeoutAfterSuccess => run().and(Err(lost())),
            FaultKind::Duplicate => {
                let _ = run(); // the client never sees the outcome of the first delivery
                run()
            }
            FaultKind::Race => {
                self.lock().write(key, rule.race_data, &Condition::Always)?;
                run()
            }
            FaultKind::Slow => {
                tokio::time::sleep(rule.delay).await;
                run()
            }
            FaultKind::CrashBefore => self.crash().await,
            FaultKind::CrashAfter => {
                run()?;
                self.crash().await
            }
        }
    }

    async fn crash<T>(&self) -> Result<T> {
        self.crashes.send_modify(|count| *count += 1);
        std::future::pending().await
    }
}

impl State {
    fn read(&self, key: &str) -> Result<&Object> {
        self.objects.get(key).ok_or_else(|| Error::NotFound(key.into()))
    }

    fn write(&mut self, key: &str, data: Bytes, condition: &Condition) -> Result<ObjectMeta> {
        let current = self.objects.get(key).map(|object| &object.meta.etag);
        let holds = match condition {
            Condition::Always => true,
            Condition::Absent => current.is_none(),
            Condition::Match(etag) => current == Some(etag),
        };
        if !holds {
            return Err(Error::PreconditionFailed(key.into()));
        }
        let etag = ETag::of(&data);
        Ok(self.install(key, data, etag))
    }

    fn install(&mut self, key: &str, data: Bytes, etag: ETag) -> ObjectMeta {
        let meta = ObjectMeta { key: key.into(), size: data.len() as u64, etag };
        self.objects.insert(key.into(), Object { data, meta: meta.clone() });
        meta
    }

    fn create_upload(&mut self, key: &str) -> Upload {
        self.next_upload += 1;
        let upload = Upload { key: key.into(), id: format!("u{:08}", self.next_upload) };
        self.uploads.insert(upload.clone(), Vec::new());
        upload
    }

    fn upload_part(&mut self, upload: &Upload, index: usize, part: &Bytes) -> Result<()> {
        let stored = self.uploads.get_mut(upload).ok_or_else(|| no_upload(upload))?;
        stored.truncate(index); // the same part again replaces it
        stored.push(part.clone());
        Ok(())
    }

    fn complete(&mut self, upload: &Upload) -> Result<ObjectMeta> {
        let parts = self.uploads.remove(upload).ok_or_else(|| no_upload(upload))?;
        let etag = ETag::of_parts(&parts);
        Ok(self.install(&upload.key, parts.concat().into(), etag))
    }
}

fn no_upload(upload: &Upload) -> Error {
    Error::Storage(format!("no upload {} of {:?}", upload.id, upload.key))
}

#[async_trait]
impl ObjectStore for MemoryStore {
    async fn get(&self, key: &str) -> Result<Object> {
        check_key(key)?;
        self.call(Op::Get, key, |state| state.read(key).cloned()).await
    }

    async fn get_range(&self, key: &str, range: Range<u64>) -> Result<Bytes> {
        check_key(key)?;
        check_range(&range)?;
        self.call(Op::GetRange, key, |state| {
            let data = &state.read(key)?.data;
            let cut = |at: u64| usize::try_from(at).unwrap_or(usize::MAX).min(data.len());
            Ok(data.slice(cut(range.start)..cut(range.end)))
        })
        .await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta> {
        check_key(key)?;
        self.call(Op::Head, key, |state| Ok(state.read(key)?.meta.clone())).await
    }

    async fn put(&self, key: &str, data: Bytes, condition: Condition) -> Result<ObjectMeta> {
        check_key(key)?;
        let checked = if self.honours_conditions { &condition } else { &Condition::Always };
        self.call(Op::of_put(&condition), key, |state| state.write(key, data.clone(), checked)).await
    }

    async fn put_parts(&self, key: &str, parts: Vec<Bytes>) -> Result<ObjectMeta> {
        check_key(key)?;
        check_parts(&parts, self.min_part)?;
        let upload = self.call(Op::CreateUpload, key, |state| Ok(state.create_upload(key))).await?;
        let done = async {
            for (index, part) in parts.iter().enumerate() {
                self.call(Op::UploadPart, key, |state| state.upload_part(&upload, index, part)).await?;
            }
            // S3 answers a repeated completion with the same object.
            let finished = Mutex::new(None::<ObjectMeta>);
            self.call(Op::CompleteUpload, key, |state| {
                let mut finished = finished.lock().unwrap_or_else(PoisonError::into_inner);
                match &*finished {
                    Some(meta) => Ok(meta.clone()),
                    None => Ok(finished.insert(state.complete(&upload)?).clone()),
                }
            })
            .await
        }
        .await;
        if done.is_err() {
            let _ = self.abort_upload(&upload).await; // best effort, as S3 clients do
        }
        done
    }

    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        check_prefix(prefix)?;
        self.call(Op::List, prefix, |state| {
            let from = state.objects.range(prefix.to_owned()..);
            Ok(from.take_while(|(key, _)| key.starts_with(prefix)).map(|(_, o)| o.meta.clone()).collect())
        })
        .await
    }

    async fn delete(&self, key: &str) -> Result<()> {
        check_key(key)?;
        self.call(Op::Delete, key, |state| {
            state.objects.remove(key);
            Ok(())
        })
        .await
    }

    fn uploads(&self) -> Option<&dyn Uploads> {
        Some(self)
    }
}

#[async_trait]
impl Uploads for MemoryStore {
    async fn list_uploads(&self, prefix: &str) -> Result<Vec<Upload>> {
        check_prefix(prefix)?;
        self.call(Op::ListUploads, prefix, |state| {
            Ok(state.uploads.keys().filter(|upload| upload.key.starts_with(prefix)).cloned().collect())
        })
        .await
    }

    async fn abort_upload(&self, upload: &Upload) -> Result<()> {
        self.call(Op::AbortUpload, &upload.key, |state| {
            state.uploads.remove(upload);
            Ok(())
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::publish;

    const V1: Bytes = Bytes::from_static(b"v1");
    const V2: Bytes = Bytes::from_static(b"v2");

    /// Every way a write can end, for a first version and for a later one.
    #[tokio::test]
    async fn publish_settles_every_ambiguous_write() {
        for replace in [false, true] {
            for (kind, wins) in [
                (FaultKind::Drop, true),
                (FaultKind::TimeoutAfterSuccess, true),
                (FaultKind::Duplicate, true),
                (FaultKind::Race, false),
            ] {
                let store = MemoryStore::new();
                let mut previous = None;
                if replace {
                    previous = Some(publish(&store, "doc", V1, None).await.unwrap());
                }
                let op = if replace { Op::PutIfMatch } else { Op::PutIfAbsent };
                store.inject(FaultRule::new(kind, op)).unwrap();
                let outcome = publish(&store, "doc", V2, previous.as_ref()).await;
                let stored = store.get("doc").await.unwrap();
                if wins {
                    assert_eq!((outcome.unwrap(), &stored.data), (stored.meta.etag, &V2), "{kind:?}");
                } else {
                    assert_eq!(outcome, Err(Error::PreconditionFailed("doc".into())));
                    assert_eq!(stored.data, "race");
                }
            }
        }
    }

    #[tokio::test]
    async fn publish_gives_up_when_nothing_gets_through() {
        let store = MemoryStore::new();
        store.inject(FaultRule { times: None, ..FaultRule::new(FaultKind::Drop, Op::PutIfAbsent) }).unwrap();
        assert!(matches!(publish(&store, "doc", V1, None).await, Err(Error::UnknownOutcome(_))));
        assert!(store.keys().is_empty());
    }

    #[test]
    fn rules_that_cannot_work_are_refused() {
        let store = MemoryStore::new();
        assert!(store.inject(FaultRule::new(FaultKind::Race, Op::Get)).is_err());
        assert!(store.inject(FaultRule { times: Some(0), ..FaultRule::new(FaultKind::Error, Op::Get) }).is_err());
    }
}
