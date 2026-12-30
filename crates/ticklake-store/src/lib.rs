//! The object-store contract. Semantics follow S3, so that the emulator, a local directory and S3
//! behave the same:
//!
//! * keys are `/`-separated relative paths without empty, `.` or `..` segments;
//! * a `put` whose `Condition` does not hold is `PreconditionFailed`, also `Match` on a missing key;
//! * ETags are opaque, and equal bytes may share one;
//! * `get_range` is cut at the end of the object, and empty past it;
//! * `list` returns every key under a prefix, in order, and a prefix may end inside a segment;
//! * `delete` is idempotent;
//! * `put_parts` is a multipart upload: the object appears whole or not at all;
//! * a mutation that cannot be confirmed is `UnknownOutcome`.

mod cache;
mod emulator;
mod local;
mod probe;

use std::fmt::Debug;
use std::ops::Range;
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::TryStreamExt;
use futures_util::stream::BoxStream;
use md5::{Digest, Md5};
use ticklake_core::{Error, Result, Rng};

pub use cache::{CacheLimits, CacheStats, CachedStore};
pub use emulator::{Crash, FaultKind, FaultRule, MemoryStore, Op};
pub use local::LocalStore;
pub use probe::probe_conditional_writes;

/// S3's smallest multipart part, except for the last one.
pub const MIN_PART_BYTES: usize = 5 << 20;

pub type SharedStore = Arc<dyn ObjectStore>;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ETag(pub Arc<str>);

impl ETag {
    /// What S3 gives an object of a single part: the quoted MD5 of its bytes.
    pub fn of(data: &[u8]) -> Self {
        Self(format!("\"{}\"", hex(&Md5::digest(data))).into())
    }

    /// What S3 gives a multipart upload: the MD5 of the MD5s of its parts, and their count.
    pub fn of_parts(parts: &[Bytes]) -> Self {
        let mut all = Md5::new();
        for part in parts {
            all.update(Md5::digest(part));
        }
        Self(format!("\"{}-{}\"", hex(&all.finalize()), parts.len()).into())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectMeta {
    pub key: String,
    pub size: u64,
    pub etag: ETag,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Object {
    pub data: Bytes,
    pub meta: ObjectMeta,
}

/// When a write applies.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Condition {
    Always,
    /// `If-None-Match: *`
    Absent,
    /// `If-Match`
    Match(ETag),
}

impl From<Option<&ETag>> for Condition {
    /// The condition of a commit that follows the version with this ETag, or that is the first one.
    fn from(previous: Option<&ETag>) -> Self {
        previous.map_or(Self::Absent, |etag| Self::Match(etag.clone()))
    }
}

/// One namespace: a bucket and prefix, a directory, or memory.
#[async_trait]
pub trait ObjectStore: Send + Sync + Debug {
    async fn get(&self, key: &str) -> Result<Object>;
    async fn get_range(&self, key: &str, range: Range<u64>) -> Result<Bytes>;
    async fn head(&self, key: &str) -> Result<ObjectMeta>;
    async fn put(&self, key: &str, data: Bytes, condition: Condition) -> Result<ObjectMeta>;
    async fn put_parts(&self, key: &str, parts: Vec<Bytes>) -> Result<ObjectMeta>;
    /// `put_parts` with parts that are still being made. A store that can sends each one when it comes, so that few are in
    /// memory. After an error among them there is no object.
    async fn put_stream(&self, key: &str, parts: BoxStream<'static, Result<Bytes>>) -> Result<ObjectMeta> {
        self.put_parts(key, parts.try_collect().await?).await
    }
    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>>;
    async fn delete(&self, key: &str) -> Result<()>;

    /// The incomplete uploads, for the stores that can show them. On S3 the lifecycle rule of the
    /// bucket removes them instead.
    fn uploads(&self) -> Option<&dyn Uploads> {
        None
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Upload {
    pub key: String,
    pub id: String,
}

/// Uploads that a crash left behind: invisible, but stored.
#[async_trait]
pub trait Uploads: Send + Sync {
    async fn list_uploads(&self, prefix: &str) -> Result<Vec<Upload>>;
    /// Idempotent.
    async fn abort_upload(&self, upload: &Upload) -> Result<()>;
}

pub fn check_key(key: &str) -> Result<()> {
    if key.contains('\\') || key.split('/').any(|part| matches!(part, "" | "." | "..")) {
        return Err(Error::invalid(format!("invalid object key {key:?}")));
    }
    Ok(())
}

/// A prefix is empty, or a key that may end with `/`.
pub fn check_prefix(prefix: &str) -> Result<()> {
    if prefix.is_empty() { Ok(()) } else { check_key(prefix.strip_suffix('/').unwrap_or(prefix)) }
}

pub fn check_range(range: &Range<u64>) -> Result<()> {
    if range.start > range.end {
        return Err(Error::invalid(format!("invalid byte range {range:?}")));
    }
    Ok(())
}

pub fn check_parts(parts: &[Bytes], min: usize) -> Result<()> {
    match parts.split_last() {
        None => Err(Error::invalid("a multipart upload needs at least one part")),
        Some((_, rest)) if rest.iter().any(|part| part.len() < min) => {
            Err(Error::invalid(format!("multipart parts but the last need {min} bytes")))
        }
        Some(_) => Ok(()),
    }
}

/// Attempts of one conditional write whose outcome the store did not tell.
const PUBLISH_ATTEMPTS: usize = 3;

/// Create `key`, or replace the version with the ETag `previous`, and return the new ETag. A lost
/// response, and a retry that met its own write, are settled by reading the object back. It never
/// writes over another writer's version: that is `PreconditionFailed`.
pub async fn publish(store: &dyn ObjectStore, key: &str, data: Bytes, previous: Option<&ETag>) -> Result<ETag> {
    for _ in 0..PUBLISH_ATTEMPTS {
        match store.put(key, data.clone(), previous.into()).await {
            Ok(meta) => return Ok(meta.etag),
            Err(error) if error.is_ambiguous_write() => {}
            Err(error) => return Err(error),
        }
        let found = match store.get(key).await {
            Ok(found) if found.data == data => return Ok(found.meta.etag),
            Ok(found) => Some(found.meta.etag),
            Err(Error::NotFound(_)) => None,
            Err(error) => return Err(error),
        };
        if found.as_ref() != previous {
            return Err(Error::PreconditionFailed(key.into()));
        }
    }
    Err(Error::UnknownOutcome(format!("could not confirm the write of {key}")))
}

/// 128 random bits in hexadecimal, for names that must be unique.
pub fn random_id() -> Result<String> {
    Ok(format!("{:032x}", Ids::default().next()?))
}

/// Where unique identifiers come from: the system, or in a simulation its seed.
#[derive(Clone, Debug, Default)]
pub struct Ids(Option<Arc<Mutex<Rng>>>);

impl Ids {
    pub fn seeded(seed: u64) -> Self {
        Self(Some(Arc::new(Mutex::new(Rng::new(seed)))))
    }

    pub fn next(&self) -> Result<u128> {
        if let Some(rng) = &self.0 {
            let mut rng = rng.lock().unwrap_or_else(PoisonError::into_inner);
            return Ok((u128::from(rng.next_u64()) << 64) | u128::from(rng.next_u64()));
        }
        let mut raw = [0u8; 16];
        getrandom::fill(&mut raw).map_err(|e| Error::Storage(format!("no random numbers: {e}")))?;
        Ok(u128::from_ne_bytes(raw))
    }
}

pub fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes.iter().fold(String::with_capacity(bytes.len() * 2), |mut text, byte| {
        let _ = write!(text, "{byte:02x}");
        text
    })
}
