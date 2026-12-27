//! A lease in the store: at most one holder at a time, among clocks that differ by less than the
//! margin.
//!
//! A holder renews it every third of its duration, and stops acting `margin` before it expires. Others
//! may take it once it expired by their own clock. So the holder has stopped before anybody else
//! starts, as long as no two clocks differ by more than the margin. Each time the lease changes hands
//! the term goes up, and what is written under an old term is refused.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use ticklake_core::{Clock, Error, Result, require};
use ticklake_store::{ETag, SharedStore};

use crate::hashed;

pub const SCHEDULER_LEASE_KEY: &str = "scheduler/lease.json";

/// The lease by which a node shows that it lives and reaches the store.
pub fn node_lease_key(node: &str) -> String {
    format!("nodes/{}/lease.json", hashed(node))
}

#[derive(Clone, Copy, Debug)]
pub struct LeaseTiming {
    pub duration: Duration,
    pub margin: Duration,
}

impl LeaseTiming {
    /// A dead scheduler is replaced about 12 seconds after its last renewal.
    pub const SCHEDULER: Self = Self { duration: Duration::from_secs(12), margin: Duration::from_secs(3) };
    pub const NODE: Self = Self { duration: Duration::from_secs(30), margin: Duration::from_secs(5) };
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LeaseDoc {
    pub holder: String,
    pub term: u64,
    pub expires_us: i64,
    /// Where the holder answers.
    #[serde(default)]
    pub endpoint: Option<String>,
    /// The process: two processes with the same `holder` differ here.
    pub instance: String,
    /// The scheduler took the lease away to fence the node.
    #[serde(default)]
    pub fenced: bool,
}

#[derive(Clone, Debug)]
struct Held {
    doc: LeaseDoc,
    etag: ETag,
    renew_at_us: i64,
}

#[derive(Debug, Default)]
struct State {
    held: Option<Held>,
    /// While the lease of another holder, as last read, is valid: no need to read it again.
    others_until_us: i64,
    highest_term: u64,
}

#[derive(Debug)]
pub struct Lease {
    store: SharedStore,
    clock: Arc<dyn Clock>,
    key: String,
    holder: String,
    instance: String,
    endpoint: Option<String>,
    duration_us: i64,
    margin_us: i64,
    /// One request at a time. `state` has a lock of its own, so `valid` never waits for the store.
    requests: tokio::sync::Mutex<()>,
    state: Mutex<State>,
}

impl Lease {
    /// `instance` must be unique to this process (`ticklake_store::random_id`).
    pub fn new(
        store: SharedStore,
        clock: Arc<dyn Clock>,
        key: impl Into<String>,
        holder: impl Into<String>,
        instance: impl Into<String>,
        timing: LeaseTiming,
    ) -> Self {
        require!(timing.margin * 3 < timing.duration * 2, "a lease is renewed before its margin starts");
        let us = |time: Duration| i64::try_from(time.as_micros()).unwrap_or(i64::MAX);
        Self {
            store,
            clock,
            key: key.into(),
            holder: holder.into(),
            instance: instance.into(),
            endpoint: None,
            duration_us: us(timing.duration),
            margin_us: us(timing.margin),
            requests: tokio::sync::Mutex::default(),
            state: Mutex::default(),
        }
    }

    /// What a lease says now. Whether it has ended is for the reader's clock to tell.
    pub async fn look(store: &SharedStore, key: &str) -> Result<Option<LeaseDoc>> {
        match store.get(key).await {
            Ok(found) => decode(key, &found.data).map(Some),
            Err(Error::NotFound(_)) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Publish where the holder answers.
    pub fn with_endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.endpoint = Some(endpoint.into());
        self
    }

    /// The term, while the lease is held and far enough from its end to act on it.
    pub fn valid(&self) -> Option<u64> {
        let state = self.state();
        let doc = &state.held.as_ref()?.doc;
        (self.clock.now_us() < doc.expires_us - self.margin_us).then_some(doc.term)
    }

    /// Take the lease if it is free or expired, or renew it if it is held and due. Returns the term
    /// when it is held.
    pub async fn acquire(&self) -> Result<Option<u64>> {
        let _one = self.requests.lock().await;
        if let Some(term) = self.renew_when_due().await? {
            return Ok(Some(term));
        }
        if self.clock.now_us() < self.state().others_until_us {
            return Ok(None);
        }
        let found = self.read().await?;
        let now = self.clock.now_us();
        let (term, etag) = match found {
            // A write of this process whose answer was lost, or that arrived late.
            Some((doc, etag)) if self.owns(&doc) && now < doc.expires_us => (doc.term, Some(etag)),
            Some((doc, _)) if now < doc.expires_us => {
                self.state().others_until_us = doc.expires_us;
                return Ok(None);
            }
            Some((doc, etag)) => (doc.term + 1, Some(etag)),
            None => (1, None),
        };
        self.write(term, etag.as_ref()).await
    }

    /// Renew the lease when it is due, and never take one. A lease that ran out stays lost here: the
    /// process has to `acquire` it again, and gets another term.
    pub async fn keep(&self) -> Result<Option<u64>> {
        let _one = self.requests.lock().await;
        self.renew_when_due().await
    }

    /// Read the lease again, and give it up if somebody else has it: a node refused this process.
    pub async fn confirm(&self) -> Result<Option<u64>> {
        let _one = self.requests.lock().await;
        if !self.read().await?.is_some_and(|(doc, _)| self.owns(&doc)) {
            self.state().held = None;
        }
        Ok(self.valid())
    }

    /// Read the lease at the next `acquire`, whatever was read before: its holder said that it left.
    pub fn wake(&self) {
        self.state().others_until_us = 0;
    }

    /// End the lease now, so that the next holder does not wait. It is given up here at once, before
    /// the store knows.
    pub async fn release(&self) -> Result<()> {
        let _one = self.requests.lock().await;
        let held = self.state().held.take();
        let Some(Held { mut doc, etag, .. }) = held else { return Ok(()) };
        // In the past for every clock within the margin.
        doc.expires_us = self.clock.now_us() - self.margin_us;
        match self.store.put(&self.key, encode(&doc)?, Some(&etag).into()).await {
            Err(error) if !error.is_ambiguous_write() => Err(error),
            _ => Ok(()), // else it expires by itself
        }
    }

    async fn renew_when_due(&self) -> Result<Option<u64>> {
        let held = self.state().held.clone();
        let Some(held) = held else { return Ok(None) };
        let now = self.clock.now_us();
        if now >= held.doc.expires_us {
            self.state().held = None;
            return Ok(None);
        }
        if now < held.renew_at_us {
            return Ok(Some(held.doc.term));
        }
        self.write(held.doc.term, Some(&held.etag)).await
    }

    /// Write the lease for this process. The end counts from before the request, so that a slow one
    /// shortens the lease and never stretches it.
    async fn write(&self, term: u64, previous: Option<&ETag>) -> Result<Option<u64>> {
        let now = self.clock.now_us();
        let doc = LeaseDoc {
            holder: self.holder.clone(),
            term,
            expires_us: now + self.duration_us,
            endpoint: self.endpoint.clone(),
            instance: self.instance.clone(),
            fenced: false,
        };
        let etag = match self.store.put(&self.key, encode(&doc)?, previous.into()).await {
            Ok(meta) => meta.etag,
            Err(error) if error.is_ambiguous_write() => match self.read().await? {
                Some((found, etag)) if found == doc => etag,
                _ => {
                    self.state().held = None;
                    return Ok(None);
                }
            },
            Err(error) => return Err(error),
        };
        let mut state = self.state();
        require!(term >= state.highest_term, "lease terms never go back");
        state.highest_term = term;
        state.held = Some(Held { doc, etag, renew_at_us: now + self.duration_us / 3 });
        Ok(Some(term))
    }

    async fn read(&self) -> Result<Option<(LeaseDoc, ETag)>> {
        let found = match self.store.get(&self.key).await {
            Ok(found) => found,
            Err(Error::NotFound(_)) => return Ok(None),
            Err(error) => return Err(error),
        };
        Ok(Some((decode(&self.key, &found.data)?, found.meta.etag)))
    }

    /// Whether this process wrote it, and nobody took it away since.
    fn owns(&self, doc: &LeaseDoc) -> bool {
        doc.holder == self.holder && doc.instance == self.instance && !doc.fenced
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn decode(key: &str, data: &[u8]) -> Result<LeaseDoc> {
    serde_json::from_slice(data).map_err(|error| Error::Storage(format!("unreadable lease {key}: {error}")))
}

fn encode(doc: &LeaseDoc) -> Result<Bytes> {
    let data = serde_json::to_vec(doc).map_err(|e| Error::invalid(format!("lease: {e}")))?;
    Ok(data.into())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicI64, Ordering};

    use ticklake_store::{FaultKind, FaultRule, MemoryStore, Op};

    use super::*;

    #[derive(Debug, Default)]
    struct Hand(AtomicI64);

    impl Hand {
        fn advance(&self, seconds: i64) {
            self.0.fetch_add(seconds * 1_000_000, Ordering::Relaxed);
        }
    }

    impl Clock for Hand {
        fn now_us(&self) -> i64 {
            self.0.load(Ordering::Relaxed)
        }
    }

    struct Bench {
        store: MemoryStore,
        clock: Arc<Hand>,
    }

    impl Bench {
        fn new() -> Self {
            let clock = Arc::new(Hand::default());
            clock.advance(1_000);
            Self { store: MemoryStore::new(), clock }
        }

        fn lease(&self, holder: &str, instance: &str) -> Lease {
            let store = Arc::new(self.store.clone());
            Lease::new(store, self.clock.clone(), "lease", holder, instance, LeaseTiming::SCHEDULER)
        }
    }

    #[tokio::test]
    async fn it_changes_hands_with_a_higher_term() {
        let bench = Bench::new();
        let (a, b) = (bench.lease("a", "1"), bench.lease("b", "2"));
        assert_eq!(a.acquire().await, Ok(Some(1)));
        assert_eq!(b.acquire().await, Ok(None));
        bench.clock.advance(8);
        assert_eq!((a.valid(), a.keep().await), (Some(1), Ok(Some(1))));
        bench.clock.advance(10);
        assert_eq!(a.valid(), None, "inside the margin");
        assert_eq!(b.acquire().await, Ok(None), "renewed since b read it");
        bench.clock.advance(3);
        assert_eq!(b.acquire().await, Ok(Some(2)));
        assert_eq!((a.keep().await, a.acquire().await), (Ok(None), Ok(None)));
        b.release().await.unwrap();
        assert_eq!(b.valid(), None);
        a.wake();
        assert_eq!(a.acquire().await, Ok(Some(3)));
    }

    #[tokio::test]
    async fn the_same_name_in_another_process_is_another_holder() {
        let bench = Bench::new();
        let (old, new) = (bench.lease("a", "1"), bench.lease("a", "2"));
        old.acquire().await.unwrap();
        assert_eq!(new.acquire().await, Ok(None));
        bench.clock.advance(12);
        assert_eq!(new.acquire().await, Ok(Some(2)));
        assert_eq!(old.confirm().await, Ok(None));
    }

    #[tokio::test]
    async fn lost_answers_are_settled_by_the_stored_lease() {
        for (kind, held) in [(FaultKind::TimeoutAfterSuccess, true), (FaultKind::Drop, false)] {
            let bench = Bench::new();
            let lease = bench.lease("a", "1");
            bench.store.inject(FaultRule::new(kind, Op::PutIfAbsent)).unwrap();
            assert_eq!(lease.acquire().await.unwrap().is_some(), held);
            assert_eq!(lease.acquire().await, Ok(Some(1)));
            bench.clock.advance(5);
            bench.store.inject(FaultRule::new(kind, Op::PutIfMatch)).unwrap();
            assert_eq!(lease.keep().await.unwrap().is_some(), held);
            assert_eq!(lease.acquire().await, Ok(Some(1)), "it was never anybody else's");
        }
    }

    #[tokio::test]
    async fn an_error_of_the_store_keeps_what_is_left_of_the_lease() {
        let bench = Bench::new();
        let lease = bench.lease("a", "1");
        lease.acquire().await.unwrap();
        bench.clock.advance(5);
        bench.store.inject(FaultRule::new(FaultKind::Error, Op::PutIfMatch)).unwrap();
        assert!(lease.keep().await.is_err());
        assert_eq!(lease.valid(), Some(1));
        bench.clock.advance(4);
        assert_eq!(lease.valid(), None);
    }
}
