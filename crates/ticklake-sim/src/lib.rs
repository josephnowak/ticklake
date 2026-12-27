//! Production code, unchanged, in one thread with virtual time. A seed decides every delay, fault,
//! crash, pause and clock error, so a failure replays exactly (AGENTS.md, first rule).
//!
//! Tokio's paused clock does the scheduling: when every task waits, time jumps to the next timer. So
//! an hour of leases costs what its events cost. Code under test must wait with `tokio::time`, read
//! the time through a `Clock`, and never depend on a random or a hashed order.

pub mod cluster;
pub mod commits;
pub mod leases;
mod scenarios;

use std::fmt::Debug;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use ticklake_core::{Clock, Error, Result, Rng};
use ticklake_store::{Condition, MemoryStore, Object, ObjectMeta, ObjectStore};
use tokio::time::{Instant, sleep};

/// Run a simulation to its end, in virtual time.
pub fn run<T>(simulation: impl Future<Output = T>) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_time().start_paused(true).build();
    runtime.expect("a runtime without I/O").block_on(simulation)
}

/// The seed's decisions, shared by everything in one world, and a digest of all that happened there.
#[derive(Clone, Debug)]
pub struct Dice(Arc<Mutex<(Rng, DefaultHasher)>>, Instant);

impl Dice {
    pub fn new(seed: u64) -> Self {
        Self(Arc::new(Mutex::new((Rng::new(seed), DefaultHasher::new()))), Instant::now())
    }

    fn both(&self) -> MutexGuard<'_, (Rng, DefaultHasher)> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn below(&self, limit: u64) -> u64 {
        let found = self.both().0.below(limit);
        self.note(&found);
        found
    }

    pub fn chance(&self, probability: f64) -> bool {
        let found = self.both().0.chance(probability);
        self.note(&found);
        found
    }

    /// Something happens now. Two runs of a seed must have the same things at the same times in the same order. With the
    /// variable `TICKLAKE_TRACE` they are printed, to compare two runs that differ.
    pub fn note(&self, what: &(impl Hash + Debug)) {
        static TRACE: LazyLock<bool> = LazyLock::new(|| std::env::var_os("TICKLAKE_TRACE").is_some());
        let at = self.1.elapsed();
        if *TRACE {
            println!("{at:?} {what:?}");
        }
        let history = &mut self.both().1;
        at.hash(history);
        what.hash(history);
    }

    /// All that happened so far, as a number.
    pub fn history(&self) -> u64 {
        self.both().1.finish()
    }

    pub fn millis(&self, range: Range<u64>) -> Duration {
        Duration::from_millis(range.start + self.below(range.end - range.start))
    }
}

/// An arbitrary date for the start of every simulation.
const EPOCH_US: i64 = 1_800_000_000_000_000;

/// The wall clock of one machine: true time plus a constant error.
#[derive(Clone, Debug)]
pub struct SimClock {
    began: Instant,
    error_us: i64,
}

impl SimClock {
    pub fn new(began: Instant, error_us: i64) -> Self {
        Self { began, error_us }
    }
}

impl Clock for SimClock {
    fn now_us(&self) -> i64 {
        EPOCH_US + self.began.elapsed().as_micros() as i64 + self.error_us
    }
}

/// How often the store misbehaves. The probabilities are per call.
#[derive(Clone, Copy, Debug)]
pub struct Weather {
    pub error: f64,
    /// A mutation is lost on its way, and nobody knows.
    pub lost: f64,
    /// The client gives up on a mutation that applies, maybe later.
    pub unanswered: f64,
    /// A call takes seconds instead of milliseconds.
    pub slow: f64,
}

/// The shared store as one machine reaches it: with latency on the way there and back, and faults.
#[derive(Clone, Debug)]
pub struct SimStore {
    pub inner: MemoryStore,
    pub dice: Dice,
    pub weather: Weather,
    /// Set at the end of a simulation, when everything must come to rest.
    pub calm: Arc<AtomicBool>,
}

impl SimStore {
    fn chance(&self, probability: f64) -> bool {
        !self.calm.load(Ordering::Relaxed) && self.dice.chance(probability)
    }

    async fn travel(&self) {
        let time = if self.chance(self.weather.slow) { 1_000..8_000 } else { 5..80 };
        sleep(self.dice.millis(time)).await;
    }

    async fn read<T>(&self, call: impl Future<Output = Result<T>>) -> Result<T> {
        self.travel().await;
        if self.chance(self.weather.error) {
            return Err(Error::Storage("simulated error".into()));
        }
        let found = call.await;
        self.travel().await;
        found
    }

    async fn write<T: Send + 'static>(&self, call: impl Future<Output = Result<T>> + Send + 'static) -> Result<T> {
        let unknown = || Error::UnknownOutcome("simulated timeout".into());
        if self.chance(self.weather.unanswered) {
            // It may still be on its way when the client gives up, and apply after other writes. The
            // death of the client does not stop it either.
            let (arrives, waits) = (self.dice.millis(5..6_000), self.dice.millis(1_000..3_000));
            tokio::spawn(async move {
                sleep(arrives).await;
                let _ = call.await;
            });
            sleep(waits).await;
            return Err(unknown());
        }
        self.travel().await;
        if self.chance(self.weather.error) {
            return Err(Error::Storage("simulated error".into()));
        }
        if self.chance(self.weather.lost) {
            return Err(unknown());
        }
        let done = call.await;
        self.travel().await;
        done
    }
}

/// What counts of an object. The properties in metadata of Iceberg are in any order, so only its length does.
fn contents(key: &str, data: &Bytes) -> (usize, Option<u64>) {
    let digest = || {
        let mut digest = DefaultHasher::new();
        data.hash(&mut digest);
        digest.finish()
    };
    (data.len(), key.ends_with(".parquet").then(digest))
}

#[async_trait]
impl ObjectStore for SimStore {
    async fn get(&self, key: &str) -> Result<Object> {
        self.dice.note(&("get", key));
        self.read(self.inner.get(key)).await
    }

    async fn get_range(&self, key: &str, range: Range<u64>) -> Result<Bytes> {
        self.dice.note(&("get_range", key, &range));
        self.read(self.inner.get_range(key, range)).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta> {
        self.dice.note(&("head", key));
        self.read(self.inner.head(key)).await
    }

    async fn put(&self, key: &str, data: Bytes, condition: Condition) -> Result<ObjectMeta> {
        self.dice.note(&("put", key, contents(key, &data)));
        let (inner, key) = (self.inner.clone(), key.to_owned());
        self.write(async move { inner.put(&key, data, condition).await }).await
    }

    async fn put_parts(&self, key: &str, parts: Vec<Bytes>) -> Result<ObjectMeta> {
        self.dice.note(&("put_parts", key, parts.iter().map(|part| contents(key, part)).collect::<Vec<_>>()));
        let (inner, key) = (self.inner.clone(), key.to_owned());
        self.write(async move { inner.put_parts(&key, parts).await }).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        self.dice.note(&("list", prefix));
        self.read(self.inner.list(prefix)).await
    }

    async fn delete(&self, key: &str) -> Result<()> {
        self.dice.note(&("delete", key));
        let (inner, key) = (self.inner.clone(), key.to_owned());
        self.write(async move { inner.delete(&key).await }).await
    }
}
