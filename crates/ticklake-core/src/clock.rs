use std::fmt::Debug;
use std::time::{SystemTime, UNIX_EPOCH};

/// The wall clock, in microseconds since 1970. Everything that reads the time takes one, so the
/// simulator can give each node a clock of its own, with an error. Waiting goes through
/// `tokio::time`, which the simulator runs in virtual time.
pub trait Clock: Send + Sync + Debug {
    fn now_us(&self) -> i64;
}

#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_us(&self) -> i64 {
        let since = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
        i64::try_from(since.as_micros()).unwrap_or(i64::MAX)
    }
}
