//! What a node does by itself, and whether it works. Nobody waits for that work, so its errors would go unseen: here
//! they are counted, and written to the log of the process.

use std::collections::BTreeMap;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use ticklake_core::{Error, Result};
use tokio::time::Instant;
use tracing::{info, warn};

/// An error that goes away by itself, such as those of a cluster that changes, is told only after this.
const PATIENCE: Duration = Duration::from_secs(30);
/// While something fails, it is told again so often.
const AGAIN: Duration = Duration::from_secs(300);

/// Writing the log on the disk of the node. It is told at once, because rows are taken more slowly from then on.
pub(crate) const LOG: &str = "log";

/// One kind of work for one table, or for the whole node.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkState {
    pub work: String,
    /// Empty if it is not about one.
    pub table: String,
    /// Tries that failed since the node started.
    pub failures: u64,
    /// For how long it has failed without a success in between. 0 if the last try worked.
    pub failing_ms: u64,
    /// The last error, also if it works again.
    pub error: String,
    /// How long ago it worked. `None` if it never did.
    pub worked_ms: Option<u64>,
}

#[derive(Debug, Default)]
struct Work {
    failures: u64,
    since: Option<Instant>,
    told: Option<Instant>,
    error: String,
    worked: Option<Instant>,
}

#[derive(Debug, Default)]
pub(crate) struct Health {
    node: String,
    work: Mutex<BTreeMap<(&'static str, String), Work>>,
}

/// Whether the next try may work although nobody does anything about it.
fn may_pass(error: &Error) -> bool {
    crate::client::passes(error)
        || matches!(
            error,
            Error::StaleTerm(_) | Error::Outdated(_) | Error::CommitConflict(_) | Error::PreconditionFailed(_)
        )
}

impl Health {
    pub fn new(node: &str) -> Self {
        Self { node: node.into(), work: Mutex::default() }
    }

    /// Take note of how a try went.
    pub fn note<T>(&self, work: &'static str, table: &str, done: &Result<T>) {
        let mut all = self.work.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = all.entry((work, table.to_owned())).or_default();
        let now = Instant::now();
        let node = &*self.node;
        match done {
            Ok(_) => {
                if entry.told.take().is_some() {
                    info!(node, work, table, failures = entry.failures, "works again");
                }
                (entry.since, entry.worked) = (None, Some(now));
            }
            Err(error) => {
                entry.failures += 1;
                entry.error = error.to_string();
                let since = *entry.since.get_or_insert(now);
                let is_time = work == LOG || !may_pass(error) || now - since >= PATIENCE;
                if is_time && entry.told.is_none_or(|told| now - told >= AGAIN) {
                    entry.told = Some(now);
                    warn!(node, work, table, failures = entry.failures, %error, "does not work, and is tried again");
                }
            }
        }
    }

    /// A table is gone, and what did not work for it does not matter any more.
    pub fn forget(&self, table: &str) {
        self.work.lock().unwrap_or_else(PoisonError::into_inner).retain(|(_, of), _| of != table);
    }

    pub fn describe(&self) -> Vec<WorkState> {
        let all = self.work.lock().unwrap_or_else(PoisonError::into_inner);
        let ms = |at: Instant| at.elapsed().as_millis() as u64;
        let each = all.iter().map(|((work, table), entry)| WorkState {
            work: (*work).into(),
            table: table.clone(),
            failures: entry.failures,
            failing_ms: entry.since.map_or(0, |since| ms(since).max(1)),
            error: entry.error.clone(),
            worked_ms: entry.worked.map(ms),
        });
        each.collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn failures_are_counted_and_end() {
        let health = Health::new("a");
        health.note("promote", "t", &Ok(()));
        for _ in 0..3 {
            tokio::time::sleep(Duration::from_secs(20)).await;
            health.note::<()>("promote", "t", &Err(Error::Storage("no answer".into())));
        }
        health.note("maintain", "t", &Ok(()));
        let found = health.describe();
        assert_eq!(found.iter().map(|work| &*work.work).collect::<Vec<_>>(), ["maintain", "promote"]);
        let failing = &found[1];
        assert_eq!((failing.failures, failing.failing_ms, failing.worked_ms), (3, 40_000, Some(60_000)));
        assert!(failing.error.contains("no answer"));
        health.note("promote", "t", &Ok(()));
        let works = &health.describe()[1];
        assert_eq!((works.failures, works.failing_ms, works.worked_ms), (3, 0, Some(0)));
    }
}
