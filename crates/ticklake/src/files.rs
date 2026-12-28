//! How many files and connections this process may have open.
//!
//! For the system a connection is an open file, whether it goes to a client or to the store. Many systems allow a process
//! 1,024 of them, but let it ask for more by itself, up to a limit that only an administrator can raise.

use tracing::warn;

/// Of the files that a node may open, what connections of clients never get: it needs them for the store, its log and the
/// other nodes.
pub(crate) fn reserve(files: u64) -> u64 {
    (files / 4).clamp(16, 4096)
}

/// Raise the limit of this process to `wanted`, or to what the system lets it have, and say what it is now. It never becomes
/// lower. `None`: there is none.
#[cfg(unix)]
pub(crate) fn allow(wanted: u64) -> Option<u64> {
    use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};

    let limit = getrlimit(Resource::Nofile);
    let now = limit.current?;
    let mut aim = limit.maximum.map_or(wanted, |most| most.min(wanted));
    // macOS says that there is no maximum, and then refuses more than it has.
    while aim > now {
        if setrlimit(Resource::Nofile, Rlimit { current: Some(aim), maximum: limit.maximum }).is_ok() {
            break;
        }
        aim /= 2;
    }
    let now = now.max(aim);
    if now < wanted {
        warn!(
            "this process may open {now} files and connections, and not {wanted}. About {} clients can be connected. An \
             administrator can raise the hard limit (`ulimit -Hn`, `LimitNOFILE` of systemd, `--ulimit nofile` of Docker)",
            now - reserve(now)
        );
    }
    Some(now)
}

/// Windows has no such limit.
#[cfg(not(unix))]
pub(crate) fn allow(_wanted: u64) -> Option<u64> {
    None
}
