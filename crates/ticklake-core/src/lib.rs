//! What every other crate shares, and nothing that does I/O.

mod clock;
mod error;
mod intervals;
mod json;
mod key;
mod position;
mod rng;

pub use clock::{Clock, SystemClock};
pub use error::{Error, Result};
pub use intervals::{Interval, IntervalMap, MAX_INITIAL_BITS, NodeId, Span};
pub use json::canonical_json;
pub use key::{Component, SeriesKey};
pub use position::{CLUSTER_BITS, KEY_BITS, MAX_LEVELS, Placement, position_of};
pub use rng::Rng;

/// Stop the process unless an invariant holds. It stays on in release builds
/// (docs/engineering.md, rule 1): state that breaks an invariant must not be written or served.
#[macro_export]
macro_rules! require {
    ($condition:expr, $($message:tt)+) => {
        if !$condition {
            panic!("bug: {}", format_args!($($message)+));
        }
    };
}
