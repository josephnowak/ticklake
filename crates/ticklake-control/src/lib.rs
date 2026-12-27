//! The scheduler's state in the store: who leads, and what it decided. A lease says who may write,
//! and every document carries the term of the scheduler that wrote it.

mod document;
mod lease;
mod placement;

use sha2::{Digest, Sha256};
use ticklake_store::hex;

pub use document::{Document, DocumentStore, Snapshot};
pub use lease::{Lease, LeaseDoc, LeaseTiming, SCHEDULER_LEASE_KEY, node_lease_key};
pub use placement::{Member, Members, TableMap};

/// A name in hexadecimal, so that what a user calls something never shapes a key of the store.
pub fn hashed(name: &str) -> String {
    hex(&Sha256::digest(name.as_bytes()))
}
