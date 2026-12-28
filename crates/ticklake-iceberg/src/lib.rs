//! Iceberg tables whose only catalog is the object store.
//!
//! `iceberg-rust` owns the format: schemas, transforms, manifests, metadata and scans. This crate adds
//! what it does not have:
//!
//! * a catalog made of conditional writes (`catalog`), which is also an `iceberg::Catalog`, so other
//!   engines built on that crate can use it;
//! * commits that replace files, with watermarks, fencing by term and exactly-once retries (`commit`);
//! * how a table divides its data, by any Iceberg transform, by size and by number of keys (`layout`).
//!
//! Tables are format version 2, or 3 when a column needs it (nanosecond timestamps) or the table asks
//! for it. Nothing here writes what `iceberg-rust` cannot: deletion vectors above all.

mod catalog;
mod commit;
mod convert;
mod interop;
mod layout;
mod manifests;
mod storage;

pub use catalog::{Catalog, LIST_SUFFIX, NewTable, Retry, version_of};
pub use commit::{Change, Committed, Held, LiveFile, Remove, foreign_commits, term_of, watermarks};
pub use convert::ours;
pub use iceberg;
pub use layout::{Divide, Goal, Measured, Split, partition_spec, typical_day};
