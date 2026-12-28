//! How a table is divided, for `TableSpec::partition_by`.
//!
//! ```
//! use ticklake_table::TableSpec;
//! use ticklake_table::partition::{bucket, identity, month};
//!
//! let spec = TableSpec::new(&["security_id"], &["index_id"], Some("date"));
//! let by_index = spec.clone().partition_by([identity("index_id"), month("date")]);
//! let by_group = spec.partition_by([month("date"), bucket("index_id", 64)]);
//! ```

use ticklake_iceberg::iceberg::spec::Transform;
pub use ticklake_iceberg::{Divide, Goal};

/// A partition for each value.
pub fn identity(column: &str) -> Divide {
    Divide::new(column, Transform::Identity)
}

/// A partition for each year (UTC).
pub fn year(column: &str) -> Divide {
    Divide::new(column, Transform::Year)
}

/// A partition for each month (UTC).
pub fn month(column: &str) -> Divide {
    Divide::new(column, Transform::Month)
}

/// A partition for each day (UTC).
pub fn day(column: &str) -> Divide {
    Divide::new(column, Transform::Day)
}

/// A partition for each hour (UTC).
pub fn hour(column: &str) -> Divide {
    Divide::new(column, Transform::Hour)
}

/// So many partitions, by the hash of a column with many values.
pub fn bucket(column: &str, count: u32) -> Divide {
    Divide::new(column, Transform::Bucket(count))
}

/// A partition for each first `width` characters of a text, or for each `width` consecutive integers.
pub fn truncate(column: &str, width: u32) -> Divide {
    Divide::new(column, Transform::Truncate(width))
}
