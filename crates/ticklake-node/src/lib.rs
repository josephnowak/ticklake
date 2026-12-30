//! Live data on many machines, with the object store as all they share.
//!
//! A *node* accepts the rows of the keys that it owns, keeps them in memory and publishes them as segments:
//! data files that Iceberg takes as they are. One node at a time is also the *scheduler*, which decides who
//! owns what, and adds the segments of all nodes to the table. A *client* finds the nodes through the store.
//!
//! What holds, whatever dies or is slow, is in `docs/how-it-works.md`.

mod books;
mod client;
mod codec;
mod health;
mod live_bars;
mod manifest;
mod mirror;
mod node;
mod plan;
mod producer;
mod protocol;
mod remove;
mod replay;
mod scheduler;
mod shard;
mod subscription;
mod upkeep;
mod wal;

pub use client::{Client, Pinned};
pub use codec::{Rows, decode_batches, decode_chunk, encode_batches, encode_chunk, encode_rows};
pub use health::WorkState;
pub use live_bars::LiveBars;
pub use manifest::{Manifest, Position, Segment, writer_name};
pub use mirror::{Keep, Mirror};
pub use node::{Node, NodeConfig, Shared};
pub use plan::Plan;
pub use producer::{Overflow, Producer, ProducerSettings};
pub use protocol::{Network, NodeState, Progress, Refused, Reply, Request, TableState, View, ask};
pub use replay::{Replay, ReplaySettings};
pub use shard::{Arrived, Limits, ShardTail};
pub use subscription::{Start, Subscription};
pub use upkeep::{Maintained, Maintenance, maintain, promote};
