//! What nodes and clients ask each other. Every exchange is one request and one reply, also those of
//! subscribers, who ask again and again. So a network that loses, delays or repeats messages needs no
//! special case: whoever gets no answer asks again, and every request may arrive twice.

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::time::Duration;

use arrow_array::RecordBatch;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use ticklake_control::{Member, TableMap};
use ticklake_core::{Error, NodeId, Result, SeriesKey, Span};
use ticklake_table::Selection;
use tokio::time::timeout;

use crate::health::WorkState;
use crate::manifest::Position;
use crate::shard::{Arrived, ShardTail};

/// How far a producer's batches got at one node: in its memory (and on its disk, if it has a log), and in
/// the store.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Progress {
    pub received: u64,
    pub durable: u64,
    /// The last batch that was taken back, and how many were with it.
    pub void: u64,
    pub voids: u64,
}

#[derive(Clone, Debug)]
pub enum Request {
    /// Whether the node is there. The scheduler also takes the count of what came in.
    Ping {
        take_load: bool,
    },
    // Producers. Each names the life of the node that it means: another one has other batches.
    Open {
        table: String,
        instance: u64,
        producer: String,
        epoch: u64,
        /// Take the keys that it writes from other producers.
        take_over: bool,
    },
    /// One batch. Several may be on their way, and count in the order of their numbers. Without rows it takes its number and
    /// all before it that did not count yet, so that those that are still on their way cannot any more. The answer
    /// says which ones did.
    Append {
        table: String,
        instance: u64,
        producer: String,
        position: Position,
        rows: RecordBatch,
    },
    Progress {
        table: String,
        instance: u64,
        producer: String,
        epoch: u64,
    },
    /// Publish what is in memory now.
    Flush {
        table: String,
    },
    // Readers.
    Tail {
        table: String,
        spans: Vec<Span>,
        selection: Selection,
        watch: Option<(u64, bool)>,
    },
    /// The rows that the node has in memory, or the newest one of each series.
    Recent {
        table: String,
        selection: Selection,
        last: bool,
    },
    /// What came in after a batch: the subscriber has all up to it.
    Poll {
        table: String,
        token: u64,
        after: u64,
        patience: Duration,
    },
    Unwatch {
        table: String,
        token: u64,
    },
    /// Look at the list of series again before the next row: some keys have no producer any more.
    Unclaim {
        table: String,
    },
    // From the scheduler to a node.
    /// Stop to accept rows in some spans and publish them. It holds only while the map has this version: the
    /// scheduler always writes another one afterwards, so a request that arrives late does nothing.
    Release {
        table: String,
        version: u64,
        spans: Vec<Span>,
    },
    /// The map of a table has changed.
    Refresh {
        table: String,
    },
    /// A table is gone. Let go of it, with the rows that nobody has published.
    Forget {
        table: String,
    },
    // To the scheduler.
    /// Take the name of a table away, and let all nodes forget it.
    Drop {
        table: String,
    },
    Join {
        node: NodeId,
        member: Member,
    },
    Leave {
        node: NodeId,
    },
    /// Who is there, and who has which keys of a table.
    View {
        table: Option<String>,
    },
    /// Give a table nodes, if it has none.
    Ensure {
        table: String,
    },
    Promote {
        table: String,
    },
    Maintain {
        table: String,
    },
}

/// A batch of which nothing was taken, because some of its series belong to another producer.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Refused {
    pub why: String,
    pub series: Vec<SeriesKey>,
}

/// The nodes of the cluster, and who has which keys of one table.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct View {
    pub members: BTreeMap<NodeId, Member>,
    pub map: Option<TableMap>,
}

#[derive(Clone, Debug)]
pub enum Reply {
    Done,
    Refused(Refused),
    Node(NodeState),
    Progress(Progress),
    Tail(ShardTail),
    Arrived(Arrived),
    /// Nothing if only the store can say it now.
    View(Option<View>),
}

/// What a node says of itself.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeState {
    pub node: String,
    pub instance: u64,
    pub leads: bool,
    pub memory: usize,
    /// It has not reached the store for so long.
    pub cut_off_ms: u64,
    /// The tables that it has open.
    #[serde(default)]
    pub tables: Vec<TableState>,
    /// What it does by itself, and whether it works.
    #[serde(default)]
    pub work: Vec<WorkState>,
    /// Bytes that came in since the last ping of the scheduler, by table and start of the interval.
    pub load: Vec<(String, u64, u64)>,
}

/// What a node holds of a table.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableState {
    pub table: String,
    /// Rows that are not in the store yet, and the age of the oldest.
    pub pending_bytes: usize,
    pub pending_ms: u64,
    /// The last batch that was accepted, and the last one in the store.
    pub last: u64,
    pub durable: u64,
    pub watches: usize,
}

/// How messages travel: over TCP, inside a process, or in the simulator.
#[async_trait]
pub trait Network: Send + Sync + Debug {
    /// `Unavailable` if there is no answer. The request may have been carried out all the same.
    async fn call(&self, endpoint: &str, request: Request) -> Result<Reply>;
}

/// Ask, and give up after a while.
pub async fn ask(network: &dyn Network, endpoint: &str, request: Request, patience: Duration) -> Result<Reply> {
    match timeout(patience, network.call(endpoint, request)).await {
        Ok(reply) => reply,
        Err(_) => Err(Error::Unavailable(format!("no answer from {endpoint}"))),
    }
}

pub(crate) fn odd() -> Error {
    Error::Unavailable("a reply to something else".into())
}
