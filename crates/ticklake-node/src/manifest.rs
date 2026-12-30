//! What one life of a node has published of one table.
//!
//! A node writes its rows as segments: data files that Iceberg can take as they are. The manifest names
//! them, and rows are durable once it does. Each start of a node is a new life with manifests of its own.
//! Whoever ends a life seals its manifests with a conditional write, so the old process can publish
//! nothing more, however late it wakes up. What a sealed manifest says is final.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use ticklake_control::{Document, DocumentStore, Snapshot, hashed};
use ticklake_core::{Error, NodeId, Result};
use ticklake_store::SharedStore;
use ticklake_table::FileRef;

/// How far a producer got. A newer epoch is a newer process with the same name.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Position {
    pub epoch: u64,
    pub seq: u64,
    /// The last batch that its producer took back: its number is used, and it has no rows.
    #[serde(default)]
    pub void: u64,
    /// How many were taken back with it. They end there.
    #[serde(default = "one")]
    pub voids: u64,
}

fn one() -> u64 {
    1
}

/// Whether a batch is one of `voids` that end at `void`.
pub(crate) fn is_void(seq: u64, void: u64, voids: u64) -> bool {
    seq <= void && seq + voids > void
}

impl Position {
    /// Whether a batch of the same epoch is in it, with its rows.
    pub fn has(&self, seq: u64) -> bool {
        seq <= self.seq && !is_void(seq, self.void, self.voids)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Segment {
    /// The numbers of what it holds.
    pub first: u64,
    pub last: u64,
    pub files: Vec<FileRef>,
    /// The version of the map that its node knew. See `Age`.
    #[serde(default)]
    pub map: u64,
    /// By the name of a table of bars, its files with every bar that these rows changed. Tables that its node does not keep
    /// are not here.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub bars: BTreeMap<String, Vec<FileRef>>,
    /// The last commit to the table without a node that these bars know.
    #[serde(default)]
    pub seen: i64,
    pub at_us: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub table: String,
    pub node: NodeId,
    pub instance: u64,
    pub sealed: bool,
    /// The number of the last batch that is durable.
    pub last: u64,
    /// The newest ones. Iceberg has those that are gone.
    pub segments: Vec<Segment>,
    /// The last batch of the segments that are gone from here. A subscriber that has not seen it has missed rows.
    #[serde(default)]
    pub gone: u64,
    pub producers: BTreeMap<String, Position>,
    pub at_us: i64,
}

impl Document for Manifest {
    const FORMAT: u64 = 1;
}

/// The terms of a manifest: its node writes in the first, and whoever seals it in the second.
pub(crate) const OPEN: u64 = 1;
const SEALED: u64 = 2;

/// The name of a writer in the watermarks of a table.
pub fn writer_name(node: &str, instance: u64) -> String {
    format!("{}-{instance}", &hashed(node)[..12])
}

fn prefix(table: &str) -> String {
    format!("nodes/manifests/{}/", hashed(table))
}

impl Manifest {
    pub(crate) fn new(table: &str, node: &NodeId, instance: u64) -> Self {
        Self {
            table: table.into(),
            node: node.clone(),
            instance,
            sealed: false,
            last: 0,
            segments: Vec::new(),
            gone: 0,
            producers: BTreeMap::new(),
            at_us: 0,
        }
    }

    pub fn writer(&self) -> String {
        writer_name(&self.node, self.instance)
    }

    pub fn store(store: SharedStore, table: &str, node: &str, instance: u64) -> DocumentStore<Self> {
        DocumentStore::new(store, format!("{}{}.json", prefix(table), writer_name(node, instance)))
    }

    /// The manifests of a table, of every node and life.
    pub async fn all(store: &SharedStore, table: &str) -> Result<Vec<Snapshot<Self>>> {
        let keys = store.list(&prefix(table)).await?;
        let read = keys.into_iter().map(|found| {
            let document = DocumentStore::<Self>::new(store.clone(), found.key);
            async move { document.read().await }
        });
        // One that is gone since the list was read: Iceberg has all of it.
        Ok(futures_util::future::try_join_all(read).await?.into_iter().flatten().collect())
    }

    /// Delete all manifests of a table that is gone.
    pub(crate) async fn forget_all(store: &SharedStore, table: &str) -> Result<()> {
        for found in store.list(&prefix(table)).await? {
            store.delete(&found.key).await?;
        }
        Ok(())
    }

    pub(crate) async fn forget(store: &SharedStore, manifest: &Self) -> Result<()> {
        store.delete(&format!("{}{}.json", prefix(&manifest.table), manifest.writer())).await
    }

    /// End a life for one table. It is done when this returns, also if it was sealed before, or never wrote
    /// anything: then the manifest is created sealed, so that nobody else creates it.
    pub async fn seal(store: &SharedStore, table: &str, node: &NodeId, instance: u64, now_us: i64) -> Result<Self> {
        let documents = Self::store(store.clone(), table, node, instance);
        for _ in 0..100 {
            let found = documents.read().await?;
            if let Some(found) = found.as_ref().filter(|found| found.body.sealed) {
                return Ok(found.body.clone());
            }
            let body = found.as_ref().map_or_else(|| Self::new(table, node, instance), |found| found.body.clone());
            let sealed = Self { sealed: true, at_us: now_us, ..body };
            match documents.commit(sealed, SEALED, found.as_ref()).await {
                Ok(done) => return Ok(done.body),
                Err(Error::PreconditionFailed(_)) => {} // the node has published meanwhile
                Err(error) => return Err(error),
            }
        }
        Err(Error::CommitConflict(format!("the manifest of {node} for {table} kept changing")))
    }
}
