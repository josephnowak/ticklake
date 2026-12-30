use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use ticklake_core::{Error, IntervalMap, NodeId, Result};
use ticklake_store::SharedStore;

use crate::{Document, DocumentStore, hashed};

/// Which node owns each position of one table.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableMap {
    pub table: String,
    pub map: IntervalMap,
}

impl Document for TableMap {
    const FORMAT: u64 = 1;
}

impl TableMap {
    pub fn store(store: SharedStore, table: &str) -> Result<DocumentStore<Self>> {
        if table.is_empty() {
            return Err(Error::invalid("a table needs a name"));
        }
        Ok(DocumentStore::new(store, Self::key(table)))
    }

    pub fn key(table: &str) -> String {
        format!("scheduler/placement/v1/tables/{}.json", hashed(table))
    }
}

/// One node as the others reach it, with the limits that the scheduler places keys by.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Member {
    pub endpoint: String,
    /// The life that works. Each start of a node is a new one, with a higher number.
    pub instance: u64,
    /// It joined and does not own its share of the keys yet.
    #[serde(default)]
    pub arriving: bool,
    /// It was asked to leave: it gets no keys, and hands over the ones it has.
    #[serde(default)]
    pub leaving: bool,
    pub memory_bytes: u64,
}

/// The nodes of the cluster. Whether one answers is not here.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Members {
    pub nodes: BTreeMap<NodeId, Member>,
}

impl Document for Members {
    const FORMAT: u64 = 1;
}

impl Members {
    pub fn store(store: SharedStore) -> DocumentStore<Self> {
        DocumentStore::new(store, "scheduler/cluster.json")
    }
}
