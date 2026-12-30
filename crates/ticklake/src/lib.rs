#![doc = include_str!("../README.md")]

mod access;
mod files;
mod lake;
mod net;
#[doc(hidden)]
pub mod wire;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use ticklake_control::hashed;
use ticklake_core::SystemClock;
use ticklake_iceberg::{Catalog, Retry};
use ticklake_node::{Node, NodeConfig};
use ticklake_s3::{S3Settings, S3Store};
use ticklake_store::{CachedStore, Ids, LocalStore, MemoryStore, SharedStore, probe_conditional_writes};
use tokio::task::JoinHandle;

pub use access::{Grant, Identity, Rights};
pub use lake::{Lake, Options, Table, TableScan, Time};
pub use net::{Listener, TcpNetwork, without_secret};
pub use ticklake_core::{Component, SeriesKey};
pub use ticklake_core::{Error, Result};
pub use ticklake_iceberg::iceberg::spec::Datum;
pub use ticklake_node::{
    Client, Limits, Maintenance, Overflow, Producer, ProducerSettings, Shared, Start, Subscription,
};
pub use ticklake_store::CacheLimits;
pub use ticklake_table::{
    Bars, Batch, BatchSize, Batches, Calendar, FileRef, Load, Lookup, MatrixScan, Selection, SeriesTable, TableSpec,
    col, count, partition,
};
/// The versions of Arrow that rows and schemas must have.
pub use {arrow_array, arrow_schema};
pub use {
    ticklake_core as core, ticklake_finance as finance, ticklake_iceberg as iceberg, ticklake_node as node,
    ticklake_table as table,
};

/// Open the store of a lake: `s3://bucket/prefix`, `file:///directory`, or `memory://name` for tests in one
/// process. It must refuse conditional writes that should fail, or commits would be lost.
#[doc(hidden)]
pub async fn open_store(url: &str) -> Result<SharedStore> {
    let store: SharedStore = if url.starts_with("s3://") {
        Arc::new(S3Store::open(url, &S3Settings::default())?)
    } else if let Some(path) = url.strip_prefix("file://") {
        Arc::new(LocalStore::open(path)?)
    } else if url.starts_with("memory://") {
        Arc::new(MemoryStore::new())
    } else {
        return Err(Error::invalid(format!("{url:?} is no s3:// or file:// URL")));
    };
    probe_conditional_writes(&*store, "_ticklake/probe").await?;
    Ok(store)
}

/// The same store with a cache of data files and manifests, which never change.
#[doc(hidden)]
pub fn cached(store: SharedStore, url: &str, limits: CacheLimits) -> SharedStore {
    Arc::new(CachedStore::new(store, url, limits))
}

/// What a client and a node of this process share.
#[doc(hidden)]
pub fn share(store: SharedStore, url: &str, identity: Option<Identity>) -> Shared {
    let clock = Arc::new(SystemClock);
    let ids = Ids::default();
    Shared {
        catalog: Catalog::new(store.clone(), url, clock.clone(), ids.clone(), Retry::default()),
        store,
        clock,
        ids,
        network: Arc::new(TcpNetwork::new(identity)),
    }
}

/// The identity of this process, from the variable `TICKLAKE_IDENTITY` (`name:key`).
pub fn own_identity() -> Result<Option<Identity>> {
    std::env::var("TICKLAKE_IDENTITY").ok().map(|text| text.parse()).transpose()
}

/// The columns of a new table, from an Arrow schema. A column that a series or its time needs should not be nullable.
pub fn schema(columns: &arrow_schema::Schema) -> Result<ticklake_iceberg::iceberg::spec::Schema> {
    ticklake_iceberg::iceberg::arrow::arrow_schema_to_schema_auto_assign_ids(columns).map_err(ticklake_iceberg::ours)
}

/// How to run a node: `Lake::serve` takes it. `Serve::new` has the usual settings.
#[derive(Clone, Debug)]
pub struct Serve {
    pub name: String,
    pub bind: String,
    pub advertise: Option<String>,
    pub encrypt: bool,
    /// Where the node keeps a log of rows that are not published yet, in a directory for this lake and this name. `None`: no
    /// log. A lake in `memory://` never has one.
    pub log: Option<PathBuf>,
    pub limits: Limits,
    pub maintenance: Maintenance,
    /// How many files and connections this process may have open. Each client is one, and so is each connection to the
    /// store. The limit of the process is raised to this if the system lets it, and never lowered.
    pub open_files: u64,
}

impl Serve {
    pub fn new(name: &str) -> Self {
        Self {
            name: name.into(),
            bind: "127.0.0.1:0".into(),
            advertise: None,
            encrypt: true,
            log: Some(log_directory()),
            limits: Limits::default(),
            maintenance: Maintenance::default(),
            open_files: 128 << 10,
        }
    }
}

/// Where logs go if nobody says otherwise: `ticklake` in `%LOCALAPPDATA%`, `$XDG_STATE_HOME` or `~/.local/state`.
pub fn log_directory() -> PathBuf {
    let of = |name: &str| std::env::var_os(name).filter(|value| !value.is_empty()).map(PathBuf::from);
    let base = if cfg!(windows) {
        of("LOCALAPPDATA")
    } else {
        of("XDG_STATE_HOME").or_else(|| Some(of("HOME")?.join(".local/state")))
    };
    base.unwrap_or_default().join("ticklake")
}

/// Write what the nodes of this process have to say to its standard error: errors, and what changes in the cluster. The
/// variable `TICKLAKE_LOG` says how much, or else `level`: `off`, `error`, `warn`, `info` or `debug`. An application with a
/// subscriber of its own for `tracing` does not need this.
pub fn show_log(level: &str) -> Result<()> {
    use tracing_subscriber::filter::{LevelFilter, Targets};
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;

    let asked = std::env::var("TICKLAKE_LOG").unwrap_or_else(|_| level.into());
    let level: LevelFilter = asked
        .parse()
        .map_err(|_| Error::invalid(format!("TICKLAKE_LOG is off, error, warn, info or debug, and not {asked:?}")))?;
    let lines = tracing_subscriber::fmt::layer().with_writer(std::io::stderr).with_ansi(false);
    // Somebody else may have set one before, which then stays.
    let _ = tracing_subscriber::registry().with(Targets::new().with_target("ticklake", level)).with(lines).try_init();
    Ok(())
}

/// A node that works. Dropped, it dies as in a crash.
#[derive(Debug)]
pub struct Running {
    pub node: Arc<Node>,
    pub address: String,
    tasks: Vec<JoinHandle<()>>,
}

impl Drop for Running {
    fn drop(&mut self) {
        self.tasks.iter().for_each(JoinHandle::abort);
    }
}

impl Running {
    /// Wait until the cluster has taken it in.
    pub async fn ready(&self, patience: Duration) -> Result<()> {
        let wait = async {
            while !self.node.is_active() {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        let late = |_| Error::Unavailable("the node has not joined the cluster".into());
        tokio::time::timeout(patience, wait).await.map_err(late)
    }

    /// Publish everything and stop. The node keeps its keys for its next start under this name.
    pub async fn stop(self) -> Result<()> {
        self.node.stop().await
    }

    /// Publish everything, give the keys to the other nodes, and stop.
    pub async fn leave(self) -> Result<()> {
        self.node.leave().await
    }
}

/// Start a node in this process, and do not wait for it: `Lake::serve` does.
#[doc(hidden)]
pub async fn serve(shared: Shared, settings: Serve) -> Result<Running> {
    if settings.maintenance.grace < Duration::from_secs(3600) {
        return Err(Error::invalid(
            "files can be deleted after an hour at the earliest: a write may not be done with them",
        ));
    }
    // A node deletes the logs of its earlier lives, so no other one may have the same directory.
    let root = shared.catalog.root();
    let own = |directory: PathBuf| directory.join(hashed(&format!("{root} {}", settings.name)));
    let log = settings.log.clone().filter(|_| !root.starts_with("memory://")).map(own);
    if let Some(log) = &log {
        std::fs::create_dir_all(log).map_err(|error| {
            Error::invalid(format!(
                "the node cannot keep its log in {}: {error}. Choose another directory",
                log.display()
            ))
        })?;
    }
    let mut listener = Listener::bind(&settings.bind, settings.advertise.as_deref(), settings.encrypt).await?;
    listener.limit(files::allow(settings.open_files));
    let address = without_secret(&listener.endpoint).to_owned();
    let mut config = NodeConfig::new(&settings.name, &listener.endpoint);
    config.limits = settings.limits;
    config.log = log;
    config.maintenance = settings.maintenance;
    let rights = Arc::new(Rights::default());
    rights.refresh(&shared.store).await?;
    let node = Node::new(config, shared.clone())?;
    let (own, checked) = (node.clone(), rights.clone());
    let tasks = vec![
        tokio::spawn(async move { listener.serve(own, checked).await }),
        tokio::spawn({
            let node = node.clone();
            async move { node.run().await }
        }),
        tokio::spawn({
            let node = node.clone();
            async move {
                loop {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    node.note("read rights", &rights.refresh(&shared.store).await);
                }
            }
        }),
    ];
    Ok(Running { node, address, tasks })
}
