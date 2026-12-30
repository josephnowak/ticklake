//! A node: it accepts rows for the keys that it owns, answers readers, and can be the scheduler.
//!
//! All nodes run the same process and find each other through the store. Each start is a new life with a
//! number of its own. A node works once the list of members has that life, and it starts another when it
//! learns that this one was ended.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use ticklake_control::{Lease, LeaseTiming, Member, Members, SCHEDULER_LEASE_KEY, node_lease_key};
use ticklake_core::{Clock, Error, NodeId, Result};
use ticklake_iceberg::Catalog;
use ticklake_store::{Ids, SharedStore};
use ticklake_table::{SeriesTable, bars_of};
use tokio::sync::OnceCell;
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep};
use tracing::{error, info};

use crate::health::Health;
use crate::manifest::Manifest;
use crate::protocol::{Network, NodeState, Reply, Request, ask};
use crate::scheduler::Scheduler;
use crate::shard::{Arrived, Limits, Memory, Owner, Shard};
use crate::upkeep::{Maintenance, maintain, promote, update_derived};
use crate::wal::{Wal, directory, replay};

#[derive(Clone, Debug)]
pub struct NodeConfig {
    pub name: NodeId,
    /// Where the others reach it.
    pub endpoint: String,
    pub limits: Limits,
    /// Where it keeps a log of what is not published yet. Without one, a crash loses that from its
    /// memory, and the producers send it again.
    pub log: Option<PathBuf>,
    pub maintenance: Maintenance,
}

impl NodeConfig {
    pub fn new(name: &str, endpoint: &str) -> Self {
        Self {
            name: name.into(),
            endpoint: endpoint.into(),
            limits: Limits::default(),
            log: None,
            maintenance: Maintenance::default(),
        }
    }
}

/// What every part of a process shares.
#[derive(Clone, Debug)]
pub struct Shared {
    pub catalog: Catalog,
    pub store: SharedStore,
    pub clock: Arc<dyn Clock>,
    pub ids: Ids,
    pub network: Arc<dyn Network>,
}

type Slot = Arc<OnceCell<Arc<Shard>>>;

#[derive(Debug)]
struct Life {
    instance: u64,
    shards: Mutex<BTreeMap<String, Slot>>,
    /// The source of each table, if it has bars.
    sources: Mutex<BTreeMap<String, Option<String>>>,
}

#[derive(Debug, Default)]
struct State {
    life: Option<Arc<Life>>,
    /// The members have this life.
    active: bool,
    leaving: bool,
    /// When the store answered last.
    reached: Option<Instant>,
}

#[derive(Debug)]
pub struct Node {
    config: NodeConfig,
    shared: Shared,
    memory: Arc<Memory>,
    health: Arc<Health>,
    state: Mutex<State>,
    scheduler: Scheduler,
    lease: Arc<Lease>,
    /// Shows the others that it lives, also to a scheduler that cannot reach it.
    sign: Lease,
}

/// How often a node looks at its shards.
const TICK: Duration = Duration::from_millis(50);
/// How often it looks what Iceberg has, and for new tables of bars.
const LOOK_EVERY: Duration = Duration::from_secs(30);

impl Node {
    pub fn new(config: NodeConfig, shared: Shared) -> Result<Arc<Self>> {
        let instance = format!("{:032x}", shared.ids.next()?);
        let lease = |key: String, timing| {
            let holder = &*config.name;
            Lease::new(shared.store.clone(), shared.clock.clone(), key, holder, instance.clone(), timing)
                .with_endpoint(config.endpoint.clone())
        };
        let own = Arc::new(lease(SCHEDULER_LEASE_KEY.into(), LeaseTiming::SCHEDULER));
        Ok(Arc::new(Self {
            sign: lease(node_lease_key(&config.name), LeaseTiming::SCHEDULER),
            scheduler: Scheduler::new(config.name.clone(), shared.clone(), own.clone()),
            lease: own,
            memory: Arc::default(),
            health: Arc::new(Health::new(&config.name)),
            state: Mutex::default(),
            config,
            shared,
        }))
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn life(&self) -> Result<Arc<Life>> {
        let state = self.state();
        let life = state.life.clone().filter(|_| state.active);
        life.ok_or_else(|| Error::Unavailable(format!("{} is not in the cluster", self.config.name)))
    }

    /// Take note of how something went that somebody else does for this node.
    pub fn note<T>(&self, work: &'static str, done: &Result<T>) {
        self.health.note(work, "", done);
    }

    /// Whether it takes part in the cluster now.
    pub fn is_active(&self) -> bool {
        self.state().active
    }

    fn shards(&self) -> Vec<Arc<Shard>> {
        let Some(life) = self.state().life.clone() else { return Vec::new() };
        let shards = life.shards.lock().unwrap_or_else(PoisonError::into_inner);
        shards.values().filter_map(|slot| slot.get().cloned()).collect()
    }

    /// The shard of a table, which opens when it is first asked for.
    async fn shard(&self, table: &str, instance: Option<u64>) -> Result<Arc<Shard>> {
        let life = self.life()?;
        if instance.is_some_and(|instance| instance != life.instance) {
            return Err(Error::Fenced(format!("{} has started again", self.config.name)));
        }
        let slot = {
            let mut shards = life.shards.lock().unwrap_or_else(PoisonError::into_inner);
            shards.entry(table.to_owned()).or_default().clone()
        };
        let shard = slot.get_or_try_init(|| async {
            let log = self.config.log.as_ref();
            let log = match log {
                Some(root) => Some(Wal::create(&directory(root, &self.log_name(table).await?, life.instance))?),
                None => None,
            };
            let shard = Arc::new(self.open_shard(table, life.instance, log).await?);
            self.find_boards(&shard).await?;
            self.memory.join(&shard);
            Ok::<_, Error>(shard)
        });
        Ok(shard.await?.clone())
    }

    /// What the log of a table is called. Another table of the same name has another log, so that it never gets the rows of
    /// one that was dropped.
    async fn log_name(&self, table: &str) -> Result<String> {
        Ok(format!("{table} {}", self.shared.catalog.load(table).await?.metadata().uuid()))
    }

    /// Let go of a table that is gone, with all rows that are here. Then nothing of this node writes files of it.
    async fn forget(&self, table: &str) {
        let Some(life) = self.state().life.clone() else { return };
        let slot = life.shards.lock().unwrap_or_else(PoisonError::into_inner).remove(table);
        life.sources.lock().unwrap_or_else(PoisonError::into_inner).remove(table);
        if let Some(slot) = slot {
            // It may be opening right now.
            let shard = slot.get_or_try_init(|| async { Err(Error::NotFound(format!("table {table}"))) }).await;
            if let Ok(shard) = shard {
                shard.abandon().await;
            }
        }
        for shard in self.shards() {
            shard.remove_board(table).await;
        }
        self.health.forget(table);
    }

    /// Let go of the tables that are gone, if nobody has told it: another engine can drop one, too.
    async fn forget_gone(&self) -> Result<()> {
        let tables = self.shared.catalog.live_tables().await?;
        for shard in self.shards() {
            let name = shard.table.name();
            if !tables.iter().any(|table| table == name) && self.is_gone(name).await {
                self.forget(name).await;
            }
        }
        Ok(())
    }

    async fn is_gone(&self, table: &str) -> bool {
        matches!(self.shared.catalog.load(table).await, Err(Error::NotFound(_)))
    }

    /// Publish the last rows of all tables.
    async fn finish(&self) -> Result<()> {
        for shard in self.shards() {
            match shard.finish().await {
                Ok(()) | Err(Error::Fenced(_)) => {}
                Err(Error::NotFound(_)) if self.is_gone(shard.table.name()).await => {
                    self.forget(shard.table.name()).await;
                }
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// The table whose bars a table has. `None` if it is an ordinary one.
    async fn source_of(&self, table: &str) -> Result<Option<String>> {
        let life = self.life()?;
        let known = life.sources.lock().unwrap_or_else(PoisonError::into_inner).get(table).cloned();
        if let Some(known) = known {
            return Ok(known);
        }
        let source = bars_of(&self.shared.catalog.load(table).await?)?.map(|(_, source)| source);
        life.sources.lock().unwrap_or_else(PoisonError::into_inner).insert(table.into(), source.clone());
        Ok(source)
    }

    /// Let a shard keep the bars of all tables that are made from its own.
    async fn find_boards(&self, shard: &Shard) -> Result<()> {
        for name in self.shared.catalog.live_tables().await? {
            match self.source_of(&name).await {
                Ok(Some(source)) if source == shard.table.name() => {
                    let table = SeriesTable::open(&self.shared.catalog, &self.shared.ids, &name).await?;
                    shard.add_board(table).await?;
                }
                // It was dropped a moment ago.
                Ok(_) | Err(Error::NotFound(_)) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// The shard that has the rows for the bars of a table, if it is one of bars.
    async fn shard_of_bars(&self, table: &str) -> Result<Option<Arc<Shard>>> {
        let Some(source) = self.source_of(table).await? else { return Ok(None) };
        let shard = self.shard(&source, None).await?;
        self.find_boards(&shard).await?;
        Ok(Some(shard))
    }

    async fn open_shard(&self, table: &str, instance: u64, log: Option<Wal>) -> Result<Shard> {
        let shared = &self.shared;
        let series = SeriesTable::open(&shared.catalog, &shared.ids, table).await?;
        let owner = Owner {
            node: self.config.name.clone(),
            instance,
            memory: self.memory.clone(),
            health: self.health.clone(),
        };
        let limits = Limits { unnamed: self.config.maintenance.grace / 2, ..self.config.limits };
        Shard::open(series, shared.store.clone(), owner, shared.clock.clone(), limits, log).await
    }

    /// Answer a request.
    pub async fn handle(self: &Arc<Self>, request: Request) -> Result<Reply> {
        match request {
            Request::Ping { take_load } => {
                let mut state = self.describe();
                if take_load {
                    state.load = self.loads();
                }
                Ok(Reply::Node(state))
            }
            Request::Open { table, instance, producer, epoch, take_over } => {
                if self.source_of(&table).await?.is_some() {
                    return Err(Error::invalid(format!("{table} has bars, which are made from its source")));
                }
                Ok(Reply::Progress(self.shard(&table, Some(instance)).await?.open_stream(&producer, epoch, take_over)?))
            }
            Request::Append { table, instance, producer, position, rows } => {
                let shard = self.shard(&table, Some(instance)).await?;
                shard.append(&producer, position, &rows).await
            }
            Request::Progress { table, instance, producer, epoch } => {
                Ok(Reply::Progress(self.shard(&table, Some(instance)).await?.progress(&producer, epoch)?))
            }
            Request::Flush { table } => {
                let keeper = self.source_of(&table).await?.unwrap_or(table);
                self.shard(&keeper, None).await?.flush().await?;
                Ok(Reply::Done)
            }
            Request::Tail { table, spans, selection, watch } => {
                if let Some(shard) = self.shard_of_bars(&table).await? {
                    let done = match shard.bars_tail(&table, &spans, &selection, watch).await {
                        Err(Error::Moved { .. }) => {
                            shard.refresh_map(true).await?;
                            shard.bars_tail(&table, &spans, &selection, watch).await
                        }
                        done => done,
                    };
                    return done.map(Reply::Tail);
                }
                let shard = self.shard(&table, None).await?;
                let tail = match shard.tail(&spans, &selection, watch) {
                    Ok(tail) => tail,
                    // It may have got these keys a moment ago.
                    Err(_) => {
                        shard.refresh_map(true).await?;
                        shard.tail(&spans, &selection, watch)?
                    }
                };
                Ok(Reply::Tail(tail))
            }
            Request::Recent { table, selection, last } => {
                let rows = match self.shard_of_bars(&table).await? {
                    Some(shard) => shard.recent_bars(&table, &selection, last)?,
                    None => self.shard(&table, None).await?.recent(&selection, last)?,
                };
                let rows = rows.into_iter().map(Into::into).collect();
                Ok(Reply::Arrived(Arrived { rows, ..Arrived::default() }))
            }
            Request::Poll { table, token, after, patience } => {
                let patience = patience.min(Duration::from_secs(30));
                let arrived = match self.source_of(&table).await? {
                    Some(source) => self.shard(&source, None).await?.poll_bars(&table, token, after, patience).await?,
                    None => self.shard(&table, None).await?.poll(token, after, patience).await?,
                };
                Ok(Reply::Arrived(arrived))
            }
            Request::Unwatch { table, token } => {
                match self.source_of(&table).await? {
                    Some(source) => self.shard(&source, None).await?.unwatch_bars(&table, token),
                    None => self.shard(&table, None).await?.unwatch(token),
                }
                Ok(Reply::Done)
            }
            Request::Unclaim { table } => {
                self.shard(&table, None).await?.unclaim();
                Ok(Reply::Done)
            }
            Request::Release { table, version, spans } => {
                self.shard(&table, None).await?.release(version, spans).await?;
                Ok(Reply::Done)
            }
            Request::Refresh { table } => {
                self.shard(&table, None).await?.refresh_map(true).await?;
                Ok(Reply::Done)
            }
            Request::Forget { table } => {
                self.forget(&table).await;
                Ok(Reply::Done)
            }
            Request::Drop { table } => self.scheduler.drop_table(&table).await.map(|()| Reply::Done),
            Request::Join { node, member } => self.scheduler.join(node, member).await.map(|()| Reply::Done),
            Request::Leave { node } => self.scheduler.leave(&node).await.map(|()| Reply::Done),
            Request::View { table } => Ok(Reply::View(self.scheduler.view(table.as_deref())?)),
            Request::Ensure { table } => self.scheduler.ensure(&table).await.map(|()| Reply::Done),
            Request::Promote { table } => {
                let term = self.scheduler.term()?;
                promote(&self.shared, &table, term).await?;
                update_derived(&self.shared, &table, term).await.map(|()| Reply::Done)
            }
            Request::Maintain { table } => {
                let term = self.scheduler.term()?;
                // Whoever asks wants it now.
                let now = Maintenance { quiet: None, ..self.config.maintenance };
                maintain(&self.shared, &table, term, &now).await.map(|_| Reply::Done)
            }
        }
    }

    fn describe(&self) -> NodeState {
        let tables = self.shards().iter().map(|shard| shard.describe()).collect();
        let state = self.state();
        NodeState {
            node: self.config.name.to_string(),
            instance: state.life.as_ref().filter(|_| state.active).map_or(0, |life| life.instance),
            leads: self.lease.valid().is_some(),
            memory: self.memory.used(),
            cut_off_ms: state.reached.map_or(0, |at| at.elapsed().as_millis() as u64),
            tables,
            work: self.health.describe(),
            load: Vec::new(),
        }
    }

    /// The load since the last call, for the scheduler.
    fn loads(&self) -> Vec<(String, u64, u64)> {
        let each = |shard: Arc<Shard>| {
            let table = shard.table.name().to_owned();
            shard.take_load().into_iter().map(move |(start, bytes)| (table.clone(), start, bytes))
        };
        self.shards().into_iter().flat_map(each).collect()
    }

    // The life of a node.

    /// Run until the future is dropped. A dropped node is a crashed one: `leave` ends it well.
    pub async fn run(self: &Arc<Self>) {
        let mut tasks = JoinSet::new();
        let node = self.clone();
        tasks.spawn(async move { node.keep_membership().await });
        let node = self.clone();
        tasks.spawn(async move { node.keep_shards().await });
        let node = self.clone();
        tasks.spawn(async move { node.keep_schedule().await });
        let node = self.clone();
        tasks.spawn(async move { node.keep_tables().await });
        let node = self.clone();
        tasks.spawn(async move { node.keep_small().await });
        // They only end by a panic, which must not go unseen.
        while let Some(ended) = tasks.join_next().await {
            if let Err(error) = ended
                && error.is_panic()
            {
                std::panic::resume_unwind(error.into_panic());
            }
        }
    }

    async fn keep_membership(self: &Arc<Self>) {
        loop {
            let ended = self.shards().iter().any(|shard| shard.has_ended());
            if self.state().active && !ended {
                if self.sign.acquire().await.is_ok() {
                    self.state().reached = Some(Instant::now());
                }
                // Somebody may have ended this life without its shards noticing.
                if let Ok(found) = Members::store(self.shared.store.clone()).read().await {
                    let instance = self.state().life.as_ref().map(|life| life.instance);
                    let member = found.as_ref().and_then(|members| members.body.nodes.get(&self.config.name));
                    if member.map(|member| member.instance) != instance {
                        self.state().active = false;
                        continue;
                    }
                }
                sleep(Duration::from_secs(2)).await;
                continue;
            }
            if self.state().leaving {
                return;
            }
            let joined = self.join().await;
            self.health.note("join", "", &joined);
            if joined.is_err() {
                sleep(Duration::from_millis(500)).await;
            }
        }
    }

    /// Start a life, and ask the scheduler to take it in.
    async fn join(self: &Arc<Self>) -> Result<()> {
        let _ = self.sign.acquire().await?;
        let instance = {
            let mut state = self.state();
            state.active = false;
            // Later lives have higher numbers, also after a restart of the machine.
            let before = state.life.as_ref().map_or(0, |life| life.instance);
            let instance = (self.shared.clock.now_us().max(1) as u64).max(before + 1);
            state.life = Some(Arc::new(Life { instance, shards: Mutex::default(), sources: Mutex::default() }));
            instance
        };
        self.recover_logs(instance).await?;
        let member = Member {
            endpoint: self.config.endpoint.clone(),
            instance,
            arriving: true,
            leaving: false,
            memory_bytes: self.config.limits.memory_bytes as u64,
        };
        let request = Request::Join { node: self.config.name.clone(), member };
        self.ask_scheduler(request, Duration::from_secs(30)).await?;
        let mut state = self.state();
        if state.life.as_ref().is_some_and(|life| life.instance == instance) {
            state.active = true;
            state.reached = Some(Instant::now());
            info!(node = &*self.config.name, instance, "is in the cluster");
        }
        Ok(())
    }

    /// Publish what the logs of earlier lives still have, and end those lives.
    async fn recover_logs(&self, instance: u64) -> Result<()> {
        let Some(root) = &self.config.log else { return Ok(()) };
        let failed = |error: std::io::Error| Error::Storage(format!("log: {error}"));
        std::fs::create_dir_all(root).map_err(failed)?;
        let mut lives = Vec::new();
        for entry in std::fs::read_dir(root).map_err(failed)? {
            let name = entry.map_err(failed)?.file_name();
            lives.extend(name.to_str().and_then(|name| name.parse::<u64>().ok()).filter(|&life| life < instance));
        }
        lives.sort_unstable();
        for life in lives {
            let mut damaged = Vec::new();
            for table in self.shared.catalog.live_tables().await? {
                let mut found = replay(&directory(root, &self.log_name(&table).await?, life))?;
                if found.records.is_empty() && found.damage.is_none() {
                    // As 0.1.0 called it.
                    found = replay(&directory(root, &table, life))?;
                }
                damaged.extend(found.damage.map(|damage| format!("{table}: {damage}")));
                let count = found.records.len();
                if count == 0 {
                    continue;
                }
                match self.open_shard(&table, life, None).await?.recover(found.records).await {
                    Ok(()) => {
                        info!(node = &*self.config.name, table, batches = count, "the log of an earlier life was read")
                    }
                    // The table is not the one that these rows were for, and no other try would help.
                    Err(Error::InvalidRequest(why)) => damaged.push(format!("{table}: {why}")),
                    Err(error) => return Err(error),
                }
            }
            let own = root.join(life.to_string());
            if damaged.is_empty() {
                std::fs::remove_dir_all(own).map_err(failed)?;
                continue;
            }
            // Somebody may still get rows out of it.
            let aside = root.join(format!("damaged-{life}"));
            std::fs::rename(own, &aside).map_err(failed)?;
            error!(
                node = &*self.config.name,
                "a part of the log could not be used: {}. Rows are lost if their producers have died, too. It is kept in {}",
                damaged.join("; "),
                aside.display()
            );
        }
        Ok(())
    }

    async fn ask_scheduler(self: &Arc<Self>, request: Request, patience: Duration) -> Result<Reply> {
        if self.lease.valid().is_some() {
            return Box::pin(self.handle(request)).await;
        }
        let found = Lease::look(&self.shared.store, SCHEDULER_LEASE_KEY).await?;
        let endpoint = found.and_then(|lease| lease.endpoint);
        let endpoint = endpoint.ok_or_else(|| Error::Unavailable("nobody leads yet".into()))?;
        ask(&*self.shared.network, &endpoint, request, patience).await
    }

    /// Publish what is due.
    async fn keep_shards(self: &Arc<Self>) {
        let mut busy: HashMap<String, tokio::task::JoinHandle<()>> = HashMap::new();
        // They end with this.
        let (mut keepers, mut kept) = (JoinSet::new(), HashMap::<String, Arc<Shard>>::new());
        loop {
            sleep(TICK).await;
            while let Some(ended) = keepers.try_join_next() {
                if let Err(error) = ended
                    && error.is_panic()
                {
                    std::panic::resume_unwind(error.into_panic());
                }
            }
            kept.retain(|_, shard| !shard.has_ended());
            for shard in self.shards().into_iter().filter(|shard| !shard.has_ended()) {
                let name = shard.table.name().to_owned();
                if !kept.get(&name).is_some_and(|known| Arc::ptr_eq(known, &shard)) {
                    kept.insert(name, shard.clone());
                    keepers.spawn(async move { shard.keep_boards().await });
                }
            }
            busy.retain(|_, task| !task.is_finished());
            // Many tables, each with less than a segment, must not fill the memory with rows that cannot leave it.
            let shards = self.shards();
            let waiting: Vec<usize> = shards.iter().map(|shard| shard.unpublished()).collect();
            let is_full = waiting.iter().sum::<usize>() > self.config.limits.memory_bytes / 2;
            let most = waiting.iter().copied().max().filter(|_| is_full);
            for (shard, waiting) in shards.into_iter().zip(waiting) {
                let name = shard.table.name().to_owned();
                if busy.contains_key(&name) || shard.has_ended() {
                    continue;
                }
                let node = self.clone();
                let work = async move {
                    if shard.is_due() || Some(waiting) == most {
                        let done = shard.flush().await;
                        node.health.note("publish", shard.table.name(), &done);
                        match done {
                            Ok(()) => node.state().reached = Some(Instant::now()),
                            Err(_) => sleep(Duration::from_millis(200)).await, // it stays due
                        }
                    }
                    node.health.note("map", shard.table.name(), &shard.refresh_map(false).await);
                };
                busy.insert(name, tokio::spawn(work));
            }
        }
    }

    /// Lead if nobody else does.
    async fn keep_schedule(self: &Arc<Self>) {
        // On its own, because a move can take longer than the lease lasts. If the lease ended meanwhile, the next leader would
        // begin the same move again, and end like this one.
        let renew = async {
            loop {
                sleep(Duration::from_millis(500)).await;
                // A node outside the cluster can lead too: the first one has to.
                if !self.state().leaving {
                    self.health.note("lease", "", &self.lease.acquire().await);
                }
            }
        };
        let work = async {
            while !self.state().leaving {
                sleep(Duration::from_millis(500)).await;
                self.health.note("schedule", "", &self.scheduler.tick().await);
            }
        };
        tokio::select! {
            // In a fixed order, or a simulation could not be repeated.
            biased;
            () = renew => {}
            () = work => {}
        }
        let _ = self.lease.release().await;
    }

    /// Learn what Iceberg has, and as the scheduler, publish the tables.
    async fn keep_tables(self: &Arc<Self>) {
        let promote_every = self.config.maintenance.promote_every;
        let look_every = LOOK_EVERY.min(promote_every);
        let (mut looked, mut promoted) = (Instant::now(), Instant::now());
        loop {
            sleep(Duration::from_secs(1)).await;
            // One that has just begun to lead does at once what is due.
            let term = self.lease.valid();
            let promotes = term.is_some() && promoted.elapsed() >= promote_every;
            if !promotes && looked.elapsed() < look_every {
                continue;
            }
            looked = Instant::now();
            if promotes && let Ok(tables) = self.shared.catalog.live_tables().await {
                promoted = Instant::now();
                for table in tables {
                    let Some(term) = self.lease.valid().filter(|now| Some(*now) == term) else { break };
                    self.health.note("promote", &table, &promote(&self.shared, &table, term).await);
                    self.health.note("derive", &table, &update_derived(&self.shared, &table, term).await);
                }
            }
            self.health.note("forget", "", &self.forget_gone().await);
            for shard in self.shards() {
                let name = shard.table.name();
                self.health.note("find bars", name, &self.find_boards(&shard).await);
                self.health.note("trim", name, &shard.trim().await);
            }
        }
    }

    /// As the scheduler, maintain the tables. On its own, because it can take hours, and no table waits so long to be published.
    async fn keep_small(self: &Arc<Self>) {
        let every = self.config.maintenance;
        let mut maintained = Instant::now();
        loop {
            sleep(Duration::from_secs(1)).await;
            let term = self.lease.valid();
            if term.is_none() || maintained.elapsed() < every.maintain_every {
                continue;
            }
            let Ok(tables) = self.shared.catalog.live_tables().await else { continue };
            maintained = Instant::now();
            for table in tables {
                let Some(term) = self.lease.valid().filter(|now| Some(*now) == term) else { break };
                self.health.note("maintain", &table, &maintain(&self.shared, &table, term, &every).await);
            }
        }
    }

    /// Give the keys to the other nodes, publish everything and stop.
    pub async fn leave(self: &Arc<Self>) -> Result<()> {
        self.ask_scheduler(Request::Leave { node: self.config.name.clone() }, Duration::from_secs(120)).await?;
        self.state().leaving = true;
        self.finish().await?;
        self.lease.release().await?;
        self.sign.release().await
    }

    /// Stop without giving anything away: everything is published, and the node keeps its keys for its
    /// next life.
    pub async fn stop(self: &Arc<Self>) -> Result<()> {
        self.state().leaving = true;
        self.finish().await?;
        // Also of the tables that nobody asked it for: readers then know that it has nothing of them.
        let instance = self.state().life.as_ref().map(|life| life.instance);
        if let Some(instance) = instance {
            let shared = &self.shared;
            for table in shared.catalog.live_tables().await? {
                Manifest::seal(&shared.store, &table, &self.config.name, instance, shared.clock.now_us()).await?;
            }
        }
        self.lease.release().await
    }
}
