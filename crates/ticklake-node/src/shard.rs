//! One table on one node: the rows that it accepts, in memory and then in segments.

mod audience;
mod block;
mod boards;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use std::time::Duration;

use arrow_array::{RecordBatch, UInt32Array};
use arrow_schema::SchemaRef;
use arrow_select::concat::concat_batches;
use arrow_select::filter::filter_record_batch;
use arrow_select::interleave::interleave_record_batch;
use arrow_select::take::take_record_batch;
use iceberg::table::Table;
use ticklake_control::{DocumentStore, Snapshot, TableMap};
use ticklake_core::{Clock, Component, Error, NodeId, Result, SeriesKey, Span, require};
use ticklake_iceberg::{iceberg, watermarks};
use ticklake_store::SharedStore;
use ticklake_table::{
    Age, ByKey, Claim, Data, FileRef, KeyIndex, Numbered, Piece, Selection, SeriesTable, TableSpec, arrow_schema,
    conform_to, cpu, last_of, size_of, time_values,
};
use tokio::sync::Notify;
use tokio::time::{Instant, sleep_until, timeout};

use crate::codec::Rows;
use crate::health::{Health, LOG};
use crate::manifest::{Manifest, OPEN, Position, Segment, writer_name};
use crate::protocol::Reply;
use crate::wal::{Record, Wal};
use crate::{Progress, Refused, TableState};

use audience::{Audience, Pick, Waiting, gather};
use boards::{Board, Step, Steps, bars_of_segment};

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// Rows wait this long in memory before they are published.
    pub flush_every: Duration,
    /// Or until they are so many.
    pub flush_bytes: usize,
    /// All rows in the memory of the node, published or not. Published ones leave first.
    pub memory_bytes: usize,
    /// A subscriber that lags this much loses its place, and reads the table again.
    pub queue_bytes: usize,
    /// Segments stay in the manifest for so long after Iceberg has them, for subscribers that catch up.
    pub keep: Duration,
    /// Files of a segment that could not be published for so long are written again. A node sets this to half of
    /// `Maintenance::grace`, after which files without a name are deleted.
    pub unnamed: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            flush_every: Duration::from_secs(30),
            flush_bytes: 64 << 20,
            memory_bytes: 1 << 30,
            queue_bytes: 64 << 20,
            keep: Duration::from_secs(600),
            unnamed: Duration::from_secs(43_200),
        }
    }
}

#[derive(Clone, Debug)]
struct Chunk {
    seq: u64,
    /// The version of the map under which it was accepted.
    map: u64,
    rows: RecordBatch,
    bytes: usize,
    /// The series of each row, by its number in the ledger.
    ids: Arc<Vec<u32>>,
    /// Made when somebody looks for a few series.
    by_key: Arc<OnceLock<ByKey>>,
    /// If it was put together from others: their numbers, and where the rows of each start.
    parts: Arc<Vec<(u64, u32)>>,
}

impl Chunk {
    fn new(seq: u64, rows: RecordBatch, ids: Arc<Vec<u32>>) -> Self {
        Self { seq, map: 0, bytes: size_of(&rows), rows, ids, by_key: Arc::default(), parts: Arc::default() }
    }

    /// Where a row is that was the row `at` of the batch `seq`.
    fn place(&self, seq: u64, at: u32) -> Option<usize> {
        if self.parts.is_empty() {
            return (self.seq == seq).then_some(at as usize);
        }
        let part = self.parts.binary_search_by_key(&seq, |(seq, _)| *seq).ok()?;
        Some((self.parts[part].1 + at) as usize)
    }

    fn rows_of(&self, id: u32) -> &[u32] {
        self.by_key.get_or_init(|| ByKey::new(&self.ids)).rows(id)
    }
}

/// What this node knows of each series, by its number.
#[derive(Debug)]
struct Ledger {
    keys: KeyIndex,
    /// The version of the map that says that this node owns it, or 0.
    owned: Vec<u64>,
    /// The start of its interval.
    starts: Vec<u64>,
    /// Whose it is, as far as this was looked up.
    claimed: Vec<Option<Arc<str>>>,
    /// When its last row was accepted here, in microseconds.
    heard: Vec<i64>,
    /// How often all claims were forgotten.
    forgotten: u64,
    /// The time of the newest row, and in which batch and where it came.
    newest: Vec<(i64, u64, u32)>,
}

impl Ledger {
    fn number(&mut self, rows: &RecordBatch) -> Result<Numbered> {
        let found = self.keys.number(rows)?;
        let known = self.keys.len();
        self.owned.resize(known, 0);
        self.starts.resize(known, 0);
        self.claimed.resize(known, None);
        self.heard.resize(known, 0);
        self.newest.resize(known, (i64::MIN, 0, 0));
        Ok(found)
    }

    /// Take note of the newest row of each series. Of one time it is the last that came.
    fn see(&mut self, seq: u64, ids: &[u32], times: &[i64]) {
        for (row, (&id, &time)) in ids.iter().zip(times).enumerate() {
            let held = &mut self.newest[id as usize];
            if time >= held.0 {
                *held = (time, seq, row as u32);
            }
        }
    }
}

/// The series that a selection asks for, by their numbers.
#[derive(Debug)]
struct Wanted {
    /// Sorted, or `None` for all.
    ids: Option<Vec<u32>>,
    mask: Vec<bool>,
    /// The times that it asks for.
    bounds: Selection,
}

/// The memory of a node, which all its tables share.
#[derive(Debug, Default)]
pub struct Memory {
    used: AtomicUsize,
    /// Bytes that wait for subscribers.
    waiting: AtomicUsize,
    /// Goes up with each segment of any table.
    turn: AtomicU64,
    shards: Mutex<Vec<Weak<Shard>>>,
}

impl Memory {
    pub fn used(&self) -> usize {
        self.used.load(Relaxed)
    }

    /// From now on this shard gives its published rows away when another one needs the room.
    pub fn join(&self, shard: &Arc<Shard>) {
        let mut shards = self.shards.lock().unwrap_or_else(PoisonError::into_inner);
        shards.retain(|shard| shard.strong_count() > 0);
        shards.push(Arc::downgrade(shard));
    }

    /// Drop published rows, the oldest of all tables first, until the node uses no more than `limit`.
    fn cool(&self, limit: usize) {
        while self.used() > limit {
            let shards: Vec<Arc<Shard>> = {
                let shards = self.shards.lock().unwrap_or_else(PoisonError::into_inner);
                shards.iter().filter_map(Weak::upgrade).collect()
            };
            let turn = |shard: &&Arc<Shard>| shard.state().hot.front().map(|hot| hot.turn);
            let oldest = shards.iter().filter(|shard| turn(shard).is_some()).min_by_key(turn);
            if !oldest.is_some_and(|shard| shard.drop_oldest()) {
                return;
            }
        }
    }
}

/// A segment whose rows are still in memory.
#[derive(Debug)]
struct Hot {
    turn: u64,
    last: u64,
    chunks: Vec<Chunk>,
}

/// A watch that nobody asks for ends after this.
const FORGET: Duration = Duration::from_secs(120);

#[derive(Debug, Default)]
struct State {
    map: Option<Snapshot<TableMap>>,
    /// Spans that are about to move to another node, and the version of the map when they were released.
    /// A newer map says what became of them.
    released: Option<(u64, Vec<Span>)>,
    read_map: Option<Instant>,
    /// Since when it has the keys that the map gives it.
    since_us: i64,
    next: u64,
    pending: Vec<Chunk>,
    /// On their way to a segment.
    going: Vec<Chunk>,
    hot: VecDeque<Hot>,
    segments: Vec<Segment>,
    /// See `Manifest::gone`.
    gone: u64,
    durable_last: u64,
    /// Up to where this node knows that Iceberg has its segments.
    promoted: u64,
    /// The producers that may take keys from others.
    takers: BTreeSet<String>,
    received: BTreeMap<String, Position>,
    /// How far the producers got with batches that are on the disk of the node, or in the store. Without a log, the same as
    /// `received`. Only this is told.
    safe: BTreeMap<String, Position>,
    /// The log has failed. No rows are taken until all that is here is published.
    log_down: Option<Error>,
    /// It has failed, and has not worked since.
    log_failed: bool,
    durable: BTreeMap<String, Position>,
    /// How far the producers got with each batch that is not in a segment.
    positions: VecDeque<(u64, String, Position)>,
    audience: Audience,
    /// Bytes that came in and went to subscribers, by the start of their interval.
    load: BTreeMap<u64, u64>,
    pending_since: Option<Instant>,
    ended: bool,
    /// The tables of bars that it keeps, and what their task has to do.
    boards: Vec<Arc<Board>>,
    steps: Steps,
    steps_bytes: usize,
    /// Where the next segments end, and what came in after the last of them. The boards must know it in time.
    ends: VecDeque<u64>,
    since_end: usize,
}

/// A segment that is being published. It stays until it is, so a retry writes nothing twice.
#[derive(Debug)]
struct Prepared {
    /// Its files are not older than this.
    since: Instant,
    /// All rows as one batch, which stays in memory in place of the many.
    whole: Option<Chunk>,
    files: Option<Vec<FileRef>>,
    first: u64,
    last: u64,
    /// The version of the map.
    map: u64,
    producers: BTreeMap<String, Position>,
    boards: Vec<Arc<Board>>,
    /// By the table of bars, and the last commit without a node that they know.
    bars: Option<(BTreeMap<String, Vec<FileRef>>, i64)>,
}

#[derive(Debug, Default)]
struct Publisher {
    manifest: Option<Snapshot<Manifest>>,
    prepared: Option<Prepared>,
    /// Up to where Iceberg has the segments.
    promoted: u64,
}

#[derive(Debug)]
pub struct Shard {
    pub table: SeriesTable,
    node: NodeId,
    instance: u64,
    writer: Arc<str>,
    limits: Limits,
    clock: Arc<dyn Clock>,
    maps: DocumentStore<TableMap>,
    manifests: DocumentStore<Manifest>,
    opened: Table,
    spec: TableSpec,
    schema: SchemaRef,
    memory: Arc<Memory>,
    wal: Option<Wal>,
    health: Arc<Health>,
    state: Mutex<State>,
    /// Whoever holds `state` may lock this, and never the other way round.
    ledger: Mutex<Ledger>,
    publisher: tokio::sync::Mutex<Publisher>,
    changed: Notify,
    store: SharedStore,
    /// There is a step for the boards, and some steps are done.
    steps: Notify,
    folded: Notify,
}

/// What a node knows of a table that Iceberg may not have.
#[derive(Clone, Debug)]
pub struct ShardTail {
    pub writer: Arc<str>,
    pub node: NodeId,
    pub instance: u64,
    pub pieces: Vec<Piece>,
    /// The last batch that is durable, and the last one at all.
    pub durable: u64,
    pub last: u64,
    /// Batches up to this one are only in Iceberg, which does not say who wrote a row.
    pub gone: u64,
    /// Of a table of bars, what `Part` says: the last batch, what is known, and the map.
    pub cover: Vec<(u64, Option<i64>, u64)>,
}

struct Looked {
    last: u64,
    is_here: bool,
}

/// A batch waits so long for those before it.
const TURN: Duration = Duration::from_secs(1);

/// Why something is published.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Why {
    Due,
    /// The memory is full.
    Room,
    /// It is the end of this life.
    Seal,
}

/// What came in for a subscriber.
#[derive(Clone, Debug, Default)]
pub struct Arrived {
    pub rows: Vec<Rows>,
    /// All up to this batch has been delivered.
    pub upto: u64,
    /// Rows are missing: read the table again.
    pub lost: bool,
    /// Of bars: the version of the map that the node had. Of two states of one bar the one of the newer map counts.
    pub map: u64,
}

/// Which node and life a shard belongs to.
#[derive(Clone, Debug)]
pub struct Owner {
    pub node: NodeId,
    pub instance: u64,
    pub memory: Arc<Memory>,
    pub health: Arc<Health>,
}

impl Shard {
    pub async fn open(
        table: SeriesTable,
        store: SharedStore,
        owner: Owner,
        clock: Arc<dyn Clock>,
        limits: Limits,
        wal: Option<Wal>,
    ) -> Result<Self> {
        let Owner { node, instance, memory, health } = owner;
        let opened = table.catalog().load(table.name()).await?;
        let spec = TableSpec::of(opened.metadata())?;
        let shard = Self {
            maps: TableMap::store(store.clone(), table.name())?,
            manifests: Manifest::store(store.clone(), table.name(), &node, instance),
            store,
            steps: Notify::new(),
            folded: Notify::new(),
            writer: writer_name(&node, instance).into(),
            schema: arrow_schema(opened.metadata().current_schema())?,
            ledger: Mutex::new(Ledger {
                keys: KeyIndex::new(&spec.identity(), spec.placement()?),
                owned: Vec::new(),
                starts: Vec::new(),
                claimed: Vec::new(),
                heard: Vec::new(),
                forgotten: 0,
                newest: Vec::new(),
            }),
            state: Mutex::new(State { next: 1, ..State::default() }),
            publisher: tokio::sync::Mutex::default(),
            changed: Notify::new(),
            table,
            node,
            instance,
            limits,
            clock,
            opened,
            spec,
            memory,
            health,
            wal,
        };
        shard.read_map().await?;
        Ok(shard)
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn ledger(&self) -> MutexGuard<'_, Ledger> {
        self.ledger.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn ended(&self) -> Error {
        Error::Fenced(format!("{} was replaced in {}", self.node, self.table.name()))
    }

    /// Whether another node or life has taken over from this one.
    pub fn has_ended(&self) -> bool {
        self.state().ended
    }

    // Which rows belong here.

    async fn read_map(&self) -> Result<()> {
        let found = self.maps.read().await?;
        let mut state = self.state();
        state.read_map = Some(Instant::now());
        let newer = |old: &Snapshot<TableMap>| found.as_ref().is_some_and(|new| new.version > old.version);
        if state.map.as_ref().is_none_or(newer) {
            if let (Some((version, _)), Some(found)) = (&state.released, &found)
                && found.version > *version
            {
                state.released = None;
            }
            // Keys may have come back, and may have another producer since.
            self.unclaim();
            state.map = found;
            state.since_us = self.clock.now_us();
        }
        Ok(())
    }

    /// Look at the map again if it may say something new.
    pub async fn refresh_map(&self, soon: bool) -> Result<()> {
        let (age, released) = {
            let state = self.state();
            (state.read_map.map_or(Duration::MAX, |at| at.elapsed()), state.released.is_some())
        };
        let limit = if soon || released { Duration::from_millis(200) } else { Duration::from_secs(10) };
        if age >= limit { self.read_map().await } else { Ok(()) }
    }

    fn check_owned(&self, state: &State, spans: &[Span]) -> Result<()> {
        let moved =
            |epoch, owner: &str| Err(Error::Moved { key: self.table.name().into(), epoch, owner: owner.into() });
        if spans.is_empty() {
            return Ok(());
        }
        let Some(map) = &state.map else { return moved(0, "") };
        for span in spans {
            let mut at = span.first();
            loop {
                let interval = map.body.map.lookup(at);
                if **interval.node != *self.node {
                    return moved(interval.epoch, interval.node);
                }
                if interval.span.last() >= span.last() {
                    break;
                }
                at = interval.span.last() + 1;
            }
            let meets = |other: &Span| other.first() <= span.last() && span.first() <= other.last();
            if state.released.as_ref().is_some_and(|(_, released)| released.iter().any(meets)) {
                return moved(map.version, "");
            }
        }
        Ok(())
    }

    /// The same for the series of a batch. What the current map says is remembered.
    fn check_series(&self, state: &State, series: &[u32]) -> Result<()> {
        let mut ledger = self.ledger();
        let version = state.map.as_ref().map_or(0, |map| map.version);
        for &id in series {
            let at = id as usize;
            if version == 0 || state.released.is_some() || ledger.owned[at] != version {
                let place = ledger.keys.place(id);
                self.check_owned(state, &[Span::new(place, place)?])?;
                ledger.starts[at] = state.map.as_ref().map_or(0, |map| map.body.map.lookup(place).span.first());
                ledger.owned[at] = version;
            }
        }
        Ok(())
    }

    /// Accept nothing more in these spans, and publish what is there. After this another node may have them.
    pub async fn release(&self, version: u64, spans: Vec<Span>) -> Result<()> {
        self.read_map().await?;
        {
            let mut state = self.state();
            if state.map.as_ref().map_or(0, |map| map.version) != version {
                return Err(Error::Outdated(format!("the map of {} has changed", self.table.name())));
            }
            let mut all = state.released.take().map_or_else(Vec::new, |(_, spans)| spans);
            all.extend(spans);
            state.released = Some((version, all));
        }
        self.flush().await
    }

    // Rows in.

    /// How far a producer got here. A new epoch ends the one before it.
    pub fn open_stream(&self, producer: &str, epoch: u64, take_over: bool) -> Result<Progress> {
        let mut state = self.state();
        if state.ended {
            return Err(self.ended());
        }
        let known = state.received.get(producer).copied().unwrap_or_default();
        if epoch < known.epoch {
            return Err(Error::StaleTerm(format!("the producer {producer} has a newer process")));
        }
        if take_over {
            state.takers.insert(producer.into());
        } else {
            state.takers.remove(producer);
        }
        if epoch > known.epoch {
            let start = Position { epoch, ..Position::default() };
            state.received.insert(producer.into(), start);
            state.safe.insert(producer.into(), start);
        }
        Ok(progress(&state, producer, epoch))
    }

    /// Accept one batch of a producer, all of it or nothing. Batches come in order, and one that came
    /// before is only confirmed again.
    pub async fn append(&self, producer: &str, position: Position, rows: &RecordBatch) -> Result<Reply> {
        let rows = conform_to(&self.schema, rows)?;
        // First of all: a batch that is here is confirmed, also if its keys have moved since.
        if self.look(&self.state(), producer, position)?.is_here {
            return self.confirm(producer, position).await;
        }
        let found = self.ledger().number(&rows)?;
        let checked = self.check_series(&self.state(), &found.distinct);
        if checked.is_err() {
            self.refresh_map(true).await?;
            self.check_series(&self.state(), &found.distinct)?;
        }
        if let Some(refused) = self.claim(producer, &found.distinct).await? {
            return Ok(Reply::Refused(refused));
        }
        self.make_room().await?;
        self.wait_for_boards().await;

        let empty = rows.num_rows() == 0;
        let chunk = Chunk::new(0, rows, Arc::new(found.ids));
        let bytes = chunk.bytes;
        let until = Instant::now() + TURN;
        let mut slow = Vec::new();
        // Before the lock, or every reader and producer of the table would wait for it.
        let mut record = self.wal.as_ref().map(|_| Wal::encode(&chunk.rows)).transpose()?;
        let taken = loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let mut state = self.state();
                let looked = self.look(&state, producer, position)?;
                if looked.is_here {
                    break None;
                }
                if let Some(error) = &state.log_down {
                    return Err(error.clone());
                }
                // An empty batch takes the numbers of those before it.
                if empty || position.seq == looked.last + 1 {
                    // The spans may have been released since.
                    self.check_series(&state, &found.distinct)?;
                    let known = state.received.get(producer).filter(|known| known.epoch == position.epoch);
                    let (void, voids) = match known {
                        _ if empty => (position.seq, position.seq - looked.last),
                        Some(known) => (known.void, known.voids),
                        None => (0, 0),
                    };
                    let position = Position { void, voids, ..position };
                    let map = state.map.as_ref().map_or(0, |map| map.version);
                    let chunk = Chunk { seq: state.next, map, ..chunk };
                    let logged = self.wal.as_ref().zip(record.take());
                    let logged = logged.map(|(wal, rows)| wal.append(producer, position, rows));
                    state.next += 1;
                    state.received.insert(producer.into(), position);
                    state.positions.push_back((chunk.seq, producer.into(), position));
                    state.pending_since.get_or_insert_with(Instant::now);
                    self.count_load(&mut state, &found.distinct, bytes);
                    slow = self.offer(&mut state, &chunk, &found.distinct);
                    self.hear(&found.distinct);
                    if let Some(time) = &self.spec.time {
                        self.ledger().see(chunk.seq, &chunk.ids, &time_values(&chunk.rows, time)?);
                    }
                    if !state.boards.is_empty() {
                        state.steps.push_back(Step::Rows(chunk.clone()));
                        state.steps_bytes += bytes;
                        state.since_end += bytes;
                        if state.since_end >= 2 * self.limits.flush_bytes {
                            state.since_end = 0;
                            state.steps.push_back(Step::Cut(chunk.seq));
                            state.ends.push_back(chunk.seq);
                        }
                        self.steps.notify_one();
                    }
                    let seq = chunk.seq;
                    state.pending.push(chunk);
                    self.memory.used.fetch_add(bytes, Relaxed);
                    break Some((logged, seq, position));
                }
            }
            // One before it is still on its way, or was lost.
            if tokio::time::timeout_at(until, changed).await.is_err() {
                return Err(Error::Unavailable(format!("batch {} of {producer} came before others", position.seq)));
            }
        };
        self.changed.notify_waiters();
        if !slow.is_empty() {
            let spec = self.spec.clone();
            tokio::spawn(async move {
                for some in slow.chunks(64) {
                    // An error comes again when somebody asks for them.
                    some.iter().for_each(|pick| drop(pick.rows(&spec)));
                    tokio::task::yield_now().await;
                }
            });
        }
        // With what it takes back, if it does.
        let Some((logged, seq, position)) = taken else { return self.confirm(producer, position).await };
        // On disk before anybody hears of it.
        let done = match logged {
            None => Ok(()),
            Some(Ok(logged)) => logged.await,
            Some(Err(error)) => Err(error),
        };
        {
            let mut state = self.state();
            match done {
                Ok(()) => {
                    advance(&mut state.safe, producer, position);
                    if std::mem::take(&mut state.log_failed) {
                        self.health.note(LOG, self.table.name(), &Ok(()));
                    }
                }
                // Published meanwhile.
                Err(_) if state.durable_last >= seq => {}
                Err(error) => {
                    if state.log_down.is_none() {
                        self.health.note::<()>(LOG, self.table.name(), &Err(error.clone()));
                    }
                    (state.log_down, state.log_failed) = (Some(error), true);
                }
            }
        }
        self.changed.notify_waiters();
        self.confirm(producer, position).await
    }

    /// Answer for a batch that is here, once it is safe.
    async fn confirm(&self, producer: &str, position: Position) -> Result<Reply> {
        let until = Instant::now() + TURN;
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let state = self.state();
                if state.ended {
                    return Err(self.ended());
                }
                let safe = state.safe.get(producer).copied().unwrap_or_default();
                if (safe.epoch, safe.seq) >= (position.epoch, position.seq) {
                    return Ok(Reply::Progress(progress(&state, producer, position.epoch)));
                }
                if let Some(error) = &state.log_down {
                    return Err(error.clone());
                }
            }
            if tokio::time::timeout_at(until, changed).await.is_err() {
                return Err(Error::Unavailable(format!("batch {} of {producer} is not on the disk yet", position.seq)));
            }
        }
    }

    fn hear(&self, series: &[u32]) {
        let now = self.clock.now_us();
        let mut ledger = self.ledger();
        series.iter().for_each(|&id| ledger.heard[id as usize] = now);
    }

    /// Make sure that these series are listed, and belong to the producer. If some belong to another one that still sends,
    /// says which.
    async fn claim(&self, producer: &str, series: &[u32]) -> Result<Option<Refused>> {
        let (new, forgotten): (Vec<(u32, SeriesKey)>, u64) = {
            let ledger = self.ledger();
            let other = |id: &&u32| ledger.claimed[**id as usize].as_deref() != Some(producer);
            let new = series.iter().filter(other).map(|&id| (id, ledger.keys.series(id).clone())).collect();
            (new, ledger.forgotten)
        };
        if new.is_empty() {
            return Ok(None);
        }
        let claim = Claim { producer: producer.into(), take_over: self.state().takers.contains(producer) };
        let keys = || new.iter().map(|(_, key)| key.clone()).collect();
        let mut others = self.table.enlist_series(&self.opened, keys(), Some(&claim)).await?;
        if !others.is_empty() {
            // A producer that has sent nothing for long has lost its keys, but only to somebody who wants them.
            let idle = self.idle(&others);
            if !idle.is_empty() {
                let taking = Claim { take_over: true, ..claim.clone() };
                self.table.enlist_series(&self.opened, idle, Some(&taking)).await?;
                others = self.table.enlist_series(&self.opened, keys(), Some(&claim)).await?;
            }
        }
        if let Some((series, owner)) = others.first() {
            let why = format!("{series} is written by the producer {owner}");
            return Ok(Some(Refused { why, series: others.into_iter().map(|(series, _)| series).collect() }));
        }
        let mut ledger = self.ledger();
        if ledger.forgotten == forgotten {
            for (id, _) in new {
                ledger.claimed[id as usize] = Some(claim.producer.clone());
            }
        }
        Ok(None)
    }

    /// Those of these series of which nothing came for as long as the table says. A node that has a key since a short time
    /// cannot know it yet.
    fn idle(&self, series: &[(SeriesKey, Arc<str>)]) -> HashSet<SeriesKey> {
        let Some(limit) = self.spec.claim_idle_s else { return HashSet::new() };
        let before = self.clock.now_us() - i64::from(limit) * 1_000_000;
        let since = self.state().since_us;
        if since > before {
            return HashSet::new();
        }
        let ledger = self.ledger();
        let quiet =
            |key: &SeriesKey| ledger.keys.find(key.components()).is_none_or(|id| ledger.heard[id as usize] <= before);
        series.iter().map(|(key, _)| key).filter(|key| quiet(key)).cloned().collect()
    }

    /// Some keys may have no producer any more: look at the list before the next row.
    pub fn unclaim(&self) {
        self.table.forget_claims();
        let mut ledger = self.ledger();
        ledger.claimed.fill(None);
        ledger.forgotten += 1;
    }

    /// Whether a batch is here already, and which one is the last.
    fn look(&self, state: &State, producer: &str, position: Position) -> Result<Looked> {
        if state.ended {
            return Err(self.ended());
        }
        let known = state.received.get(producer).copied().unwrap_or_default();
        if position.epoch < known.epoch {
            return Err(Error::StaleTerm(format!("the producer {producer} has a newer process")));
        }
        let last = if position.epoch > known.epoch { 0 } else { known.seq };
        Ok(Looked { last, is_here: position.seq <= last })
    }

    fn count_load(&self, state: &mut State, series: &[u32], bytes: usize) {
        let share = (bytes / series.len().max(1)) as u64 + 1;
        let mut parts = HashMap::<u64, u64>::new();
        {
            let ledger = self.ledger();
            for &id in series {
                *parts.entry(ledger.starts[id as usize]).or_default() += share;
            }
        }
        for (start, bytes) in parts {
            *state.load.entry(start).or_default() += bytes;
        }
    }

    /// Give a chunk to the subscribers that want some of it. Returns what has waited for so long that it must be copied.
    fn offer(&self, state: &mut State, chunk: &Chunk, distinct: &[u32]) -> Vec<Arc<Pick>> {
        let limits = (self.limits.queue_bytes, self.limits.memory_bytes / 2);
        let identity = self.spec.identity();
        let offered = state.audience.offer(chunk, distinct, &self.ledger(), &identity, &self.memory, limits);
        for (start, bytes) in offered.load {
            *state.load.entry(start).or_default() += bytes;
        }
        offered.slow
    }

    /// The numbers of the series that a selection asks for.
    fn wanted(&self, selection: &Selection) -> Wanted {
        let bounds = Selection { values: BTreeMap::new(), ..selection.clone() };
        if selection.values.is_empty() {
            return Wanted { ids: None, mask: Vec::new(), bounds };
        }
        let (ledger, identity) = (self.ledger(), self.spec.identity());
        let values: Option<Vec<_>> = identity.iter().map(|name| selection.values.get(*name)).collect();
        let mut ids: Vec<u32> = match values {
            // A few whole keys.
            Some(values) if values.iter().map(|values| values.len()).product::<usize>() <= 1_000 => {
                let mut keys: Vec<Vec<Component>> = vec![Vec::new()];
                for values in values {
                    let longer = |key: &Vec<Component>| {
                        let key = key.clone();
                        values.iter().map(move |value| key.iter().chain([value]).cloned().collect())
                    };
                    keys = keys.iter().flat_map(longer).collect();
                }
                keys.iter().filter_map(|key| ledger.keys.find(key)).collect()
            }
            _ => {
                let all = 0..ledger.keys.len() as u32;
                all.filter(|&id| selection.wants(&identity, ledger.keys.series(id))).collect()
            }
        };
        ids.sort_unstable();
        let mut mask = vec![false; ledger.keys.len()];
        ids.iter().for_each(|&id| mask[id as usize] = true);
        Wanted { ids: Some(ids), mask, bounds }
    }

    /// The rows of a chunk that are wanted, in the order in which they came.
    fn pick(&self, chunk: &Chunk, wanted: &Wanted) -> Result<Option<RecordBatch>> {
        let Some(ids) = &wanted.ids else { return wanted.bounds.filter(&chunk.rows, &self.spec) };
        if chunk.ids.len() < 64 || ids.len() * 16 > chunk.ids.len() {
            return pick_all(chunk, &wanted.mask, &wanted.bounds, &self.spec);
        }
        if let ([one], None) = (ids.as_slice(), chunk.by_key.get())
            && chunk.ids.len() <= 100_000
        {
            let own = chunk.ids.iter().enumerate().filter(|(_, id)| *id == one).map(|(row, _)| row as u32);
            let own: Vec<u32> = own.collect();
            return self.take(chunk, own, wanted);
        }
        let mut rows: Vec<u32> = ids.iter().flat_map(|&id| chunk.rows_of(id)).copied().collect();
        if ids.len() > 1 {
            rows.sort_unstable();
        }
        self.take(chunk, rows, wanted)
    }

    fn take(&self, chunk: &Chunk, rows: Vec<u32>, wanted: &Wanted) -> Result<Option<RecordBatch>> {
        if rows.is_empty() {
            return Ok(None);
        }
        let rows = take_record_batch(&chunk.rows, &UInt32Array::from(rows));
        wanted.bounds.filter(&rows.map_err(|error| Error::invalid(error.to_string()))?, &self.spec)
    }

    /// The rows in memory, whether they are published or not. With `last` only the newest one of each series. In a table with
    /// unique rows, only the newest copy of each.
    pub fn recent(&self, selection: &Selection, last: bool) -> Result<Vec<RecordBatch>> {
        let wanted = self.wanted(selection);
        let chunks: Vec<Chunk> = {
            let state = self.state();
            let hot = state.hot.iter().flat_map(|hot| &hot.chunks);
            hot.chain(&state.going).chain(&state.pending).filter(|chunk| !chunk.ids.is_empty()).cloned().collect()
        };
        if !last {
            let found = chunks.iter().filter_map(|chunk| self.pick(chunk, &wanted).transpose());
            let found = found.collect::<Result<Vec<RecordBatch>>>()?;
            let Some(first) = found.first().filter(|_| self.spec.unique) else { return Ok(found) };
            let all = concat_batches(&first.schema(), &found).map_err(|error| Error::invalid(error.to_string()))?;
            let cell: Vec<&str> = self.spec.identity().into_iter().chain(self.spec.time.as_deref()).collect();
            return Ok(vec![last_of(&all, &cell, None)?]);
        }
        let time = self.spec.time.as_deref().ok_or_else(|| Error::invalid("the table has no time"))?;
        if wanted.bounds == Selection::default()
            && let Some(found) = self.newest(&chunks, &wanted)?
        {
            return Ok(found);
        }
        let mut newest = HashMap::<u32, (i64, usize, usize)>::new();
        // The newest chunks first, because they mostly have the newest rows, and then few rows change anything.
        for (at, chunk) in chunks.iter().enumerate().rev() {
            let times = time_values(&chunk.rows, time)?;
            let mut look = |id: u32, row: usize| {
                let inside = wanted.bounds.from.is_none_or(|from| times[row] >= from)
                    && wanted.bounds.until.is_none_or(|until| times[row] < until);
                if inside {
                    let held = newest.entry(id).or_insert((times[row], at, row));
                    // Of one time the last that came.
                    if (times[row], at, row) > *held {
                        *held = (times[row], at, row);
                    }
                }
            };
            match &wanted.ids {
                Some(ids) if ids.len() * 16 <= chunk.ids.len() => {
                    ids.iter().for_each(|&id| chunk.rows_of(id).iter().for_each(|&row| look(id, row as usize)));
                }
                ids => {
                    for (row, &id) in chunk.ids.iter().enumerate() {
                        if ids.is_none() || wanted.mask.get(id as usize).copied().unwrap_or(false) {
                            look(id, row);
                        }
                    }
                }
            }
        }
        if newest.is_empty() {
            return Ok(Vec::new());
        }
        let mut places: Vec<(usize, usize)> = newest.into_values().map(|(_, chunk, row)| (chunk, row)).collect();
        places.sort_unstable();
        let batches: Vec<&RecordBatch> = chunks.iter().map(|chunk| &chunk.rows).collect();
        let rows = interleave_record_batch(&batches, &places);
        Ok(vec![rows.map_err(|error| Error::invalid(error.to_string()))?])
    }

    /// The newest row of each series as the ledger knows it, or `None` if one of them has left memory.
    fn newest(&self, chunks: &[Chunk], wanted: &Wanted) -> Result<Option<Vec<RecordBatch>>> {
        let held: Vec<(i64, u64, u32)> = {
            let ledger = self.ledger();
            match &wanted.ids {
                Some(ids) => ids.iter().map(|&id| ledger.newest[id as usize]).collect(),
                None => ledger.newest.clone(),
            }
        };
        let mut used: Vec<&RecordBatch> = Vec::new();
        let mut slots: Vec<Option<usize>> = vec![None; chunks.len()];
        let mut places = Vec::with_capacity(held.len());
        for (_, seq, row) in held.into_iter().filter(|held| held.1 > 0) {
            // The numbers of chunks go up, and one that was put together has the last of its parts.
            let at = chunks.partition_point(|chunk| chunk.seq < seq);
            let Some(place) = chunks.get(at).and_then(|chunk| chunk.place(seq, row)) else { return Ok(None) };
            let slot = *slots[at].get_or_insert_with(|| {
                used.push(&chunks[at].rows);
                used.len() - 1
            });
            places.push((slot, place));
        }
        if places.is_empty() {
            return Ok(Some(Vec::new()));
        }
        let rows = interleave_record_batch(&used, &places);
        Ok(Some(vec![rows.map_err(|error| Error::invalid(error.to_string()))?]))
    }

    /// Published rows leave memory first. If all others are too many, whoever brings more waits for them to
    /// be published.
    async fn make_room(&self) -> Result<()> {
        let limit = self.limits.memory_bytes;
        while self.memory.used() > limit {
            self.memory.cool(limit);
            let own = {
                let state = self.state();
                !state.pending.is_empty() || !state.going.is_empty()
            };
            if self.memory.used() <= limit || !own {
                break;
            }
            self.publish(Why::Room).await?;
        }
        Ok(())
    }

    /// Drop the oldest published rows, if there are any.
    fn drop_oldest(&self) -> bool {
        let hot = self.state().hot.pop_front();
        if let Some(hot) = &hot {
            self.memory.used.fetch_sub(hot.chunks.iter().map(|chunk| chunk.bytes).sum(), Relaxed);
        }
        hot.is_some()
    }

    // Segments.

    /// The bytes that wait to be published.
    pub fn unpublished(&self) -> usize {
        self.state().pending.iter().map(|chunk| chunk.bytes).sum()
    }

    /// Whether it is time to publish.
    pub fn is_due(&self) -> bool {
        let bytes = self.unpublished();
        let state = self.state();
        !state.going.is_empty()
            || (state.log_down.is_some() && bytes > 0)
            || bytes >= self.limits.flush_bytes
            || state.pending_since.is_some_and(|since| since.elapsed() >= self.limits.flush_every)
    }

    /// Publish everything that was accepted before this call.
    pub async fn flush(&self) -> Result<()> {
        let last = self.state().next - 1;
        while self.state().durable_last < last {
            self.publish(Why::Due).await?;
        }
        Ok(())
    }

    /// Publish everything and end this life.
    pub async fn finish(&self) -> Result<()> {
        let version = self.state().map.as_ref().map_or(0, |map| map.version);
        self.state().released = Some((version, vec![Span::ALL]));
        while !self.has_ended() {
            self.flush().await?;
            self.publish(Why::Seal).await?;
        }
        Ok(())
    }

    /// Write the rows of the segment that is on its way. Returns its files, and the rows as one batch.
    async fn rows_of_segment(&self, last: u64) -> Result<(Vec<FileRef>, Option<Chunk>)> {
        let going = self.state().going.clone();
        let Some(first) = going.first() else { return Ok((Vec::new(), None)) };
        let rows = concat_batches(&first.rows.schema(), going.iter().map(|chunk| &chunk.rows));
        let rows = rows.map_err(|error| Error::invalid(error.to_string()))?;
        let ids: Arc<Vec<u32>> = Arc::new(going.iter().flat_map(|chunk| chunk.ids.iter().copied()).collect());
        let mut start = 0;
        let part = |chunk: &Chunk| {
            let part = (chunk.seq, start);
            start += chunk.ids.len() as u32;
            part
        };
        let parts = going.iter().map(part).collect();
        let files = self.table.prepare(&rows, true).await?;
        let own = ids.clone();
        let by_key = cpu(move || Ok(ByKey::new(&own))).await?;
        let whole = Chunk { by_key: Arc::new(by_key.into()), parts: Arc::new(parts), ..Chunk::new(last, rows, ids) };
        Ok((files, Some(whole)))
    }

    /// Publish what is there, but not much more than a segment at a time, so that nobody waits long for room.
    async fn publish(&self, why: Why) -> Result<()> {
        let seal = why == Why::Seal;
        let mut publisher = self.publisher.lock().await;
        let publisher = &mut *publisher;
        if why == Why::Room {
            // Others waited for the same, and one of them has done it.
            self.memory.cool(self.limits.memory_bytes);
            if self.memory.used() <= self.limits.memory_bytes {
                return Ok(());
            }
        }
        if publisher.prepared.is_none() {
            let mut state = self.state();
            if state.ended {
                return Err(self.ended());
            }
            if state.pending.is_empty() && !seal {
                return Ok(());
            }
            require!(state.going.is_empty(), "one segment at a time");
            let mut bytes = 0;
            let fits = |chunk: &&Chunk| {
                let fits = seal || bytes < 2 * self.limits.flush_bytes;
                bytes += chunk.bytes;
                fits
            };
            let count = if state.boards.is_empty() {
                state.pending.iter().take_while(fits).count()
            } else if let Some(end) = state.ends.pop_front() {
                state.pending.iter().take_while(|chunk| chunk.seq <= end).count()
            } else {
                if let Some(last) = state.pending.last().map(|chunk| chunk.seq) {
                    state.since_end = 0;
                    state.steps.push_back(Step::Cut(last));
                    self.steps.notify_one();
                }
                state.pending.len()
            };
            let rest = state.pending.split_off(count);
            state.going = std::mem::replace(&mut state.pending, rest);
            let (last, producers) = if state.pending.is_empty() {
                state.pending_since = None;
                state.positions.clear();
                (state.next - 1, state.received.clone())
            } else {
                let last = state.going.last().map_or(state.durable_last, |chunk| chunk.seq);
                let mut producers = state.durable.clone();
                while let Some((_, producer, position)) = state.positions.pop_front_if(|(seq, ..)| *seq <= last) {
                    producers.insert(producer, position);
                }
                (last, producers)
            };
            // Not the newest one: the bars of these rows have this one, too.
            let map = state.going.last().map_or(0, |chunk| chunk.map);
            let boards = if state.going.is_empty() { Vec::new() } else { state.boards.clone() };
            publisher.prepared = Some(Prepared {
                since: Instant::now(),
                whole: None,
                files: None,
                first: state.durable_last + 1,
                last,
                map,
                producers,
                boards,
                bars: None,
            });
            if let Some(wal) = &self.wal {
                wal.turn(state.next - 1);
            }
        }
        let Some(prepared) = &mut publisher.prepared else { return Ok(()) };
        // Side by side, because whoever waits for a release waits for both.
        let (first, last) = (prepared.first, prepared.last);
        loop {
            let rows = async {
                if prepared.files.is_none() {
                    let (files, whole) = self.rows_of_segment(last).await?;
                    (prepared.files, prepared.whole) = (Some(files), whole);
                }
                Ok::<_, Error>(())
            };
            let bars = async {
                if prepared.bars.is_none() {
                    prepared.bars = Some(bars_of_segment(&prepared.boards, first, last).await?);
                }
                Ok::<_, Error>(())
            };
            let (rows, bars) = futures_util::future::join(rows, bars).await;
            rows.and(bars)?;
            if prepared.since.elapsed() <= self.limits.unnamed {
                break;
            }
            // Nothing names these files yet, so whoever cleans the table may be about to delete them. The rows are still here.
            (prepared.files, prepared.whole, prepared.bars) = (None, None, None);
            prepared.since = Instant::now();
        }

        let mut next = match &publisher.manifest {
            Some(found) => found.body.clone(),
            // A process that slept for days must not start again with a new one.
            None if self.was_forgotten().await? => {
                self.end();
                return Err(self.ended());
            }
            None => Manifest::new(self.table.name(), &self.node, self.instance),
        };
        let now = self.clock.now_us();
        let old = now - self.limits.keep.as_micros() as i64;
        let stays = |segment: &Segment| segment.last > publisher.promoted || segment.at_us > old;
        let gone = next.segments.iter().filter(|segment| !stays(segment)).map(|segment| segment.last).max();
        next.gone = next.gone.max(gone.unwrap_or(0));
        next.segments.retain(stays);
        let files = prepared.files.clone().unwrap_or_default();
        if !files.is_empty() {
            let (bars, seen) = prepared.bars.clone().unwrap_or_default();
            next.segments.push(Segment {
                bars,
                seen,
                first: prepared.first,
                last: prepared.last,
                files,
                map: prepared.map,
                at_us: now,
            });
        }
        next.last = prepared.last;
        next.producers = prepared.producers.clone();
        // What is left goes first.
        next.sealed = seal && self.state().pending.is_empty();
        next.at_us = now;
        let committed = match self.manifests.commit(next.clone(), OPEN, publisher.manifest.as_ref()).await {
            Err(Error::PreconditionFailed(_)) => match self.manifests.read().await? {
                // An earlier try has applied after all.
                Some(found) if self.is_same(&found.body, &next) => found,
                _ => {
                    self.end();
                    return Err(self.ended());
                }
            },
            done => done?,
        };
        {
            let mut state = self.state();
            state.durable_last = prepared.last;
            state.durable = committed.body.producers.clone();
            for (producer, position) in &committed.body.producers {
                advance(&mut state.safe, producer, *position);
            }
            state.segments = committed.body.segments.clone();
            state.gone = committed.body.gone;
            state.ended |= committed.body.sealed;
            if state.ended {
                state.audience.wake_all();
            } else {
                state.audience.wake_durable();
            }
            let old: usize = std::mem::take(&mut state.going).iter().map(|chunk| chunk.bytes).sum();
            self.memory.used.fetch_sub(old, Relaxed);
            if let Some(whole) = prepared.whole.take() {
                self.memory.used.fetch_add(whole.bytes, Relaxed);
                let turn = self.memory.turn.fetch_add(1, Relaxed);
                state.hot.push_back(Hot { turn, last: prepared.last, chunks: vec![whole] });
            }
        }
        prepared.boards.iter().for_each(|board| board.published(prepared.last));
        if let Some(wal) = &self.wal {
            wal.forget(prepared.last);
            // Under the lock, so that no batch comes in between.
            let mut state = self.state();
            if state.log_down.is_some() && state.pending.is_empty() {
                wal.restart();
                state.log_down = None;
            }
        }
        publisher.manifest = Some(committed);
        publisher.prepared = None;
        self.changed.notify_waiters();
        Ok(())
    }

    /// Whether a stored manifest is one that this shard wrote and lost the answer of. Times may differ
    /// between two tries, and nobody else writes these segments.
    fn is_same(&self, stored: &Manifest, own: &Manifest) -> bool {
        let segments =
            |manifest: &Manifest| manifest.segments.last().map(|segment| (segment.last, segment.files.clone()));
        stored.last == own.last
            && stored.sealed == own.sealed
            && stored.producers == own.producers
            && segments(stored) == segments(own)
    }

    /// Learn what Iceberg has, so that the manifest stays short.
    pub async fn trim(&self) -> Result<()> {
        let table = self.table.catalog().load(self.table.name()).await?;
        let promoted = watermarks(&table)?.get(&*self.writer).copied().unwrap_or(0);
        // A segment is needed until its bars are in Iceberg, too.
        let mut both = promoted;
        for board in self.boards() {
            if let Ok(bars) = board.table.catalog().load(&board.name).await {
                both = both.min(watermarks(&bars)?.get(&*self.writer).copied().unwrap_or(0));
            }
        }
        self.look_again(&table)?;
        self.publisher.lock().await.promoted = both;
        self.state().promoted = promoted;
        Ok(())
    }

    // Rows out.

    /// What this node has of some rows. With a `watch`, everything that comes later goes to that queue,
    /// without a gap. The spans must be of this node: else its answer would miss rows.
    pub fn tail(&self, spans: &[Span], selection: &Selection, watch: Option<(u64, bool)>) -> Result<ShardTail> {
        let wanted = self.wanted(selection);
        let (files, rows, durable, last, gone, map) = {
            let mut state = self.state();
            if state.ended {
                return Err(self.ended());
            }
            self.check_owned(&state, spans)?;
            if let Some((token, durable)) = watch {
                let State { audience, going, pending, .. } = &mut *state;
                let (ids, known) = (wanted.ids.as_deref().unwrap_or_default(), wanted.mask.len());
                let identity = self.spec.identity();
                let is_new = audience.add(token, durable, selection, (ids, known), &self.ledger(), &identity);
                // These are not in the answer of a durable subscriber yet.
                for chunk in going.iter().chain(&*pending).filter(|_| is_new && durable) {
                    if let Some(rows) = self.pick(chunk, &wanted)? {
                        let bytes = size_of(&rows);
                        audience.put(token, chunk.seq, rows, bytes, &self.memory);
                    }
                }
            }
            let mut files = Vec::new();
            let mut rows: Vec<Chunk> = Vec::new();
            // A reader loads the table after this answer, so it finds there what this node knows to be there. A
            // subscriber catches up from the segments themselves.
            let known = if watch.is_some() { 0 } else { state.promoted };
            // A read of everything takes what is published from the store, and only the rest costs this node something. For
            // some series the rows are few, and quicker from here.
            let whole = selection.values.is_empty();
            let map = state.map.as_ref().map_or(0, |map| map.version);
            for segment in state.segments.iter().filter(|segment| segment.last > known) {
                match state.hot.iter().find(|hot| !whole && hot.last == segment.last) {
                    Some(hot) => rows.extend(hot.chunks.iter().cloned()),
                    None => files.push(Piece {
                        writer: self.writer.clone(),
                        last: segment.last,
                        age: Age { map: segment.map, life: self.instance },
                        data: Data::Files(segment.files.clone()),
                    }),
                }
            }
            rows.extend(state.going.iter().chain(&state.pending).cloned());
            (files, rows, state.durable_last, state.next - 1, state.gone, map)
        };
        let mut pieces = files;
        let age = Age { map, life: self.instance };
        for chunk in rows {
            if let Some(rows) = self.pick(&chunk, &wanted)? {
                pieces.push(Piece { writer: self.writer.clone(), last: chunk.seq, age, data: Data::Rows(rows) });
            }
        }
        Ok(ShardTail {
            writer: self.writer.clone(),
            node: self.node.clone(),
            instance: self.instance,
            pieces,
            durable,
            last,
            gone,
            cover: Vec::new(),
        })
    }

    /// What came in for a subscriber after the batch `after`. It waits for something up to `patience`. Rows stay
    /// until the subscriber says that it has them, because the answer may be lost.
    pub async fn poll(&self, token: u64, after: u64, patience: Duration) -> Result<Arrived> {
        let until = Instant::now() + patience;
        let gone = || Arrived { lost: true, ..Arrived::default() };
        let mut after = after;
        let Some(wake) = self.state().audience.wake_of(token) else { return Ok(gone()) };
        loop {
            let woken = wake.notified();
            tokio::pin!(woken);
            woken.as_mut().enable();
            let (upto, ended, found) = {
                let mut state = self.state();
                let upto = if state.audience.is_durable(token) { state.durable_last } else { state.next - 1 };
                (upto, state.ended, state.audience.waiting(token, after, upto))
            };
            let Some(Waiting { lost, not_before, picks }) = found else { return Ok(gone()) };
            let not_before = not_before.filter(|_| !lost && !ended && !picks.is_empty());
            if let Some(at) = not_before.filter(|at| *at > Instant::now()) {
                // More will come until then.
                sleep_until(at.min(until)).await;
                if at < until {
                    continue;
                }
            }
            let rows = gather(&picks, &self.spec)?;
            if ended && rows.is_empty() {
                return Err(self.ended());
            }
            if lost || !rows.is_empty() || Instant::now() >= until {
                if !rows.is_empty() {
                    self.state().audience.answered(token);
                }
                return Ok(Arrived { upto, lost, rows, map: 0 });
            }
            // Nothing for it was in these.
            after = after.max(upto);
            let _ = timeout(until - Instant::now(), woken).await;
        }
    }

    /// The table is gone, and its rows with it. When this returns, nothing is being published any more.
    pub async fn abandon(&self) {
        self.end();
        self.publisher.lock().await.prepared = None;
    }

    /// Stop to keep the bars of a table that is gone.
    pub async fn remove_board(&self, table: &str) {
        if !self.boards().iter().any(|board| board.name == table) {
            return;
        }
        // Not while a segment is published with its bars.
        let mut publisher = self.publisher.lock().await;
        self.state().boards.retain(|board| board.name != table);
        if let Some(prepared) = &mut publisher.prepared {
            prepared.boards.retain(|board| board.name != table);
            if let Some((bars, _)) = &mut prepared.bars {
                bars.remove(table);
            }
        }
    }

    /// Nothing more is accepted, and all that wait hear it.
    fn end(&self) {
        let mut state = self.state();
        state.ended = true;
        state.audience.wake_all();
        self.changed.notify_waiters();
    }

    pub fn unwatch(&self, token: u64) {
        self.state().audience.remove(token, &self.spec.identity());
    }

    pub fn progress(&self, producer: &str, epoch: u64) -> Result<Progress> {
        let state = self.state();
        if state.ended {
            return Err(self.ended());
        }
        Ok(progress(&state, producer, epoch))
    }

    pub fn describe(&self) -> TableState {
        let state = self.state();
        TableState {
            table: self.table.name().into(),
            pending_bytes: state.pending.iter().chain(&state.going).map(|chunk| chunk.bytes).sum(),
            pending_ms: state.pending_since.map_or(0, |since| since.elapsed().as_millis() as u64),
            last: state.next - 1,
            durable: state.durable_last,
            watches: state.audience.len(),
        }
    }

    /// The bytes that came in and went out since the last call, by the start of their interval.
    pub fn take_load(&self) -> BTreeMap<u64, u64> {
        std::mem::take(&mut self.state().load)
    }

    /// Put back what the log of an earlier life has beyond its manifest, publish it, and seal that
    /// life. If somebody sealed it before, the producers send those rows again, and nothing is done.
    pub async fn recover(self, records: Vec<Record>) -> Result<()> {
        let Some(found) = self.manifests.read().await? else {
            if self.was_forgotten().await? {
                return Ok(());
            }
            return self.bring_back(None, records).await;
        };
        if found.body.sealed {
            return Ok(());
        }
        self.bring_back(Some(found), records).await
    }

    async fn was_forgotten(&self) -> Result<bool> {
        Manifest::was_forgotten(&self.store, self.table.name(), &self.node, self.instance).await
    }

    async fn bring_back(self, manifest: Option<Snapshot<Manifest>>, records: Vec<Record>) -> Result<()> {
        {
            let mut state = self.state();
            if let Some(found) = &manifest {
                state.next = found.body.last + 1;
                state.durable_last = found.body.last;
                state.segments = found.body.segments.clone();
                state.gone = found.body.gone;
                state.received = found.body.producers.clone();
                state.safe = found.body.producers.clone();
                state.durable = found.body.producers.clone();
            }
            for record in records {
                let known = state.received.get(&record.producer).copied().unwrap_or_default();
                if (record.position.epoch, record.position.seq) <= (known.epoch, known.seq) {
                    continue;
                }
                let rows = conform_to(&self.schema, &record.rows)?;
                let ids = self.ledger().number(&rows)?.ids;
                let map = state.map.as_ref().map_or(0, |map| map.version);
                let chunk = Chunk { map, ..Chunk::new(state.next, rows, Arc::new(ids)) };
                self.memory.used.fetch_add(chunk.bytes, Relaxed);
                state.next += 1;
                state.received.insert(record.producer.clone(), record.position);
                state.positions.push_back((chunk.seq, record.producer, record.position));
                state.pending.push(chunk);
            }
        }
        self.publisher.lock().await.manifest = manifest;
        let done = self.finish().await;
        while self.drop_oldest() {}
        match done {
            Err(Error::Fenced(_)) => Ok(()),
            done => done,
        }
    }
}

impl Drop for Shard {
    fn drop(&mut self) {
        let state = self.state.get_mut().unwrap_or_else(PoisonError::into_inner);
        let hot = state.hot.iter().flat_map(|hot| &hot.chunks);
        let all = state.pending.iter().chain(&state.going).chain(hot);
        self.memory.used.fetch_sub(all.map(|chunk| chunk.bytes).sum(), Relaxed);
    }
}

/// Take note that a producer got further. News can come out of order.
fn advance(positions: &mut BTreeMap<String, Position>, producer: &str, to: Position) {
    match positions.get_mut(producer) {
        Some(known) if (known.epoch, known.seq) >= (to.epoch, to.seq) => {}
        Some(known) => *known = to,
        None => drop(positions.insert(producer.into(), to)),
    }
}

fn progress(state: &State, producer: &str, epoch: u64) -> Progress {
    let of = |positions: &BTreeMap<String, Position>| {
        positions.get(producer).filter(|position| position.epoch == epoch).copied().unwrap_or_default()
    };
    let received = of(&state.safe);
    Progress { received: received.seq, durable: of(&state.durable).seq, void: received.void, voids: received.voids }
}

/// The rows of the series in a mask, or of all if it is empty and the selection names none. A look at each row.
fn pick_all(chunk: &Chunk, mask: &[bool], selection: &Selection, spec: &TableSpec) -> Result<Option<RecordBatch>> {
    let bounds = Selection { values: BTreeMap::new(), ..selection.clone() };
    if mask.is_empty() && selection.values.is_empty() {
        return bounds.filter(&chunk.rows, spec);
    }
    let keep: Vec<bool> = chunk.ids.iter().map(|&id| mask.get(id as usize).copied().unwrap_or(false)).collect();
    if !keep.contains(&true) {
        return Ok(None);
    }
    if !keep.contains(&false) {
        return bounds.filter(&chunk.rows, spec);
    }
    let rows = filter_record_batch(&chunk.rows, &keep.into());
    bounds.filter(&rows.map_err(|error| Error::invalid(error.to_string()))?, spec)
}
