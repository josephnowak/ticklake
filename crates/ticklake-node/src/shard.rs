//! One table on one node: the rows that it accepts, in memory and then in segments.

mod audience;
mod block;
mod boards;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard, Weak};
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use arrow_select::concat::concat_batches;
use iceberg::table::Table;
use ticklake_control::{DocumentStore, Snapshot, TableMap};
use ticklake_core::{Clock, Component, Error, NodeId, Result, SeriesKey, Span, require};
use ticklake_iceberg::{iceberg, watermarks};
use ticklake_store::SharedStore;
use ticklake_table::{
    Age, Claim, Data, FileRef, KeyIndex, Numbered, Piece, RowGroup, Selection, SeriesTable, TableSpec, arrow_schema,
    conform_to, cores, cpu, last_of, size_of,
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
use block::{Block, Shape, Stretch, Wish};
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
            flush_bytes: 256 << 20,
            memory_bytes: 1 << 30,
            queue_bytes: 64 << 20,
            keep: Duration::from_secs(600),
            unnamed: Duration::from_secs(43_200),
        }
    }
}

/// A batch on its way through a shard.
#[derive(Clone, Debug)]
struct Chunk {
    seq: u64,
    /// The version of the map under which it was accepted.
    map: u64,
    rows: RecordBatch,
    bytes: usize,
    /// The series of each row, by its number in the ledger.
    ids: Arc<Vec<u32>>,
}

/// The rows of some batches that become one segment.
#[derive(Clone, Debug)]
struct Part {
    block: Arc<Block>,
    /// The batch before its first one, and the last one so far.
    before: u64,
    last: u64,
    /// The version of the map of the last one.
    map: u64,
    bytes: usize,
    since: Instant,
    is_closed: bool,
}

impl Part {
    /// The number that a batch has in the block.
    fn number(&self, seq: u64) -> u32 {
        u32::try_from(seq.saturating_sub(self.before)).unwrap_or(u32::MAX)
    }
}

/// A batch whose rows are in their block.
#[derive(Debug)]
struct Arrival {
    chunk: Chunk,
    distinct: Vec<u32>,
    producer: String,
}

/// Rows that a read gives at once.
const ROWS_AT_ONCE: usize = 1 << 20;
/// Rows that go to the encoder of a file at once, and those of a row group at most and, if there are more, at least.
const PIECE_ROWS: usize = 64 << 10;
const GROUP_ROWS: usize = 1 << 20;
const LEAST_ROWS: usize = 256 << 10;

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
    heard: Vec<AtomicI64>,
    /// How often all claims were forgotten.
    forgotten: u64,
}

impl Ledger {
    fn number(&mut self, rows: &RecordBatch) -> Result<Numbered> {
        let found = self.keys.number(rows)?;
        let known = self.keys.len();
        self.owned.resize(known, 0);
        self.starts.resize(known, 0);
        self.claimed.resize(known, None);
        self.heard.resize_with(known, AtomicI64::default);
        Ok(found)
    }
}

/// The series that a selection asks for, by their numbers.
#[derive(Debug)]
struct Wanted {
    /// Sorted, or `None` for all.
    ids: Option<Vec<u32>>,
    /// How many series there were.
    known: usize,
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
    part: Part,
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
    /// Everything up to this batch can be read. Those after it are still being copied.
    visible: u64,
    /// Those of them that are done, but not the ones before them.
    arrived: BTreeMap<u64, Arrival>,
    /// Producers whose last batch is being copied. The next one waits, so rows of a series stay in their order.
    copying: BTreeSet<String>,
    /// Keys got another producer when this was the last batch. It must be visible before more come.
    handed_over: u64,
    /// The last one takes more rows, if it is not closed.
    pending: VecDeque<Part>,
    /// On its way to a segment.
    going: Option<Part>,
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
    ended: bool,
    /// The tables of bars that it keeps, and what their task has to do.
    boards: Vec<Arc<Board>>,
    steps: Steps,
    steps_bytes: usize,
}

/// A segment that is being published. It stays until it is, so a retry writes nothing twice.
#[derive(Debug)]
struct Prepared {
    /// Its files are not older than this.
    since: Instant,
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
    shape: Arc<Shape>,
    state: Mutex<State>,
    /// Whoever holds `state` may lock this, and never the other way round.
    /// Batches of known series only read it, all at the same time.
    ledger: RwLock<Ledger>,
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
        let schema = arrow_schema(opened.metadata().current_schema())?;
        let shard = Self {
            shape: Arc::new(Shape::new(&schema, &spec.identity())?),
            maps: TableMap::store(store.clone(), table.name())?,
            manifests: Manifest::store(store.clone(), table.name(), &node, instance),
            store,
            steps: Notify::new(),
            folded: Notify::new(),
            writer: writer_name(&node, instance).into(),
            schema,
            ledger: RwLock::new(Ledger {
                keys: KeyIndex::new(&spec.identity(), spec.placement()?),
                owned: Vec::new(),
                starts: Vec::new(),
                claimed: Vec::new(),
                heard: Vec::new(),
                forgotten: 0,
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

    fn ledger(&self) -> RwLockReadGuard<'_, Ledger> {
        self.ledger.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn change_ledger(&self) -> RwLockWriteGuard<'_, Ledger> {
        self.ledger.write().unwrap_or_else(PoisonError::into_inner)
    }

    /// The series of some rows, by their numbers.
    fn number(&self, rows: &RecordBatch) -> Result<Numbered> {
        let known = self.ledger().keys.number_known(rows)?;
        known.map_or_else(|| self.change_ledger().number(rows), Ok)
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
        let version = state.map.as_ref().map_or(0, |map| map.version);
        if version != 0 && state.released.is_none() {
            let ledger = self.ledger();
            if series.iter().all(|&id| ledger.owned[id as usize] == version) {
                return Ok(());
            }
        }
        let mut ledger = self.change_ledger();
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
        let found = self.number(&rows)?;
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
        let ready = self.shape.prepare(&rows, &found.ids)?;
        let bytes = ready.bytes;
        let mut chunk = Chunk { seq: 0, map: 0, bytes: size_of(&rows), rows, ids: Arc::new(found.ids) };
        let until = Instant::now() + TURN;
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
                let is_next = empty || position.seq == looked.last + 1;
                if is_next && !state.copying.contains(producer) && state.visible >= state.handed_over {
                    // The spans may have been released since.
                    self.check_series(&state, &found.distinct)?;
                    if !self.has_claimed(producer, &found.distinct) {
                        return Err(Error::Unavailable(format!("keys of {producer} are changing hands")));
                    }
                    let known = state.received.get(producer).filter(|known| known.epoch == position.epoch);
                    let (void, voids) = match known {
                        _ if empty => (position.seq, position.seq - looked.last),
                        Some(known) => (known.void, known.voids),
                        None => (0, 0),
                    };
                    let position = Position { void, voids, ..position };
                    let map = state.map.as_ref().map_or(0, |map| map.version);
                    (chunk.seq, chunk.map) = (state.next, map);
                    let logged = self.wal.as_ref().zip(record.take());
                    let logged = logged.map(|(wal, rows)| wal.append(producer, position, rows));
                    state.next += 1;
                    state.received.insert(producer.into(), position);
                    state.positions.push_back((chunk.seq, producer.into(), position));
                    self.count_load(&mut state, &found.distinct, chunk.bytes);
                    self.hear(&found.distinct);
                    let place = self.place(&mut state, chunk.seq, map, bytes);
                    state.copying.insert(producer.into());
                    break Some((logged, place, position));
                }
            }
            // One before it is still on its way, or was lost.
            if tokio::time::timeout_at(until, changed).await.is_err() {
                return Err(Error::Unavailable(format!("batch {} of {producer} came before others", position.seq)));
            }
        };
        // With what it takes back, if it does.
        let Some((logged, (block, number), position)) = taken else { return self.confirm(producer, position).await };
        // Next to those of others: this holds up nobody but who reads the same keys.
        let seq = chunk.seq;
        block.append(number, &ready);
        let slow = self.arrive(Arrival { chunk, distinct: found.distinct, producer: producer.into() });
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

    /// Where a new batch goes: the open part, or a new one if that is large enough for a segment.
    fn place(&self, state: &mut State, seq: u64, map: u64, bytes: usize) -> (Arc<Block>, u32) {
        if state.pending.back().is_some_and(|part| !part.is_closed && part.bytes >= self.limits.flush_bytes) {
            self.close(state);
        }
        let mut part = match state.pending.pop_back_if(|part| !part.is_closed) {
            Some(part) => part,
            None => {
                // About as many rows come to a series as in the part before.
                let before = state.pending.back().or(state.going.as_ref()).or(state.hot.back().map(|hot| &hot.part));
                let room = before.map_or(0, |part| part.bytes / 2 / part.block.ids().len().max(1));
                Part {
                    block: Arc::new(Block::new(self.shape.clone(), self.spec.time.as_deref(), room)),
                    before: seq - 1,
                    last: seq - 1,
                    map,
                    bytes: 0,
                    since: Instant::now(),
                    is_closed: false,
                }
            }
        };
        self.memory.used.fetch_add(bytes, Relaxed);
        (part.last, part.map) = (seq, map);
        part.bytes += bytes;
        let place = (part.block.clone(), part.number(seq));
        state.pending.push_back(part);
        place
    }

    /// The open part takes no more rows.
    fn close(&self, state: &mut State) {
        let State { pending, visible, boards, steps, .. } = state;
        let Some(part) = pending.back_mut().filter(|part| !part.is_closed) else { return };
        part.is_closed = true;
        if let Some(wal) = &self.wal {
            wal.turn(part.last);
        }
        // Else its last batch says so when it is there.
        if !boards.is_empty() && *visible >= part.last {
            steps.push_back(Step::Cut(part.last));
            self.steps.notify_one();
        }
    }

    /// The rows of a batch are in their places. It can be read once all before it are, too. Returns what subscribers have left
    /// for so long that it must be copied.
    fn arrive(&self, arrival: Arrival) -> Vec<Arc<Pick>> {
        let mut state = self.state();
        state.copying.remove(&arrival.producer);
        state.arrived.insert(arrival.chunk.seq, arrival);
        let mut slow = Vec::new();
        loop {
            let next = state.visible + 1;
            let Some(Arrival { chunk, distinct, .. }) = state.arrived.remove(&next) else { break };
            slow.extend(self.offer(&mut state, &chunk, &distinct));
            state.visible = chunk.seq;
            if !state.boards.is_empty() {
                let is_end = |part: &Part| part.is_closed && part.last == chunk.seq;
                let ends = state.pending.iter().chain(&state.going).any(is_end);
                state.steps_bytes += chunk.bytes;
                state.steps.push_back(Step::Rows(chunk));
                if ends {
                    let last = state.visible;
                    state.steps.push_back(Step::Cut(last));
                }
                self.steps.notify_one();
            }
        }
        slow
    }

    /// Whether all these series are still those of the producer.
    fn has_claimed(&self, producer: &str, series: &[u32]) -> bool {
        let ledger = self.ledger();
        series.iter().all(|&id| ledger.claimed[id as usize].as_deref() == Some(producer))
    }

    fn hear(&self, series: &[u32]) {
        let now = self.clock.now_us();
        let ledger = self.ledger();
        series.iter().for_each(|&id| ledger.heard[id as usize].store(now, Relaxed));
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
        let mut state = self.state();
        // Rows of the producer before this one may still be on their way.
        state.handed_over = state.next - 1;
        let mut ledger = self.change_ledger();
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
        let quiet = |key: &SeriesKey| {
            ledger.keys.find(key.components()).is_none_or(|id| ledger.heard[id as usize].load(Relaxed) <= before)
        };
        series.iter().map(|(key, _)| key).filter(|key| quiet(key)).cloned().collect()
    }

    /// Some keys may have no producer any more: look at the list before the next row.
    pub fn unclaim(&self) {
        self.table.forget_claims();
        let mut ledger = self.change_ledger();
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
            return Wanted { ids: None, known: 0, bounds };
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
        Wanted { ids: Some(ids), known: ledger.keys.len(), bounds }
    }

    /// The series of these numbers.
    fn names(&self, ids: &[u32]) -> HashMap<u32, SeriesKey> {
        let ledger = self.ledger();
        ids.iter().map(|&id| (id, ledger.keys.series(id).clone())).collect()
    }

    /// The rows of a part that are wanted, up to a batch, those of one series after another.
    fn pick(&self, part: &Part, wanted: &Wanted, upto: u64) -> Result<Vec<RecordBatch>> {
        let wish = Wish { upto: part.number(upto), from: wanted.bounds.from, until: wanted.bounds.until };
        let all = wanted.ids.clone().unwrap_or_else(|| part.block.ids());
        let names = self.names(&all);
        let (mut found, mut start) = (Vec::new(), 0);
        while start < all.len() {
            let (mut end, mut rows) = (start, 0);
            while end < all.len() && rows < ROWS_AT_ONCE {
                rows += part.block.count(all[end]);
                end += 1;
            }
            let rows = part.block.rows(&all[start..end], wish, false, &|id| names[&id].clone())?;
            found.extend(Some(rows).filter(|rows| rows.num_rows() > 0));
            start = end;
        }
        Ok(found)
    }

    /// The rows in memory, whether they are published or not. With `last` only the newest one of each series. In a table with
    /// unique rows, only the newest copy of each.
    pub fn recent(&self, selection: &Selection, last: bool) -> Result<Vec<RecordBatch>> {
        let wanted = self.wanted(selection);
        let (parts, visible) = {
            let state = self.state();
            let hot = state.hot.iter().map(|hot| &hot.part);
            (hot.chain(&state.going).chain(&state.pending).cloned().collect::<Vec<Part>>(), state.visible)
        };
        let join = |found: &[RecordBatch]| {
            concat_batches(&self.schema, found).map_err(|error| Error::invalid(error.to_string()))
        };
        if !last {
            let found = parts.iter().map(|part| self.pick(part, &wanted, visible)).collect::<Result<Vec<_>>>()?;
            let found = found.concat();
            if !self.spec.unique || found.is_empty() {
                return Ok(found);
            }
            let cell: Vec<&str> = self.spec.identity().into_iter().chain(self.spec.time.as_deref()).collect();
            return Ok(vec![last_of(&join(&found)?, &cell, None)?]);
        }
        if self.spec.time.is_none() {
            return Err(Error::invalid("the table has no time"));
        }
        let ids = wanted.ids.unwrap_or_else(|| (0..self.ledger().keys.len() as u32).collect());
        let bounds = &wanted.bounds;
        let wish = |part: &Part| Wish { upto: part.number(visible), from: bounds.from, until: bounds.until };
        // The newest part first: mostly it has the newest row, and then nobody has to look at the older ones.
        let mut newest = vec![None; ids.len()];
        for (at, part) in parts.iter().enumerate().rev() {
            part.block.newer(&ids, wish(part), at, &mut newest);
        }
        let mut found = Vec::new();
        for (at, part) in parts.iter().enumerate() {
            let own = ids.iter().zip(&newest).filter(|(_, newest)| newest.is_some_and(|(_, of)| of == at));
            let own: Vec<u32> = own.map(|(&id, _)| id).collect();
            if !own.is_empty() {
                found.push(part.block.last(&own, wish(part), &|id| self.ledger().keys.series(id).clone())?);
            }
        }
        if found.len() > 1 { Ok(vec![join(&found)?]) } else { Ok(found) }
    }

    /// Published rows leave memory first. If all others are too many, whoever brings more waits for them to
    /// be published.
    async fn make_room(&self) -> Result<()> {
        let limit = self.limits.memory_bytes;
        while self.memory.used() > limit {
            self.memory.cool(limit);
            let own = {
                let state = self.state();
                !state.pending.is_empty() || state.going.is_some()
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
            self.memory.used.fetch_sub(hot.part.bytes, Relaxed);
        }
        hot.is_some()
    }

    // Segments.

    /// The bytes that wait to be published.
    pub fn unpublished(&self) -> usize {
        self.state().pending.iter().map(|part| part.bytes).sum()
    }

    /// Whether it is time to publish.
    pub fn is_due(&self) -> bool {
        let bytes = self.unpublished();
        let state = self.state();
        state.going.is_some()
            || (state.log_down.is_some() && bytes > 0)
            || bytes >= self.limits.flush_bytes
            || state.pending.front().is_some_and(|part| part.since.elapsed() >= self.limits.flush_every)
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

    /// Write the rows of the segment that is on its way.
    async fn rows_of_segment(&self) -> Result<Vec<FileRef>> {
        let Some(part) = self.state().going.clone() else { return Ok(Vec::new()) };
        let block = part.block.clone();
        let settled = block.clone();
        cpu(move || {
            settled.settle();
            Ok(())
        })
        .await?;
        let mut ids = block.ids();
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let names = Arc::new(self.names(&ids));
        ids.sort_unstable_by(|one, other| names[one].cmp(&names[other]));
        // Rows of one series and hour are in one partition, so one row of them says which.
        let hour = self.spec.units_per_day(self.opened.metadata().current_schema()).map_or(i64::MAX, |day| day / 24);
        let stretches: Vec<Stretch> = ids.iter().flat_map(|&id| block.stretches(id, hour.max(1))).collect();
        let firsts: Vec<Stretch> =
            stretches.iter().map(|own| Stretch { id: own.id, rows: own.rows.start..own.rows.start + 1 }).collect();
        let firsts = block.take(&firsts, &|id| names[&id].clone())?;
        let Some(partitions) = self.table.partitions(&firsts).await? else {
            // These have to be compared with each other.
            let rows = block.take(&stretches, &|id| names[&id].clone())?;
            return self.table.prepare(&rows, true).await;
        };
        let mut divided = BTreeMap::<u32, Vec<Stretch>>::new();
        for (partition, own) in partitions.into_iter().zip(stretches) {
            divided.entry(partition).or_default().push(own);
        }
        let mut files = Vec::new();
        for own in divided.into_values() {
            // Each core gets one, if they are not too small for that.
            let rows: usize = own.iter().map(|own| own.rows.len()).sum();
            let groups = cut(own, rows.div_ceil(cores()).clamp(LEAST_ROWS, GROUP_ROWS)).into_iter().map(|group| {
                let (block, names) = (block.clone(), names.clone());
                let rows = group.iter().map(|own| own.rows.len()).sum();
                let pieces = cut(group, PIECE_ROWS).into_iter();
                RowGroup {
                    rows,
                    batches: Box::new(pieces.map(move |piece| block.take(&piece, &|id| names[&id].clone()))),
                }
            });
            files.extend(self.table.prepare_in_order(groups.collect()).await?);
        }
        Ok(files)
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
            require!(state.going.is_none(), "one segment at a time");
            if state.pending.len() == 1 {
                self.close(&mut state);
            }
            state.going = state.pending.pop_front();
            let last = state.going.as_ref().map_or(state.next - 1, |part| part.last);
            let mut producers = state.durable.clone();
            while let Some((_, producer, position)) = state.positions.pop_front_if(|(seq, ..)| *seq <= last) {
                producers.insert(producer, position);
            }
            if last == state.next - 1 {
                producers = state.received.clone();
            }
            // Not the newest one: the bars of these rows have this one, too.
            let map = state.going.as_ref().map_or(0, |part| part.map);
            let boards = if state.going.is_none() { Vec::new() } else { state.boards.clone() };
            publisher.prepared = Some(Prepared {
                since: Instant::now(),
                files: None,
                first: state.durable_last + 1,
                last,
                map,
                producers,
                boards,
                bars: None,
            });
        }
        let Some(prepared) = &mut publisher.prepared else { return Ok(()) };
        // Side by side, because whoever waits for a release waits for both.
        let (first, last) = (prepared.first, prepared.last);
        // Some of its rows may still be on their way to their places.
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.state().visible >= last {
                break;
            }
            changed.await;
        }
        loop {
            let rows = async {
                if prepared.files.is_none() {
                    prepared.files = Some(self.rows_of_segment().await?);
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
            (prepared.files, prepared.bars) = (None, None);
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
            // It stays in memory as it is.
            if let Some(part) = state.going.take() {
                let turn = self.memory.turn.fetch_add(1, Relaxed);
                state.hot.push_back(Hot { turn, part });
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
        self.tail_upto(spans, selection, watch, u64::MAX)
    }

    /// The same, but of the rows in memory only those up to a batch.
    fn tail_upto(
        &self,
        spans: &[Span],
        selection: &Selection,
        watch: Option<(u64, bool)>,
        upto: u64,
    ) -> Result<ShardTail> {
        let wanted = self.wanted(selection);
        let (files, parts, durable, last, gone) = {
            let mut state = self.state();
            if state.ended {
                return Err(self.ended());
            }
            self.check_owned(&state, spans)?;
            if let Some((token, durable)) = watch {
                let State { audience, going, pending, visible, .. } = &mut *state;
                let (ids, known) = (wanted.ids.as_deref().unwrap_or_default(), wanted.known);
                let identity = self.spec.identity();
                let is_new = audience.add(token, durable, selection, (ids, known), &self.ledger(), &identity);
                // These are not in the answer of a durable subscriber yet.
                for part in going.iter().chain(&*pending).filter(|_| is_new && durable) {
                    for rows in self.pick(part, &wanted, *visible)? {
                        let bytes = size_of(&rows);
                        audience.put(token, part.last.min(*visible), rows, bytes, &self.memory);
                    }
                }
            }
            let mut files = Vec::new();
            let mut parts: Vec<Part> = Vec::new();
            // A reader loads the table after this answer, so it finds there what this node knows to be there. A
            // subscriber catches up from the segments themselves.
            let known = if watch.is_some() { 0 } else { state.promoted };
            // A read of everything takes what is published from the store, and only the rest costs this node something. For
            // some series the rows are few, and quicker from here.
            let whole = selection.values.is_empty();
            for segment in state.segments.iter().filter(|segment| segment.last > known) {
                match state.hot.iter().find(|hot| !whole && hot.part.last == segment.last) {
                    Some(hot) => parts.push(hot.part.clone()),
                    None => files.push(Piece {
                        writer: self.writer.clone(),
                        last: segment.last,
                        age: Age { map: segment.map, life: self.instance },
                        data: Data::Files(segment.files.clone()),
                    }),
                }
            }
            parts.extend(state.going.iter().chain(&state.pending).cloned());
            (files, parts, state.durable_last, state.visible, state.gone)
        };
        let mut pieces = files;
        for part in parts {
            let age = Age { map: part.map, life: self.instance };
            for rows in self.pick(&part, &wanted, last.min(upto))? {
                let last = part.last.min(last);
                pieces.push(Piece { writer: self.writer.clone(), last, age, data: Data::Rows(rows) });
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
                let upto = if state.audience.is_durable(token) { state.durable_last } else { state.visible };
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
            pending_bytes: state.pending.iter().chain(&state.going).map(|part| part.bytes).sum(),
            pending_ms: state.pending.front().map_or(0, |part| part.since.elapsed().as_millis() as u64),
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
                state.visible = found.body.last;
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
                let ids = self.number(&rows)?.ids;
                let map = state.map.as_ref().map_or(0, |map| map.version);
                let ready = self.shape.prepare(&rows, &ids)?;
                let seq = state.next;
                let (block, number) = self.place(&mut state, seq, map, ready.bytes);
                block.append(number, &ready);
                state.visible = seq;
                state.next += 1;
                state.received.insert(record.producer.clone(), record.position);
                state.positions.push_back((seq, record.producer, record.position));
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
        let hot = state.hot.iter().map(|hot| &hot.part);
        let all = state.pending.iter().chain(&state.going).chain(hot);
        self.memory.used.fetch_sub(all.map(|part| part.bytes).sum(), Relaxed);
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

/// Some rows in parts of about so many, in their order.
fn cut(rows: Vec<Stretch>, most: usize) -> Vec<Vec<Stretch>> {
    let (mut parts, mut held) = (vec![Vec::new()], 0);
    for Stretch { id, mut rows } in rows {
        while !rows.is_empty() {
            if held == most {
                parts.push(Vec::new());
                held = 0;
            }
            let end = rows.end.min(rows.start + most - held);
            held += end - rows.start;
            if let Some(part) = parts.last_mut() {
                part.push(Stretch { id, rows: rows.start..end });
            }
            rows.start = end;
        }
    }
    parts
}
