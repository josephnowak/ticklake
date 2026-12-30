//! Sends rows to the nodes that own their keys, and keeps them until they are in the store.
//!
//! Each life of a node gets its own numbered stream of batches. When a life ends, its sealed manifest says
//! up to which batch it published, and the rest goes to the new owners. So every row is stored once, as
//! long as this process lives and has room to keep what is not published.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, MutexGuard, PoisonError};
use std::time::Duration;

use arrow_array::{BooleanArray, RecordBatch, UInt32Array};
use arrow_schema::SchemaRef;
use arrow_select::concat::concat_batches;
use arrow_select::filter::filter_record_batch;
use arrow_select::take::take_record_batch;
use ticklake_core::{Clock, Error, NodeId, Result, SeriesKey};
use ticklake_table::{KeyIndex, SeriesTable, TableSpec, arrow_schema, conform_to, size_of, stamp};
use tokio::sync::{Mutex, Notify, mpsc};
use tokio::task::{AbortHandle, JoinSet};
use tokio::time::{Instant, sleep, timeout};

use crate::client::{ANSWER, Client, passes};
use crate::manifest::{self, Manifest, Position, is_void};
use crate::protocol::{Progress, Reply, Request, View, ask, odd};

/// What to do when rows that are not published fill the buffer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Overflow {
    /// Wait until the nodes have published some.
    #[default]
    Wait,
    /// Never wait, whatever the nodes do. The oldest rows go: first the copies of those that a node has received, which are
    /// lost only if that node dies before it publishes them, and then those that nobody has. `lost` counts what is lost.
    Drop,
}

#[derive(Clone, Copy, Debug)]
pub struct ProducerSettings {
    pub buffer_bytes: usize,
    pub overflow: Overflow,
    /// How long a call tries before it gives up. The rows stay, and the next call goes on.
    pub patience: Duration,
    /// Write keys that belong to another producer, whose rows of them are refused from then on. Without it, such
    /// a write is `Claimed`.
    pub take_over: bool,
    /// How many batches may be on their way to a node when `write` returns, and not more than 32 MB. With 0 it waits
    /// until the nodes have the rows. Otherwise it only puts them into a queue, and a task sends them, those that wait
    /// together, and again if they were lost. An error may then be about rows of an earlier call. Call `receive` or
    /// `flush` before this is dropped. `Overflow::Drop` never waits, whatever this says.
    pub ahead: usize,
}

/// At most so much is on its way to a node, or one batch, and so much waits to be sent when `write` returns.
const WINDOW_BYTES: usize = 32 << 20;
/// And so many batches. The next ones wait, and go together.
const WINDOW: usize = 8;
const TOGETHER_BYTES: usize = 1 << 20;
/// The nodes are asked to publish at most this often.
const HURRY_EVERY: Duration = Duration::from_secs(1);
/// Rows of a key that belongs to another producer are refused here for so long, before a node is asked again.
const DENIED: Duration = Duration::from_secs(5);

/// What a call waits for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Goal {
    /// Nothing: send what can be sent.
    Go,
    /// No more than so many batches are on their way.
    Ahead(u64),
    /// There is room for more rows.
    Room,
    Durable,
}

impl ProducerSettings {
    /// Whether a task sends the rows.
    fn has_task(&self) -> bool {
        self.ahead > 0 || self.overflow == Overflow::Drop
    }
}

impl Default for ProducerSettings {
    fn default() -> Self {
        Self {
            buffer_bytes: 256 << 20,
            overflow: Overflow::Wait,
            patience: Duration::from_secs(60),
            take_over: false,
            ahead: 0,
        }
    }
}

#[derive(Debug)]
struct Part {
    seq: u64,
    rows: RecordBatch,
    bytes: usize,
}

/// The batches for one life of a node.
#[derive(Debug)]
struct Stream {
    node: NodeId,
    instance: u64,
    endpoint: String,
    opened: bool,
    /// The number of the next batch.
    next: u64,
    received: u64,
    durable: u64,
    void: u64,
    voids: u64,
    /// What no node has confirmed. The rest is in `Kept`.
    parts: VecDeque<Part>,
    bytes: usize,
    /// The last batch that was ever sent, and the last one since something went wrong.
    sent: u64,
    flown: u64,
    flight: Flight,
    /// All that is not confirmed is being taken back. Nothing else is sent before the node has answered.
    taking: bool,
}

/// What became of a stream when it was asked to go on.
enum Fate {
    Fine,
    /// The node no longer owns some of these keys.
    Moved,
    /// No answer, or the node is on its way in or out.
    Silent(Error),
    /// This life of the node is over.
    Over,
    /// These series belong to another producer. Nothing of the batch was taken.
    Refused(Error, Vec<SeriesKey>),
}

/// What can be asked without waiting.
#[derive(Debug, Default)]
struct Counts {
    /// What no node has confirmed, without what is in the queue.
    buffered: AtomicUsize,
    /// The most batches that a node has not confirmed.
    behind: AtomicU64,
    forgotten: AtomicU64,
    lost: AtomicU64,
    /// The next call has an error to tell.
    trouble: AtomicBool,
    /// Every node has as much on its way as it may. The next answer goes on with the queue.
    full: AtomicBool,
}

/// Rows that were written, and that nobody has looked at yet.
#[derive(Debug, Default)]
struct Queue {
    batches: VecDeque<RecordBatch>,
    bytes: usize,
}

/// Copies of the batches that a life of a node has received, until they are in the store.
#[derive(Debug, Default)]
struct Kept {
    streams: BTreeMap<(NodeId, u64), Copies>,
    bytes: usize,
}

#[derive(Debug, Default)]
struct Copies {
    parts: VecDeque<Part>,
    /// Those that were given up: their numbers and how many rows they had. If that life ends without them, they are lost.
    gone: VecDeque<(u64, u64)>,
}

impl Kept {
    /// Give up the oldest batch of the node that has most of them. `false` if there are none.
    fn give_up(&mut self) -> bool {
        let most = self.streams.values_mut().max_by_key(|copies| copies.parts.len());
        let Some(part) = most.and_then(|copies| {
            let part = copies.parts.pop_front()?;
            copies.gone.push_back((part.seq, part.rows.num_rows() as u64));
            Some(part)
        }) else {
            return false;
        };
        self.bytes -= part.bytes;
        true
    }

    /// Everything of a life up to this batch is in the store.
    fn stored(&mut self, key: &(NodeId, u64), durable: u64) {
        let Some(copies) = self.streams.get_mut(key) else { return };
        while let Some(part) = copies.parts.pop_front_if(|part| part.seq <= durable) {
            self.bytes -= part.bytes;
        }
        while copies.gone.pop_front_if(|(seq, _)| *seq <= durable).is_some() {}
    }

    fn is_empty(&self, key: &(NodeId, u64)) -> bool {
        self.streams.get(key).is_none_or(|copies| copies.parts.is_empty() && copies.gone.is_empty())
    }
}

/// What `write` needs. It must be cheap, because a batch can be a few rows, so whatever can be done for many batches at once
/// is done later.
#[derive(Debug)]
struct Door {
    schema: SchemaRef,
    spec: TableSpec,
    clock: Arc<dyn Clock>,
    queue: std::sync::Mutex<Queue>,
    kept: std::sync::Mutex<Kept>,
    counts: Counts,
    /// There is something to send, or something that was on its way has got an answer, or none.
    landed: Notify,
}

impl Door {
    fn queue(&self) -> MutexGuard<'_, Queue> {
        self.queue.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The rows as the table has them. An error in them must show here, before they are taken in.
    fn check(&self, rows: &RecordBatch) -> Result<RecordBatch> {
        // The time is given here, and not at the node: a batch that is sent again keeps it.
        let rows = stamp(conform_to(&self.schema, rows)?, &self.spec, self.clock.now_us())?;
        KeyIndex::check(&self.spec.identity(), &rows)?;
        Ok(rows)
    }

    fn kept(&self) -> MutexGuard<'_, Kept> {
        self.kept.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn buffered(&self) -> usize {
        self.counts.buffered.load(Relaxed) + self.kept().bytes + self.queue().bytes
    }

    /// Give up copies, the oldest first, until there is no more than `limit` in all.
    fn drop_copies(&self, limit: usize) {
        while self.buffered() > limit && self.kept().give_up() {
            self.counts.forgotten.fetch_add(1, Relaxed);
        }
    }

    /// Give up rows that wait in the queue.
    fn drop_waiting(&self, limit: usize) {
        while self.buffered() > limit {
            let mut queue = self.queue();
            let Some(rows) = queue.batches.pop_front() else { return };
            queue.bytes -= size_of(&rows);
            self.counts.lost.fetch_add(rows.num_rows() as u64, Relaxed);
        }
    }
}

#[derive(Debug)]
pub struct Producer {
    inner: Arc<Mutex<Inner>>,
    door: Arc<Door>,
    settings: ProducerSettings,
    task: Option<AbortHandle>,
}

impl Drop for Producer {
    fn drop(&mut self) {
        self.task.iter().for_each(AbortHandle::abort);
    }
}

impl Producer {
    pub(crate) async fn new(
        client: Client,
        table: Arc<SeriesTable>,
        name: &str,
        settings: ProducerSettings,
    ) -> Result<Self> {
        let inner = Inner::new(client, table, name, settings).await?;
        let door = inner.door.clone();
        let inner = Arc::new(Mutex::new(inner));
        let task = settings.has_task().then(|| tokio::spawn(drive(inner.clone(), door.clone())).abort_handle());
        Ok(Self { inner, door, settings, task })
    }

    /// The bytes that are kept until they are published.
    pub fn buffered(&self) -> usize {
        self.door.buffered()
    }

    /// Batches whose copy was given up while only the memory of a node had them, or because their node ended more than 30 days
    /// ago. They may be stored all the same.
    pub fn forgotten(&self) -> u64 {
        self.door.counts.forgotten.load(Relaxed)
    }

    /// Rows that were given up and are not stored anywhere.
    pub fn lost(&self) -> u64 {
        self.door.counts.lost.load(Relaxed)
    }

    /// Send rows. When this returns, a node has them all, or if `ahead` is set, they are on their way. If the rows are
    /// wrong, they are not taken in. After any other error they are still here, and the next `write` or `flush` sends
    /// them: do not write them again. Only `Claimed` is different: rows of keys that belong to another producer are gone, and
    /// all others are sent.
    pub async fn write(&mut self, rows: &RecordBatch) -> Result<()> {
        self.write_all(std::slice::from_ref(rows)).await
    }

    /// The same for several batches. If any of them is wrong, none is taken in. After any other error all of them are here.
    pub async fn write_all(&mut self, rows: &[RecordBatch]) -> Result<()> {
        let mut rows = rows.iter().map(|rows| self.door.check(rows)).collect::<Result<Vec<_>>>()?;
        rows.retain(|rows| rows.num_rows() > 0);
        if rows.is_empty() {
            return Ok(());
        }
        let ahead = self.settings.ahead as u64;
        let counts = &self.door.counts;
        let (batches, bytes) = {
            let mut queue = self.door.queue();
            queue.bytes += rows.iter().map(size_of).sum::<usize>();
            queue.batches.extend(rows);
            (queue.batches.len() as u64, queue.bytes)
        };
        if self.task.is_some() && !counts.full.load(Relaxed) {
            self.door.landed.notify_one();
        }
        if self.settings.overflow == Overflow::Drop {
            return self.never_wait();
        }
        if counts.trouble.load(Relaxed) || batches + counts.behind.load(Relaxed) > ahead || bytes > WINDOW_BYTES {
            // Not only until there is room for one, or each of the next calls would wait too.
            self.settle(Goal::Ahead(ahead / 2)).await?;
        }
        if self.buffered() > self.settings.buffer_bytes {
            self.settle(Goal::Room).await?;
        }
        Ok(())
    }

    /// Make room without waiting for anybody, and tell what went wrong before.
    fn never_wait(&self) -> Result<()> {
        let (limit, counts) = (self.settings.buffer_bytes, &self.door.counts);
        let is_full = self.door.buffered() > limit;
        if !is_full && !counts.trouble.load(Relaxed) {
            return Ok(());
        }
        // The task may be waiting for a node, and then it holds this.
        let Ok(mut inner) = self.inner.try_lock() else {
            self.door.drop_copies(limit);
            self.door.drop_waiting(limit);
            return Ok(());
        };
        inner.shed();
        let error = inner.failed.take().or_else(|| inner.refused.take());
        inner.count();
        error.map_or(Ok(()), Err)
    }

    /// Wait until the nodes have all rows. After an error this goes on with what is still here.
    pub async fn receive(&mut self) -> Result<()> {
        self.settle(Goal::Ahead(0)).await
    }

    /// Wait until everything is in the store.
    pub async fn flush(&mut self) -> Result<()> {
        self.settle(Goal::Durable).await
    }

    async fn settle(&self, goal: Goal) -> Result<()> {
        let mut inner = self.inner.lock().await;
        let done = inner.settle(goal).await;
        inner.count();
        done
    }
}

/// Go on with what is on its way while nobody calls.
async fn drive(inner: Arc<Mutex<Inner>>, door: Arc<Door>) {
    let mut wait = Duration::ZERO;
    loop {
        if wait.is_zero() {
            door.landed.notified().await;
        } else {
            sleep(wait).await;
        }
        let mut inner = inner.lock().await;
        let trouble = inner.step(Goal::Go).await;
        if inner.settings.overflow == Overflow::Drop {
            if trouble.is_some() {
                inner.put_back();
            }
            inner.shed();
        }
        wait = match trouble {
            None => Duration::ZERO,
            Some(error) if passes(&error) => {
                inner.view = None;
                Duration::from_millis(200)
            }
            Some(error) => {
                // The next call tells.
                inner.failed = Some(error);
                Duration::from_secs(1)
            }
        };
        inner.count();
    }
}

#[derive(Debug)]
struct Inner {
    client: Client,
    table: Arc<SeriesTable>,
    door: Arc<Door>,
    keys: KeyIndex,
    /// By the number of a series, its place in `nodes`, as the view says.
    owners: Vec<u32>,
    nodes: Vec<NodeId>,
    name: String,
    epoch: u64,
    settings: ProducerSettings,
    view: Option<View>,
    streams: BTreeMap<(NodeId, u64), Stream>,
    /// Rows without a stream, in their order.
    loose: Vec<RecordBatch>,
    /// Why rows were refused in this call.
    refused: Option<Error>,
    /// The series of other producers, by their number, and until when nobody asks again.
    denied: HashMap<u32, (Instant, Error)>,
    /// What stopped the task.
    failed: Option<Error>,
    /// Questions to publish that are on their way, and when the last ones went.
    hurrying: JoinSet<()>,
    hurried: Option<Instant>,
}

impl Inner {
    async fn new(client: Client, table: Arc<SeriesTable>, name: &str, settings: ProducerSettings) -> Result<Self> {
        if name.is_empty() {
            return Err(Error::invalid("a producer needs a name"));
        }
        let opened = client.shared.catalog.load(table.name()).await?;
        let spec = table.spec().await?;
        client.ensure(table.name()).await?;
        Ok(Self {
            epoch: client.shared.clock.now_us().max(1) as u64,
            keys: KeyIndex::new(&spec.identity(), spec.placement()?),
            door: Arc::new(Door {
                schema: arrow_schema(opened.metadata().current_schema())?,
                spec,
                clock: client.shared.clock.clone(),
                queue: std::sync::Mutex::default(),
                kept: std::sync::Mutex::default(),
                counts: Counts::default(),
                landed: Notify::new(),
            }),
            owners: Vec::new(),
            nodes: Vec::new(),
            client,
            table,
            name: name.into(),
            settings,
            view: None,
            streams: BTreeMap::new(),
            loose: Vec::new(),
            refused: None,
            denied: HashMap::new(),
            failed: None,
            hurrying: JoinSet::new(),
            hurried: None,
        })
    }

    fn buffered(&self) -> usize {
        let streams = self.streams.values().map(|stream| stream.bytes);
        streams.sum::<usize>() + self.loose.iter().map(size_of).sum::<usize>()
    }

    fn count(&self) {
        let counts = &self.door.counts;
        counts.buffered.store(self.buffered(), Relaxed);
        counts.behind.store(self.streams.values().map(Stream::behind).max().unwrap_or(0), Relaxed);
        counts.trouble.store(self.failed.is_some() || self.refused.is_some(), Relaxed);
        // What was on its way may have been given up, and then no answer tells of the room.
        self.has_room();
    }

    /// Put what was never sent back into the queue, before what is there. `write` can give it up there while this waits for a
    /// node, and so the oldest rows go first.
    fn put_back(&mut self) {
        // Of one key, those with a stream are older than those without.
        let streams = self.streams.values_mut().flat_map(|stream| std::iter::from_fn(|| stream.drop_unsent()));
        let mut rows: Vec<RecordBatch> = streams.map(|part| part.rows).collect();
        rows.append(&mut self.loose);
        let mut queue = self.door.queue();
        for rows in rows.into_iter().rev() {
            queue.bytes += size_of(&rows);
            queue.batches.push_front(rows);
        }
        self.door.counts.buffered.store(self.buffered(), Relaxed);
    }

    /// Give up the oldest rows until there is room, those first that are most likely safe. What is on its way stays.
    fn shed(&mut self) {
        let limit = self.settings.buffer_bytes;
        let door = self.door.clone();
        door.counts.buffered.store(self.buffered(), Relaxed);
        door.drop_copies(limit);
        let mut over = door.buffered().saturating_sub(limit);
        let mut lost = 0;
        while over > 0 && !self.loose.is_empty() {
            let rows = self.loose.remove(0);
            over = over.saturating_sub(size_of(&rows));
            lost += rows.num_rows();
        }
        while over > 0 {
            let Some(part) = self.streams.values_mut().find_map(Stream::drop_unsent) else { break };
            over = over.saturating_sub(part.bytes);
            lost += part.rows.num_rows();
        }
        door.counts.lost.fetch_add(lost as u64, Relaxed);
        door.counts.buffered.store(self.buffered(), Relaxed);
        door.drop_waiting(limit);
    }

    fn is_there(&self, goal: Goal) -> bool {
        match goal {
            Goal::Go | Goal::Ahead(_) => self.streams.values().all(|stream| stream.is_there(goal)),
            Goal::Room => self.buffered() + self.door.kept().bytes <= self.settings.buffer_bytes / 4 * 3,
            Goal::Durable => {
                let kept = self.door.kept();
                self.streams.iter().all(|(key, stream)| stream.parts.is_empty() && kept.is_empty(key))
            }
        }
    }

    /// Go on until a goal is reached.
    async fn settle(&mut self, goal: Goal) -> Result<()> {
        if let Some(error) = self.failed.take() {
            return Err(error);
        }
        let mut until = Instant::now() + self.settings.patience;
        let mut wait = Duration::from_millis(20);
        loop {
            let trouble = self.step(goal).await;
            if trouble.is_none() && self.loose.is_empty() && self.is_there(goal) {
                return self.refused.take().map_or(Ok(()), Err);
            }
            match trouble {
                Some(error) if !passes(&error) => return Err(error),
                Some(error) if Instant::now() >= until => return Err(error),
                Some(_) => {
                    self.view = None;
                    sleep(wait).await;
                    wait = (wait * 2).min(Duration::from_millis(500));
                }
                None if Instant::now() >= until => {
                    return Err(Error::Unavailable("the nodes have not published these rows yet".into()));
                }
                None => {
                    wait = Duration::from_millis(20);
                    until = until.max(Instant::now() + Duration::from_secs(1));
                    sleep(if self.loose.is_empty() { Duration::from_millis(50) } else { Duration::ZERO }).await;
                }
            }
        }
    }

    /// One round: give the rows that were written a stream, send what was not received, and learn what is durable.
    async fn step(&mut self, goal: Goal) -> Option<Error> {
        loop {
            if self.view.is_none() {
                match self.client.view(self.table.name()).await {
                    Ok(view) => {
                        self.view = Some(view);
                        self.owners.clear();
                        self.nodes.clear();
                    }
                    Err(error) => return Some(error),
                }
                if let Err(error) = self.close_ended().await {
                    return Some(error);
                }
            }
            self.take_in(goal);
            if let Err(error) = self.route() {
                return Some(error);
            }
            let trouble = self.send(goal).await;
            self.hurry(goal);
            if trouble.is_some() || goal != Goal::Go || !self.has_room() {
                return trouble;
            }
            // Set before the look into the queue, and `write` looks at it after it has put something there.
            if self.door.queue().batches.is_empty() {
                return None;
            }
        }
    }

    /// Ask the nodes to publish now, if somebody waits for it or the copies of what they have fill half of the buffer.
    fn hurry(&mut self, goal: Goal) {
        while self.hurrying.try_join_next().is_some() {}
        if self.hurried.is_some_and(|at| at.elapsed() < HURRY_EVERY) {
            return;
        }
        let kept = self.door.kept();
        // Not before they have all of it.
        let is_wanted =
            goal == Goal::Durable && self.loose.is_empty() && self.streams.values().all(|s| s.behind() == 0);
        if !is_wanted && kept.bytes <= self.settings.buffer_bytes / 2 {
            return;
        }
        for stream in self.streams.values().filter(|stream| !kept.is_empty(&stream.key())) {
            let (network, endpoint) = (self.client.shared.network.clone(), stream.endpoint.clone());
            let request = Request::Flush { table: self.table.name().into() };
            self.hurried = Some(Instant::now());
            // If this gets lost, the next one follows.
            self.hurrying.spawn(async move {
                let _ = ask(&*network, &endpoint, request, ANSWER).await;
            });
        }
    }

    /// Whether some node could get more at once.
    fn has_room(&self) -> bool {
        let room = self.streams.is_empty() || self.streams.values().any(Stream::has_room);
        self.door.counts.full.store(!room, Relaxed);
        room
    }

    /// Take rows from the queue. If nobody waits for them, only as many as go together: what stays there meanwhile goes
    /// with what comes.
    fn take_in(&mut self, goal: Goal) {
        if goal == Goal::Go && !self.has_room() {
            return;
        }
        let mut queue = self.door.queue();
        let mut bytes = 0;
        let mut taken = 0;
        while let Some(rows) = queue.batches.front() {
            let size = size_of(rows);
            if goal == Goal::Go && taken > 0 && bytes + size > TOGETHER_BYTES {
                break;
            }
            (bytes, taken) = (bytes + size, taken + 1);
            self.loose.extend(queue.batches.pop_front());
        }
        queue.bytes -= bytes;
        self.door.counts.behind.fetch_add(taken, Relaxed);
        self.door.counts.buffered.fetch_add(bytes, Relaxed);
    }

    async fn send(&mut self, goal: Goal) -> Option<Error> {
        let (client, table) = (&self.client, self.table.name());
        let (name, epoch, settings, door) = (&self.name, self.epoch, self.settings, &self.door);
        let going = self.streams.values_mut().map(|stream| async move {
            let fate = stream.go_on(client, table, name, epoch, settings, goal, door).await;
            ((stream.node.clone(), stream.instance), fate)
        });
        let mut trouble = None;
        for (key, fate) in futures_util::future::join_all(going).await {
            match fate {
                Fate::Fine => {}
                Fate::Silent(error) => trouble = Some(error),
                Fate::Over => trouble = Some(Error::Unavailable(format!("{} is starting again", key.0))),
                Fate::Refused(error, series) => {
                    if let Some(stream) = self.streams.get_mut(&key) {
                        self.loose.extend(stream.give_back(&self.door));
                    }
                    // The rows of these series go no further than `route`.
                    let until = Instant::now() + DENIED;
                    let ids = series.iter().filter_map(|series| self.keys.find(series.components()));
                    self.denied.extend(ids.map(|id| (id, (until, error.clone()))));
                }
                Fate::Moved => {
                    if let Some(stream) = self.streams.get_mut(&key) {
                        self.loose.extend(stream.give_back(&self.door));
                    }
                    trouble = Some(Error::Unavailable("some keys are moving".into()));
                }
            }
        }
        trouble
    }

    /// Take the rows back from lives that are over, except what they published.
    async fn close_ended(&mut self) -> Result<()> {
        let Some(view) = &self.view else { return Ok(()) };
        let is_over = |(node, instance): &&(NodeId, u64)| {
            view.members.get(node).is_none_or(|member| member.instance != *instance)
        };
        let over: Vec<_> = self.streams.keys().filter(is_over).cloned().collect();
        for key in over {
            let Some(stream) = self.streams.get(&key) else { continue };
            if !stream.parts.is_empty() || !self.door.kept().is_empty(&key) {
                let store = self.client.shared.store.clone();
                let found = Manifest::store(store.clone(), self.table.name(), &key.0, key.1).read().await?;
                let mut is_known = true;
                let cut = match found {
                    Some(found) if !found.body.sealed => {
                        return Err(Error::Unavailable(format!("{} has not been closed yet", key.0)));
                    }
                    Some(found) => found.body.producers.get(&self.name).copied().unwrap_or_default(),
                    None => match Manifest::fate(&store, self.table.name(), &key.0, key.1, &self.name).await? {
                        manifest::Fate::Nothing => Position::default(),
                        manifest::Fate::Upto(position) => position,
                        manifest::Fate::Unknown => {
                            is_known = false;
                            Position::default()
                        }
                    },
                };
                let cut = if cut.epoch == self.epoch { cut } else { Position::default() };
                if let Some(stream) = self.streams.get_mut(&key) {
                    let parts = std::mem::take(&mut stream.parts);
                    let mut kept = self.door.kept();
                    let copies = kept.streams.remove(&key).unwrap_or_default();
                    kept.bytes -= copies.parts.iter().map(|part| part.bytes).sum::<usize>();
                    let lost = copies.gone.iter().filter(|(seq, _)| !cut.has(*seq)).map(|(_, rows)| rows);
                    self.door.counts.lost.fetch_add(lost.sum(), Relaxed);
                    let parts = copies.parts.into_iter().chain(parts);
                    if !is_known {
                        // They were stored long ago, or never will be. To send them again could store them twice.
                        self.door.counts.forgotten.fetch_add(parts.count() as u64, Relaxed);
                        self.streams.remove(&key);
                        continue;
                    }
                    self.loose.extend(parts.filter(|part| !cut.has(part.seq)).map(|part| part.rows));
                }
            }
            self.door.kept().streams.remove(&key);
            self.streams.remove(&key);
        }
        Ok(())
    }

    /// Divide loose rows among the owners of their keys.
    fn route(&mut self) -> Result<()> {
        if self.loose.is_empty() {
            return Ok(());
        }
        let Some(view) = &self.view else { return Ok(()) };
        let map = view.map.as_ref().ok_or_else(|| Error::Unavailable("the table has no nodes yet".into()))?;
        let mut routed = Vec::<(NodeId, RecordBatch)>::new();
        self.loose = together(std::mem::take(&mut self.loose))?;
        let now = Instant::now();
        self.denied.retain(|_, (until, _)| *until > now);
        for rows in &mut self.loose {
            let mut found = self.keys.number(rows)?;
            if let Some((_, error)) = found.distinct.iter().find_map(|id| self.denied.get(id)) {
                self.refused = Some(error.clone());
                let own: BooleanArray = found.ids.iter().map(|id| Some(!self.denied.contains_key(id))).collect();
                *rows = filter_record_batch(rows, &own).map_err(|error| Error::invalid(error.to_string()))?;
                found = self.keys.number(rows)?;
            }
            for id in self.owners.len()..self.keys.len() {
                let node = map.map.lookup(self.keys.place(id as u32)).node;
                let at = self.nodes.iter().position(|known| known == node).unwrap_or_else(|| {
                    self.nodes.push(node.clone());
                    self.nodes.len() - 1
                });
                self.owners.push(at as u32);
            }
            let mut owners: Vec<u32> = found.distinct.iter().map(|&id| self.owners[id as usize]).collect();
            owners.sort_unstable();
            owners.dedup();
            if owners.is_empty() {
                continue;
            }
            if let [one] = owners.as_slice() {
                routed.push((self.nodes[*one as usize].clone(), rows.clone()));
                continue;
            }
            let mut parts: Vec<Vec<u32>> = vec![Vec::new(); self.nodes.len()];
            for (row, &id) in found.ids.iter().enumerate() {
                parts[self.owners[id as usize] as usize].push(row as u32);
            }
            for owner in owners {
                let own = UInt32Array::from(std::mem::take(&mut parts[owner as usize]));
                let own = take_record_batch(rows, &own).map_err(|error| Error::invalid(error.to_string()))?;
                routed.push((self.nodes[owner as usize].clone(), own));
            }
        }
        if let Some((gone, _)) = routed.iter().find(|(node, _)| !view.members.contains_key(node)) {
            return Err(Error::Unavailable(format!("{gone} has left")));
        }
        self.loose.clear();
        for (node, rows) in routed {
            let member = &view.members[&node];
            let key = (node.clone(), member.instance);
            let stream = self.streams.entry(key).or_insert_with(|| Stream {
                node,
                instance: member.instance,
                endpoint: member.endpoint.clone(),
                opened: false,
                next: 1,
                received: 0,
                durable: 0,
                void: 0,
                voids: 0,
                parts: VecDeque::new(),
                bytes: 0,
                sent: 0,
                flown: 0,
                // If nobody answers, most of the buffer is for rows that can still be given up.
                flight: Flight::new(WINDOW_BYTES.min(self.settings.buffer_bytes / 4)),
                taking: false,
            });
            let bytes = size_of(&rows);
            stream.parts.push_back(Part { seq: stream.next, rows, bytes });
            stream.next += 1;
            stream.bytes += bytes;
        }
        Ok(())
    }
}

/// Batches of one schema, in their order, joined to some of about the size that goes at once.
fn together(batches: Vec<RecordBatch>) -> Result<Vec<RecordBatch>> {
    let mut joined = Vec::new();
    let mut rest = batches.as_slice();
    while let Some(first) = rest.first() {
        let mut bytes = 0;
        let fits = |rows: &&RecordBatch| {
            bytes += size_of(rows);
            bytes <= TOGETHER_BYTES
        };
        let count = rest.iter().take_while(fits).count().max(1);
        joined.push(if count == 1 {
            first.clone()
        } else {
            concat_batches(first.schema_ref(), &rest[..count]).map_err(|error| Error::invalid(error.to_string()))?
        });
        rest = &rest[count..];
    }
    Ok(joined)
}

type Landed = (u64, usize, Result<Reply>);

/// What is on its way to a node.
#[derive(Debug)]
struct Flight {
    tasks: JoinSet<()>,
    batches: usize,
    bytes: usize,
    /// The most bytes.
    limit: usize,
    sender: mpsc::UnboundedSender<Landed>,
    answers: mpsc::UnboundedReceiver<Landed>,
}

impl Flight {
    fn new(limit: usize) -> Self {
        let (sender, answers) = mpsc::unbounded_channel();
        Self { tasks: JoinSet::new(), batches: 0, bytes: 0, limit, sender, answers }
    }

    fn has_room(&self) -> bool {
        self.batches == 0 || (self.batches < WINDOW && self.bytes < self.limit)
    }

    /// Send a batch in a task, so that it arrives although nobody waits for it.
    fn send(
        &mut self,
        client: &Client,
        endpoint: &str,
        (seq, bytes): (u64, usize),
        request: Request,
        door: &Arc<Door>,
    ) {
        while self.tasks.try_join_next().is_some() {}
        let (network, endpoint) = (client.shared.network.clone(), endpoint.to_owned());
        let (sender, door) = (self.sender.clone(), door.clone());
        self.tasks.spawn(async move {
            let reply = ask(&*network, &endpoint, request, ANSWER).await;
            // In this order: whoever is woken finds the answer.
            let _ = sender.send((seq, bytes, reply));
            door.landed.notify_one();
        });
        (self.batches, self.bytes) = (self.batches + 1, self.bytes + bytes);
    }

    /// The next answer. Without `wait` only one that is here.
    async fn land(&mut self, wait: bool) -> Option<(u64, Result<Reply>)> {
        let answer = match self.answers.try_recv() {
            Ok(answer) => Some(answer),
            // Each task answers in time, unless it panics.
            Err(_) if wait && self.batches > 0 => timeout(2 * ANSWER, self.answers.recv()).await.ok().flatten(),
            Err(_) => None,
        };
        let (seq, bytes, reply) = answer?;
        (self.batches, self.bytes) = (self.batches - 1, self.bytes - bytes);
        Some((seq, reply))
    }
}

impl Stream {
    /// How many batches no node has confirmed.
    fn behind(&self) -> u64 {
        self.next - 1 - self.received
    }

    /// The bytes that were never sent.
    fn unsent(&self) -> usize {
        self.parts.iter().rev().take_while(|part| part.seq > self.sent).map(|part| part.bytes).sum()
    }

    fn has_room(&self) -> bool {
        self.flight.has_room() && self.unsent() < TOGETHER_BYTES
    }

    fn is_there(&self, goal: Goal) -> bool {
        match goal {
            Goal::Go => true,
            Goal::Ahead(ahead) => self.behind() <= ahead && self.unsent() <= WINDOW_BYTES / 2,
            Goal::Room | Goal::Durable => self.behind() == 0,
        }
    }

    /// Make one batch of those that were never sent, from a place on, up to a size.
    fn join(&mut self, at: usize) {
        if self.parts.get(at).is_none_or(|part| part.seq <= self.sent) {
            return;
        }
        let mut bytes = 0;
        let fits = |part: &&Part| {
            bytes += part.bytes;
            bytes <= TOGETHER_BYTES
        };
        let count = self.parts.range(at..).take_while(fits).count();
        if count < 2 {
            return;
        }
        let rows =
            concat_batches(&self.parts[at].rows.schema(), self.parts.range(at..at + count).map(|part| &part.rows));
        // They are all of the schema of the table.
        let Ok(rows) = rows else { return };
        let bytes = size_of(&rows);
        self.bytes += bytes;
        self.bytes -= self.parts.drain(at + 1..at + count).map(|part| part.bytes).sum::<usize>();
        self.bytes -= self.parts[at].bytes;
        (self.parts[at].rows, self.parts[at].bytes) = (rows, bytes);
        let less = count as u64 - 1;
        self.parts.range_mut(at + 1..).for_each(|part| part.seq -= less);
        self.next -= less;
    }

    fn is_void(&self, seq: u64) -> bool {
        is_void(seq, self.void, self.voids)
    }

    /// The oldest batch that was never sent, if there is one. The numbers after it move up.
    fn drop_unsent(&mut self) -> Option<Part> {
        let at = self.parts.partition_point(|part| part.seq <= self.sent);
        let part = self.parts.remove(at)?;
        self.parts.range_mut(at..).for_each(|part| part.seq -= 1);
        self.next -= 1;
        self.bytes -= part.bytes;
        Some(part)
    }

    fn key(&self) -> (NodeId, u64) {
        (self.node.clone(), self.instance)
    }

    /// The rows that this node does not have and cannot get any more. They were taken back, or were never sent.
    fn give_back(&mut self, door: &Door) -> Vec<RecordBatch> {
        let parts = std::mem::take(&mut self.parts);
        let own = |part: &Part| part.seq <= self.received && !self.is_void(part.seq);
        let (own, others): (Vec<Part>, Vec<Part>) = parts.into_iter().partition(own);
        self.keep(own, door);
        self.bytes = 0;
        self.next = self.received + 1;
        others.into_iter().map(|part| part.rows).collect()
    }

    /// The node has these.
    fn keep(&self, parts: Vec<Part>, door: &Door) {
        if parts.is_empty() {
            return;
        }
        let mut kept = door.kept();
        kept.bytes += parts.iter().map(|part| part.bytes).sum::<usize>();
        kept.streams.entry(self.key()).or_default().parts.extend(parts);
        kept.stored(&self.key(), self.durable);
    }

    /// Forget what is on its way. It may arrive all the same.
    fn land(&mut self) {
        self.flight = Flight::new(self.flight.limit);
        self.flown = self.received;
    }

    #[allow(clippy::too_many_arguments)]
    async fn go_on(
        &mut self,
        client: &Client,
        table: &str,
        producer: &str,
        epoch: u64,
        settings: ProducerSettings,
        goal: Goal,
        door: &Arc<Door>,
    ) -> Fate {
        let fate = self.send(client, table, producer, epoch, settings, goal, door).await;
        if !matches!(fate, Fate::Fine) {
            self.land();
        }
        fate
    }

    #[allow(clippy::too_many_arguments)]
    async fn send(
        &mut self,
        client: &Client,
        table: &str,
        producer: &str,
        epoch: u64,
        settings: ProducerSettings,
        goal: Goal,
        door: &Arc<Door>,
    ) -> Fate {
        let (table, producer, instance) = (table.to_owned(), producer.to_owned(), self.instance);
        if !self.opened {
            let (table, producer) = (table.clone(), producer.clone());
            let request = Request::Open { table, instance, producer, epoch, take_over: settings.take_over };
            match self.ask(client, request, door).await {
                Fate::Fine => self.opened = true,
                other => return other,
            }
        }
        let append = |seq, rows| {
            let position = Position { epoch, seq, ..Position::default() };
            Request::Append { table: table.clone(), instance, producer: producer.clone(), position, rows }
        };
        if self.taking {
            return self.take_back(client, &append, door).await;
        }
        loop {
            self.flown = self.flown.max(self.received);
            while self.flight.has_room() {
                let at = self.parts.partition_point(|part| part.seq <= self.flown);
                self.join(at);
                let Some(part) = self.parts.get(at) else { break };
                let request = append(part.seq, part.rows.clone());
                self.flight.send(client, &self.endpoint, (part.seq, part.bytes), request, door);
                self.flown = part.seq;
                self.sent = self.sent.max(part.seq);
            }
            let there = self.is_there(goal);
            let Some((seq, reply)) = self.flight.land(!there).await else {
                if there {
                    break;
                }
                return Fate::Silent(odd());
            };
            match self.take(reply, door) {
                Fate::Fine => {}
                refused @ (Fate::Moved | Fate::Refused(..)) => {
                    // Whatever is on its way must not count once its rows are elsewhere.
                    self.land();
                    self.taking = true;
                    return match (self.take_back(client, &append, door).await, refused) {
                        // Unless an earlier try counted after all.
                        (Fate::Moved, refused @ Fate::Refused(..)) if self.is_void(seq) => refused,
                        (fate, _) => fate,
                    };
                }
                other => return other,
            }
        }
        if matches!(goal, Goal::Durable | Goal::Room) && !door.kept().is_empty(&self.key()) {
            return self.ask(client, Request::Progress { table, instance, producer, epoch }, door).await;
        }
        Fate::Fine
    }

    /// Take back every batch that was sent and did not count. `Moved` if the node has answered.
    async fn take_back(&mut self, client: &Client, append: &impl Fn(u64, RecordBatch) -> Request, door: &Door) -> Fate {
        if let Some(part) = self.parts.front() {
            let request = append(self.sent, part.rows.slice(0, 0));
            match self.ask(client, request, door).await {
                Fate::Fine => {}
                other => return other,
            }
        }
        self.taking = false;
        Fate::Moved
    }

    async fn ask(&mut self, client: &Client, request: Request, door: &Door) -> Fate {
        let reply = ask(&*client.shared.network, &self.endpoint, request, ANSWER).await;
        self.take(reply, door)
    }

    fn take(&mut self, reply: Result<Reply>, door: &Door) -> Fate {
        match reply {
            Ok(Reply::Progress(progress)) => self.note(progress, door),
            Ok(Reply::Refused(refused)) => Fate::Refused(Error::Claimed(refused.why), refused.series),
            Ok(_) => Fate::Silent(odd()),
            Err(Error::Moved { .. }) => Fate::Moved,
            Err(Error::Fenced(_)) => Fate::Over,
            Err(error) => Fate::Silent(error),
        }
    }

    /// What the node says of its batches.
    fn note(&mut self, progress: Progress, door: &Door) -> Fate {
        self.received = self.received.max(progress.received);
        self.durable = self.durable.max(progress.durable);
        if progress.void > self.void {
            (self.void, self.voids) = (progress.void, progress.voids);
        }
        let mut own = Vec::new();
        while self.parts.front().is_some_and(|part| part.seq <= self.received && !self.is_void(part.seq)) {
            own.extend(self.parts.pop_front());
        }
        self.bytes -= own.iter().map(|part| part.bytes).sum::<usize>();
        self.keep(own, door);
        door.kept().stored(&self.key(), self.durable);
        Fate::Fine
    }
}
