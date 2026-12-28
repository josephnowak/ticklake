//! Who follows the rows of a table, and what waits for each of them.
//!
//! There can be thousands. So a batch looks up who wants each of its series, and not the other way round, and notes only
//! which rows those are. They are copied later, without the lock of the shard. Only those are woken that get something.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use arrow_array::{RecordBatch, UInt32Array};
use arrow_select::interleave::interleave_record_batch;
use arrow_select::take::take_record_batch;
use ticklake_core::{Component, Error, Result};
use ticklake_table::{Selection, TableSpec};
use tokio::sync::Notify;
use tokio::time::Instant;

use super::{Chunk, FORGET, Ledger, Memory};
use crate::codec::Rows;

/// How often it looks for those that ask no more.
const SWEEP_EVERY: Duration = Duration::from_secs(1);

/// An answer costs a node about so much, however few rows it has.
const ANSWER: Duration = Duration::from_micros(70);
/// With many subscribers, each gets the rows of several batches at once, so that answers take no more than about half of
/// the CPU. Else they would keep the node from accepting rows. Pauses shorter than this change nothing.
const LEAST_PAUSE: Duration = Duration::from_millis(2);
/// Rows that wait for longer are copied, or a few of them would keep whole batches in memory.
const COPY_AFTER: Duration = Duration::from_secs(2);
/// Picks with fewer rows go together as one batch, if nobody else wants the same.
const FEW_ROWS: usize = 1_000;

/// Some rows of a batch, or all.
type Source = (Arc<RecordBatch>, Option<Vec<u32>>);

/// The rows of a batch for all that want the same.
#[derive(Debug)]
pub(super) struct Pick {
    /// Nothing once they are copied.
    from: Mutex<Option<Arc<Source>>>,
    /// The times that are wanted.
    bounds: Selection,
    made: OnceLock<Result<Option<Rows>>>,
    bytes: usize,
    /// Only one subscriber wants them, and they are few.
    is_small: bool,
    memory: Arc<Memory>,
}

fn arrow(error: arrow_schema::ArrowError) -> Error {
    Error::invalid(error.to_string())
}

impl Pick {
    fn new(source: Source, bounds: Selection, bytes: usize, receivers: usize, memory: &Arc<Memory>) -> Arc<Self> {
        memory.waiting.fetch_add(bytes, Relaxed);
        let is_small = receivers == 1 && source.1.as_ref().is_some_and(|own| own.len() < FEW_ROWS);
        let from = Mutex::new(Some(Arc::new(source)));
        Arc::new(Self { from, bounds, made: OnceLock::new(), bytes, is_small, memory: memory.clone() })
    }

    fn source(&self) -> Option<Arc<Source>> {
        self.from.lock().unwrap_or_else(PoisonError::into_inner).clone()
    }

    /// Whoever comes first copies them. `None` if none of them has a time that is wanted.
    pub(super) fn rows(&self, spec: &TableSpec) -> Result<Option<Rows>> {
        let make = || {
            let Some(source) = self.source() else { return Err(Error::invalid("the rows are gone")) };
            let rows = match &source.1 {
                None => (*source.0).clone(),
                Some(own) => take_record_batch(&source.0, &UInt32Array::from(own.clone())).map_err(arrow)?,
            };
            Ok(self.bounds.filter(&rows, spec)?.map(Rows::from))
        };
        let made = self.made.get_or_init(make).clone();
        self.from.lock().unwrap_or_else(PoisonError::into_inner).take();
        made
    }
}

/// All rows of some picks of one subscriber, in their order. Few rows of many batches become one, which costs less to make
/// and to send than each alone.
pub(super) fn gather(picks: &[Arc<Pick>], spec: &TableSpec) -> Result<Vec<Rows>> {
    let mut found = Vec::new();
    for run in picks.chunk_by(|one, next| one.is_small && next.is_small) {
        let sources: Option<Vec<Arc<Source>>> = run.iter().map(|pick| pick.source()).collect();
        match sources.filter(|sources| sources.len() > 1) {
            Some(sources) => {
                let own = |(at, source): (usize, &Arc<Source>)| {
                    let rows = source.1.clone().unwrap_or_default();
                    rows.into_iter().map(move |row| (at, row as usize))
                };
                let places: Vec<(usize, usize)> = sources.iter().enumerate().flat_map(own).collect();
                let batches: Vec<&RecordBatch> = sources.iter().map(|source| &*source.0).collect();
                let rows = interleave_record_batch(&batches, &places).map_err(arrow)?;
                found.extend(run[0].bounds.filter(&rows, spec)?.map(Rows::from));
            }
            // Some of them were copied already.
            None => {
                for pick in run {
                    found.extend(pick.rows(spec)?);
                }
            }
        }
    }
    Ok(found)
}

impl Drop for Pick {
    fn drop(&mut self) {
        self.memory.waiting.fetch_sub(self.bytes, Relaxed);
    }
}

#[derive(Debug)]
struct Due {
    seq: u64,
    since: Instant,
    pick: Arc<Pick>,
}

#[derive(Debug)]
struct Watch {
    group: usize,
    durable: bool,
    queue: VecDeque<Due>,
    bytes: usize,
    lost: bool,
    polled: Instant,
    /// When it got rows last.
    answered: Option<Instant>,
    /// Something came for it since the last sweep.
    is_active: bool,
    /// So many of the first that wait were given to be copied.
    copied: usize,
    wake: Arc<Notify>,
}

/// All that have the same selection.
#[derive(Debug)]
struct Group {
    selection: Selection,
    members: Vec<u64>,
    /// The series that it wants, of those that were looked at.
    series: Vec<u32>,
    /// Its times alone.
    bounds: Selection,
    /// While a batch is looked at: the rows that it wants of it.
    rows: Vec<u32>,
}

/// What waits for a subscriber.
pub(super) struct Waiting {
    pub(super) lost: bool,
    /// It gets nothing before this.
    pub(super) not_before: Option<Instant>,
    pub(super) picks: Vec<Arc<Pick>>,
}

/// What became of a batch.
#[derive(Default)]
pub(super) struct Offered {
    /// To be copied, because they may wait for long.
    pub(super) slow: Vec<Arc<Pick>>,
    /// Bytes that go out, by the start of their interval.
    pub(super) load: BTreeMap<u64, u64>,
}

// Ordered, so that a simulation does the same each time.
#[derive(Debug, Default)]
pub(super) struct Audience {
    watches: BTreeMap<u64, Watch>,
    /// By number. Those that are gone leave a place for new ones.
    groups: Vec<Option<Group>>,
    free: Vec<usize>,
    same: HashMap<Selection, usize>,
    /// By the number of a series, the groups that want it. Those that name no series are in `whole`.
    wants: Vec<Vec<usize>>,
    whole: BTreeSet<usize>,
    /// By a column of the identity and a value, the groups that may want a new series with it. Each is under its column with
    /// the fewest values.
    by_value: HashMap<(usize, Component), Vec<usize>>,
    swept: Option<Instant>,
    /// See `ANSWER`.
    pause: Duration,
}

/// The column in which a selection names the fewest values.
fn narrowest<'a>(selection: &'a Selection, identity: &[&str]) -> Option<(usize, &'a BTreeSet<Component>)> {
    let named = identity.iter().enumerate().filter_map(|(at, name)| Some((at, selection.values.get(*name)?)));
    named.min_by_key(|(_, values)| values.len())
}

impl Audience {
    pub(super) fn len(&self) -> usize {
        self.watches.len()
    }

    /// Take somebody in. `ids` are the series that it wants of the first `known` ones. A request that comes again
    /// changes nothing.
    pub(super) fn add(
        &mut self,
        token: u64,
        durable: bool,
        selection: &Selection,
        (ids, known): (&[u32], usize),
        ledger: &Ledger,
        identity: &[&str],
    ) -> bool {
        if self.watches.contains_key(&token) {
            return false;
        }
        let group = match self.same.get(selection) {
            Some(&group) => group,
            None => self.add_group(selection, (ids, known), ledger, identity),
        };
        if let Some(group) = &mut self.groups[group] {
            group.members.push(token);
        }
        let (queue, wake) = (VecDeque::new(), Arc::default());
        let watch = Watch {
            group,
            durable,
            queue,
            bytes: 0,
            lost: false,
            polled: Instant::now(),
            answered: None,
            is_active: false,
            copied: 0,
            wake,
        };
        self.watches.insert(token, watch);
        true
    }

    fn add_group(
        &mut self,
        selection: &Selection,
        (ids, known): (&[u32], usize),
        ledger: &Ledger,
        identity: &[&str],
    ) -> usize {
        let id = self.free.pop().unwrap_or(self.groups.len());
        let mut series = Vec::new();
        if let Some((column, values)) = narrowest(selection, identity) {
            for value in values {
                self.by_value.entry((column, value.clone())).or_default().push(id);
            }
            // Later ones are looked at when a batch brings them.
            series.extend(ids.iter().copied().filter(|&id| (id as usize) < self.wants.len()));
            let between = known.min(self.wants.len())..self.wants.len();
            series.extend(between.map(|id| id as u32).filter(|&id| selection.wants(identity, ledger.keys.series(id))));
            series.iter().for_each(|&series| self.wants[series as usize].push(id));
        } else {
            self.whole.insert(id);
        }
        self.same.insert(selection.clone(), id);
        let bounds = Selection { values: BTreeMap::new(), ..selection.clone() };
        let selection = selection.clone();
        let group = Some(Group { selection, members: Vec::new(), series, bounds, rows: Vec::new() });
        if id == self.groups.len() {
            self.groups.push(group);
        } else {
            self.groups[id] = group;
        }
        id
    }

    pub(super) fn remove(&mut self, token: u64, identity: &[&str]) {
        let Some(watch) = self.watches.remove(&token) else { return };
        let Some(group) = &mut self.groups[watch.group] else { return };
        group.members.retain(|member| *member != token);
        if !group.members.is_empty() {
            return;
        }
        let Some(group) = self.groups[watch.group].take() else { return };
        self.free.push(watch.group);
        self.whole.remove(&watch.group);
        self.same.remove(&group.selection);
        for series in group.series {
            self.wants[series as usize].retain(|other| *other != watch.group);
        }
        if let Some((column, values)) = narrowest(&group.selection, identity) {
            for value in values {
                let key = (column, value.clone());
                if let Some(groups) = self.by_value.get_mut(&key) {
                    groups.retain(|other| *other != watch.group);
                    if groups.is_empty() {
                        self.by_value.remove(&key);
                    }
                }
            }
        }
    }

    /// Look who wants the series that came since the last time.
    fn meet(&mut self, ledger: &Ledger, identity: &[&str]) {
        for id in self.wants.len()..ledger.keys.len() {
            let series = ledger.keys.series(id as u32);
            let mut found = Vec::new();
            for (column, value) in series.components().iter().enumerate() {
                for group in self.by_value.get(&(column, value.clone())).into_iter().flatten() {
                    if let Some(own) = &mut self.groups[*group]
                        && own.selection.wants(identity, series)
                    {
                        own.series.push(id as u32);
                        found.push(*group);
                    }
                }
            }
            self.wants.push(found);
        }
    }

    /// Forget those that ask no more, see how many get rows, and find what has waited for long.
    fn sweep(&mut self, identity: &[&str], offered: &mut Offered) {
        let quiet = self.watches.iter().filter(|(_, watch)| watch.polled.elapsed() >= FORGET);
        for token in quiet.map(|(token, _)| *token).collect::<Vec<_>>() {
            self.remove(token, identity);
        }
        let mut active = 0;
        for watch in self.watches.values_mut() {
            active += u32::from(std::mem::take(&mut watch.is_active) && !watch.durable);
            let old = watch.queue.iter().skip(watch.copied).take_while(|due| due.since.elapsed() >= COPY_AFTER);
            let before = offered.slow.len();
            offered.slow.extend(old.map(|due| due.pick.clone()));
            watch.copied += offered.slow.len() - before;
        }
        self.pause = ANSWER * active * 2 / cores();
    }

    /// Give a batch to those that want some of it. `limit` is for each, and `most` for all of the node together.
    pub(super) fn offer(
        &mut self,
        chunk: &Chunk,
        distinct: &[u32],
        ledger: &Ledger,
        identity: &[&str],
        memory: &Arc<Memory>,
        (limit, most): (usize, usize),
    ) -> Offered {
        let mut offered = Offered::default();
        if self.watches.is_empty() {
            return offered;
        }
        if self.swept.is_none_or(|at| at.elapsed() >= SWEEP_EVERY) {
            self.swept = Some(Instant::now());
            self.sweep(identity, &mut offered);
        }
        self.meet(ledger, identity);
        let (count, now) = (chunk.rows.num_rows(), Instant::now());
        if count == 0 {
            return offered;
        }
        // Each row to those that want its series, so each has its rows in their order.
        let mut found: Vec<usize> = self.whole.iter().copied().collect();
        let each = chunk.bytes / count + 1;
        for (row, &id) in (0..).zip(chunk.ids.iter()) {
            let mut receivers = 0;
            for &at in &self.wants[id as usize] {
                let Some(group) = &mut self.groups[at] else { continue };
                if group.rows.is_empty() {
                    found.push(at);
                }
                group.rows.push(row);
                receivers += group.members.len();
            }
            if receivers > 0 {
                // What goes out is work for this node as well.
                *offered.load.entry(ledger.starts[id as usize]).or_default() += (each * receivers) as u64;
            }
        }
        let whole: usize =
            self.whole.iter().filter_map(|&at| self.groups[at].as_ref()).map(|all| all.members.len()).sum();
        for id in distinct.iter().filter(|_| whole > 0) {
            let share = (chunk.bytes * whole / distinct.len()) as u64 + 1;
            *offered.load.entry(ledger.starts[*id as usize]).or_default() += share;
        }
        let batch = Arc::new(chunk.rows.clone());
        for at in found {
            let Some(group) = &mut self.groups[at] else { continue };
            let own = Some(std::mem::take(&mut group.rows)).filter(|own| !own.is_empty() && own.len() < count);
            let bytes = own.as_ref().map_or(chunk.bytes, |own| each * own.len());
            let pick = Pick::new((batch.clone(), own), group.bounds.clone(), bytes, group.members.len(), memory);
            for token in &group.members {
                let Some(watch) = self.watches.get_mut(token).filter(|watch| !watch.lost) else { continue };
                watch.bytes += bytes;
                watch.is_active = true;
                watch.queue.push_back(Due { seq: chunk.seq, since: now, pick: pick.clone() });
                if watch.bytes > limit {
                    watch.lose();
                }
                // What is not in the store yet is nothing for a durable one.
                if !watch.durable || watch.lost {
                    watch.wake.notify_waiters();
                }
            }
        }
        while memory.waiting.load(Relaxed) > most {
            let largest = self.watches.values_mut().max_by_key(|watch| watch.bytes).filter(|watch| watch.bytes > 0);
            let Some(watch) = largest else { break };
            watch.lose();
            watch.wake.notify_waiters();
        }
        offered
    }

    /// Rows for a new durable subscriber that were here before it.
    pub(super) fn put(&mut self, token: u64, seq: u64, rows: RecordBatch, bytes: usize, memory: &Arc<Memory>) {
        let Some(watch) = self.watches.get_mut(&token) else { return };
        watch.bytes += bytes;
        watch.queue.push_back(Due {
            seq,
            since: Instant::now(),
            pick: Pick::new((Arc::new(rows), None), Selection::default(), bytes, 1, memory),
        });
    }

    pub(super) fn is_durable(&self, token: u64) -> bool {
        self.watches.get(&token).is_some_and(|watch| watch.durable)
    }

    /// What tells that something came for a subscriber.
    pub(super) fn wake_of(&self, token: u64) -> Option<Arc<Notify>> {
        self.watches.get(&token).map(|watch| watch.wake.clone())
    }

    /// What waits for a subscriber up to the batch `upto`. It has all up to `after`, which then goes.
    pub(super) fn waiting(&mut self, token: u64, after: u64, upto: u64) -> Option<Waiting> {
        let watch = self.watches.get_mut(&token)?;
        watch.polled = Instant::now();
        while let Some(due) = watch.queue.pop_front_if(|due| due.seq <= after) {
            watch.bytes -= due.pick.bytes;
            watch.copied = watch.copied.saturating_sub(1);
        }
        let not_before = watch.answered.filter(|_| self.pause >= LEAST_PAUSE).map(|at| at + self.pause);
        let picks = watch.queue.iter().take_while(|due| due.seq <= upto).map(|due| due.pick.clone());
        Some(Waiting { lost: watch.lost, not_before, picks: picks.collect() })
    }

    /// A subscriber gets rows now.
    pub(super) fn answered(&mut self, token: u64) {
        if let Some(watch) = self.watches.get_mut(&token) {
            watch.answered = Some(Instant::now());
        }
    }

    /// Everything until some batch is in the store now.
    pub(super) fn wake_durable(&self) {
        self.watches.values().filter(|watch| watch.durable).for_each(|watch| watch.wake.notify_waiters());
    }

    /// This life has ended.
    pub(super) fn wake_all(&self) {
        self.watches.values().for_each(|watch| watch.wake.notify_waiters());
    }
}

impl Watch {
    /// It has missed something, and reads the table again.
    fn lose(&mut self) {
        self.lost = true;
        self.queue.clear();
        (self.bytes, self.copied) = (0, 0);
    }
}

fn cores() -> u32 {
    static CORES: OnceLock<u32> = OnceLock::new();
    *CORES.get_or_init(|| std::thread::available_parallelism().map_or(1, |cores| cores.get() as u32))
}
