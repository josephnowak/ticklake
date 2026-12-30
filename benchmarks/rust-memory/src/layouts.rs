//! Ways to keep the rows of a table that are not published yet.
//!
//! A row is a key and five values of 64 bits: the time, and four numbers. All give the same rows for the same question.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::{Arc, Mutex, OnceLock, RwLock};

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, TimestampMicrosecondType};
use arrow_array::{ArrayRef, Float64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use arrow_buffer::{Buffer, ScalarBuffer};
use arrow_select::concat::concat_batches;
use ticklake::table::ByKey;

pub const WIDTH: usize = 5;
pub const NAMES: [&str; 6] = ["symbol", "time", "bid", "ask", "bid_size", "ask_size"];
type Lanes = [Vec<u64>; WIDTH];

/// The column by which keys are clustered, if there is one. It is the last, so that the others keep their places.
pub const CLUSTER: &str = "underlying";

/// The names of the keys, by their numbers.
pub struct Names {
    names: Vec<String>,
    /// Of each key, or nothing if the table has no clusters.
    clusters: Vec<String>,
    /// The keys by cluster and name. It changes only when a key is new, and all saves use it as it is.
    order: Vec<u32>,
}

pub type Keys = Arc<Names>;

impl Names {
    pub fn new(names: Vec<String>, clusters: Vec<String>) -> Self {
        let mut order: Vec<u32> = (0..names.len() as u32).collect();
        order.sort_unstable_by_key(|&id| (clusters.get(id as usize), &names[id as usize]));
        Self { names, clusters, order }
    }
}

impl std::ops::Deref for Names {
    type Target = [String];
    fn deref(&self) -> &[String] {
        &self.names
    }
}

#[derive(Clone)]
pub struct Input {
    pub rows: RecordBatch,
    pub ids: Arc<Vec<u32>>,
}

pub fn lanes(rows: &RecordBatch) -> [&[u64]; WIDTH] {
    std::array::from_fn(|at| {
        let column = rows.column(at + 1);
        match at {
            0 => column.as_primitive::<TimestampMicrosecondType>().values().inner().typed_data::<u64>(),
            _ => column.as_primitive::<Float64Type>().values().inner().typed_data::<u64>(),
        }
    })
}

fn with_room(rows: usize) -> Lanes {
    std::array::from_fn(|_| Vec::with_capacity(rows))
}

/// Rows as whoever asked gets them.
fn table(keys: &Keys, ids: impl Iterator<Item = u32>, lanes: Lanes) -> RecordBatch {
    let ids: Vec<u32> = ids.collect();
    let names: ArrayRef = Arc::new(StringArray::from_iter_values(ids.iter().map(|&id| keys[id as usize].as_str())));
    let mut columns = vec![(NAMES[0], names)];
    for (at, lane) in lanes.into_iter().enumerate() {
        let (rows, buffer) = (lane.len(), Buffer::from_vec(lane));
        let column: ArrayRef = if at == 0 {
            Arc::new(TimestampMicrosecondArray::new(ScalarBuffer::new(buffer, 0, rows), None))
        } else {
            Arc::new(Float64Array::new(ScalarBuffer::new(buffer, 0, rows), None))
        };
        columns.push((NAMES[at + 1], column));
    }
    if !keys.clusters.is_empty() {
        let clusters = ids.iter().map(|&id| keys.clusters[id as usize].as_str());
        columns.push((CLUSTER, Arc::new(StringArray::from_iter_values(clusters))));
    }
    RecordBatch::try_from_iter(columns).unwrap()
}

/// The rows of each key together, in the order in which they came: each key with its first place, and the rows.
fn by_key(ids: &[u32], keys: usize) -> (Vec<(u32, u32)>, Vec<u32>) {
    let mut next = vec![0u32; keys];
    ids.iter().for_each(|&id| next[id as usize] += 1);
    let (mut start, mut starts) = (0, Vec::new());
    for (id, next) in next.iter_mut().enumerate().filter(|(_, count)| **count > 0) {
        starts.push((id as u32, start));
        start += std::mem::replace(next, start);
    }
    let mut rows = vec![0; ids.len()];
    for (row, &id) in ids.iter().enumerate() {
        rows[next[id as usize] as usize] = row as u32;
        next[id as usize] += 1;
    }
    (starts, rows)
}

/// The numbers of all keys, in the order of their names.
fn in_order(keys: &Keys) -> Vec<u32> {
    keys.order.clone()
}

/// All rows by key and time, as a file has them. `time` and `gather` find a row by its number.
fn sorted(
    keys: &Keys,
    ids: &[u32],
    time: impl Fn(u32) -> i64,
    gather: impl Fn(&[u32], usize, &mut Vec<u64>),
) -> RecordBatch {
    let (starts, mut rows) = by_key(ids, keys.len());
    let mut spans = vec![(0u32, 0u32); keys.len()];
    for (at, &(id, start)) in starts.iter().enumerate() {
        let end = starts.get(at + 1).map_or(rows.len() as u32, |next| next.1);
        spans[id as usize] = (start, end);
        let own = &mut rows[start as usize..end as usize];
        if !own.is_sorted_by_key(|&row| time(row)) {
            own.sort_by_key(|&row| time(row));
        }
    }
    let mut order = Vec::with_capacity(rows.len());
    let mut names = Vec::with_capacity(rows.len());
    for id in in_order(keys) {
        let (start, end) = spans[id as usize];
        order.extend_from_slice(&rows[start as usize..end as usize]);
        names.resize(order.len(), id);
    }
    let lanes = std::array::from_fn(|at| {
        let mut lane = Vec::with_capacity(order.len());
        gather(&order, at, &mut lane);
        lane
    });
    table(keys, names.into_iter(), lanes)
}

pub trait Layout: Send + Sync {
    /// Batches come one after another: the number of each is one more than the last.
    fn append(&self, rows: Input);
    /// The rows of a key from a time on, in the order in which they came.
    fn of_key(&self, id: u32, from: i64) -> RecordBatch;
    fn of_keys(&self, ids: &[u32]) -> RecordBatch;
    /// The newest row of each.
    fn last(&self, ids: &[u32]) -> RecordBatch;
    /// Everything by key and time, ready to be written to a file.
    fn publish(&self) -> RecordBatch;
    /// Some keys that are side by side, in the order of a file, if they are kept so: one of `parts` of about the same size.
    fn group(&self, _part: usize, _parts: usize) -> Option<RecordBatch> {
        None
    }
    /// Whether `group` has them.
    fn is_in_order(&self) -> bool {
        false
    }
    /// Everything in any order, for a writer of files that sorts by itself. As cheap as it goes.
    fn rows(&self) -> RecordBatch {
        self.publish()
    }
}

/// The newest row of each key: its time, and where it is.
struct Newest(Vec<(i64, u64, u32)>);

impl Newest {
    fn new(keys: usize) -> Self {
        Self(vec![(i64::MIN, 0, 0); keys])
    }

    fn see(&mut self, place: impl Fn(usize) -> (u64, u32), ids: &[u32], times: &[u64]) {
        for (row, (&id, &time)) in ids.iter().zip(times).enumerate() {
            let held = &mut self.0[id as usize];
            if time as i64 >= held.0 {
                let (seq, row) = place(row);
                *held = (time as i64, seq, row);
            }
        }
    }
}

// The list of batches, as it is today, and with a step that joins them.

#[derive(Clone, Copy, PartialEq)]
pub enum Join {
    Never,
    /// 64 of them become one, whose rows stay in their order, with an index by key.
    Plain,
    /// The same, with the rows of each key together and in the order of time.
    Sorted,
}

const TOGETHER: usize = 64;

#[derive(Clone)]
struct Chunk {
    /// Of the last batch in it.
    seq: u64,
    level: u8,
    rows: RecordBatch,
    ids: Arc<Vec<u32>>,
    index: Arc<OnceLock<ByKey>>,
    parts: Arc<Vec<(u64, u32)>>,
    /// If it is sorted, the first row of each key.
    spans: Arc<Vec<(u32, u32)>>,
}

impl Chunk {
    fn span(&self, id: u32) -> std::ops::Range<usize> {
        let Ok(at) = self.spans.binary_search_by_key(&id, |(id, _)| *id) else { return 0..0 };
        let end = self.spans.get(at + 1).map_or(self.ids.len(), |next| next.1 as usize);
        self.spans[at].1 as usize..end
    }
}

struct Pending {
    next: u64,
    chunks: Vec<Chunk>,
    newest: Newest,
}

pub struct Batches {
    keys: Keys,
    join: Join,
    state: Mutex<Pending>,
}

impl Batches {
    pub fn new(keys: &Keys, join: Join) -> Self {
        let state = Pending { next: 1, chunks: Vec::new(), newest: Newest::new(keys.len()) };
        Self { keys: keys.clone(), join, state: Mutex::new(state) }
    }

    fn joined(&self, chunks: &[Chunk]) -> Chunk {
        let rows = concat_batches(chunks[0].rows.schema_ref(), chunks.iter().map(|chunk| &chunk.rows)).unwrap();
        let ids: Vec<u32> = chunks.iter().flat_map(|chunk| chunk.ids.iter().copied()).collect();
        let (seq, level) = (chunks[chunks.len() - 1].seq, chunks[0].level + 1);
        let whole = Chunk {
            seq,
            level,
            rows,
            ids: Arc::default(),
            index: Arc::default(),
            parts: Arc::default(),
            spans: Arc::default(),
        };
        if self.join == Join::Plain {
            let (mut parts, mut start) = (Vec::new(), 0);
            for chunk in chunks {
                if chunk.parts.is_empty() {
                    parts.push((chunk.seq, start));
                } else {
                    parts.extend(chunk.parts.iter().map(|(seq, at)| (*seq, at + start)));
                }
                start += chunk.ids.len() as u32;
            }
            let index = Arc::new(OnceLock::from(ByKey::new(&ids)));
            return Chunk { ids: Arc::new(ids), index, parts: Arc::new(parts), ..whole };
        }
        let (spans, mut order) = by_key(&ids, self.keys.len());
        let from = lanes(&whole.rows);
        for (at, &(_, start)) in spans.iter().enumerate() {
            let end = spans.get(at + 1).map_or(order.len(), |next| next.1 as usize);
            let own = &mut order[start as usize..end];
            if !own.is_sorted_by_key(|&row| from[0][row as usize] as i64) {
                own.sort_by_key(|&row| from[0][row as usize] as i64);
            }
        }
        let sorted = std::array::from_fn(|at| order.iter().map(|&row| from[at][row as usize]).collect());
        let ids: Vec<u32> = order.iter().map(|&row| ids[row as usize]).collect();
        let rows = table(&self.keys, ids.iter().copied(), sorted);
        Chunk { rows, ids: Arc::new(ids), spans: Arc::new(spans), ..whole }
    }

    fn chunks(&self) -> Vec<Chunk> {
        self.state.lock().unwrap().chunks.clone()
    }
}

impl Layout for Batches {
    fn append(&self, Input { rows, ids }: Input) {
        let mut state = self.state.lock().unwrap();
        let state = &mut *state;
        let seq = state.next;
        state.next += 1;
        state.newest.see(|row| (seq, row as u32), &ids, lanes(&rows)[0]);
        let (index, parts, spans) = Default::default();
        state.chunks.push(Chunk { seq, level: 0, rows, ids, index, parts, spans });
        while self.join != Join::Never {
            let level = state.chunks[state.chunks.len() - 1].level;
            let same = state.chunks.iter().rev().take(TOGETHER).take_while(|chunk| chunk.level == level).count();
            if same < TOGETHER {
                break;
            }
            let at = state.chunks.len() - TOGETHER;
            let whole = self.joined(&state.chunks[at..]);
            state.chunks.truncate(at);
            state.chunks.push(whole);
        }
    }

    fn of_key(&self, id: u32, from: i64) -> RecordBatch {
        let mut found = with_room(0);
        for chunk in self.chunks() {
            let values = lanes(&chunk.rows);
            let mut take = |row: usize| {
                if values[0][row] as i64 >= from {
                    (0..WIDTH).for_each(|at| found[at].push(values[at][row]));
                }
            };
            if !chunk.spans.is_empty() {
                chunk.span(id).for_each(take);
            } else if let Some(index) = chunk.index.get() {
                index.rows(id).iter().for_each(|&row| take(row as usize));
            } else if chunk.ids.len() <= 100_000 {
                chunk.ids.iter().enumerate().filter(|(_, own)| **own == id).for_each(|(row, _)| take(row));
            } else {
                let index = chunk.index.get_or_init(|| ByKey::new(&chunk.ids));
                index.rows(id).iter().for_each(|&row| take(row as usize));
            }
        }
        let rows = found[0].len();
        table(&self.keys, std::iter::repeat_n(id, rows), found)
    }

    fn of_keys(&self, ids: &[u32]) -> RecordBatch {
        let mut mask = vec![false; self.keys.len()];
        ids.iter().for_each(|&id| mask[id as usize] = true);
        let (mut found, mut names) = (with_room(0), Vec::new());
        for chunk in self.chunks() {
            let values = lanes(&chunk.rows);
            let mut take = |row: usize| {
                names.push(chunk.ids[row]);
                (0..WIDTH).for_each(|at| found[at].push(values[at][row]));
            };
            if !chunk.spans.is_empty() {
                ids.iter().for_each(|&id| chunk.span(id).for_each(&mut take));
            } else if chunk.ids.len() < 64 || ids.len() * 16 > chunk.ids.len() {
                let own = chunk.ids.iter().enumerate().filter(|(_, id)| mask[**id as usize]);
                own.for_each(|(row, _)| take(row));
            } else {
                let index = chunk.index.get_or_init(|| ByKey::new(&chunk.ids));
                ids.iter().for_each(|&id| index.rows(id).iter().for_each(|&row| take(row as usize)));
            }
        }
        table(&self.keys, names.into_iter(), found)
    }

    fn last(&self, ids: &[u32]) -> RecordBatch {
        let (chunks, held): (Vec<Chunk>, Vec<_>) = {
            let state = self.state.lock().unwrap();
            (state.chunks.clone(), ids.iter().map(|&id| (id, state.newest.0[id as usize])).collect())
        };
        let (mut found, mut names) = (with_room(ids.len()), Vec::with_capacity(ids.len()));
        for (id, (_, seq, row)) in held.into_iter().filter(|held| held.1.1 > 0) {
            let chunk = &chunks[chunks.partition_point(|chunk| chunk.seq < seq)];
            let row = if !chunk.spans.is_empty() {
                chunk.span(id).end - 1
            } else if chunk.parts.is_empty() {
                row as usize
            } else {
                let part = chunk.parts.binary_search_by_key(&seq, |(seq, _)| *seq).unwrap();
                (chunk.parts[part].1 + row) as usize
            };
            let values = lanes(&chunk.rows);
            names.push(id);
            (0..WIDTH).for_each(|at| found[at].push(values[at][row]));
        }
        table(&self.keys, names.into_iter(), found)
    }

    fn publish(&self) -> RecordBatch {
        let chunks = self.chunks();
        let rows = concat_batches(chunks[0].rows.schema_ref(), chunks.iter().map(|chunk| &chunk.rows)).unwrap();
        let ids: Vec<u32> = chunks.iter().flat_map(|chunk| chunk.ids.iter().copied()).collect();
        let from = lanes(&rows);
        let gather = |rows: &[u32], at: usize, to: &mut Vec<u64>| to.extend(rows.iter().map(|&r| from[at][r as usize]));
        sorted(&self.keys, &ids, |row| from[0][row as usize] as i64, gather)
    }

    fn rows(&self) -> RecordBatch {
        let chunks = self.chunks();
        concat_batches(chunks[0].rows.schema_ref(), chunks.iter().map(|chunk| &chunk.rows)).unwrap()
    }
}

// One table to which every batch is copied, in blocks that never move, with the row before of the same key.

const BLOCK: usize = 1 << 16;
const NONE: u32 = u32::MAX;

struct Block {
    lanes: Lanes,
    ids: Vec<u32>,
    before: Vec<u32>,
}

struct Whole {
    blocks: Vec<Block>,
    heads: Vec<u32>,
    newest: Newest,
}

impl Whole {
    fn value(&self, row: u32, at: usize) -> u64 {
        self.blocks[row as usize / BLOCK].lanes[at][row as usize % BLOCK]
    }

    fn rows_of(&self, id: u32, from: i64, to: &mut Vec<u32>) {
        let (first, mut row) = (to.len(), self.heads[id as usize]);
        while row != NONE {
            let block = &self.blocks[row as usize / BLOCK];
            if block.lanes[0][row as usize % BLOCK] as i64 >= from {
                to.push(row);
            }
            row = block.before[row as usize % BLOCK];
        }
        to[first..].reverse();
    }

    fn take(&self, keys: &Keys, rows: &[u32]) -> RecordBatch {
        let names = rows.iter().map(|&row| self.blocks[row as usize / BLOCK].ids[row as usize % BLOCK]);
        table(keys, names, std::array::from_fn(|at| rows.iter().map(|&row| self.value(row, at)).collect()))
    }
}

pub struct One {
    keys: Keys,
    state: RwLock<Whole>,
}

impl One {
    pub fn new(keys: &Keys) -> Self {
        let whole = Whole { blocks: Vec::new(), heads: vec![NONE; keys.len()], newest: Newest::new(keys.len()) };
        Self { keys: keys.clone(), state: RwLock::new(whole) }
    }
}

impl Layout for One {
    fn append(&self, Input { rows, ids }: Input) {
        let from = lanes(&rows);
        let mut state = self.state.write().unwrap();
        let state = &mut *state;
        let mut done = 0;
        while done < ids.len() {
            if state.blocks.last().is_none_or(|block| block.ids.len() == BLOCK) {
                let numbers = || Vec::with_capacity(BLOCK);
                state.blocks.push(Block { lanes: with_room(BLOCK), ids: numbers(), before: numbers() });
            }
            let first = (state.blocks.len() - 1) * BLOCK;
            let block = state.blocks.last_mut().unwrap();
            let start = block.ids.len();
            let end = ids.len().min(done + BLOCK - start);
            (0..WIDTH).for_each(|at| block.lanes[at].extend_from_slice(&from[at][done..end]));
            block.ids.extend_from_slice(&ids[done..end]);
            for (row, &id) in ids[done..end].iter().enumerate() {
                block.before.push(std::mem::replace(&mut state.heads[id as usize], (first + start + row) as u32));
            }
            state.newest.see(|row| (1, (first + start + row) as u32), &ids[done..end], &from[0][done..end]);
            done = end;
        }
    }

    fn of_key(&self, id: u32, from: i64) -> RecordBatch {
        let (state, mut rows) = (self.state.read().unwrap(), Vec::new());
        state.rows_of(id, from, &mut rows);
        state.take(&self.keys, &rows)
    }

    fn of_keys(&self, ids: &[u32]) -> RecordBatch {
        let (state, mut rows) = (self.state.read().unwrap(), Vec::new());
        ids.iter().for_each(|&id| state.rows_of(id, i64::MIN, &mut rows));
        state.take(&self.keys, &rows)
    }

    fn last(&self, ids: &[u32]) -> RecordBatch {
        let state = self.state.read().unwrap();
        let held = ids.iter().map(|&id| state.newest.0[id as usize]).filter(|held| held.1 > 0);
        state.take(&self.keys, &held.map(|held| held.2).collect::<Vec<_>>())
    }

    fn publish(&self) -> RecordBatch {
        let state = self.state.read().unwrap();
        let ids: Vec<u32> = state.blocks.iter().flat_map(|block| block.ids.iter().copied()).collect();
        let gather =
            |rows: &[u32], at: usize, to: &mut Vec<u64>| to.extend(rows.iter().map(|&row| state.value(row, at)));
        sorted(&self.keys, &ids, |row| state.value(row, 0) as i64, gather)
    }

    fn rows(&self) -> RecordBatch {
        let state = self.state.read().unwrap();
        let lane = |at: usize| state.blocks.iter().flat_map(|block| block.lanes[at].iter().copied()).collect();
        // An array of texts wants to know how many come.
        let ids: Vec<u32> = state.blocks.iter().flat_map(|block| block.ids.iter().copied()).collect();
        table(&self.keys, ids.into_iter(), std::array::from_fn(lane))
    }
}

// The rows of each key by themselves.

/// How those of one key are kept.
pub trait Own: Default + Send + Sync {
    fn push(&mut self, row: [u64; WIDTH]);
    fn len(&self) -> usize;
    fn time(&self, row: usize) -> i64;
    fn row(&self, row: usize) -> [u64; WIDTH];
    fn copy(&self, to: &mut Lanes);
}

#[derive(Default)]
pub struct ByColumn(Lanes);

impl Own for ByColumn {
    fn push(&mut self, row: [u64; WIDTH]) {
        self.0.iter_mut().zip(row).for_each(|(lane, value)| lane.push(value));
    }
    fn len(&self) -> usize {
        self.0[0].len()
    }
    fn time(&self, row: usize) -> i64 {
        self.0[0][row] as i64
    }
    fn row(&self, row: usize) -> [u64; WIDTH] {
        std::array::from_fn(|at| self.0[at][row])
    }
    fn copy(&self, to: &mut Lanes) {
        self.0.iter().zip(to).for_each(|(lane, to)| to.extend_from_slice(lane));
    }
}

#[derive(Default)]
pub struct ByRow(Vec<[u64; WIDTH]>);

impl Own for ByRow {
    fn push(&mut self, row: [u64; WIDTH]) {
        self.0.push(row);
    }
    fn len(&self) -> usize {
        self.0.len()
    }
    fn time(&self, row: usize) -> i64 {
        self.0[row][0] as i64
    }
    fn row(&self, row: usize) -> [u64; WIDTH] {
        self.0[row]
    }
    fn copy(&self, to: &mut Lanes) {
        to.iter_mut().enumerate().for_each(|(at, to)| to.extend(self.0.iter().map(|row| row[at])));
    }
}

#[derive(Default)]
struct OfKey<O> {
    rows: O,
    newest: u32,
    is_late: bool,
}

pub struct PerKey<O> {
    keys: Keys,
    /// A key is in the one that the rest of its number says. The numbers are those of the first row of each key, so the keys
    /// of a producer are in all of them.
    groups: Vec<RwLock<Vec<OfKey<O>>>>,
    /// Which keys of the order go to each part, for a number of parts. Nothing is added once somebody asked.
    plans: Mutex<HashMap<usize, Arc<Vec<Range<usize>>>>>,
}

impl<O: Own> PerKey<O> {
    pub fn new(keys: &Keys, groups: usize) -> Self {
        let own = keys.len().div_ceil(groups);
        let group = |_| RwLock::new((0..own).map(|_| OfKey::default()).collect());
        Self { keys: keys.clone(), groups: (0..groups).map(group).collect(), plans: Mutex::default() }
    }

    /// The rows of some keys that are side by side, in the order of a file: one of `parts` that have about as many rows.
    pub fn part(&self, part: usize, parts: usize) -> RecordBatch {
        let plan = self.plans.lock().unwrap().entry(parts).or_insert_with(|| Arc::new(self.plan(parts))).clone();
        let own = &self.keys.order[plan[part].clone()];
        let rows = own.iter().map(|&id| self.with(id, |own| own.rows.len())).sum();
        let (mut found, mut names) = (with_room(rows), Vec::with_capacity(rows));
        for &id in own {
            self.with(id, |own| own.copy(&mut found));
            names.resize(found[0].len(), id);
        }
        table(&self.keys, names.into_iter(), found)
    }

    fn plan(&self, parts: usize) -> Vec<Range<usize>> {
        let sizes: Vec<usize> = self.keys.order.iter().map(|&id| self.with(id, |own| own.rows.len())).collect();
        let whole = sizes.iter().sum::<usize>().max(1);
        let (mut plan, mut start, mut before) = (Vec::with_capacity(parts), 0, 0);
        for part in 1..=parts {
            let mut end = start;
            while end < sizes.len() && (part == parts || before * parts < whole * part) {
                before += sizes[end];
                end += 1;
            }
            plan.push(start..end);
            start = end;
        }
        plan
    }

    fn with<R>(&self, id: u32, act: impl FnOnce(&OfKey<O>) -> R) -> R {
        let (at, groups) = (id as usize, self.groups.len());
        act(&self.groups[at % groups].read().unwrap()[at / groups])
    }
}

impl<O: Own> OfKey<O> {
    /// The rows in the order of time. They came so, but for a key of which some were late.
    fn copy(&self, to: &mut Lanes) {
        if !self.is_late {
            return self.rows.copy(to);
        }
        let mut order: Vec<u32> = (0..self.rows.len() as u32).collect();
        order.sort_by_key(|&row| self.rows.time(row as usize));
        for row in order {
            to.iter_mut().zip(self.rows.row(row as usize)).for_each(|(lane, value)| lane.push(value));
        }
    }

    fn add(&mut self, row: [u64; WIDTH]) {
        let time = row[0] as i64;
        let at = self.rows.len();
        if at == 0 || time >= self.rows.time(self.newest as usize) {
            self.newest = at as u32;
        } else {
            self.is_late = true;
        }
        self.rows.push(row);
    }
}

impl<O: Own> Layout for PerKey<O> {
    fn append(&self, Input { rows, ids }: Input) {
        let (from, groups) = (lanes(&rows), self.groups.len());
        let row = |row: usize| -> [u64; WIDTH] { std::array::from_fn(|at| from[at][row]) };
        if groups == 1 {
            let mut group = self.groups[0].write().unwrap();
            ids.iter().enumerate().for_each(|(at, &id)| group[id as usize].add(row(at)));
            return;
        }
        if ids.len() == 1 || ids.iter().all(|id| *id == ids[0]) {
            let mut group = self.groups[ids[0] as usize % groups].write().unwrap();
            let own = &mut group[ids[0] as usize / groups];
            (0..ids.len()).for_each(|at| own.add(row(at)));
            return;
        }
        if groups > ids.len() {
            // Most rows are of another lock than the one before, so each takes its own.
            for (at, &id) in ids.iter().enumerate() {
                self.groups[id as usize % groups].write().unwrap()[id as usize / groups].add(row(at));
            }
            return;
        }
        // The rows of each lock together, in the order in which they came.
        let mut ends = vec![0u32; groups + 1];
        ids.iter().for_each(|&id| ends[id as usize % groups + 1] += 1);
        (0..groups).for_each(|at| ends[at + 1] += ends[at]);
        let mut rows = vec![0u32; ids.len()];
        for (at, &id) in ids.iter().enumerate() {
            let next = &mut ends[id as usize % groups];
            rows[*next as usize] = at as u32;
            *next += 1;
        }
        let mut start = 0;
        for (group, &end) in self.groups.iter().zip(&ends) {
            let own = &rows[start as usize..end as usize];
            start = end;
            if own.is_empty() {
                continue;
            }
            let mut group = group.write().unwrap();
            own.iter().for_each(|&at| group[ids[at as usize] as usize / groups].add(row(at as usize)));
        }
    }

    fn of_key(&self, id: u32, from: i64) -> RecordBatch {
        let found = self.with(id, |own| {
            let mut found = with_room(if from == i64::MIN { own.rows.len() } else { 0 });
            if from == i64::MIN {
                own.rows.copy(&mut found);
                return found;
            }
            // In the order of time, unless one came late.
            let mut first = own.rows.len();
            while first > 0 && (own.is_late || own.rows.time(first - 1) >= from) {
                first -= 1;
            }
            for row in (first..own.rows.len()).filter(|&row| own.rows.time(row) >= from) {
                found.iter_mut().zip(own.rows.row(row)).for_each(|(lane, value)| lane.push(value));
            }
            found
        });
        let rows = found[0].len();
        table(&self.keys, std::iter::repeat_n(id, rows), found)
    }

    fn group(&self, part: usize, parts: usize) -> Option<RecordBatch> {
        Some(self.part(part, parts))
    }

    fn is_in_order(&self) -> bool {
        true
    }

    fn of_keys(&self, ids: &[u32]) -> RecordBatch {
        let (mut found, mut names) = (with_room(0), Vec::new());
        for &id in ids {
            self.with(id, |own| own.rows.copy(&mut found));
            names.resize(found[0].len(), id);
        }
        table(&self.keys, names.into_iter(), found)
    }

    fn last(&self, ids: &[u32]) -> RecordBatch {
        let (mut found, mut names) = (with_room(ids.len()), Vec::with_capacity(ids.len()));
        for &id in ids {
            let row = self.with(id, |own| (own.rows.len() > 0).then(|| own.rows.row(own.newest as usize)));
            let Some(row) = row else { continue };
            names.push(id);
            found.iter_mut().zip(row).for_each(|(lane, value)| lane.push(value));
        }
        table(&self.keys, names.into_iter(), found)
    }

    fn publish(&self) -> RecordBatch {
        let groups: Vec<_> = self.groups.iter().map(|group| group.read().unwrap()).collect();
        let own = |id: u32| &groups[id as usize % groups.len()][id as usize / groups.len()];
        let rows = (0..self.keys.len() as u32).map(|id| own(id).rows.len()).sum();
        let (mut found, mut names) = (with_room(rows), Vec::with_capacity(rows));
        for id in in_order(&self.keys) {
            let own = own(id);
            own.copy(&mut found);
            names.resize(found[0].len(), id);
        }
        table(&self.keys, names.into_iter(), found)
    }
}

pub const LAYOUTS: [&str; 8] =
    ["batches", "batches+join", "batches+sort", "one", "keys/column", "keys/column/16", "keys/row", "keys/row/16"];

pub fn layout(name: &str, keys: &Keys) -> Arc<dyn Layout> {
    match name {
        "batches" => Arc::new(Batches::new(keys, Join::Never)),
        "batches+join" => Arc::new(Batches::new(keys, Join::Plain)),
        "batches+sort" => Arc::new(Batches::new(keys, Join::Sorted)),
        "one" => Arc::new(One::new(keys)),
        "keys/column" => Arc::new(PerKey::<ByColumn>::new(keys, 1)),
        "keys/column/16" => Arc::new(PerKey::<ByColumn>::new(keys, 16)),
        "keys/row" => Arc::new(PerKey::<ByRow>::new(keys, 1)),
        "keys/row/16" => Arc::new(PerKey::<ByRow>::new(keys, 16)),
        "keys/row/each" => Arc::new(PerKey::<ByRow>::new(keys, keys.len())),
        _ if name.starts_with("keys/row/") => {
            Arc::new(PerKey::<ByRow>::new(keys, name.rsplit('/').next().unwrap().parse().unwrap()))
        }
        _ => panic!("no layout {name}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::known;
    use crate::live::Frames;

    /// A file has the same rows in the same order, whatever they were kept in.
    #[test]
    fn parts_are_in_the_order_of_a_sort() {
        // SAFETY: this is the only test, and it has no other thread yet.
        unsafe {
            std::env::set_var("KEYS", "600");
            std::env::set_var("CLUSTERS", "17");
            std::env::set_var("LATE", "20");
        }
        let (mut index, keys) = known(*crate::live::KEYS);
        let frames = Frames::new(1, 100);
        let made = ["batches", "one", "keys/row", "keys/row/16", "keys/row/64", "keys/row/each", "keys/column"]
            .map(|name| layout(name, &keys));
        for at in 0..700 {
            let rows = frames.get(at);
            let ids = Arc::new(index.number(&rows).unwrap().ids);
            made.iter().for_each(|layout| layout.append(Input { rows: rows.clone(), ids: ids.clone() }));
        }
        let wanted = made[0].publish();
        assert_eq!((wanted.num_rows(), wanted.num_columns()), (70_000, 7));
        for layout in &made[1..] {
            assert_eq!(layout.publish(), wanted);
            assert_eq!(layout.rows().num_rows(), 70_000);
        }
        for parts in [1, 7, 82, 700] {
            for layout in made.iter().filter(|layout| layout.is_in_order()) {
                let all: Vec<_> = (0..parts).map(|part| layout.group(part, parts).unwrap()).collect();
                assert_eq!(concat_batches(&wanted.schema(), &all).unwrap(), wanted);
            }
        }
    }
}
