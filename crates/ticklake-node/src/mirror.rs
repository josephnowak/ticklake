//! The newest rows of some series in the memory of this process, kept up to date by a task.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use arrow_select::interleave::interleave_record_batch;
use ticklake_core::{Error, Result, SeriesKey};
use ticklake_table::{KeyIndex, Selection, time_values};
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::client::{Client, passes};
use crate::subscription::{Start, Subscription};

/// How much a mirror keeps of each series. Without any limit it keeps everything.
#[derive(Clone, Copy, Debug, Default)]
pub struct Keep {
    pub rows: Option<usize>,
    /// Behind the newest row of the series, in the unit of the time column.
    pub time: Option<i64>,
}

/// Where a row is.
#[derive(Clone, Copy, Debug)]
struct Place {
    time: i64,
    batch: u32,
    row: u32,
}

/// The rows of one series, in the order in which they came. No row is copied until somebody asks for it.
#[derive(Debug, Default)]
struct Series {
    rows: Vec<Place>,
    /// With more rows than this, those that nobody keeps leave.
    full: usize,
    /// The newest row. Of one time it is the last that came.
    last: Option<Place>,
}

/// Rows as they came in, and how many of them a series still keeps.
#[derive(Debug)]
struct Batch {
    rows: Option<RecordBatch>,
    kept: usize,
}

#[derive(Debug)]
struct State {
    keys: KeyIndex,
    /// By the number of a series.
    series: Vec<Series>,
    /// The numbers in the order of their keys.
    order: Vec<u32>,
    batches: Vec<Batch>,
    /// Places in `batches` that can be used again.
    free: Vec<u32>,
    /// Rows in all batches, and those that a series keeps.
    held: usize,
    kept: usize,
    received: u64,
    failed: Option<Error>,
}

#[derive(Debug)]
struct Held {
    state: Mutex<State>,
    changed: Notify,
    schema: SchemaRef,
    time: String,
    keep: Keep,
    /// A newer row of the same time replaces the older one.
    unique: bool,
}

/// Rows of a subscription, by series. What a dead node had accepted and not published may be here twice, unless the
/// mirror is durable.
#[derive(Debug)]
pub struct Mirror {
    held: Arc<Held>,
    task: JoinHandle<()>,
}

impl Drop for Mirror {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn arrow(error: arrow_schema::ArrowError) -> Error {
    Error::invalid(format!("arrow: {error}"))
}

impl Client {
    /// Keep the newest rows of some series here. With `selection.from` it starts with the rows since then, and has them when
    /// this returns.
    pub async fn mirror(&self, table: &str, selection: Selection, keep: Keep, durable: bool) -> Result<Mirror> {
        if keep.rows == Some(0) || keep.time.is_some_and(|time| time < 0) {
            return Err(Error::invalid("a mirror keeps at least one row"));
        }
        let series = self.table(table).await?;
        let spec = series.spec().await?;
        let held = Arc::new(Held {
            state: Mutex::new(State::new(KeyIndex::new(&spec.identity(), spec.placement()?))),
            changed: Notify::new(),
            schema: ticklake_table::arrow_schema(&*series.schema().await?)?,
            time: spec.time.ok_or_else(|| Error::invalid("the table has no time"))?,
            keep,
            unique: spec.unique,
        });
        let start = Start { history: selection.from.is_some(), durable };
        let mut rows = self.subscribe(table, selection, start).await?;
        while let Some(rows) = rows.next(Duration::ZERO).await? {
            held.add(&rows)?;
        }
        let task = tokio::spawn(follow(held.clone(), rows));
        Ok(Mirror { held, task })
    }
}

async fn follow(held: Arc<Held>, mut rows: Subscription) {
    loop {
        match rows.next(Duration::from_secs(5)).await {
            Ok(None) => {}
            Ok(Some(rows)) => match held.add(&rows) {
                Ok(()) => held.changed.notify_waiters(),
                Err(error) => return held.fail(error),
            },
            // The subscription keeps its place.
            Err(error) if passes(&error) => tokio::time::sleep(Duration::from_millis(300)).await,
            Err(error) => return held.fail(error),
        }
    }
}

impl Held {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn fail(&self, error: Error) {
        self.state().failed = Some(error);
        self.changed.notify_waiters();
    }

    fn add(&self, rows: &RecordBatch) -> Result<()> {
        let rows = ticklake_table::named(&self.schema, rows)?;
        let mut state = self.state();
        let state = &mut *state;
        let ids = state.keys.number(&rows)?.ids;
        if state.series.len() < state.keys.len() {
            state.series.resize_with(state.keys.len(), Series::default);
            state.order = (0..state.keys.len() as u32).collect();
            state.order.sort_unstable_by(|a, b| state.keys.series(*a).cmp(state.keys.series(*b)));
        }
        let batch = state.put(rows.clone());
        for (row, (&id, &time)) in (0..).zip(ids.iter().zip(&*time_values(&rows, &self.time)?)) {
            let place = Place { time, batch, row };
            let series = &mut state.series[id as usize];
            series.rows.push(place);
            if series.last.is_none_or(|last| last.time <= time) {
                series.last = Some(place);
            }
            if series.rows.len() > series.full.max(64) {
                state.trim(id, self);
            }
        }
        // Quiet series can keep a few rows of many batches.
        if state.held > 4 * state.kept + 100_000 {
            state.gather(self)?;
        }
        state.received += rows.num_rows() as u64;
        Ok(())
    }

    /// What is kept of a series, in the order of time.
    fn choose(&self, series: &Series) -> Vec<Place> {
        let mut rows = series.rows.clone();
        // Equal times stay as they came.
        rows.sort_by_key(|place| place.time);
        if self.unique {
            let mut next = rows.iter().skip(1).map(|place| place.time).collect::<Vec<_>>().into_iter();
            rows.retain(|place| next.next() != Some(place.time));
        }
        let mut from = self.keep.rows.map_or(0, |keep| rows.len().saturating_sub(keep));
        if let (Some(keep), Some(last)) = (self.keep.time, rows.last()) {
            let floor = last.time.saturating_sub(keep);
            from = from.max(rows.partition_point(|place| place.time < floor));
        }
        rows.split_off(from)
    }
}

impl State {
    fn new(keys: KeyIndex) -> Self {
        Self {
            keys,
            series: Vec::new(),
            order: Vec::new(),
            batches: Vec::new(),
            free: Vec::new(),
            held: 0,
            kept: 0,
            received: 0,
            failed: None,
        }
    }

    /// Hold a batch, all of whose rows are kept for now.
    fn put(&mut self, rows: RecordBatch) -> u32 {
        let count = rows.num_rows();
        self.held += count;
        self.kept += count;
        let batch = Batch { rows: Some(rows), kept: count };
        if let Some(at) = self.free.pop() {
            self.batches[at as usize] = batch;
            return at;
        }
        self.batches.push(batch);
        self.batches.len() as u32 - 1
    }

    /// Let go of the rows of a series that are too many. A batch of which nothing is kept leaves.
    fn trim(&mut self, id: u32, held: &Held) {
        let series = &mut self.series[id as usize];
        let chosen = held.choose(series);
        let old = std::mem::replace(&mut series.rows, chosen);
        // Then each row is moved a few times at most.
        series.full = 2 * series.rows.len();
        for place in &old {
            self.batches[place.batch as usize].kept -= 1;
        }
        for place in &series.rows {
            self.batches[place.batch as usize].kept += 1;
        }
        self.kept -= old.len() - series.rows.len();
        for place in &old {
            let batch = &mut self.batches[place.batch as usize];
            if batch.kept == 0
                && let Some(rows) = batch.rows.take()
            {
                self.held -= rows.num_rows();
                self.free.push(place.batch);
            }
        }
    }

    /// Copy what is kept into one batch, and drop all others.
    fn gather(&mut self, held: &Held) -> Result<()> {
        for id in 0..self.series.len() as u32 {
            self.trim(id, held);
        }
        let rows = self.copy(&held.schema, self.series.iter().flat_map(|series| &series.rows))?;
        (self.batches, self.free) = (Vec::new(), Vec::new());
        (self.held, self.kept) = (0, 0);
        self.put(rows);
        for (row, place) in (0..).zip(self.series.iter_mut().flat_map(|series| &mut series.rows)) {
            (place.batch, place.row) = (0, row);
        }
        for series in &mut self.series {
            series.last = series.rows.last().copied();
        }
        Ok(())
    }

    fn copy<'a>(&self, schema: &SchemaRef, places: impl Iterator<Item = &'a Place>) -> Result<RecordBatch> {
        let mut used = Vec::new();
        let mut slots = vec![None; self.batches.len()];
        let mut rows = Vec::new();
        for place in places {
            let at = place.batch as usize;
            let Some(batch) = &self.batches[at].rows else { continue };
            let slot = *slots[at].get_or_insert_with(|| {
                used.push(batch);
                used.len() - 1
            });
            rows.push((slot, place.row as usize));
        }
        if rows.is_empty() {
            return Ok(RecordBatch::new_empty(schema.clone()));
        }
        interleave_record_batch(&used, &rows).map_err(arrow)
    }
}

impl Mirror {
    fn state(&self) -> Result<MutexGuard<'_, State>> {
        let state = self.held.state();
        state.failed.clone().map_or(Ok(state), Err)
    }

    /// The newest row of each series.
    pub fn last(&self) -> Result<RecordBatch> {
        let state = self.state()?;
        let rows = state.order.iter().filter_map(|&id| state.series[id as usize].last.as_ref());
        state.copy(&self.held.schema, rows)
    }

    /// The rows of some series, or of all: each in the order of time.
    pub fn rows(&self, series: Option<&[SeriesKey]>) -> Result<RecordBatch> {
        let state = self.state()?;
        let ids = match series {
            None => state.order.clone(),
            Some(keys) => keys.iter().filter_map(|key| state.keys.find(key.components())).collect(),
        };
        let places: Vec<Place> = ids.iter().flat_map(|&id| self.held.choose(&state.series[id as usize])).collect();
        state.copy(&self.held.schema, places.iter())
    }

    /// How many rows came in since the start.
    pub fn received(&self) -> Result<u64> {
        Ok(self.state()?.received)
    }

    /// Wait until more than so many rows have come in. Returns how many there are now.
    pub async fn wait(&self, seen: u64, patience: Duration) -> Result<u64> {
        let more = async {
            loop {
                let changed = self.held.changed.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                let received = self.received()?;
                if received > seen {
                    return Ok(received);
                }
                changed.await;
            }
        };
        tokio::time::timeout(patience, more).await.unwrap_or_else(|_| self.received())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use arrow_array::cast::AsArray;
    use arrow_array::types::Int64Type;
    use arrow_array::{ArrayRef, Int64Array, TimestampMicrosecondArray};
    use ticklake_core::{Placement, Rng};

    use super::*;

    /// Late rows, equal times, busy and quiet series: always what a simple list of all rows says.
    #[test]
    fn a_mirror_keeps_the_newest_rows() {
        for seed in 0..12 {
            let rng = &mut Rng::new(seed);
            let unique = seed % 2 == 0;
            let keep = match seed % 4 {
                0 | 1 => Keep { rows: Some(1 + rng.below(90) as usize), time: None },
                2 => Keep { rows: None, time: Some(rng.below(3_000) as i64) },
                _ => Keep { rows: Some(70), time: Some(5_000) },
            };
            let batch = |rows: &[(i64, i64, i64)]| {
                let column = |of: fn(&(i64, i64, i64)) -> i64| -> ArrayRef {
                    Arc::new(Int64Array::from_iter_values(rows.iter().map(of)))
                };
                let times: ArrayRef =
                    Arc::new(TimestampMicrosecondArray::from_iter_values(rows.iter().map(|row| row.1)));
                let columns = [("key", column(|row| row.0)), ("time", times), ("n", column(|row| row.2))];
                RecordBatch::try_from_iter(columns).unwrap()
            };
            let keys = KeyIndex::new(&["key"], Placement::new(&["key"], &[]).unwrap());
            let held = Held {
                state: Mutex::new(State::new(keys)),
                changed: Notify::new(),
                schema: batch(&[]).schema(),
                time: "time".into(),
                keep,
                unique,
            };
            let mirror = Mirror { held: Arc::new(held), task: tokio_test_task() };
            let mut all = BTreeMap::<i64, Vec<(i64, i64)>>::new();
            let mut n = 0;
            for round in 0..60 {
                let size = [3, 200, 9_000][rng.below(3) as usize];
                let rows: Vec<(i64, i64, i64)> = (0..size)
                    .map(|_| {
                        n += 1;
                        // The keys from 20 on come only at the start.
                        let key = rng.below(if round < 3 { 60 } else { 20 }) as i64;
                        (key, round * 1_000 + rng.below(2_500) as i64, n)
                    })
                    .collect();
                mirror.held.add(&batch(&rows)).unwrap();
                rows.iter().for_each(|row| all.entry(row.0).or_default().push((row.1, row.2)));
                if round % 10 != 9 {
                    continue;
                }
                let of = |key: i64| {
                    let mut rows = all.get(&key).cloned().unwrap_or_default();
                    rows.sort_unstable();
                    if unique {
                        rows = rows.iter().copied().collect::<BTreeMap<_, _>>().into_iter().collect();
                    }
                    let from = keep.rows.map_or(0, |keep| rows.len().saturating_sub(keep));
                    let floor = rows.last().map_or(0, |last| last.0) - keep.time.unwrap_or(i64::MAX / 2);
                    rows.drain(..from);
                    rows.retain(|row| row.0 >= floor);
                    rows.into_iter().map(|row| row.1).collect::<Vec<_>>()
                };
                let found = |rows: RecordBatch| rows.column(2).as_primitive::<Int64Type>().values().to_vec();
                let one = rng.below(61) as i64;
                assert_eq!(found(mirror.rows(Some(&[one.into()])).unwrap()), of(one), "seed {seed}, round {round}");
                assert_eq!(found(mirror.rows(None).unwrap()), all.keys().flat_map(|&key| of(key)).collect::<Vec<_>>());
                let last: Vec<i64> = all.keys().map(|&key| *of(key).last().unwrap()).collect();
                assert_eq!(found(mirror.last().unwrap()), last);
            }
            let state = mirror.state().unwrap();
            let batches = state.batches.iter().filter_map(|batch| batch.rows.as_ref());
            assert_eq!(batches.map(RecordBatch::num_rows).sum::<usize>(), state.held);
            assert_eq!(state.series.iter().map(|series| series.rows.len()).sum::<usize>(), state.kept);
            assert!(state.held <= 4 * state.kept + 100_000);
        }
    }

    /// A mirror has a task. Here nothing comes from a node.
    fn tokio_test_task() -> JoinHandle<()> {
        static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
        RUNTIME.get_or_init(|| tokio::runtime::Builder::new_current_thread().build().unwrap()).spawn(async {})
    }
}
