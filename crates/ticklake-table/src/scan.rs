//! Dense grids over a calendar, batch after batch, for backtests and all that computes with whole matrices.
//!
//! A batch has some consecutive rows of the calendar, and one column for each series of the scan, always in the same place. Values
//! are decoded straight into its grids, and whoever takes a batch gets these and no copies. The next batches are read while
//! the caller works on this one, but never more of them than `prefetch` says.

use std::ops::Range;
use std::sync::Arc;

use arrow_buffer::ScalarBuffer;
use iceberg::table::Table;
use ticklake_core::{Error, Result, SeriesKey};
use ticklake_iceberg::iceberg;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::encode::joined;
use crate::grid::{Columns, Head, Input, Rows, Target, fill, time_of};
use crate::matrix::Codec;

/// The rows of a scan.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Calendar {
    /// Days since 1970. In a table with a finer time, each cell is the last value of its day (UTC).
    Days(Vec<i64>),
    /// Exact times, in the unit of the table's time column.
    Times(Vec<i64>),
}

/// When a series was listed, and when it was no longer: the first is in its life, and the second is not.
/// They count as the calendar does.
pub type Life = (Option<i64>, Option<i64>);

/// How many new rows of the calendar a batch has.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BatchSize {
    /// So many. Only the last batch may have fewer.
    Rows(usize),
    /// About as many as take so much memory, together with those that come again, and at least one. It ends where a file does if one ends near it, because a file
    /// with rows in two batches is decoded twice.
    Bytes(usize),
}

/// What to read. Rows are those of the calendar, and other data is not used.
#[derive(Clone, Debug)]
pub struct MatrixRead {
    pub calendar: Calendar,
    /// All fields if there is none.
    pub fields: Option<Vec<String>>,
    /// The series, by their identity or by their key alone, in the order of the columns. All of the table if there is none.
    pub series: Option<Vec<SeriesKey>>,
    /// Values outside a life are hidden. Without `series`, these are the series.
    pub lives: Option<Vec<(SeriesKey, Life)>>,
    pub size: BatchSize,
    /// So many rows of the calendar before the new ones are in a batch once more, as far as there are any.
    pub overlap: usize,
    /// So many batches are read ahead. With 0, a batch is read when it is asked for.
    pub prefetch: usize,
}

impl MatrixRead {
    pub fn new(calendar: Calendar) -> Self {
        let size = BatchSize::Bytes(1 << 30);
        Self { calendar, fields: None, series: None, lives: None, size, overlap: 0, prefetch: 1 }
    }

    /// Everything in one batch.
    pub fn whole(calendar: Calendar) -> Self {
        Self::new(calendar).at_once()
    }

    /// The same data in one batch.
    pub fn at_once(self) -> Self {
        Self { size: BatchSize::Rows(usize::MAX), overlap: 0, prefetch: 0, ..self }
    }
}

/// All that reads a batch. The whole scan sees one snapshot.
#[derive(Debug)]
pub(crate) struct Plan {
    pub(crate) table: Table,
    pub(crate) input: Input,
    pub(crate) times: Vec<i64>,
    /// See `Rows`.
    pub(crate) unit: i64,
    /// Whole identities, and the column of each.
    pub(crate) columns: Vec<(SeriesKey, u32)>,
    pub(crate) names: Arc<[SeriesKey]>,
    /// The rows of the calendar in the life of each column.
    pub(crate) lives: Option<Vec<Range<usize>>>,
    pub(crate) fields: Vec<(String, i32, Codec)>,
    pub(crate) identity: Vec<i32>,
    pub(crate) time: i32,
}

impl Plan {
    /// The grids of some rows of the calendar, below those of `head`.
    async fn load(&self, rows: Range<usize>, head: Head) -> Result<Vec<Vec<f64>>> {
        let lives = self.lives.as_ref().map(|lives| {
            let inside = |row: usize| (row.clamp(rows.start, rows.end) - rows.start) as u32;
            lives.iter().map(|life| inside(life.start)..inside(life.end)).collect()
        });
        let fields: Vec<_> = self.fields.iter().map(|field| (field.1, field.2)).collect();
        let target = Arc::new(Target::new(
            Rows::new(self.times[rows].to_vec(), self.unit)?,
            Columns::new(self.columns.clone()),
            self.names.len(),
            head,
            lives,
            &fields,
            self.identity.clone(),
            self.time,
        )?);
        fill(&self.table, &self.input, target.clone()).await?;
        let target = Arc::try_unwrap(target).map_err(|_| Error::Storage("a reader is still at work".into()))?;
        Ok(target.finish())
    }

    /// The new rows of each batch.
    fn parts(&self, size: BatchSize, overlap: usize) -> Result<Vec<Range<usize>>> {
        let (most, exact) = match size {
            BatchSize::Rows(rows) => (rows, true),
            BatchSize::Bytes(bytes) => {
                let row_bytes = 8 * self.names.len().max(1) * self.fields.len().max(1);
                (if bytes == 0 { 0 } else { (bytes / row_bytes).saturating_sub(overlap).max(1) }, false)
            }
        };
        if most == 0 {
            return Err(Error::invalid("a batch has at least one row"));
        }
        let clean = if exact { Vec::new() } else { self.clean() };
        let mut parts = Vec::new();
        let mut start = 0;
        while start < self.times.len() {
            let mut end = start.saturating_add(most).min(self.times.len());
            if !exact && end < self.times.len() {
                // Not a tiny batch, only to end where a file does.
                end = (start + most.div_ceil(2)..=end).rev().find(|&row| clean[row]).unwrap_or(end);
            }
            parts.push(start..end);
            start = end;
        }
        Ok(parts)
    }

    /// Before which rows of the calendar no file has data on both sides.
    fn clean(&self) -> Vec<bool> {
        let mut crossed = vec![0i64; self.times.len() + 1];
        for (data, _) in self.input.files() {
            let bound = |all: &std::collections::HashMap<i32, _>| all.get(&self.time).and_then(time_of);
            if let (Some(low), Some(high)) = (bound(data.lower_bounds()), bound(data.upper_bounds())) {
                let first = self.times.partition_point(|&time| time < low.div_euclid(self.unit));
                let end = self.times.partition_point(|&time| time <= high.div_euclid(self.unit));
                if first + 1 < end {
                    crossed[first + 1] += 1;
                    crossed[end] -= 1;
                }
            }
        }
        let mut open = 0;
        crossed.iter().map(|change| (open += change, open == 0).1).collect()
    }
}

/// Consecutive rows of the calendar. It stays valid for as long as somebody has it, and so do its grids.
#[derive(Clone, Debug)]
pub struct Batch {
    plan: Arc<Plan>,
    rows: Range<usize>,
    overlap: usize,
    grids: Vec<ScalarBuffer<f64>>,
}

impl Batch {
    /// The rows, in the unit of the calendar.
    pub fn times(&self) -> &[i64] {
        &self.plan.times[self.rows.clone()]
    }

    /// Where the rows are in the calendar.
    pub fn rows(&self) -> Range<usize> {
        self.rows.clone()
    }

    /// The columns: the same in each batch of a scan.
    pub fn series(&self) -> &[SeriesKey] {
        &self.plan.names
    }

    pub fn fields(&self) -> impl Iterator<Item = &str> {
        self.plan.fields.iter().map(|(name, ..)| name.as_str())
    }

    /// So many of the first rows were in the batch before, too.
    pub fn overlap(&self) -> usize {
        self.overlap
    }

    /// Rows and columns.
    pub fn shape(&self) -> (usize, usize) {
        (self.rows.len(), self.plan.names.len())
    }

    /// The values of a field, one row after another, with NaN where there is none. A clone shares the memory.
    pub fn field(&self, name: &str) -> Option<&ScalarBuffer<f64>> {
        self.grids.get(self.plan.fields.iter().position(|(own, ..)| own == name)?)
    }

    /// All fields, in the order of `fields`.
    pub fn grids(&self) -> &[ScalarBuffer<f64>] {
        &self.grids
    }
}

/// The batches of a scan: call `next` until it returns none. Dropped, it stops to read.
#[derive(Debug)]
pub struct Batches {
    plan: Arc<Plan>,
    from: Source,
}

#[derive(Debug)]
enum Source {
    /// On demand.
    Loader(Loader),
    /// From a task that reads ahead.
    Task(mpsc::Receiver<Batch>, Loading),
    /// It is over, or has failed.
    Done(bool),
}

#[derive(Debug)]
struct Loading(JoinHandle<Result<()>>);

impl Drop for Loading {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[derive(Debug)]
struct Loader {
    plan: Arc<Plan>,
    parts: std::vec::IntoIter<Range<usize>>,
    overlap: usize,
    /// If the next batch has rows of it.
    before: Option<Batch>,
}

impl Loader {
    async fn next(&mut self) -> Result<Option<Batch>> {
        let Some(new) = self.parts.next() else { return Ok(None) };
        let overlap = new.start.min(self.overlap);
        let width = self.plan.names.len();
        let last_rows = |batch: Batch| {
            let from = (batch.rows.len() - overlap) * width;
            batch.grids.iter().map(|grid| grid.slice(from, overlap * width)).collect()
        };
        let head = Head { rows: overlap, grids: self.before.take().map(last_rows).unwrap_or_default() };
        let grids = self.plan.load(new.clone(), head).await?;
        let grids = grids.into_iter().map(Into::into).collect();
        let batch = Batch { plan: self.plan.clone(), rows: new.start - overlap..new.end, overlap, grids };
        self.before = (self.overlap > 0 && self.parts.len() > 0).then(|| batch.clone());
        Ok(Some(batch))
    }
}

impl Batches {
    /// The only batch, if all rows are in one.
    pub async fn whole(mut self) -> Result<Batch> {
        self.next().await?.ok_or_else(|| Error::invalid("a matrix needs at least one time in its calendar"))
    }

    pub(crate) fn new(plan: Plan, size: BatchSize, overlap: usize, prefetch: usize) -> Result<Self> {
        let parts = plan.parts(size, overlap)?.into_iter();
        let plan = Arc::new(plan);
        let mut loader = Loader { plan: plan.clone(), parts, overlap, before: None };
        if prefetch == 0 {
            return Ok(Self { plan, from: Source::Loader(loader) });
        }
        // One batch after another, because each is read on all cores.
        let (sender, batches) = mpsc::channel(prefetch.min(loader.parts.len()).max(1));
        let work = tokio::spawn(async move {
            // The place first: so a batch that is read already has one, and no more are read than there are places.
            while let Ok(place) = sender.reserve().await {
                let Some(batch) = loader.next().await? else { break };
                place.send(batch);
            }
            Ok(())
        });
        Ok(Self { plan, from: Source::Task(batches, Loading(work)) })
    }

    /// The columns of every batch.
    pub fn series(&self) -> &[SeriesKey] {
        &self.plan.names
    }

    pub fn fields(&self) -> impl Iterator<Item = &str> {
        self.plan.fields.iter().map(|(name, ..)| name.as_str())
    }

    /// The next batch, until the calendar ends.
    pub async fn next(&mut self) -> Result<Option<Batch>> {
        let found = match &mut self.from {
            Source::Loader(loader) => loader.next().await,
            Source::Task(batches, work) => match batches.recv().await {
                Some(batch) => Ok(Some(batch)),
                None => joined((&mut work.0).await).map(|()| None),
            },
            Source::Done(false) => Ok(None),
            Source::Done(true) => Err(Error::invalid("the scan has failed before")),
        };
        if !matches!(found, Ok(Some(_))) {
            self.from = Source::Done(found.is_err() || matches!(self.from, Source::Done(true)));
        }
        found
    }
}
