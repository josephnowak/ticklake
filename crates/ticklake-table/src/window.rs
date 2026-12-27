//! Dense windows that roll over a calendar, for backtests.
//!
//! The calendar is read in chunks of many rows, and the next chunk is read while the caller works on
//! this one. A window is a view into the grid of its chunk, with one column for each series of the whole
//! scan, so a step costs nothing: no window is ever copied. Each chunk repeats the last rows of the one
//! before, so that every window is in one piece.

use std::ops::Range;
use std::sync::Arc;

use arrow_buffer::ScalarBuffer;
use iceberg::table::Table;
use ticklake_core::{Error, Result, SeriesKey};
use ticklake_iceberg::iceberg;
use tokio::task::JoinHandle;

use crate::encode::joined;
use crate::grid::{Columns, Input, Rows, Target, fill, time_of};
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

/// What to scan. Rows are those of the calendar, and other data is not used.
#[derive(Clone, Debug)]
pub struct Scan {
    pub calendar: Calendar,
    /// Rows of a window.
    pub size: usize,
    /// Rows from one window to the next.
    pub step: usize,
    /// All fields if there is none.
    pub fields: Option<Vec<String>>,
    /// The series, by their identity or by their key alone. All of the table if there is none.
    pub series: Option<Vec<SeriesKey>>,
    /// Values outside a life are hidden, and a window has the series that live in it. A series that is
    /// listed later is never one of its columns: that would tell the future. Without lives, a window has
    /// the series with a value in it.
    pub lives: Option<Vec<(SeriesKey, Life)>>,
    /// About how much memory a chunk may take. It holds at least one window.
    pub chunk_bytes: usize,
}

impl Scan {
    pub fn new(calendar: Calendar, size: usize) -> Self {
        Self { calendar, size, step: 1, fields: None, series: None, lives: None, chunk_bytes: 1 << 30 }
    }
}

/// All that reads a chunk. The whole scan sees one snapshot.
#[derive(Debug)]
pub(crate) struct Plan {
    pub(crate) table: Table,
    pub(crate) input: Input,
    pub(crate) times: Vec<i64>,
    /// See `Rows`.
    pub(crate) unit: i64,
    /// Whole identities, and the column of each.
    pub(crate) columns: Vec<(SeriesKey, u32)>,
    pub(crate) names: Vec<SeriesKey>,
    /// The rows of the calendar in the life of each column.
    pub(crate) lives: Option<Vec<Range<usize>>>,
    pub(crate) fields: Vec<(String, i32, Codec)>,
    pub(crate) identity: Vec<i32>,
    pub(crate) time: i32,
}

impl Plan {
    /// The grids of some rows of the calendar, below `head` rows that stay empty.
    pub(crate) async fn load(&self, rows: Range<usize>, head: usize) -> Result<Vec<Vec<f64>>> {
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

    /// Where to cut the calendar: near `most` rows, and if possible where no file has data on both
    /// sides, because such a file is decoded twice.
    fn chunks(&self, most: usize) -> Vec<Range<usize>> {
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
        let clean: Vec<bool> = crossed.iter().map(|change| (open += change, open == 0).1).collect();
        let mut chunks = Vec::new();
        let mut start = 0;
        while start < self.times.len() {
            let end = self.times.len().min(start + most);
            // Not a tiny chunk, only to be clean.
            let near = (start + most.div_ceil(2)..=end).rev().find(|&row| clean[row]);
            let end = if end == self.times.len() { end } else { near.unwrap_or(end) };
            chunks.push(start..end);
            start = end;
        }
        chunks
    }
}

/// Some rows of the calendar in memory.
#[derive(Debug)]
struct Chunk {
    /// The row of the calendar in the first row of the grids.
    first: usize,
    rows: Range<usize>,
    grids: Vec<ScalarBuffer<f64>>,
}

/// Rolls over the calendar: call `next` until it returns none.
#[derive(Debug)]
pub struct Windows {
    plan: Arc<Plan>,
    size: usize,
    step: usize,
    chunks: std::vec::IntoIter<Range<usize>>,
    now: Option<Chunk>,
    coming: Option<Loading>,
    /// The last row of the next window.
    last: usize,
    /// Without lives: the rows that were looked at, and after which of them each series had its last value.
    seen: usize,
    valued: Vec<usize>,
    columns: Vec<usize>,
}

#[derive(Debug)]
struct Loading(JoinHandle<Result<Loaded>>);

/// A chunk without the rows of the one before.
#[derive(Debug)]
struct Loaded {
    first: usize,
    rows: Range<usize>,
    grids: Vec<Vec<f64>>,
}

impl Drop for Loading {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl Windows {
    pub(crate) fn new(plan: Plan, size: usize, step: usize, chunk_bytes: usize) -> Self {
        let row_bytes = 8 * plan.names.len().max(1) * plan.fields.len().max(1);
        let chunks = plan.chunks((chunk_bytes / row_bytes).max(size).max(1));
        let valued = vec![0; if plan.lives.is_none() { plan.names.len() } else { 0 }];
        let mut windows = Self {
            plan: Arc::new(plan),
            size,
            step,
            chunks: chunks.into_iter(),
            now: None,
            coming: None,
            last: size - 1,
            seen: 0,
            valued,
            columns: Vec::new(),
        };
        if windows.last < windows.plan.times.len() {
            windows.coming = windows.start();
        }
        windows
    }

    /// Start to load the next chunk.
    fn start(&mut self) -> Option<Loading> {
        let rows = self.chunks.next()?;
        let head = rows.start.min(self.size - 1);
        let plan = self.plan.clone();
        Some(Loading(tokio::spawn(async move {
            let grids = plan.load(rows.clone(), head).await?;
            Ok(Loaded { first: rows.start - head, rows, grids })
        })))
    }

    /// Every series of the scan: the columns of the grids.
    pub fn all_series(&self) -> &[SeriesKey] {
        &self.plan.names
    }

    /// The next window, until the calendar ends. It is valid until the next call.
    pub async fn next(&mut self) -> Result<Option<Window<'_>>> {
        let last = self.last;
        if last >= self.plan.times.len() {
            return Ok(None);
        }
        while self.now.as_ref().is_none_or(|now| last >= now.rows.end) {
            self.turn().await?;
        }
        self.last = last.saturating_add(self.step);
        let rows = last + 1 - self.size..last + 1;
        self.choose(&rows);
        Ok(self.now.as_ref().map(|now| Window {
            plan: &self.plan,
            now,
            first: rows.start,
            size: self.size,
            columns: &self.columns,
        }))
    }

    /// Go to the next chunk, and start to load the one after it.
    async fn turn(&mut self) -> Result<()> {
        let failed = || Error::invalid("the scan has failed before");
        let mut coming = self.coming.take().ok_or_else(failed)?;
        let mut chunk = joined((&mut coming.0).await)?;
        if let Some(before) = self.now.take() {
            let width = self.plan.names.len();
            let head = (chunk.rows.start - chunk.first) * width;
            let from = (chunk.first - before.first) * width;
            for (grid, before) in chunk.grids.iter_mut().zip(&before.grids) {
                grid[..head].copy_from_slice(&before[from..from + head]);
            }
        }
        let Loaded { first, rows, grids } = chunk;
        self.now = Some(Chunk { first, rows, grids: grids.into_iter().map(Into::into).collect() });
        self.coming = self.start();
        Ok(())
    }

    /// Find the columns of a window.
    fn choose(&mut self, rows: &Range<usize>) {
        self.columns.clear();
        if let Some(lives) = &self.plan.lives {
            let alive = |life: &Range<usize>| life.start.max(rows.start) < life.end.min(rows.end);
            self.columns.extend(lives.iter().enumerate().filter(|(_, life)| alive(life)).map(|(column, _)| column));
            return;
        }
        let Some(now) = &self.now else { return };
        let width = self.plan.names.len();
        for row in self.seen.max(rows.start)..rows.end {
            for grid in &now.grids {
                let values = &grid[(row - now.first) * width..][..width];
                for (valued, value) in self.valued.iter_mut().zip(values) {
                    *valued = if value.is_nan() { *valued } else { row + 1 };
                }
            }
        }
        self.seen = rows.end;
        let valued = self.valued.iter().enumerate().filter(|(_, last)| **last > rows.start);
        self.columns.extend(valued.map(|(column, _)| column));
    }
}

/// Some rows of the calendar, and the series that are in them.
#[derive(Clone, Copy, Debug)]
pub struct Window<'a> {
    plan: &'a Plan,
    now: &'a Chunk,
    first: usize,
    size: usize,
    columns: &'a [usize],
}

impl<'a> Window<'a> {
    /// The rows, in the unit of the calendar.
    pub fn times(&self) -> &'a [i64] {
        &self.plan.times[self.first..self.first + self.size]
    }

    /// The columns of the grids that belong to the window. A caller that uses others sees no value there,
    /// or one of a series that the window does not have.
    pub fn columns(&self) -> &'a [usize] {
        self.columns
    }

    /// Every series of the scan: the columns of the grids.
    pub fn all_series(&self) -> &'a [SeriesKey] {
        &self.plan.names
    }

    pub fn series(&self) -> impl Iterator<Item = &'a SeriesKey> {
        self.columns.iter().map(|&column| &self.plan.names[column])
    }

    /// The values of a field: one row after another, each with `all_series().len()` values.
    pub fn grid(&self, field: &str) -> Option<&'a [f64]> {
        let at = self.plan.fields.iter().position(|(name, ..)| name == field)?;
        let width = self.plan.names.len();
        Some(&self.now.grids[at][(self.first - self.now.first) * width..][..self.size * width])
    }

    /// The name and the grid of each field, without a copy. They keep the memory of the whole chunk for as long as
    /// they live.
    pub fn shared(&self) -> impl Iterator<Item = (String, ScalarBuffer<f64>)> {
        let width = self.plan.names.len();
        let (start, length) = ((self.first - self.now.first) * width, self.size * width);
        let names = self.plan.fields.iter().map(|(name, ..)| name.clone());
        names.zip(self.now.grids.iter().map(move |grid| grid.slice(start, length)))
    }

    /// The values of a field with the columns of the window alone, as a copy.
    pub fn packed(&self, field: &str) -> Option<Vec<f64>> {
        let grid = self.grid(field)?;
        let rows = grid.chunks(self.plan.names.len().max(1));
        Some(rows.flat_map(|row| self.columns.iter().map(|&column| row[column])).collect())
    }
}
