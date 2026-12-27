//! Loads of any size: rows come as a stream, and all of them appear in one commit.
//!
//! Rows are collected by partition, because a file belongs to one. When they need more memory than they may, the partition
//! that is complete most likely is written, on all cores and while the next rows are read. So a load that is in the order of
//! time writes each partition once, and one in any other order writes some of them in several files.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::pin;

use arrow_array::{BooleanArray, RecordBatch};
use arrow_select::concat::concat_batches;
use arrow_select::filter::filter_record_batch;
use futures_util::stream::{FuturesOrdered, FuturesUnordered};
use futures_util::{Stream, StreamExt};
use iceberg::spec::{DataFile, PartitionKey};
use iceberg::table::Table;
use ticklake_core::{Error, Result};
use ticklake_iceberg::{Change, Committed, Remove, iceberg};

use crate::encode::{cores, cpu, joined};
use crate::series::time_values;
use crate::tail::FileRef;
use crate::write::{Seen, arrow, arrow_schema, conform_to, divide, newest, size_of, stamp, write_as, write_divided};
use crate::{SeriesTable, TableSpec};

/// So many bytes are divided at once. Smaller batches wait for others.
const TOGETHER_BYTES: usize = 16 << 20;
/// A partition that got nothing for so many of them is taken for complete.
const COLD: u64 = 8;
/// If it has so many bytes. A smaller one can wait.
const COLD_BYTES: usize = 32 << 20;

/// How to load rows.
#[derive(Clone, Debug)]
pub struct Load {
    /// About how much memory may be used. More makes fewer files if rows are not in the order of time.
    pub memory_bytes: usize,
    /// Empty the partitions first that these rows fall in, in the same commit.
    pub replace: bool,
    /// A load with the same name is done once, however often it is tried.
    pub id: Option<String>,
}

impl Default for Load {
    fn default() -> Self {
        Self { memory_bytes: 4 << 30, replace: false, id: None }
    }
}

impl Load {
    fn change(&self) -> Change {
        let remove = if self.replace { Remove::Partitions { since: None } } else { Remove::Nothing };
        Change { remove, id: self.id.clone(), ..Change::default() }
    }
}

impl SeriesTable {
    /// Load rows. Nobody sees any of them before all are there, and after an error none of them is. Nothing is committed if
    /// there are none.
    pub async fn load(
        &self,
        rows: impl Stream<Item = Result<RecordBatch>> + Send,
        load: &Load,
    ) -> Result<Option<Committed>> {
        let change = load.change();
        let (table, spec) = self.table_to_write(&change).await?;
        let (files, seen) = self.write_stream(&table, &spec, rows, load.memory_bytes).await?;
        if files.is_empty() {
            return Ok(None);
        }
        if let Err(error) = self.enlist_seen(&spec, &table, &seen).await {
            drop_files(&table, &files).await;
            return Err(error);
        }
        self.commit(&table, files, change).await.map(Some)
    }

    /// Write rows as files that a later `publish` adds to the table, all at once: many processes can load a table so.
    /// They commit nothing, and so they never wait for each other. Files that are never published are cleaned up after a day.
    pub async fn stage(
        &self,
        rows: impl Stream<Item = Result<RecordBatch>> + Send,
        memory_bytes: usize,
    ) -> Result<Vec<FileRef>> {
        let table = self.catalog().load(self.name()).await?;
        let spec = TableSpec::of(table.metadata())?;
        let spec_id = table.metadata().default_partition_spec_id();
        let (files, seen) = self.write_stream(&table, &spec, rows, memory_bytes).await?;
        let lists = match self.stage_seen(&spec, &table, &seen).await {
            Ok(lists) => lists,
            Err(error) => {
                drop_files(&table, &files).await;
                return Err(error);
            }
        };
        let files = files.into_iter().map(|file| FileRef::new(&table, spec_id, file));
        files.chain(lists.into_iter().map(Ok)).collect()
    }

    /// Write files that no snapshot has yet. Returns also their series.
    async fn write_stream(
        &self,
        table: &Table,
        spec: &TableSpec,
        rows: impl Stream<Item = Result<RecordBatch>> + Send,
        memory_bytes: usize,
    ) -> Result<(Vec<DataFile>, Seen)> {
        let (mut files, seen) = (Vec::new(), Seen::default());
        let write = |part: Part| {
            let (own, seen) = (spec.clone(), Some(seen.clone()));
            let key = part.key.clone();
            let whole = cpu(move || {
                let whole = concat_batches(&part.rows[0].schema(), &part.rows).map_err(arrow)?;
                if own.unique { newest(&whole, &own, None) } else { Ok(whole) }
            });
            async move {
                let whole = whole.await?;
                match key {
                    None => write_as(table, self.ids(), &whole, false, seen).await,
                    key => write_divided(table, self.ids(), spec, vec![(key, whole)], false, seen).await,
                }
            }
        };
        match collect(table, spec, rows, memory_bytes, || self.catalog().now_us(), write, &mut files).await {
            Ok(()) => Ok((files, seen)),
            Err(error) => {
                drop_files(table, &files).await;
                Err(error)
            }
        }
    }
}

/// Delete files that nobody will name.
async fn drop_files(table: &Table, files: &[DataFile]) {
    for file in files {
        let _ = table.file_io().delete(file.file_path()).await; // what stays is an orphan
    }
}

/// Rows of one partition that are not written.
#[derive(Debug)]
struct Part {
    key: Option<PartitionKey>,
    rows: Vec<RecordBatch>,
    bytes: usize,
    /// When it got its last rows.
    touched: u64,
}

/// Rows by partition.
struct Held<'a> {
    spec: &'a TableSpec,
    parts: BTreeMap<String, Part>,
    bytes: usize,
    /// How often rows came.
    turn: u64,
    /// In a table with unique rows, the newest time of each partition that is in a file.
    written: BTreeMap<String, i64>,
}

impl Held<'_> {
    fn add(&mut self, divided: Vec<(Option<PartitionKey>, RecordBatch)>) {
        self.turn += 1;
        for (key, rows) in divided {
            let path = key.as_ref().map(PartitionKey::to_path).unwrap_or_default();
            let bytes = size_of(&rows);
            let part = self.parts.entry(path).or_insert(Part { key, rows: Vec::new(), bytes: 0, touched: 0 });
            part.rows.push(rows);
            part.bytes += bytes;
            part.touched = self.turn;
            self.bytes += bytes;
        }
    }

    fn largest(&self, only: impl Fn(&Part) -> bool) -> Option<(String, usize)> {
        let parts = self.parts.iter().filter(|(_, part)| only(part));
        parts.max_by_key(|(_, part)| part.bytes).map(|(path, part)| (path.clone(), part.bytes))
    }

    /// The next rows to write, if `room` for so many bytes is enough. All are due once nothing more is `coming`.
    fn next(&mut self, share: usize, flying: usize, coming: bool) -> Result<Option<Part>> {
        let is_cold = |part: &Part| part.touched + COLD <= self.turn;
        let found = if !coming {
            self.largest(|_| true)
        } else if self.bytes > share {
            // One that still gets rows would be written again and again.
            self.largest(is_cold).or_else(|| self.largest(|_| true))
        } else if flying < share / 2 && !self.spec.unique {
            self.largest(is_cold).filter(|(_, bytes)| *bytes >= COLD_BYTES.min(share / 4))
        } else {
            None
        };
        let Some((path, bytes)) = found else { return Ok(None) };
        if flying > 0 && flying + bytes > share {
            return Ok(None);
        }
        let Some(mut part) = self.parts.remove(&path) else { return Ok(None) };
        self.bytes -= part.bytes;
        if self.spec.unique
            && let Some(rest) = self.keep_unique(&path, &mut part, coming)?
        {
            self.bytes += rest.bytes;
            self.parts.insert(path, rest);
        }
        Ok(Some(part).filter(|part| !part.rows.is_empty()))
    }

    /// Of two rows of one series and time the later one counts. Within a file that is known, but files of one commit have no
    /// order. So one time must not be in two of them: what may still get rows stays, and rows that come too late are
    /// an error.
    fn keep_unique(&mut self, path: &str, part: &mut Part, coming: bool) -> Result<Option<Part>> {
        let written = self.written.get(path).copied();
        if !coming && written.is_none() {
            return Ok(None);
        }
        let all = |rows: Vec<RecordBatch>, part: &Part| Part {
            key: part.key.clone(),
            bytes: rows.iter().map(size_of).sum(),
            rows,
            touched: part.touched,
        };
        let Some(time) = self.spec.time.as_deref() else {
            return Ok(Some(all(std::mem::take(&mut part.rows), part)));
        };
        let schema = part.rows[0].schema();
        let whole = concat_batches(&schema, &part.rows).map_err(arrow)?;
        let times = time_values(&whole, time)?;
        let first = times.iter().min().copied().unwrap_or(i64::MAX);
        let last = times.iter().max().copied().unwrap_or(i64::MIN);
        if written.is_some_and(|written| first <= written) {
            return Err(Error::invalid(
                "in a table with unique rows, a partition that does not fit in memory must come in the order of time: \
                 sort the rows, or give more memory",
            ));
        }
        if !coming {
            return Ok(None);
        }
        let before =
            |wanted: bool| -> BooleanArray { times.iter().map(|&time| Some((time < last) == wanted)).collect() };
        let ready = filter_record_batch(&whole, &before(true)).map_err(arrow)?;
        let rest = all(vec![filter_record_batch(&whole, &before(false)).map_err(arrow)?], part);
        if ready.num_rows() > 0 {
            self.written.insert(path.to_owned(), last - 1);
        }
        part.bytes = size_of(&ready);
        part.rows = if ready.num_rows() > 0 { vec![ready] } else { Vec::new() };
        Ok(Some(rest))
    }
}

/// Write all rows with `write`.
async fn collect<J: Future<Output = Result<Vec<DataFile>>>>(
    table: &Table,
    spec: &TableSpec,
    rows: impl Stream<Item = Result<RecordBatch>> + Send,
    memory_bytes: usize,
    now_us: impl Fn() -> i64,
    write: impl Fn(Part) -> J,
    files: &mut Vec<DataFile>,
) -> Result<()> {
    let metadata = table.metadata();
    let (schema, partitions) = (metadata.current_schema().clone(), metadata.default_partition_spec().clone());
    let target = arrow_schema(&schema)?;
    // Usually the rows of one series and time are in one partition. If not, the newest must be found before they are divided.
    let own = |name: &str| spec.identity().contains(&name) || spec.time.as_deref() == Some(name);
    let whole = partitions.is_unpartitioned() || (spec.unique && !spec.partition.iter().all(|by| own(&by.column)));
    let mut held = Held { spec, parts: BTreeMap::new(), bytes: 0, turn: 0, written: BTreeMap::new() };
    // A third waits, and what is written needs about twice its size.
    let share = (memory_bytes / 3).max(64 << 10);
    let mut rows = pin!(rows);
    let mut jobs = FuturesUnordered::new();
    // Batches that are being divided. They come out in their order.
    let mut dividing = FuturesOrdered::new();
    let (mut flying, mut ahead, mut coming) = (0, 0, true);
    let mut waiting: Vec<RecordBatch> = Vec::new();
    let mut failed = None;
    loop {
        while failed.is_none() && jobs.len() < 2 * cores() {
            match held.next(share, flying, coming || !dividing.is_empty()) {
                Ok(Some(part)) => {
                    let bytes = part.bytes;
                    flying += bytes;
                    let job = write(part);
                    jobs.push(async move { (bytes, job.await) });
                }
                Ok(None) => break,
                Err(error) => failed = Some(error),
            }
        }
        if jobs.is_empty() && (failed.is_some() || (!coming && dividing.is_empty() && held.parts.is_empty())) {
            break;
        }
        // If nothing is being written then nothing can be, and more rows must come first.
        let reads = failed.is_none()
            && coming
            && dividing.len() < cores()
            && (held.bytes + ahead <= share || (jobs.is_empty() && dividing.is_empty()));
        let next = tokio::select! {
            biased;
            Some((bytes, done)) = jobs.next(), if !jobs.is_empty() => {
                flying -= bytes;
                match done {
                    Ok(more) => files.extend(more),
                    // The others end first: else nobody would know of their files.
                    Err(error) => failed = failed.or(Some(error)),
                }
                continue;
            }
            Some((bytes, divided)) = dividing.next(), if !dividing.is_empty() && failed.is_none() => {
                ahead -= bytes;
                match divided {
                    Ok(divided) => held.add(divided),
                    Err(error) => failed = Some(error),
                }
                continue;
            }
            next = rows.next(), if reads => next,
        };
        coming = next.is_some();
        let next = next.map(|rows| stamp(conform_to(&target, &rows?)?, spec, now_us())).transpose();
        match next {
            Ok(rows) => waiting.extend(rows.filter(|rows| rows.num_rows() > 0)),
            Err(error) => {
                failed = Some(error);
                continue;
            }
        }
        let bytes: usize = waiting.iter().map(size_of).sum();
        if waiting.is_empty() || (coming && bytes < TOGETHER_BYTES.min(share)) {
            continue;
        }
        let (batches, target) = (std::mem::take(&mut waiting), target.clone());
        let (schema, partitions) = (schema.clone(), partitions.clone());
        // It starts at once, whoever waits for it.
        let divided = tokio::spawn(cpu(move || {
            let rows = match batches.as_slice() {
                [one] => one.clone(),
                many => concat_batches(&target, many).map_err(arrow)?,
            };
            Ok(if whole {
                vec![(None, rows)]
            } else {
                divide(schema, partitions, &rows)?.into_iter().map(|(key, rows)| (Some(key), rows)).collect()
            })
        }));
        ahead += bytes;
        dividing.push_back(async move { (bytes, joined(divided.await)) });
    }
    failed.map_or(Ok(()), Err)
}
