//! A read in parts that need nothing from each other, for many processes: Dask, Ray, or a pool of workers.
//!
//! A chunk names the files that it reads, so nobody plans again. A file is never split, and in a table with unique rows
//! all copies of a cell are in one chunk. Together the chunks have each row of the read once.

use std::collections::{BTreeMap, HashMap, HashSet};

use arrow_array::RecordBatch;
use futures_util::stream::BoxStream;
use futures_util::{StreamExt, TryStreamExt, stream};
use iceberg::spec::{DataFile, Datum};
use iceberg::table::Table;
use serde::{Deserialize, Serialize};
use ticklake_core::{Component, Error, Result};
use ticklake_iceberg::iceberg;

use crate::grid::{component_of, time_of};
use crate::series::{project, stream_tasks, times_of};
use crate::tail::{Data, FileRef, Selection, Tail, tasks_of};
use crate::{Lookup, SeriesTable, TableSpec};

/// A part of a read. Its files stay for as long as snapshots are kept.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Chunk {
    pub table: String,
    /// In the order in which they were committed.
    pub files: Vec<FileRef>,
    pub selection: Selection,
    pub columns: Option<Vec<String>>,
    /// How many rows its files have, before anything is filtered.
    pub stored_rows: u64,
    /// Rows that only the memory of nodes had. They do not go through serde.
    #[serde(skip)]
    pub live: Vec<RecordBatch>,
}

/// What must stay together when a read is divided.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Together {
    /// The copies of a cell, in a table with unique rows. Otherwise nothing.
    Cells,
    /// Rows of the same time. The chunks are in the order of time, and share none.
    Times,
}

/// Something that a chunk can have, with the times that it covers.
struct Item {
    first: i64,
    last: i64,
    /// Per column of the identity, the lowest and the highest value, if they are known.
    keys: Vec<Option<(Component, Component)>>,
    /// Newer data has a higher number.
    number: i64,
    rows: u64,
    data: Held,
}

enum Held {
    File(FileRef, String),
    Rows(RecordBatch),
}

impl Item {
    /// Whether both can have the same series.
    fn meets(&self, other: &Self) -> bool {
        self.keys.iter().zip(&other.keys).all(|(own, other)| match (own, other) {
            (Some((low, high)), Some((from, to))) => low <= to && from <= high,
            _ => true,
        })
    }
}

/// Items that have to be together, each group in the order of the first time.
fn group(mut items: Vec<Item>, meet: impl Fn(&Item, &Item) -> bool) -> Vec<Vec<Item>> {
    items.sort_by_key(|item| item.first);
    // Each item points to an earlier one of its group, or to itself.
    let mut leads: Vec<usize> = (0..items.len()).collect();
    let find = |leads: &mut Vec<usize>, mut at: usize| {
        while leads[at] != at {
            leads[at] = leads[leads[at]];
            at = leads[at];
        }
        at
    };
    // Those whose time has not passed.
    let mut open: Vec<usize> = Vec::new();
    for at in 0..items.len() {
        open.retain(|&other| items[other].last >= items[at].first);
        for &other in &open {
            if meet(&items[other], &items[at]) {
                let (a, b) = (find(&mut leads, other), find(&mut leads, at));
                leads[a.max(b)] = a.min(b);
            }
        }
        open.push(at);
    }
    let mut groups = BTreeMap::<usize, Vec<Item>>::new();
    for (at, item) in items.into_iter().enumerate() {
        groups.entry(find(&mut leads, at)).or_default().push(item);
    }
    groups.into_values().collect()
}

impl Chunk {
    /// Whether a series and time can be in it more than once. A file has each only once, if the table has unique rows, but
    /// live rows are as they came.
    pub fn has_copies(&self) -> bool {
        self.files.len() > 1 || !self.live.is_empty()
    }
}

impl SeriesTable {
    /// Together a read of a table that was loaded before into chunks of about `rows` rows.
    pub async fn split(
        &self,
        table: &Table,
        lookup: &Lookup,
        tail: &Tail,
        rows: u64,
        together: Together,
    ) -> Result<Vec<Chunk>> {
        if self.catalog().has_row_deletes(table).await? {
            return Err(Error::invalid("another engine has deleted single rows: compact the table before a split"));
        }
        let spec = TableSpec::of(table.metadata())?;
        let Some(lookup) = self.resolve(table, lookup).await? else { return Ok(Vec::new()) };
        let selection = Selection::of(&lookup, &spec);
        let time = spec.time.as_deref().and_then(|name| table.metadata().current_schema().field_id_by_name(name));
        let ids: Vec<Option<i32>> =
            spec.identity().iter().map(|name| table.metadata().current_schema().field_id_by_name(name)).collect();
        let keys = |file: &DataFile| {
            let bound = |bounds: &HashMap<i32, Datum>, id: Option<i32>| component_of(bounds.get(&id?)?);
            let key = |id: &Option<i32>| Some((bound(file.lower_bounds(), *id)?, bound(file.upper_bounds(), *id)?));
            ids.iter().map(key).collect()
        };
        let covers = |file: &DataFile| {
            let bound = |bounds: &HashMap<i32, Datum>| time.and_then(|id| time_of(bounds.get(&id)?));
            // Without bounds it could have any time.
            (bound(file.lower_bounds()).unwrap_or(i64::MIN), bound(file.upper_bounds()).unwrap_or(i64::MAX))
        };
        let item = |reference: FileRef, file: &DataFile, number: i64, place: String| {
            let (first, last) = covers(file);
            Item {
                first,
                last,
                keys: keys(file),
                number,
                rows: file.record_count(),
                data: Held::File(reference, place),
            }
        };

        let mut items = Vec::new();
        let wanted: HashSet<String> = lookup.files(table).await?.into_iter().collect();
        for live in self.catalog().live_files(table, table.metadata().current_snapshot()).await? {
            let file = live.entry.data_file();
            if wanted.contains(file.file_path()) {
                let reference = FileRef::new(table, live.spec_id, file.clone())?;
                let place = file.file_path().to_owned();
                items.push(item(reference, file, live.entry.sequence_number().unwrap_or(0), place));
            }
        }
        // What the snapshot does not have is newer, in its own order.
        let mut number = i64::MAX / 2;
        for piece in tail.missing(table)? {
            number += 1;
            match &piece.data {
                Data::Files(files) => {
                    for reference in files {
                        let file = reference.open(table)?;
                        let place = file.file_path().to_owned();
                        items.push(item(reference.clone(), &file, number, place));
                    }
                }
                Data::Rows(rows) => {
                    let Some(rows) = selection.filter(rows, &spec)? else { continue };
                    let times = spec.time.as_deref().map(|name| times_of(&rows, name)).transpose()?.unwrap_or_default();
                    let first = times.iter().min().copied().unwrap_or(i64::MIN);
                    let last = times.iter().max().copied().unwrap_or(i64::MAX);
                    let size = rows.num_rows() as u64;
                    if size > 0 {
                        let keys = vec![None; ids.len()];
                        items.push(Item { first, last, keys, number, rows: size, data: Held::Rows(rows) });
                    }
                }
            }
        }

        let groups = if together == Together::Times {
            group(items, |_, _| true)
        } else if spec.unique {
            group(items, Item::meets)
        } else {
            // The directories are those of the partitions, and names in one sort by when they were written.
            items.sort_by(|a, b| place(a).cmp(place(b)));
            items.into_iter().map(|item| vec![item]).collect()
        };

        let empty = || Chunk {
            table: self.name().into(),
            files: Vec::new(),
            selection: selection.clone(),
            columns: lookup.columns.clone(),
            stored_rows: 0,
            live: Vec::new(),
        };
        let mut chunks: Vec<(u64, Chunk)> = Vec::new();
        for mut group in groups {
            let size: u64 = group.iter().map(|item| item.rows).sum();
            if chunks.last().is_none_or(|(held, _)| held + size > rows) {
                chunks.push((0, empty()));
            }
            let Some((held, chunk)) = chunks.last_mut() else { continue };
            *held += size;
            group.sort_by_key(|item| item.number);
            for item in group {
                match item.data {
                    Held::File(file, _) => {
                        chunk.stored_rows += item.rows;
                        chunk.files.push(file);
                    }
                    Held::Rows(rows) => chunk.live.push(rows),
                }
            }
        }
        Ok(chunks.into_iter().map(|(_, chunk)| chunk).collect())
    }

    /// The rows of a chunk, as a read of the whole would give them.
    pub async fn read_chunk(&self, chunk: &Chunk) -> Result<Vec<RecordBatch>> {
        let table = self.catalog().load(self.name()).await?;
        self.stream_chunk(&table, chunk, chunk.files.len().clamp(1, 16)).try_collect().await
    }

    /// The same as they are read, `at_once` files at a time. Only files that may have copies of the same cells are held in
    /// memory together.
    pub fn stream_chunk(
        &self,
        table: &Table,
        chunk: &Chunk,
        at_once: usize,
    ) -> BoxStream<'static, Result<RecordBatch>> {
        let (table, chunk) = (table.clone(), chunk.clone());
        let open = async move {
            let spec = TableSpec::of(table.metadata())?;
            let mut lookup = chunk.selection.lookup(&spec, table.metadata().current_schema())?;
            lookup.columns = chunk.columns.clone();
            let files = chunk.files.iter().map(|file| file.open(&table)).collect::<Result<Vec<_>>>()?;
            if spec.unique && chunk.has_copies() {
                let rows = Self::gather(&table, &spec, lookup, None, files, chunk.live).await?;
                return Ok(stream::iter(rows.into_iter().map(Ok)).boxed());
            }
            let live = chunk.live.into_iter().map(move |rows| match &chunk.columns {
                Some(names) => project(&rows, names),
                None => Ok(rows),
            });
            let live = stream::iter(live.collect::<Vec<_>>());
            if files.is_empty() {
                return Ok(live.boxed());
            }
            let stored = stream_tasks(&table, tasks_of(&table, files, &lookup)?, Some(at_once))?;
            Ok::<_, Error>(stored.chain(live).boxed())
        };
        stream::once(open).try_flatten().boxed()
    }

    /// A chunk of rows that were read already. They have all columns that `lookup` asks for.
    pub fn chunk_of(&self, table: &Table, lookup: &Lookup, live: Vec<RecordBatch>) -> Result<Vec<Chunk>> {
        let selection = Selection::of(lookup, &TableSpec::of(table.metadata())?);
        let (table, columns) = (self.name().into(), lookup.columns.clone());
        let chunk = Chunk { table, files: Vec::new(), selection, columns, stored_rows: 0, live: Vec::new() };
        // One each, because they are what they should be, and need no merge.
        Ok(live.into_iter().map(|rows| Chunk { live: vec![rows], ..chunk.clone() }).collect())
    }
}

fn place(item: &Item) -> &str {
    match &item.data {
        Held::File(_, place) => place,
        Held::Rows(_) => "\u{10ffff}",
    }
}
