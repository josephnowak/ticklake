//! Rows to Parquet files: one partition after another, sorted, and cut between series.

use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::cast::AsArray;
use arrow_array::types::Float64Type;
use arrow_array::{Array, ArrayRef, RecordBatch, UInt32Array, UInt64Array};
use arrow_ord::partition::partition;
use arrow_ord::sort::{SortColumn, SortOptions, lexsort_to_indices};
use arrow_schema::{ArrowError, DataType, SchemaRef as ArrowSchemaRef, TimeUnit};
use arrow_select::take::{take, take_record_batch};
use futures_util::{StreamExt, TryStreamExt, stream};
use iceberg::arrow::{PartitionValueCalculator, RecordBatchPartitionSplitter, schema_to_arrow_schema};
use iceberg::spec::{DataFile, PartitionKey, PartitionSpecRef, Schema, SchemaRef, Struct, TableMetadata, Transform};
use iceberg::table::Table;
use ticklake_core::{Error, Result, SeriesKey};
use ticklake_iceberg::{Split, iceberg, ours};
use ticklake_store::Ids;

use crate::encode::{Encoded, Encoder, Open, Upload, batch, cores, count_nans, cpu, is_varied};
use crate::grid::{numbers_of, time_at};
use crate::keys::{KeyIndex, number_rows};
use crate::matrix::time_column;
use crate::spec::missing;
use crate::{Order, TableSpec};

/// Rows that go to the encoder at once. The size of a file is known only between two of them.
const CHUNK_ROWS: usize = 64 << 10;
/// Row groups are read on their own, so a read of one series needs only one of them.
const GROUP_ROWS: usize = 1 << 20;

pub(crate) fn arrow(error: ArrowError) -> Error {
    Error::invalid(format!("arrow: {error}"))
}

/// The rows with the columns of the table, in its order.
pub fn conform(table: &Table, rows: &RecordBatch) -> Result<RecordBatch> {
    conform_to(&arrow_schema(table.metadata().current_schema())?, rows)
}

/// The same with the schema of the table at hand.
pub fn conform_to(target: &ArrowSchemaRef, rows: &RecordBatch) -> Result<RecordBatch> {
    if rows.num_columns() != target.fields().len() {
        return Err(Error::invalid(format!("the table has {} columns", target.fields().len())));
    }
    named(target, rows)
}

/// The bytes of these rows alone. Columns that came in one message share its memory, and each would count all of it.
pub fn size_of(rows: &RecordBatch) -> usize {
    let of = |column: &ArrayRef| {
        let nulls = if column.nulls().is_some() { column.len().div_ceil(8) } else { 0 };
        // The usual ones without a look at their buffers: this is called for each batch, and a batch can be small.
        if let Some(width) = column.data_type().primitive_width() {
            return column.len() * width + nulls;
        }
        if let Some(text) = column.as_string_opt::<i32>() {
            let offsets = text.value_offsets();
            return (offsets[text.len()] - offsets[0]) as usize + size_of_val(offsets) + nulls;
        }
        column.to_data().get_slice_memory_size().unwrap_or(0)
    };
    rows.columns().iter().map(of).sum()
}

/// The columns of a schema, by name.
pub fn named(target: &ArrowSchemaRef, rows: &RecordBatch) -> Result<RecordBatch> {
    let schema = rows.schema_ref();
    let columns = target.fields().iter().enumerate().map(|(at, field)| {
        // Mostly they are in their places already.
        let own = schema.fields().get(at).is_some_and(|other| other.name() == field.name());
        let found = if own { Some(rows.column(at)) } else { rows.column_by_name(field.name()) };
        found.cloned().ok_or_else(|| missing(field.name()))
    });
    batch(target, columns.collect::<Result<_>>()?)
}

/// The Arrow schema of a table.
pub fn arrow_schema(schema: &Schema) -> Result<ArrowSchemaRef> {
    schema_to_arrow_schema(schema).map(Arc::new).map_err(ours)
}

/// In a table that says when each row became known: give the rows that do not say it this time.
pub fn stamp(rows: RecordBatch, spec: &TableSpec, now_us: i64) -> Result<RecordBatch> {
    let Some(name) = &spec.known_at else { return Ok(rows) };
    let at = rows.schema().index_of(name).map_err(arrow)?;
    let column = rows.column(at);
    if column.null_count() == 0 {
        return Ok(rows);
    }
    let nanos = matches!(column.data_type(), DataType::Timestamp(TimeUnit::Nanosecond, _));
    let now = if nanos { now_us * 1000 } else { now_us };
    let times = (0..column.len()).map(|row| if column.is_null(row) { None } else { time_at(column, row) });
    let filled = time_column(column.data_type(), times.map(|time| time.unwrap_or(now)).collect())?;
    let mut columns = rows.columns().to_vec();
    columns[at] = filled;
    batch(&rows.schema(), columns)
}

/// The last row of each series and time, or the one with the highest value in the column `by`. The result is sorted
/// by them.
pub(crate) fn newest(rows: &RecordBatch, spec: &TableSpec, by: Option<&str>) -> Result<RecordBatch> {
    let keys: Vec<&str> = spec.identity().into_iter().chain(spec.time.as_deref()).collect();
    last_of(rows, &keys, by)
}

/// The last row for each value of some columns, or the one with the highest value in `by`.
pub fn last_of(rows: &RecordBatch, names: &[&str], order_by: Option<&str>) -> Result<RecordBatch> {
    if rows.num_rows() == 0 {
        return Ok(rows.clone());
    }
    let sorted = sort_rows(rows, &names.iter().copied().chain(order_by).collect::<Vec<_>>())?;
    let columns = names.iter().map(|name| sorted.column_by_name(name).cloned().ok_or_else(|| missing(name)));
    let columns = columns.collect::<Result<Vec<_>>>()?;
    let last = partition(&columns).map_err(arrow)?.ranges().into_iter().map(|range| range.end as u64 - 1);
    take_record_batch(&sorted, &UInt64Array::from_iter_values(last)).map_err(arrow)
}

/// Rows in the order of some columns. Equal ones keep their order.
pub fn sort_rows(rows: &RecordBatch, names: &[&str]) -> Result<RecordBatch> {
    let options = Some(SortOptions { descending: false, nulls_first: true });
    let column = |name: &&str| {
        let values = rows.column_by_name(name).cloned().ok_or_else(|| missing(name))?;
        Ok(SortColumn { values, options })
    };
    let mut by = names.iter().map(column).collect::<Result<Vec<_>>>()?;
    // The sort may change the order of equal rows, so their number decides.
    let numbers: ArrayRef = Arc::new(UInt64Array::from_iter_values(0..rows.num_rows() as u64));
    by.push(SortColumn { values: numbers, options });
    take_record_batch(rows, &lexsort_to_indices(&by, None).map_err(arrow)?).map_err(arrow)
}

/// Write rows as files of the table's default partition spec. Nobody sees them until a commit adds
/// them. Columns are matched by name, and their types must be those of the table.
pub async fn write(table: &Table, ids: &Ids, rows: &RecordBatch) -> Result<Vec<DataFile>> {
    write_as(table, ids, rows, false, None).await
}

/// The series of all rows that were written.
pub(crate) type Seen = Arc<Mutex<HashSet<SeriesKey>>>;

pub(crate) async fn write_as(
    table: &Table,
    ids: &Ids,
    rows: &RecordBatch,
    quick: bool,
    seen: Option<Seen>,
) -> Result<Vec<DataFile>> {
    let metadata = table.metadata();
    let schema = metadata.current_schema();
    let mut rows = conform(table, rows)?;
    let spec = TableSpec::of(metadata)?;
    if spec.unique {
        rows = newest(&rows, &spec, None)?;
    }
    if rows.num_rows() == 0 {
        return Ok(Vec::new());
    }

    let partitions = metadata.default_partition_spec().clone();
    let divided: Vec<(Option<PartitionKey>, RecordBatch)> = if partitions.is_unpartitioned() {
        vec![(None, rows)]
    } else {
        let schema = schema.clone();
        let split = cpu(move || divide(schema, partitions, &rows));
        let mut split: Vec<_> = split.await?.into_iter().map(|(key, rows)| (Some(key), rows)).collect();
        // They come in the order of a hash table, which is another one in each process.
        split.sort_by_cached_key(|(key, _)| key.as_ref().map(PartitionKey::to_path));
        split
    };
    write_divided(table, ids, &spec, divided, quick, seen).await
}

/// The rows of one row group. Its batches are made one at a time, and only when a core is free to encode them, so that few
/// rows are in memory twice.
pub struct RowGroup {
    pub rows: usize,
    pub batches: Box<dyn Iterator<Item = Result<RecordBatch>> + Send>,
}

impl std::fmt::Debug for RowGroup {
    fn fmt(&self, to: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(to, "a row group of {}", self.rows)
    }
}

/// So many files are written at once, each by all cores: the next one starts while the last parts of another are sent.
const FILES_AT_ONCE: usize = 8;
/// A segment becomes about so many files. Each is sent over a connection of its own, so all are on the store much sooner than one
/// large file, and a compaction joins them soon.
const FILES_OF_SEGMENT: usize = 4;
/// But not files for fewer bytes of rows than this.
const LEAST_FILE_BYTES: f64 = (16 << 20) as f64;

/// Whether the rows of a series can go to files without a look at the others: its partitions depend only on its key and on
/// the hour, files are sorted by series, and no row takes the place of another one.
pub(crate) fn is_by_series(metadata: &TableMetadata) -> Result<bool> {
    let spec = TableSpec::of(metadata)?;
    let identity = spec.identity();
    let schema = metadata.current_schema();
    let fits = metadata.default_partition_spec().fields().iter().all(|field| {
        let name = schema.name_by_field_id(field.source_id).unwrap_or_default();
        let by_hour = matches!(field.transform, Transform::Year | Transform::Month | Transform::Day | Transform::Hour);
        identity.contains(&name) || (spec.time.as_deref() == Some(name) && by_hour)
    });
    Ok(fits && spec.order == Order::Series && !spec.unique)
}

/// The partition of each row, as a number. Those of one partition have the same.
pub(crate) fn partitions_of(metadata: &TableMetadata, rows: &RecordBatch) -> Result<Vec<u32>> {
    let spec = metadata.default_partition_spec();
    if spec.is_unpartitioned() || rows.num_rows() == 0 {
        return Ok(vec![0; rows.num_rows()]);
    }
    let values = PartitionValueCalculator::try_new(spec, metadata.current_schema())
        .and_then(|found| found.calculate(rows))
        .map_err(ours)?;
    let columns = values.as_struct().columns().to_vec();
    let found = number_rows(&columns).ok_or_else(|| Error::invalid("partitions without a number"))?;
    Ok(found.ids)
}

/// Write rows of one partition that are in the order of the table already: nothing is looked up, sorted or taken again.
/// A file has as many row groups as fit in it, and each is sent as soon as it is encoded. They are `quick` files.
pub(crate) async fn write_in_order(table: &Table, ids: &Ids, mut groups: Vec<RowGroup>) -> Result<Vec<DataFile>> {
    let metadata = table.metadata();
    let spec = TableSpec::of(metadata)?;
    if spec.unique {
        return Err(Error::invalid("a table with unique rows has to compare them"));
    }
    groups.retain(|group| group.rows > 0);
    if groups.is_empty() {
        return Ok(Vec::new());
    }
    let target = arrow_schema(metadata.current_schema())?;
    // The first rows say how all are encoded, and where they go.
    let (first, rest) = {
        let RowGroup { rows, mut batches } = groups.remove(0);
        let to = target.clone();
        cpu(move || {
            let first = batches.next().ok_or_else(|| Error::invalid("a row group without rows"))?;
            Ok((conform_to(&to, &first?)?, RowGroup { rows, batches }))
        })
        .await?
    };
    let varied =
        |at: &usize| first.column(*at).as_primitive_opt::<Float64Type>().is_some_and(|own| is_varied(own.values()));
    let varied = (0..target.fields().len()).filter(varied).map(|at| target.field(at).name().clone()).collect();
    let encoder = Arc::new(Encoder::new(metadata, target.clone(), &varied, true)?);
    let partitions = metadata.default_partition_spec().clone();
    let place = Arc::new((metadata.current_schema().clone(), partitions));
    let key_of = |rows: &RecordBatch, place: &(SchemaRef, PartitionSpecRef)| -> Result<Option<PartitionKey>> {
        if place.1.is_unpartitioned() || rows.num_rows() == 0 {
            return Ok(None);
        }
        let mut found = divide(place.0.clone(), place.1.clone(), rows)?;
        if found.len() > 1 {
            return Err(Error::invalid("these rows are of several partitions"));
        }
        Ok(found.pop().map(|(key, _)| key))
    };
    let key = key_of(&first, &place)?;
    let path = key.as_ref().map(PartitionKey::to_path);
    let names = Names::new(metadata, key.as_ref(), ids)?;
    let row_bytes = (size_of(&first) as f64 / first.num_rows().max(1) as f64).max(1.0);
    let all = rest.rows + groups.iter().map(|group| group.rows).sum::<usize>();
    let most = all.div_ceil(FILES_OF_SEGMENT).max((LEAST_FILE_BYTES / row_bytes) as usize);
    let most = most.min((spec.split.bytes as f64 / row_bytes) as usize);
    let first = RowGroup { rows: rest.rows, batches: Box::new(std::iter::once(Ok(first)).chain(rest.batches)) };
    let (mut files, mut held) = (vec![Vec::new()], 0);
    for group in std::iter::once(first).chain(groups) {
        if held > 0 && held + group.rows > most {
            files.push(Vec::new());
            held = 0;
        }
        held += group.rows;
        if let Some(file) = files.last_mut() {
            file.push(group);
        }
    }
    let upload = Upload::new(table);
    let jobs = files.into_iter().enumerate().map(|(at, own)| {
        let (encoder, upload, names) = (encoder.clone(), &upload, &names);
        let (target, place, path) = (target.clone(), place.clone(), path.clone());
        async move {
            let (mut file, groups) = encoder.assemble()?;
            let groups = Arc::new(groups);
            let jobs = own.into_iter().enumerate().map(|(at, group)| {
                let (encoder, groups, target) = (encoder.clone(), groups.clone(), target.clone());
                let (place, path) = (place.clone(), path.clone());
                cpu(move || {
                    let mut nans = HashMap::new();
                    let batches = group.batches.map(|rows| {
                        let rows = conform_to(&target, &rows?)?;
                        if rows.num_rows() > 0 && key_of(&rows, &place)?.as_ref().map(PartitionKey::to_path) != path {
                            return Err(Error::invalid("these rows are of several partitions"));
                        }
                        count_nans(encoder.schema(), &rows, &mut nans);
                        Ok(rows)
                    });
                    let group = groups.encode(at, batches)?;
                    Ok((group, nans))
                })
            });
            let path = names.path(at);
            let mut to = upload.open(&path).await?;
            let (mut nans, mut written) = (HashMap::<i32, u64>::new(), 0);
            let mut jobs = stream::iter(jobs).buffered(cores());
            while let Some((group, own)) = jobs.try_next().await? {
                own.into_iter().for_each(|(column, count)| *nans.entry(column).or_default() += count);
                file.append(group)?;
                let part = file.take();
                written += part.len() as u64;
                to.write(part).await.map_err(ours)?;
            }
            let (one, size) = file.finish_after(written, &encoder, nans)?;
            to.write(one.data.clone()).await.map_err(ours)?;
            let sent = to.close().await.map_err(ours)?;
            if sent.size != size {
                return Err(Error::Storage(format!("{path} has {} bytes and not {size}", sent.size)));
            }
            let mut file = names.place(one).file;
            file.file_path(path);
            Ok(vec![file.build().map_err(|error| Error::invalid(error.to_string()))?])
        }
    });
    upload.all(stream::iter(jobs), FILES_AT_ONCE).await
}

/// Write the files of some partitions.
pub(crate) async fn write_divided(
    table: &Table,
    ids: &Ids,
    spec: &TableSpec,
    divided: Vec<(Option<PartitionKey>, RecordBatch)>,
    quick: bool,
    seen: Option<Seen>,
) -> Result<Vec<DataFile>> {
    let metadata = table.metadata();
    let Some((_, first)) = divided.first() else { return Ok(Vec::new()) };
    let target = first.schema();
    let varied = |at: &usize| {
        let mut columns = divided.iter().filter_map(|(_, rows)| rows.column(*at).as_primitive_opt::<Float64Type>());
        columns.any(|column| is_varied(column.values()))
    };
    let varied = (0..target.fields().len()).filter(varied).map(|at| target.field(at).name().clone()).collect();
    let encoder = Encoder::new(metadata, target, &varied, quick)?;
    let files = Arc::new(Files { spec: spec.clone(), quick, encoder, seen });
    let upload = Upload::new(table);
    let jobs = divided.into_iter().map(|(key, rows)| {
        let (files, upload) = (files.clone(), &upload);
        async move {
            let names = Names::new(metadata, key.as_ref(), ids)?;
            let encoded = files.encode(rows).await?;
            let mut written = Vec::with_capacity(encoded.len());
            for (at, one) in encoded.into_iter().enumerate() {
                written.push(upload.store(names.path(at), names.place(one)).await?);
            }
            Ok(written)
        }
    });
    upload.all(stream::iter(jobs), cores()).await
}

/// The rows of each partition, in the order in which they come.
///
/// Live rows are mostly of one day, and others come in long runs of a partition. So only the first row of each run is looked
/// at: the splitter of `iceberg` makes a value of every row, which took most of the time of a segment.
pub(crate) fn divide(
    schema: SchemaRef,
    spec: PartitionSpecRef,
    rows: &RecordBatch,
) -> Result<Vec<(PartitionKey, RecordBatch)>> {
    let values =
        PartitionValueCalculator::try_new(&spec, &schema).and_then(|found| found.calculate(rows)).map_err(ours)?;
    let values = values.as_struct();
    let splitter = RecordBatchPartitionSplitter::try_new_with_computed_values(schema, spec).map_err(ours)?;
    let key = |row: usize| {
        let mut one = splitter.split(&rows.slice(row, 1)).map_err(ours)?;
        one.pop().map(|(key, _)| key).ok_or_else(|| Error::invalid("a row without a partition"))
    };
    let runs = partition(values.columns()).map_err(arrow)?.ranges();
    if runs.len() == 1 {
        return Ok(vec![(key(0)?, rows.clone())]);
    }
    // Runs of the same partition go together, in their order.
    let starts = UInt32Array::from_iter_values(runs.iter().map(|run| run.start as u32));
    let firsts = values.columns().iter().map(|column| take(column, &starts, None).map_err(arrow));
    let firsts = firsts.collect::<Result<Vec<_>>>()?;
    if let Some(found) = number_rows(&firsts) {
        let mut own: Vec<Vec<u32>> = vec![Vec::new(); found.distinct.len()];
        for (run, &id) in runs.iter().zip(&found.ids) {
            own[id as usize].extend(run.start as u32..run.end as u32);
        }
        let group = |own: Vec<u32>| {
            let key = key(own[0] as usize)?;
            Ok((key, take_record_batch(rows, &UInt32Array::from(own)).map_err(arrow)?))
        };
        return own.into_iter().map(group).collect();
    }
    let numbers: ArrayRef = Arc::new(UInt32Array::from_iter_values(0..runs.len() as u32));
    let by = firsts.iter().chain([&numbers]).map(|values| SortColumn { values: values.clone(), options: None });
    let order = lexsort_to_indices(&by.collect::<Vec<_>>(), None).map_err(arrow)?;
    let sorted = firsts.iter().map(|column| take(column, &order, None).map_err(arrow)).collect::<Result<Vec<_>>>()?;
    let groups = partition(&sorted).map_err(arrow)?.ranges();
    let group = |group: Range<usize>| {
        let own = order.values()[group].iter().map(|&run| runs[run as usize].clone());
        let own: Vec<u32> = own.flat_map(|run| run.start as u32..run.end as u32).collect();
        let first = own.first().map_or(0, |&row| row as usize);
        Ok((key(first)?, take_record_batch(rows, &UInt32Array::from(own)).map_err(arrow)?))
    };
    groups.into_iter().map(group).collect()
}

/// Where the files of a partition go.
pub(crate) struct Names {
    prefix: String,
    partition: Struct,
    spec_id: i32,
    order_id: i32,
}

impl Names {
    pub(crate) fn new(metadata: &TableMetadata, key: Option<&PartitionKey>, ids: &Ids) -> Result<Self> {
        let directory = key.map_or_else(String::new, |key| format!("{}/", key.to_path()));
        Ok(Self {
            prefix: format!("{}/data/{directory}{:032x}", metadata.location(), ids.next()?),
            partition: key.map_or_else(Struct::empty, |key| key.data().clone()),
            spec_id: metadata.default_partition_spec_id(),
            order_id: metadata.default_sort_order_id() as i32,
        })
    }

    pub(crate) fn path(&self, at: usize) -> String {
        format!("{}-{at:05}.parquet", self.prefix)
    }

    /// Say where a file belongs, and that its rows are in the order of the table.
    pub(crate) fn place(&self, mut encoded: Encoded) -> Encoded {
        encoded.file.partition(self.partition.clone()).partition_spec_id(self.spec_id).sort_order_id(self.order_id);
        encoded
    }
}

struct Files {
    spec: TableSpec,
    quick: bool,
    encoder: Encoder,
    seen: Option<Seen>,
}

impl Files {
    /// The files of one partition.
    async fn encode(self: &Arc<Self>, rows: RecordBatch) -> Result<Vec<Encoded>> {
        let this = self.clone();
        let split = self.spec.split;
        let free = split.rows.is_none() && split.keys.is_none();
        let (rows, order, starts, files) = cpu(move || {
            let (order, starts, series) = order(&rows, &this.spec)?;
            if let Some(seen) = &this.seen {
                let series = match series {
                    Some(series) => series,
                    None => {
                        let mut keys = KeyIndex::new(&this.spec.identity(), this.spec.placement()?);
                        keys.number(&rows)?;
                        keys.into_series()
                    }
                };
                seen.lock().unwrap_or_else(PoisonError::into_inner).extend(series);
            }
            let mut files = (size_of(&rows) as u64).div_ceil(split.bytes.max(1)) as usize;
            if files > 1 && free && !this.quick {
                files = this.count_files(&rows, &order)?;
            }
            Ok((rows, order, starts, files))
        })
        .await?;
        // Files that will soon be written again can end anywhere. Others end between two series, if they can.
        if free && rows.num_rows() > CHUNK_ROWS && (files <= 1 || self.quick || !starts.is_empty()) {
            let mut found = Vec::new();
            for own in cuts(rows.num_rows(), files, if self.quick { &[] } else { &starts }) {
                // All cores work on each file.
                let groups = own.len().div_ceil(CHUNK_ROWS).min(cores()).max(own.len().div_ceil(GROUP_ROWS));
                found.push(self.encode_groups(rows.clone(), order.slice(own.start, own.len()), groups).await?);
            }
            return Ok(found);
        }
        let this = self.clone();
        cpu(move || this.encode_files(&take_record_batch(&rows, &order).map_err(arrow)?)).await
    }

    /// How many files these rows need, by how small some of them become.
    fn count_files(&self, rows: &RecordBatch, order: &UInt32Array) -> Result<usize> {
        let some = order.slice(order.len() / 2, (order.len() / 2).min(CHUNK_ROWS));
        let some = take_record_batch(rows, &some).map_err(arrow)?;
        let mut file = self.encoder.open()?;
        file.write(&some)?;
        let small = file.finish()?.data.len() as f64 / size_of(&some).max(1) as f64;
        Ok((size_of(rows) as f64 * small / self.spec.split.bytes.max(1) as f64).ceil().max(1.0) as usize)
    }

    /// One file, whose row groups are made at the same time.
    async fn encode_groups(self: &Arc<Self>, rows: RecordBatch, order: UInt32Array, count: usize) -> Result<Encoded> {
        let (mut file, groups) = self.encoder.assemble()?;
        let groups = Arc::new(groups);
        let size = order.len().div_ceil(count);
        let jobs = (0..count).map(|at| {
            let (this, groups, rows) = (self.clone(), groups.clone(), rows.clone());
            let start = (at * size).min(order.len());
            let own = order.slice(start, size.min(order.len() - start));
            cpu(move || {
                let rows = take_record_batch(&rows, &own).map_err(arrow)?;
                let mut nans = HashMap::new();
                count_nans(this.encoder.schema(), &rows, &mut nans);
                Ok((groups.encode(at, std::iter::once(Ok(rows)))?, nans))
            })
        });
        let mut nans = HashMap::<i32, u64>::new();
        for done in futures_util::future::try_join_all(jobs).await? {
            file.append(done.0)?;
            done.1.into_iter().for_each(|(column, count)| *nans.entry(column).or_default() += count);
        }
        file.finish(&self.encoder, nans)
    }

    /// Files that end where the limits of the table say. The rows are in their order.
    fn encode_files(&self, rows: &RecordBatch) -> Result<Vec<Encoded>> {
        // Files are cut where these change.
        let together = match self.spec.order {
            Order::Series => self.spec.identity(),
            Order::Time => self.spec.time.as_deref().into_iter().collect(),
        };
        let columns = together.iter().map(|name| rows.column_by_name(name).cloned().ok_or_else(|| missing(name)));
        let groups = partition(&columns.collect::<Result<Vec<_>>>()?).map_err(arrow)?.ranges();

        let mut files = Vec::new();
        let mut open: Option<Open<'_>> = None;
        let mut fill = Fill::default();
        for range in groups {
            for piece in pieces(range, self.spec.split) {
                let bytes = open.as_ref().map_or(0, Open::bytes);
                if fill.is_full(&piece, bytes, self.spec.split) {
                    self.append(&mut open, rows, fill.take_pending())?;
                    files.extend(open.take().map(Open::finish).transpose()?);
                    fill = Fill::default();
                }
                if fill.pending.is_empty() {
                    fill.pending.start = piece.rows.start;
                }
                fill.pending.end = piece.rows.end;
                fill.rows += piece.rows.len() as u64;
                fill.keys += u64::from(piece.first);
                if fill.pending.len() >= CHUNK_ROWS {
                    self.append(&mut open, rows, fill.take_pending())?;
                }
            }
        }
        self.append(&mut open, rows, fill.take_pending())?;
        files.extend(open.map(Open::finish).transpose()?);
        Ok(files)
    }

    fn append<'a>(&'a self, open: &mut Option<Open<'a>>, rows: &RecordBatch, range: Range<usize>) -> Result<()> {
        if range.is_empty() {
            return Ok(());
        }
        let file = match open {
            Some(file) => file,
            None => open.insert(self.encoder.open()?),
        };
        file.write(&rows.slice(range.start, range.len()))
    }
}

/// Divide rows into about equal parts, between two of `starts` if one is near.
fn cuts(rows: usize, parts: usize, starts: &[u32]) -> Vec<Range<usize>> {
    let size = rows.div_ceil(parts.max(1)).max(1);
    let mut cuts = Vec::with_capacity(parts);
    let mut last = 0;
    for target in (size..rows).step_by(size) {
        let next = starts.get(starts.partition_point(|&start| (start as usize) < target));
        let next = next.map_or(rows, |&start| start as usize);
        let cut = if starts.is_empty() || next - target > size { target } else { next };
        if cut > last && cut < rows {
            cuts.push(last..cut);
            last = cut;
        }
    }
    cuts.push(last..rows);
    cuts
}

/// What is in the open file, or about to go there.
#[derive(Default)]
struct Fill {
    /// Rows that the encoder does not have yet.
    pending: Range<usize>,
    rows: u64,
    keys: u64,
}

impl Fill {
    fn take_pending(&mut self) -> Range<usize> {
        let taken = self.pending.clone();
        self.pending = taken.end..taken.end;
        taken
    }

    /// Whether `piece` belongs in another file. A file ends before a new series, and inside one only if
    /// that series alone is too large.
    fn is_full(&self, piece: &Piece, bytes: u64, split: Split) -> bool {
        if self.rows == 0 {
            return false;
        }
        let rows = split.rows.is_some_and(|limit| self.rows + piece.rows.len() as u64 > limit);
        let keys = split.keys.is_some_and(|limit| piece.first && self.keys >= limit);
        // Within a series it may grow to double, so that few of them end up in two files.
        let limit = if piece.first { split.bytes } else { split.bytes.saturating_mul(2) };
        rows || keys || bytes >= limit
    }
}

/// Some rows of one series that stay together.
struct Piece {
    rows: Range<usize>,
    /// The series starts here.
    first: bool,
}

fn pieces(series: Range<usize>, split: Split) -> impl Iterator<Item = Piece> {
    let most = split.rows.map_or(CHUNK_ROWS, |rows| CHUNK_ROWS.min(usize::try_from(rows).unwrap_or(CHUNK_ROWS)));
    series
        .clone()
        .step_by(most.max(1))
        .map(move |start| Piece { rows: start..series.end.min(start + most), first: start == series.start })
}

/// The order of rows in a file, and if it was found by series, where each one starts and which ones there are.
type Ordered = (UInt32Array, Vec<u32>, Option<Vec<SeriesKey>>);

/// The rows in the order of the table.
fn order(rows: &RecordBatch, spec: &TableSpec) -> Result<Ordered> {
    if spec.order == Order::Series
        && let Some(found) = order_by_series(rows, spec)?
    {
        return Ok(found);
    }
    let column = |name| {
        let values = rows.column_by_name(name).cloned().ok_or_else(|| missing(name))?;
        Ok(SortColumn { values, options: Some(SortOptions { descending: false, nulls_first: true }) })
    };
    let columns = spec.order_by().into_iter().map(column).collect::<Result<Vec<_>>>()?;
    Ok((lexsort_to_indices(&columns, None).map_err(arrow)?, Vec::new(), None))
}

/// The same without a comparison of rows: each series has a number, and the rows of one are mostly in the order of time as
/// they come. Equal rows keep their order. `None` if the time does not allow it.
fn order_by_series(rows: &RecordBatch, spec: &TableSpec) -> Result<Option<Ordered>> {
    let times = match &spec.time {
        None => None,
        Some(name) => {
            let times = rows.column_by_name(name).ok_or_else(|| missing(name))?;
            let Some(times) = numbers_of(times).filter(|_| times.null_count() == 0) else { return Ok(None) };
            Some(times)
        }
    };
    let mut keys = KeyIndex::new(&spec.identity(), spec.placement()?);
    let ids = keys.number(rows)?.ids;
    let mut sorted: Vec<u32> = (0..keys.len() as u32).collect();
    sorted.sort_unstable_by_key(|&id| keys.series(id));
    // Where the rows of each series start.
    let mut counts = vec![0u32; keys.len()];
    ids.iter().for_each(|&id| counts[id as usize] += 1);
    let mut next = vec![0u32; keys.len()];
    let mut start = 0;
    let mut starts = Vec::with_capacity(keys.len());
    for &id in &sorted {
        next[id as usize] = start;
        starts.push(start);
        start += counts[id as usize];
    }
    let mut order = vec![0u32; ids.len()];
    for (row, &id) in ids.iter().enumerate() {
        let at = &mut next[id as usize];
        order[*at as usize] = row as u32;
        *at += 1;
    }
    if let Some(times) = times {
        for id in 0..keys.len() {
            let own = &mut order[(next[id] - counts[id]) as usize..next[id] as usize];
            if !own.is_sorted_by_key(|&row| times[row as usize]) {
                own.sort_by_key(|&row| times[row as usize]);
            }
        }
    }
    Ok(Some((order.into(), starts, Some(keys.into_series()))))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use arrow_array::types::{Int64Type, TimestampMicrosecondType};
    use arrow_array::{Int64Array, StringArray, TimestampMicrosecondArray};
    use iceberg::spec::{NestedField, PrimitiveType, Transform, Type};
    use ticklake_core::Rng;
    use ticklake_iceberg::Divide;

    use super::*;

    /// The short ways give what the long ones give.
    #[test]
    fn rows_are_divided_and_ordered_as_by_the_book() {
        let field = |id, name, kind| Arc::new(NestedField::required(id, name, Type::Primitive(kind)));
        let fields = [
            field(1, "name", PrimitiveType::String),
            field(2, "id", PrimitiveType::Long),
            field(3, "time", PrimitiveType::Timestamp),
            field(4, "row", PrimitiveType::Long),
        ];
        let schema = Schema::builder().with_fields(fields).build().unwrap();
        for seed in 0..60 {
            let rng = &mut Rng::new(seed);
            let mut spec = TableSpec::new(&["id"], &["name"], Some("time"));
            spec.partition = vec![Divide::new("time", Transform::Day)];
            if rng.below(2) == 0 {
                spec.partition.push(Divide::new("id", Transform::Bucket(3)));
            }
            let created = spec.create(schema.clone()).unwrap();
            let count = 1 + rng.below(300) as i64;
            let (days, sorted) = (1 + rng.below(3), rng.below(2) == 0);
            let mut times: Vec<i64> = (0..count).map(|_| rng.below(days * 86_400) as i64 * 1_000_000).collect();
            if sorted {
                times.sort_unstable();
            }
            let ids: Vec<i64> = (0..count).map(|_| rng.below(12) as i64 - 6).collect();
            let columns: Vec<ArrayRef> = vec![
                Arc::new(StringArray::from_iter_values(ids.iter().map(|id| format!("n{}", id.rem_euclid(4))))),
                Arc::new(Int64Array::from(ids)),
                Arc::new(TimestampMicrosecondArray::from(times)),
                Arc::new(Int64Array::from_iter_values(0..count)),
            ];
            let rows = RecordBatch::try_new(arrow_schema(&created.schema).unwrap(), columns).unwrap();
            let bound = created.partition.clone().bind(Arc::new(created.schema.clone())).unwrap();
            let (table, partitions) = (Arc::new(created.schema.clone()), Arc::new(bound));

            let numbers = |rows: &RecordBatch| rows.column(3).as_primitive::<Int64Type>().values().to_vec();
            let found = divide(table.clone(), partitions.clone(), &rows).unwrap();
            let found: BTreeMap<_, _> = found.iter().map(|(key, rows)| (key.to_path(), numbers(rows))).collect();
            let long = RecordBatchPartitionSplitter::try_new_with_computed_values(table, partitions).unwrap();
            let long = long.split(&rows).unwrap();
            assert_eq!(found, long.iter().map(|(key, rows)| (key.to_path(), numbers(rows))).collect());

            let sorted = take_record_batch(&rows, &order(&rows, &spec).unwrap().0).unwrap();
            let key = |rows: &RecordBatch, row: usize| {
                let time = rows.column(2).as_primitive::<TimestampMicrosecondType>().value(row);
                let id = rows.column(1).as_primitive::<Int64Type>().value(row);
                (rows.column(0).as_string::<i32>().value(row).to_owned(), id, time, numbers(rows)[row])
            };
            let mut wanted: Vec<_> = (0..rows.num_rows()).map(|row| key(&rows, row)).collect();
            wanted.sort();
            assert_eq!((0..rows.num_rows()).map(|row| key(&sorted, row)).collect::<Vec<_>>(), wanted);
        }
    }
}
