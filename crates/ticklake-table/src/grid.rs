//! Files to dense grids.
//!
//! Every row of a file goes straight from the decoder to its cell. Row groups are fetched and decoded on
//! their own, on all cores, and they write into the same grids: the cells are atomics, which cost nothing
//! here, because plain stores are all that is needed when no two tasks have the same cell. When files can
//! hold the same cell, those with newer data come later (`levels`).

use std::borrow::Cow;
use std::cmp::Ordering;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering::Relaxed};

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal64Type, Decimal128Type, Float32Type, Float64Type, Int32Type, Int64Type,
    TimestampMicrosecondType, TimestampNanosecondType,
};
use arrow_array::{Array, ArrayRef, RecordBatch, StringArray};
use arrow_buffer::{NullBuffer, ScalarBuffer};
use arrow_schema::{DataType, Schema as ArrowSchema, TimeUnit};
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, future, stream};
use iceberg::io::FileRead;
use iceberg::spec::{DataFile, Datum, PrimitiveLiteral};
use iceberg::table::Table;
use parquet::DecodeResult;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions, RowSelection};
use parquet::arrow::push_decoder::ParquetPushDecoderBuilder;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataPushDecoder};
use ticklake_core::{Component, Error, Result, SeriesKey};
use ticklake_iceberg::{LiveFile, iceberg, ours};

use crate::encode::{cores, cpu, narrow, parquet_error};
use crate::matrix::Codec;
use crate::semi_dense::{self, Blocks, Shape, shape_of};
use crate::tail::Fresh;
use crate::write::arrow;

/// Rows that are decoded at once: they and their cells stay in the cache of a core.
pub(crate) const BATCH_ROWS: usize = 16 << 10;
/// The first request for a file. It mostly holds the whole footer, or the whole file.
const FOOTER_BYTES: u64 = 128 << 10;
/// Ranges that are this near are fetched as one, up to a size.
const GAP_BYTES: u64 = 256 << 10;
const FETCH_BYTES: u64 = 16 << 20;

/// No row, or no column.
pub(crate) const NONE: u32 = u32::MAX;
const NO_CELL: usize = usize::MAX;

/// The rows of a grid.
#[derive(Debug)]
pub(crate) struct Rows {
    /// The length of a row in the unit of the table's time: 1, or a day.
    unit: i64,
    times: Vec<i64>,
    /// The row of each time from the first to the last, unless they are too far apart.
    direct: Vec<u32>,
}

impl Rows {
    /// The times are strictly increasing. With a `unit`, they count it: days, and not microseconds.
    pub(crate) fn new(times: Vec<i64>, unit: i64) -> Result<Self> {
        if times.is_empty() || times.windows(2).any(|pair| pair[0] >= pair[1]) || times.len() >= NONE as usize {
            return Err(Error::invalid("times must be strictly increasing, and at least one"));
        }
        let length = times[times.len() - 1].checked_sub(times[0]).filter(|&length| length < 1 << 22);
        let mut direct = Vec::new();
        if let Some(length) = length {
            direct.resize(length as usize + 1, NONE);
            for (row, time) in times.iter().enumerate() {
                direct[(time - times[0]) as usize] = row as u32;
            }
        }
        Ok(Self { unit, times, direct })
    }

    fn len(&self) -> usize {
        self.times.len()
    }

    /// Whether several rows of a series may belong to one row of the grid.
    pub(crate) fn joins(&self) -> bool {
        self.unit > 1
    }

    #[inline]
    pub(crate) fn find(&self, time: i64) -> u32 {
        let time = if self.unit == 1 { time } else { time.div_euclid(self.unit) };
        if self.direct.is_empty() {
            return self.times.binary_search(&time).map_or(NONE, |row| row as u32);
        }
        let from_first = time.wrapping_sub(self.times[0]) as u64;
        usize::try_from(from_first).ok().and_then(|at| self.direct.get(at)).copied().unwrap_or(NONE)
    }

    /// Whether a time from `low` to `high` has a row.
    fn meets(&self, low: i64, high: i64) -> bool {
        let next = self.times.partition_point(|&time| time < low.div_euclid(self.unit));
        self.times.get(next).is_some_and(|&time| time <= high.div_euclid(self.unit))
    }
}

/// The columns of a grid: whole identities, sorted. Two of them may share a column, when a key is asked
/// for without its cluster and has two.
#[derive(Debug)]
pub(crate) struct Columns {
    pub(crate) series: Vec<(SeriesKey, u32)>,
    /// The values of each part of the identity, sorted.
    parts: Vec<Vec<Component>>,
}

impl Columns {
    pub(crate) fn new(mut series: Vec<(SeriesKey, u32)>) -> Self {
        series.sort_unstable();
        let width = series.first().map_or(0, |series| series.0.components().len());
        let part = |at: usize| {
            let mut values: Vec<_> = series.iter().map(|series| series.0.components()[at].clone()).collect();
            values.sort_unstable();
            values.dedup();
            values
        };
        Self { parts: (0..width).map(part).collect(), series }
    }

    /// Whether a series can have a value between these in one part of its identity.
    fn meets(&self, part: usize, low: &Component, high: &Component) -> bool {
        let Some(values) = self.parts.get(part) else { return false }; // no series at all
        values.get(values.partition_point(|value| value < low)).is_some_and(|value| value <= high)
    }
}

/// The first rows of a grid, which are not read again.
#[derive(Debug, Default)]
pub(crate) struct Head {
    pub(crate) rows: usize,
    /// Their values, for each field.
    pub(crate) grids: Vec<ScalarBuffer<f64>>,
}

/// A grid that is filled.
#[derive(Debug)]
pub(crate) struct Target {
    pub(crate) rows: Rows,
    pub(crate) columns: Columns,
    pub(crate) width: usize,
    /// What the grid has before the first one of `rows`.
    pub(crate) head: Head,
    /// The rows of each column that may have values.
    pub(crate) lives: Option<Vec<Range<u32>>>,
    /// The id, the codec and the cells of each field, which are the bits of numbers.
    pub(crate) fields: Vec<(i32, Codec, Vec<AtomicU64>)>,
    /// When several rows of a series fall into a cell: the time of the one that is there.
    latest: Option<Vec<AtomicI64>>,
    /// The ids of the columns of the identity, and of the time.
    pub(crate) identity: Vec<i32>,
    pub(crate) time: i32,
    /// Files are said to have every time for each of their series.
    pub(crate) semi_dense: bool,
}

impl Target {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        rows: Rows,
        columns: Columns,
        width: usize,
        head: Head,
        lives: Option<Vec<Range<u32>>>,
        fields: &[(i32, Codec)],
        identity: Vec<i32>,
        time: i32,
        semi_dense: bool,
    ) -> Result<Self> {
        let cells = (head.rows + rows.len()).checked_mul(width).filter(|cells| cells.checked_mul(8).is_some());
        let cells = cells.ok_or_else(|| Error::invalid("the grid is too large"))?;
        // Zeros, which the system gives without touching the memory: `clear` does, on all cores.
        let zeros = || vec![0u64; cells].into_iter().map(AtomicU64::new).collect();
        let latest = rows.joins().then(|| std::iter::repeat_with(|| AtomicI64::new(i64::MIN)).take(cells).collect());
        let fields = fields.iter().map(|&(id, codec)| (id, codec, zeros())).collect();
        Ok(Self { rows, columns, width, head, lives, fields, latest, identity, time, semi_dense })
    }

    /// Say that no cell has a value, but those of the head.
    async fn clear(self: &Arc<Self>) -> Result<()> {
        const PART: usize = 1 << 20;
        let parts = (0..self.fields.len())
            .flat_map(|field| (0..self.fields[field].2.len()).step_by(PART).map(move |at| (field, at)));
        let parts = parts.map(|(field, start)| {
            let target = self.clone();
            cpu(move || {
                let cells = &target.fields[field].2;
                let cells = &cells[start..cells.len().min(start + PART)];
                let head: &[f64] = target.head.grids.get(field).map_or(&[], |grid| grid);
                let head = &head[start.min(head.len())..head.len().min(start + cells.len())];
                let (known, empty) = cells.split_at(head.len());
                known.iter().zip(head).for_each(|(cell, value)| cell.store(value.to_bits(), Relaxed));
                empty.iter().for_each(|cell| cell.store(f64::NAN.to_bits(), Relaxed));
                Ok(())
            })
        });
        stream::iter(parts).buffer_unordered(2 * cores()).try_collect().await
    }

    /// The grids, once every task has finished.
    pub(crate) fn finish(self) -> Vec<Vec<f64>> {
        let numbers = |cells: Vec<AtomicU64>| {
            // In place: the vector keeps its memory.
            cells.into_iter().map(|cell| f64::from_bits(cell.into_inner())).collect()
        };
        self.fields.into_iter().map(|(_, _, cells)| numbers(cells)).collect()
    }
}

/// A file to read, with what its bounds say.
#[derive(Clone, Debug)]
struct Source {
    path: String,
    size: u64,
    sequence: i64,
    time: Option<(i64, i64)>,
    parts: Vec<Option<(Component, Component)>>,
}

/// A bound of a time column, in its unit.
pub(crate) fn time_of(bound: &Datum) -> Option<i64> {
    match bound.literal() {
        PrimitiveLiteral::Int(value) => Some(i64::from(*value)),
        PrimitiveLiteral::Long(value) => Some(*value),
        _ => None,
    }
}

pub(crate) fn component_of(bound: &Datum) -> Option<Component> {
    match bound.literal() {
        PrimitiveLiteral::Int(value) => Some(i64::from(*value).into()),
        PrimitiveLiteral::Long(value) => Some((*value).into()),
        PrimitiveLiteral::String(value) => Some(value.as_str().into()),
        _ => None,
    }
}

impl Source {
    fn of(data: &DataFile, sequence: i64, target: &Target) -> Self {
        let bounds = |id: &i32| Some((data.lower_bounds().get(id)?, data.upper_bounds().get(id)?));
        let part = |id: &i32| bounds(id).and_then(|(low, high)| Some((component_of(low)?, component_of(high)?)));
        Self {
            path: data.file_path().to_owned(),
            size: data.file_size_in_bytes(),
            sequence,
            time: bounds(&target.time).and_then(|(low, high)| Some((time_of(low)?, time_of(high)?))),
            parts: target.identity.iter().map(part).collect(),
        }
    }

    /// Whether it may have a cell of the grid.
    fn is_wanted(&self, target: &Target) -> bool {
        self.time.is_none_or(|(low, high)| target.rows.meets(low, high))
            && self
                .parts
                .iter()
                .enumerate()
                .all(|(at, bounds)| bounds.as_ref().is_none_or(|(low, high)| target.columns.meets(at, low, high)))
    }

    /// Whether both may have the same cell.
    fn meets(&self, other: &Self, unit: i64) -> bool {
        let times = match (self.time, other.time) {
            (Some(a), Some(b)) => {
                a.0.div_euclid(unit) <= b.1.div_euclid(unit) && b.0.div_euclid(unit) <= a.1.div_euclid(unit)
            }
            _ => true,
        };
        times
            && self.parts.iter().zip(&other.parts).all(|(a, b)| match (a, b) {
                (Some(a), Some(b)) => a.0 <= b.1 && b.0 <= a.1,
                _ => true,
            })
    }
}

/// Files in groups that are read one after another. Files that can have the same cell are in different
/// groups, the older one first. Without `joins`, files of one commit never have the same cell.
fn levels(mut files: Vec<Source>, unit: i64) -> Vec<Vec<Source>> {
    files.sort_by(|a, b| (a.sequence, &a.path).cmp(&(b.sequence, &b.path)));
    let mut levels: Vec<usize> = Vec::with_capacity(files.len());
    for (at, file) in files.iter().enumerate() {
        let before = files[..at].iter().zip(&levels);
        let met = before.filter(|(other, _)| (unit > 1 || other.sequence < file.sequence) && file.meets(other, unit));
        levels.push(met.map(|(_, level)| level + 1).max().unwrap_or(0));
    }
    let mut groups = vec![Vec::new(); levels.iter().max().map_or(0, |most| most + 1)];
    for (file, level) in files.into_iter().zip(levels) {
        groups[level].push(file);
    }
    groups
}

/// The data of a read, from the oldest to the newest: the files of a snapshot, files that no snapshot has yet,
/// and rows in memory.
#[derive(Debug, Default)]
pub(crate) struct Input {
    pub(crate) files: Vec<LiveFile>,
    pub(crate) fresh: Fresh,
}

impl Input {
    /// Every file, with a number that is higher for newer ones.
    pub(crate) fn files(&self) -> impl Iterator<Item = (&DataFile, i64)> {
        let old = self.files.iter().map(|file| (file.entry.data_file(), file.entry.sequence_number().unwrap_or(0)));
        old.chain(self.fresh.files.iter().zip(i64::MAX / 2..))
    }
}

/// Read the cells of `target` that this data has.
pub(crate) async fn fill(table: &Table, input: &Input, target: Arc<Target>) -> Result<()> {
    target.clear().await?;
    let wanted = input.files().map(|(file, sequence)| Source::of(file, sequence, &target));
    let wanted = wanted.filter(|file| file.is_wanted(&target));
    for group in levels(wanted.collect(), target.rows.unit) {
        // First the footers, and then the row groups of all files together.
        let opened = group.into_iter().map(|file| open(table, file, &target));
        let opened: Vec<Vec<Unit>> = stream::iter(opened).buffer_unordered(64).try_collect().await?;
        let units = opened.into_iter().flatten().map(|unit| unit.read(target.clone()));
        // Some are fetched while others are decoded.
        stream::iter(units).buffer_unordered((3 * cores()).max(16)).try_collect::<()>().await?;
    }
    for rows in &input.fresh.rows {
        put_rows(rows, table, &target)?;
    }
    Ok(())
}

/// Rows with the columns of the table.
fn put_rows(rows: &RecordBatch, table: &Table, target: &Target) -> Result<()> {
    let schema = table.metadata().current_schema();
    let place = |id: i32| {
        let name = schema.name_by_field_id(id)?;
        rows.schema_ref().fields().iter().position(|field| field.name() == name)
    };
    let needed = |id: i32| place(id).ok_or_else(|| Error::invalid(format!("rows without the column {id}")));
    let places = Places {
        identity: target.identity.iter().map(|&id| needed(id)).collect::<Result<_>>()?,
        time: needed(target.time)?,
        fields: target.fields.iter().map(|field| place(field.0)).collect(),
    };
    places.scatter(rows, target, &mut Vec::new(), &mut 0)
}

/// Row groups that are read in order.
struct Unit {
    file: Arc<Opened>,
    groups: Vec<usize>,
    /// If all series of the file have the same times.
    shape: Option<Arc<Shape>>,
}

pub(crate) struct Opened {
    pub(crate) reader: Box<dyn FileRead>,
    pub(crate) metadata: ArrowReaderMetadata,
    /// What the first request fetched.
    pub(crate) tail: (Range<u64>, Bytes),
    mask: ProjectionMask,
    /// The columns of the file that are read. `places` counts them.
    pub(crate) leaves: Vec<usize>,
    pub(crate) places: Places,
}

/// The place in a batch of each part of the identity, of the time and of each field.
pub(crate) struct Places {
    pub(crate) identity: Vec<usize>,
    pub(crate) time: usize,
    pub(crate) fields: Vec<Option<usize>>,
}

async fn open(table: &Table, file: Source, target: &Target) -> Result<Vec<Unit>> {
    let input = table.file_io().new_input(&file.path).map_err(ours)?;
    let reader = input.reader().await.map_err(ours)?;
    let start = file.size.saturating_sub(FOOTER_BYTES);
    let tail = (start..file.size, reader.read(start..file.size).await.map_err(ours)?);
    let mut decoder = ParquetMetaDataPushDecoder::try_new(file.size).map_err(parquet_error)?;
    decoder = decoder.with_page_index_policy(PageIndexPolicy::Optional);
    decoder.push_range(tail.0.clone(), tail.1.clone()).map_err(parquet_error)?;
    let metadata = loop {
        match decoder.try_decode().map_err(parquet_error)? {
            DecodeResult::Data(metadata) => break Arc::new(metadata),
            DecodeResult::NeedsData(ranges) => {
                let (ranges, data) = fetch(&*reader, ranges).await?;
                decoder.push_ranges(ranges, data).map_err(parquet_error)?;
            }
            DecodeResult::Finished => return Err(Error::invalid(format!("{} has no footer", file.path))),
        }
    };
    let metadata = arrow_metadata(metadata)?;

    // Columns are known by their ids: a table may rename them.
    let schema = metadata.parquet_schema();
    let leaf = |id: i32| {
        schema.columns().iter().position(|column| {
            let info = column.self_type().get_basic_info();
            column.path().parts().len() == 1 && info.has_id() && info.id() == id
        })
    };
    let needed = |id: i32| leaf(id).ok_or_else(|| Error::invalid(format!("{} has no column {id}", file.path)));
    let identity = target.identity.iter().map(|&id| needed(id)).collect::<Result<Vec<_>>>()?;
    let time = needed(target.time)?;
    let fields: Vec<_> = target.fields.iter().map(|field| leaf(field.0)).collect();
    let mut leaves: Vec<usize> =
        identity.iter().copied().chain([time]).chain(fields.iter().flatten().copied()).collect();
    leaves.sort_unstable();
    leaves.dedup();
    let place = |leaf: usize| leaves.partition_point(|&other| other < leaf);
    let groups = 0..metadata.metadata().num_row_groups();
    let opened = Arc::new(Opened {
        mask: ProjectionMask::leaves(schema, leaves.iter().copied()),
        places: Places {
            identity: identity.iter().map(|&leaf| place(leaf)).collect(),
            time: place(time),
            fields: fields.iter().map(|leaf| leaf.map(place)).collect(),
        },
        leaves,
        reader,
        tail,
        metadata,
    });
    let shape = if target.semi_dense { shape_of(&opened, target).await?.map(Arc::new) } else { None };
    let unit = |groups| Unit { file: opened.clone(), groups, shape: shape.clone() };
    // Rows that share a cell must come in the order of their times.
    Ok(if target.rows.joins() { vec![unit(groups.collect())] } else { groups.map(|group| unit(vec![group])).collect() })
}

/// Text as dictionaries, so that a repeated key costs an integer, and decimals as the integers they are.
fn arrow_metadata(metadata: Arc<ParquetMetaData>) -> Result<ArrowReaderMetadata> {
    let plain = ArrowReaderMetadata::try_new(metadata.clone(), ArrowReaderOptions::new()).map_err(parquet_error)?;
    let narrow = narrow(plain.schema());
    let fields = narrow.fields().iter().map(|field| match field.data_type() {
        DataType::Utf8 => {
            let text = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
            Arc::new(field.as_ref().clone().with_data_type(text))
        }
        _ => field.clone(),
    });
    let schema = ArrowSchema::new_with_metadata(fields.collect::<Vec<_>>(), narrow.metadata().clone());
    let options = ArrowReaderOptions::new().with_schema(Arc::new(schema));
    ArrowReaderMetadata::try_new(metadata, options).map_err(parquet_error)
}

/// Fetch ranges, some of them together. Returns what was fetched.
pub(crate) async fn fetch(reader: &dyn FileRead, mut ranges: Vec<Range<u64>>) -> Result<(Vec<Range<u64>>, Vec<Bytes>)> {
    ranges.sort_unstable_by_key(|range| range.start);
    let mut joined: Vec<Range<u64>> = Vec::new();
    for range in ranges {
        match joined.last_mut() {
            Some(last)
                if range.start <= last.end.saturating_add(GAP_BYTES)
                    && (range.end <= last.end || range.end - last.start <= FETCH_BYTES) =>
            {
                last.end = last.end.max(range.end);
            }
            _ => joined.push(range),
        }
    }
    let data = future::try_join_all(joined.iter().map(|range| reader.read(range.clone()))).await.map_err(ours)?;
    Ok((joined, data))
}

impl Unit {
    async fn read(self, target: Arc<Target>) -> Result<()> {
        let file = &self.file;
        if let Some(shape) = &self.shape {
            for &group in &self.groups {
                semi_dense::read(file, group, shape, &target).await?;
            }
            return Ok(());
        }
        let mut decoder = ParquetPushDecoderBuilder::new_with_metadata(file.metadata.clone())
            .with_projection(file.mask.clone())
            .with_batch_size(BATCH_ROWS);
        let (groups, selection) = file.select(&self.groups, &target)?;
        if groups.is_empty() {
            return Ok(());
        }
        decoder = decoder.with_row_groups(groups);
        if let Some(selection) = selection {
            decoder = decoder.with_row_selection(selection);
        }
        let mut decoder = decoder.build().map_err(parquet_error)?;
        let (range, data) = file.tail.clone();
        decoder.push_range(range, data).map_err(parquet_error)?; // a small file is all there
        loop {
            match decoder.try_next_reader().map_err(parquet_error)? {
                DecodeResult::NeedsData(ranges) => {
                    let (ranges, data) = fetch(&*file.reader, ranges).await?;
                    decoder.push_ranges(ranges, data).map_err(parquet_error)?;
                }
                DecodeResult::Data(reader) => {
                    let (file, target) = (file.clone(), target.clone());
                    cpu(move || {
                        let mut cells = Vec::with_capacity(BATCH_ROWS);
                        let mut hint = 0;
                        for rows in reader {
                            file.places.scatter(&rows.map_err(arrow)?, &target, &mut cells, &mut hint)?;
                        }
                        Ok(())
                    })
                    .await?;
                }
                DecodeResult::Finished => return Ok(()),
            }
        }
    }
}

impl Opened {
    /// The row groups with cells of the grid, and the rows of their pages if some have none.
    fn select(&self, groups: &[usize], target: &Target) -> Result<(Vec<usize>, Option<RowSelection>)> {
        let metadata = self.metadata.metadata();
        // The bounds are wanted as plain values, and not as dictionaries.
        let plain = parquet::arrow::parquet_to_arrow_schema(self.metadata.parquet_schema(), None);
        let plain = plain.map_err(parquet_error)?;
        let names = self.mask_names();
        let mut kept = Vec::new();
        let mut rows = Vec::new(); // in all kept groups, one after another
        let mut total = 0;
        for &group in groups {
            let count = metadata.row_group(group).num_rows() as usize;
            let mut wanted = vec![(0..count, true)];
            for (part, name) in names.iter().enumerate() {
                let bounds = StatisticsConverter::try_new(name, &plain, self.metadata.parquet_schema());
                let bounds = bounds.map_err(parquet_error)?;
                let is_wanted = |low: &ArrayRef, high: &ArrayRef, at: usize| -> bool {
                    if low.is_null(at) || high.is_null(at) {
                        return true;
                    }
                    if part == self.places.identity.len() {
                        let (Some(low), Some(high)) = (time_at(low, at), time_at(high, at)) else { return true };
                        return target.rows.meets(low, high);
                    }
                    let value = |array: &ArrayRef| crate::series::value(array, at, name).ok();
                    let (Some(low), Some(high)) = (value(low), value(high)) else { return true };
                    target.columns.meets(part, &low, &high)
                };
                let own = [metadata.row_group(group)];
                let low = bounds.row_group_mins(own).map_err(parquet_error)?;
                let high = bounds.row_group_maxes(own).map_err(parquet_error)?;
                if !is_wanted(&low, &high, 0) {
                    wanted.clear();
                    break;
                }
                let (Some(columns), Some(offsets)) = (metadata.column_index(), metadata.offset_index()) else {
                    continue;
                };
                let low = bounds.data_page_mins(columns, offsets, [&group]).map_err(parquet_error)?;
                let high = bounds.data_page_maxes(columns, offsets, [&group]).map_err(parquet_error)?;
                let sizes = bounds.data_page_row_counts(offsets, metadata.row_groups(), [&group]);
                let Some(sizes) = sizes.map_err(parquet_error)? else { continue };
                let mut start = 0;
                let pages = sizes.values().iter().enumerate().map(|(page, &rows)| {
                    let range = start..start + rows as usize;
                    start = range.end;
                    (range, is_wanted(&low, &high, page))
                });
                wanted = both(&wanted, &pages.collect::<Vec<_>>());
            }
            if wanted.iter().any(|(_, wanted)| *wanted) {
                let here = wanted.into_iter().filter(|(_, wanted)| *wanted);
                rows.extend(here.map(|(range, _)| total + range.start..total + range.end));
                kept.push(group);
                total += count;
            }
        }
        let whole = rows.iter().map(ExactSizeIterator::len).sum::<usize>() == total;
        Ok((kept, (!whole).then(|| RowSelection::from_consecutive_ranges(rows.into_iter(), total))))
    }

    /// The names in the file of the identity and the time.
    fn mask_names(&self) -> Vec<String> {
        let schema = self.metadata.schema();
        let names: Vec<_> = (0..schema.fields().len()).filter(|&leaf| self.mask.leaf_included(leaf)).collect();
        let name = |place: &usize| schema.field(names[*place]).name().clone();
        self.places.identity.iter().chain([&self.places.time]).map(name).collect()
    }
}

impl Places {
    /// Put the values of some rows into their cells.
    fn scatter(&self, rows: &RecordBatch, target: &Target, cells: &mut Vec<usize>, hint: &mut usize) -> Result<()> {
        let identity = self.identity.iter().map(|&at| Part::of(rows.column(at))).collect::<Result<Vec<_>>>()?;
        let times = rows.column(self.time);
        cells.clear();
        let mut starts: Vec<usize> = vec![0];
        for part in &identity {
            part.changes(&mut starts);
        }
        if identity.len() > 1 {
            starts.sort_unstable();
            starts.dedup();
        }
        let ends = starts.iter().skip(1).copied().chain([rows.num_rows()]);
        for (start, end) in starts.iter().copied().zip(ends) {
            let column = find(&target.columns.series, &identity, start, hint);
            if column == NONE {
                cells.resize(end, NO_CELL);
                continue;
            }
            let life = target.lives.as_ref().map_or(0..NONE, |lives| lives[column as usize].clone());
            let cell = |time: i64| {
                let row = target.rows.find(time);
                let is_in = row != NONE && life.contains(&row);
                if is_in { (target.head.rows + row as usize) * target.width + column as usize } else { NO_CELL }
            };
            match times.data_type() {
                DataType::Date32 => {
                    let days = &times.as_primitive::<Date32Type>().values()[start..end];
                    cells.extend(days.iter().map(|&day| cell(i64::from(day))));
                }
                _ => cells.extend(ticks(times)?[start..end].iter().map(|&time| cell(time))),
            }
        }
        if let Some(latest) = &target.latest {
            for (row, cell) in cells.iter_mut().enumerate().filter(|(_, cell)| **cell != NO_CELL) {
                let time = time_at(times, row).unwrap_or(i64::MIN);
                if time < latest[*cell].load(Relaxed) {
                    *cell = NO_CELL;
                } else {
                    latest[*cell].store(time, Relaxed);
                }
            }
        }
        let spots = Spots::Cells(cells);
        for (at, (_, codec, grid)) in self.fields.iter().zip(&target.fields) {
            match (at, codec) {
                // The file is older than the field.
                (None, _) => put(grid, &spots, None, |_| f64::NAN),
                (Some(at), codec) => put_column(grid, &spots, rows.column(*at), *codec)?,
            }
        }
        Ok(())
    }
}

/// The ranges that both want. Both cover the same rows.
fn both(a: &[(Range<usize>, bool)], b: &[(Range<usize>, bool)]) -> Vec<(Range<usize>, bool)> {
    let (mut i, mut j) = (0, 0);
    let mut all = Vec::new();
    while let (Some(x), Some(y)) = (a.get(i), b.get(j)) {
        let end = x.0.end.min(y.0.end);
        let start = x.0.start.max(y.0.start);
        if start < end {
            all.push((start..end, x.1 && y.1));
        }
        i += usize::from(x.0.end == end);
        j += usize::from(y.0.end == end);
    }
    all
}

/// The column of the series in a row. It is mostly the one after the last that was found.
pub(crate) fn find(series: &[(SeriesKey, u32)], identity: &[Part<'_>], row: usize, hint: &mut usize) -> u32 {
    let compare = |key: &SeriesKey| {
        let parts = key.components().iter().zip(identity);
        parts
            .map(|(component, part)| part.compare(component, row))
            .find(|order| order.is_ne())
            .unwrap_or(Ordering::Equal)
    };
    for guess in [*hint, *hint + 1] {
        if series.get(guess).is_some_and(|(key, _)| compare(key).is_eq()) {
            *hint = guess;
            return series[guess].1;
        }
    }
    match series.binary_search_by(|(key, _)| compare(key)) {
        Ok(at) => {
            *hint = at;
            series[at].1
        }
        Err(_) => NONE,
    }
}

/// A column of the identity.
pub(crate) enum Part<'a> {
    Int(&'a [i32]),
    Long(&'a [i64]),
    Text(&'a [i32], &'a StringArray),
    Plain(&'a StringArray),
}

impl<'a> Part<'a> {
    pub(crate) fn of(column: &'a ArrayRef) -> Result<Self> {
        if let Some(values) = column.as_primitive_opt::<Int64Type>() {
            Ok(Self::Long(values.values()))
        } else if let Some(values) = column.as_primitive_opt::<Int32Type>() {
            Ok(Self::Int(values.values()))
        } else if let Some(text) = column.as_dictionary_opt::<Int32Type>() {
            let values = text.values().as_string_opt::<i32>();
            let values = values.ok_or_else(|| Error::invalid("a dictionary without text"))?;
            Ok(Self::Text(text.keys().values(), values))
        } else if let Some(text) = column.as_string_opt::<i32>() {
            Ok(Self::Plain(text))
        } else {
            Err(Error::invalid(format!("{} is no key", column.data_type())))
        }
    }

    /// Add the rows whose value is not that of the row before.
    pub(crate) fn changes(&self, starts: &mut Vec<usize>) {
        fn add<T: PartialEq>(values: &[T], starts: &mut Vec<usize>) {
            starts.extend(values.windows(2).enumerate().filter(|(_, two)| two[0] != two[1]).map(|(at, _)| at + 1));
        }
        match self {
            Self::Int(values) | Self::Text(values, _) => add(values, starts),
            Self::Long(values) => add(values, starts),
            Self::Plain(text) => {
                starts.extend((1..text.len()).filter(|&row| text.value(row) != text.value(row - 1)));
            }
        }
    }

    fn compare(&self, component: &Component, row: usize) -> Ordering {
        match (component, self) {
            (Component::Int(value), Self::Int(values)) => value.cmp(&i64::from(values[row])),
            (Component::Int(value), Self::Long(values)) => value.cmp(&values[row]),
            (Component::Str(value), Self::Text(keys, values)) => (**value).cmp(values.value(keys[row] as usize)),
            (Component::Str(value), Self::Plain(values)) => (**value).cmp(values.value(row)),
            (Component::Int(_), _) => Ordering::Less,
            (Component::Str(_), _) => Ordering::Greater,
        }
    }
}

/// The values of a timestamp column.
fn ticks(times: &ArrayRef) -> Result<&[i64]> {
    match times.data_type() {
        DataType::Timestamp(TimeUnit::Microsecond, _) => Ok(times.as_primitive::<TimestampMicrosecondType>().values()),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => Ok(times.as_primitive::<TimestampNanosecondType>().values()),
        other => Err(Error::invalid(format!("{other} is no time"))),
    }
}

/// Times as whole numbers, without a copy if they have 64 bits.
pub(crate) fn numbers_of(times: &ArrayRef) -> Option<Cow<'_, [i64]>> {
    match times.as_primitive_opt::<Date32Type>() {
        Some(days) => Some(days.values().iter().map(|&day| i64::from(day)).collect()),
        None => ticks(times).ok().map(Cow::Borrowed),
    }
}

pub(crate) fn time_at(times: &ArrayRef, row: usize) -> Option<i64> {
    match times.as_primitive_opt::<Date32Type>() {
        Some(days) => Some(i64::from(days.value(row))),
        None => ticks(times).ok().map(|times| times[row]),
    }
}

/// Where the rows of a batch go.
pub(crate) enum Spots<'a> {
    /// The cell of each row, or `NO_CELL`.
    Cells(&'a [usize]),
    Blocks(Blocks<'a>),
}

pub(crate) fn put_column(grid: &[AtomicU64], cells: &Spots<'_>, column: &ArrayRef, codec: Codec) -> Result<()> {
    if let Some(values) = column.as_primitive_opt::<Float64Type>() {
        put(grid, cells, values.nulls(), |row| values.values()[row]);
    } else if let Some(values) = column.as_primitive_opt::<Float32Type>() {
        put(grid, cells, values.nulls(), |row| f64::from(values.values()[row]));
    } else {
        let Codec::Units(per_one) = codec else { return Err(Error::invalid("a field changed its type")) };
        if let Some(values) = column.as_primitive_opt::<Decimal64Type>() {
            put(grid, cells, values.nulls(), |row| values.values()[row] as f64 / per_one);
        } else if let Some(values) = column.as_primitive_opt::<Decimal128Type>() {
            put(grid, cells, values.nulls(), |row| values.values()[row] as f64 / per_one);
        } else if let Some(values) = column.as_primitive_opt::<Int64Type>() {
            put(grid, cells, values.nulls(), |row| values.values()[row] as f64 / per_one);
        } else if let Some(values) = column.as_primitive_opt::<Int32Type>() {
            put(grid, cells, values.nulls(), |row| f64::from(values.values()[row]) / per_one);
        } else {
            return Err(Error::invalid(format!("{} is no number", column.data_type())));
        }
    }
    Ok(())
}

#[inline]
fn put(grid: &[AtomicU64], spots: &Spots<'_>, nulls: Option<&NullBuffer>, value: impl Fn(usize) -> f64) {
    let store = |cell: usize, row: usize| {
        // No cell is past the end of every grid.
        if let Some(to) = grid.get(cell) {
            let value = if nulls.is_some_and(|nulls| nulls.is_null(row)) { f64::NAN } else { value(row) };
            to.store(value.to_bits(), Relaxed);
        }
    };
    match spots {
        Spots::Cells(cells) => cells.iter().enumerate().for_each(|(row, &cell)| store(cell, row)),
        Spots::Blocks(blocks) => blocks.each(store),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rows_are_found_by_time() {
        for step in [1, 1 << 30] {
            let rows = Rows::new(vec![-3 * step, 0, 5 * step], 1).unwrap();
            assert_eq!([-3, 0, 5, -4, 1, 6].map(|time| rows.find(time * step)), [0, 1, 2, NONE, NONE, NONE]);
            assert!(rows.meets(-step, step) && !rows.meets(step, 2 * step) && !rows.meets(6 * step, 9 * step));
        }
        let days = Rows::new(vec![-1, 2], 100).unwrap();
        assert_eq!(
            [-100, -1, 0, 299, 300, i64::MIN, i64::MAX].map(|time| days.find(time)),
            [0, 0, NONE, 1, NONE, NONE, NONE]
        );
        assert!(days.meets(250, 1000) && !days.meets(0, 199));
        assert!(Rows::new(vec![], 1).is_err() && Rows::new(vec![1, 1], 1).is_err());
    }

    #[test]
    fn newer_files_come_after_those_they_may_overwrite() {
        let file = |path: &str, sequence, time, keys: (i64, i64)| Source {
            path: path.into(),
            size: 1,
            sequence,
            time,
            parts: vec![Some((keys.0.into(), keys.1.into()))],
        };
        let files = vec![
            file("d", 3, Some((5, 15)), (1, 1)),
            file("a", 1, Some((0, 9)), (0, 4)),
            file("b", 1, Some((0, 9)), (4, 9)),
            file("c", 2, Some((0, 9)), (5, 6)),
            file("e", 3, None, (9, 9)),
            file("f", 4, Some((20, 29)), (0, 9)),
        ];
        let names = |unit| -> Vec<String> {
            let groups = levels(files.clone(), unit);
            groups.iter().map(|group| group.iter().map(|file| &*file.path).collect()).collect()
        };
        assert_eq!(names(1), ["ab", "cde", "f"]);
        // With days as rows, files of one commit can also share a cell.
        assert_eq!(names(10), ["a", "bd", "ce", "f"]);
        assert!(levels(Vec::new(), 1).is_empty());
    }

    #[test]
    fn wanted_ranges_are_intersected() {
        let a = [(0..4, true), (4..10, false), (10..12, true)];
        let b = [(0..2, false), (2..11, true), (11..12, true)];
        let wanted: Vec<_> = both(&a, &b).into_iter().filter(|range| range.1).map(|range| range.0).collect();
        assert_eq!(wanted, [2..4, 10..11, 11..12]);
    }
}
