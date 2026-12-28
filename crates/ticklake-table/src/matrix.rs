//! Matrices to files, without a long table in between.
//!
//! A matrix has a row for each time and a column for each series, and one grid of numbers for each
//! field. The table stores one row for each cell with a value in some field. The cells of each
//! partition are counted first, which says how to cut its files, and then every file is gathered
//! from the grids and encoded on its own, on all cores.

use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::sync::Arc;

use arrow_array::types::Decimal64Type;
use arrow_array::{
    Array, ArrayRef, Date32Array, Float32Array, Float64Array, Int32Array, Int64Array, PrimitiveArray, StringArray,
    TimestampMicrosecondArray, TimestampNanosecondArray,
};
use arrow_buffer::{BooleanBuffer, NullBuffer, ScalarBuffer};
use arrow_schema::{DataType, SchemaRef as ArrowSchemaRef, TimeUnit};
use futures_util::{StreamExt, TryStreamExt, stream};
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::spec::{DataFile, Datum, Literal, PartitionKey, PrimitiveType, Struct, TableMetadata};
use iceberg::table::Table;
use iceberg::transform::create_transform_function;
use ticklake_core::{Component, Error, Result, SeriesKey};
use ticklake_iceberg::{iceberg, ours};
use ticklake_store::Ids;
use tokio::sync::Semaphore;

use crate::encode::{Encoder, Group, Groups, Upload, batch, cores, cpu, is_varied, narrow};
use crate::series::datum;
use crate::spec::{column, missing};
use crate::write::Names;
use crate::{Order, TableSpec};

/// Rows that are gathered and go to the encoder at once.
const CHUNK_ROWS: u64 = 128 << 10;
/// Row groups are encoded and read on their own, so smaller ones spread better over the cores.
const GROUP_ROWS: u64 = 1 << 20;

/// Numbers by time and series. NaN is no value.
#[derive(Clone, Debug)]
pub struct Matrix {
    /// The rows, strictly increasing, in the unit of the table's time column: days, microseconds or
    /// nanoseconds since 1970.
    pub times: Vec<i64>,
    /// The columns, in any order: the whole identity of each series.
    pub series: Vec<SeriesKey>,
    /// Each field has `times * series` values, one row after another.
    pub fields: Vec<(String, ScalarBuffer<f64>)>,
}

impl Matrix {
    /// The values of a field.
    pub fn field(&self, name: &str) -> Option<&[f64]> {
        self.fields.iter().find(|field| field.0 == name).map(|field| &*field.1)
    }

    fn check(&self, spec: &TableSpec) -> Result<()> {
        if !self.times.windows(2).all(|pair| pair[0] < pair[1]) {
            return Err(Error::invalid("the times of a matrix must be strictly increasing"));
        }
        let width = spec.identity().len();
        if let Some(odd) = self.series.iter().find(|series| series.components().len() != width) {
            return Err(Error::invalid(format!("{odd} is no series: it needs {:?}", spec.identity())));
        }
        if self.series.iter().collect::<HashSet<_>>().len() != self.series.len() {
            return Err(Error::invalid("a matrix names a series twice"));
        }
        let cells = self.times.len() * self.series.len();
        match self.fields.iter().find(|field| field.1.len() != cells) {
            Some((name, values)) => {
                Err(Error::invalid(format!("{name} has {} values for {cells} cells", values.len())))
            }
            None => Ok(()),
        }
    }
}

/// How the numbers of a field are stored. A value that a field cannot hold exactly is refused, and never
/// rounded.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Codec {
    Double,
    Float,
    /// An integer that counts units, with so many of them in 1.
    Units(f64),
}

impl Codec {
    pub(crate) fn of(kind: &PrimitiveType, name: &str, spec: &TableSpec) -> Result<Self> {
        match kind {
            PrimitiveType::Double => Ok(Self::Double),
            PrimitiveType::Float => Ok(Self::Float),
            PrimitiveType::Int | PrimitiveType::Long => {
                Ok(Self::Units(spec.units.get(name).copied().unwrap_or(1) as f64))
            }
            PrimitiveType::Decimal { precision, scale } if *precision <= 18 => {
                Ok(Self::Units(10f64.powi(*scale as i32)))
            }
            other => Err(Error::invalid(format!("{name} is {other}: a matrix holds numbers"))),
        }
    }
}

fn units(name: &str, values: &[f64], per_one: f64, limit: f64) -> Result<Vec<i64>> {
    let unit = |&value: &f64| {
        if value.is_nan() {
            return Ok(0);
        }
        let count = (value * per_one).round();
        let whole = count as i64;
        if count.abs() >= limit || (whole as f64 / per_one).to_bits() != value.to_bits() {
            return Err(Error::invalid(format!("{name} cannot hold {value} exactly")));
        }
        Ok(whole)
    };
    values.iter().map(unit).collect()
}

/// The values of a field as a column, with NaN as null.
fn encode(name: &str, codec: Codec, kind: &DataType, values: Vec<f64>) -> Result<ArrayRef> {
    let nulls = values.iter().any(|value| value.is_nan());
    let nulls = nulls.then(|| NullBuffer::new(BooleanBuffer::collect_bool(values.len(), |at| !values[at].is_nan())));
    Ok(match (codec, kind) {
        (Codec::Double, _) => Arc::new(Float64Array::new(values.into(), nulls)),
        (Codec::Float, _) => {
            let narrow = values.iter().map(|&value| {
                let near = value as f32;
                let same = value.is_nan() || f64::from(near).to_bits() == value.to_bits();
                same.then_some(near).ok_or_else(|| Error::invalid(format!("{name} cannot hold {value} exactly")))
            });
            Arc::new(Float32Array::new(narrow.collect::<Result<Vec<_>>>()?.into(), nulls))
        }
        (Codec::Units(per_one), DataType::Decimal64(precision, scale)) => {
            let whole = units(name, &values, per_one, 10f64.powi(i32::from(*precision)))?;
            let column = PrimitiveArray::<Decimal64Type>::new(whole.into(), nulls);
            Arc::new(column.with_precision_and_scale(*precision, *scale).map_err(crate::write::arrow)?)
        }
        (Codec::Units(per_one), DataType::Int32) => {
            let whole = units(name, &values, per_one, 2f64.powi(31))?;
            Arc::new(Int32Array::new(whole.into_iter().map(|unit| unit as i32).collect(), nulls))
        }
        (Codec::Units(per_one), _) => {
            Arc::new(Int64Array::new(units(name, &values, per_one, 2f64.powi(63))?.into(), nulls))
        }
    })
}

/// A time as a value of its column.
pub(crate) fn time_datum(kind: &PrimitiveType, time: i64) -> Result<Datum> {
    match kind {
        PrimitiveType::Date => {
            i32::try_from(time).map(Datum::date).map_err(|_| Error::invalid(format!("no day {time}")))
        }
        PrimitiveType::Timestamp => Ok(Datum::timestamp_micros(time)),
        PrimitiveType::Timestamptz => Ok(Datum::timestamptz_micros(time)),
        PrimitiveType::TimestampNs => Ok(Datum::timestamp_nanos(time)),
        PrimitiveType::TimestamptzNs => Ok(Datum::timestamptz_nanos(time)),
        other => Err(Error::invalid(format!("{other} is no time"))),
    }
}

/// How many units of a time column are in a second.
pub fn per_second(kind: &DataType) -> Result<f64> {
    match kind {
        DataType::Date32 => Ok(1.0 / 86_400.0),
        DataType::Timestamp(TimeUnit::Microsecond, _) => Ok(1e6),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => Ok(1e9),
        other => Err(Error::invalid(format!("{other} is no time"))),
    }
}

/// Numbers as a time column.
pub fn time_column(kind: &DataType, times: Vec<i64>) -> Result<ArrayRef> {
    match kind {
        DataType::Date32 => Ok(Arc::new(Date32Array::from_iter_values(times.into_iter().map(|day| day as i32)))),
        DataType::Timestamp(TimeUnit::Microsecond, zone) => {
            Ok(Arc::new(TimestampMicrosecondArray::from(times).with_timezone_opt(zone.clone())))
        }
        DataType::Timestamp(TimeUnit::Nanosecond, zone) => {
            Ok(Arc::new(TimestampNanosecondArray::from(times).with_timezone_opt(zone.clone())))
        }
        other => Err(Error::invalid(format!("{other} is no time"))),
    }
}

/// What a column of the table is made of.
enum Source {
    Identity(usize),
    Time,
    Field(usize, Codec),
}

struct Job {
    matrix: Arc<Matrix>,
    order: Order,
    schema: ArrowSchemaRef,
    sources: Vec<Source>,
    encoder: Encoder,
    group_rows: u64,
    /// Series with any value have a row for each time.
    semi_dense: bool,
}

/// A partition: some rows of the matrix, and some of its columns in the order of their series.
struct Part {
    key: Option<PartitionKey>,
    times: Vec<usize>,
    series: Vec<usize>,
}

/// The cells of a partition: how many each series has, or each time if the table is in that order.
struct Counted {
    rows: Vec<u32>,
    /// Which series have any.
    met: Vec<bool>,
}

/// The rows of one file: those of the series (or times) `lines`, from `skip` on.
#[derive(Debug, PartialEq)]
struct Piece {
    lines: Range<usize>,
    skip: u64,
    rows: u64,
}

impl Piece {
    /// Cut it into pieces of at most so many rows.
    fn cut(&self, lines: &[u32], most_rows: u64) -> Vec<Self> {
        if self.lines.len() == 1 {
            let skips = (0..self.rows).step_by(most_rows as usize);
            let piece =
                |at| Self { lines: self.lines.clone(), skip: self.skip + at, rows: most_rows.min(self.rows - at) };
            return skips.map(piece).collect();
        }
        let mut pieces = cut(&lines[self.lines.clone()], most_rows, u64::MAX);
        for piece in &mut pieces {
            piece.lines = piece.lines.start + self.lines.start..piece.lines.end + self.lines.start;
        }
        pieces
    }
}

/// A matrix that is ready to be encoded.
pub(crate) struct Planned {
    job: Arc<Job>,
    parts: Vec<(Arc<Part>, Arc<Counted>)>,
    /// The series with a value.
    pub(crate) met: HashSet<SeriesKey>,
    split_rows: u64,
    split_keys: u64,
}

pub(crate) async fn plan(
    metadata: &TableMetadata,
    spec: &TableSpec,
    matrix: Arc<Matrix>,
    semi_dense: bool,
) -> Result<Planned> {
    matrix.check(spec)?;
    if semi_dense && spec.order == Order::Time {
        return Err(Error::invalid("a semi-dense table is sorted by series, and not by time"));
    }
    let schema = metadata.current_schema();
    let arrow = narrow(&schema_to_arrow_schema(schema).map_err(ours)?);
    let time = spec.time.as_deref().ok_or_else(|| Error::invalid("a matrix needs a table with a time"))?;
    let identity = spec.identity();
    let mut fields = 0;
    let sources = arrow.fields().iter().map(|field| {
        let name = field.name().as_str();
        if let Some(at) = identity.iter().position(|column| *column == name) {
            return Ok(Source::Identity(at));
        }
        if name == time {
            return Ok(Source::Time);
        }
        fields += 1;
        let at = matrix.fields.iter().position(|field| field.0 == name);
        let at = at.ok_or_else(|| Error::invalid(format!("the matrix has no field {name:?}")))?;
        Ok(Source::Field(at, Codec::of(column(schema, name)?, name, spec)?))
    });
    let sources = sources.collect::<Result<Vec<_>>>()?;
    if fields == 0 || fields != matrix.fields.len() {
        return Err(Error::invalid(format!("the table has {fields} fields, and the matrix {}", matrix.fields.len())));
    }
    let parts = divide(metadata, spec, &matrix)?;
    let row_bytes = 8 * (fields as u64 + 1);
    let varied = matrix.fields.iter().filter(|(_, values)| is_varied(values)).map(|(name, _)| name.clone()).collect();
    let encoder = Encoder::new(metadata, arrow.clone(), &varied, false)?;
    let group_rows = (encoder.group_bytes / row_bytes).clamp(1, GROUP_ROWS);
    let job = Arc::new(Job {
        matrix: matrix.clone(),
        order: spec.order,
        encoder,
        group_rows,
        schema: arrow,
        sources,
        semi_dense,
    });
    let counting = parts.into_iter().map(|part| {
        let (job, part) = (job.clone(), Arc::new(part));
        async move {
            let counted = cpu({
                let part = part.clone();
                move || Ok(job.count(&part))
            });
            Ok::<_, Error>((part, Arc::new(counted.await?)))
        }
    });
    let parts = futures_util::future::try_join_all(counting).await?;
    let met = parts.iter().flat_map(|(part, counted)| {
        let met = part.series.iter().zip(&counted.met).filter(|(_, met)| **met);
        met.map(|(&at, _)| matrix.series[at].clone())
    });
    Ok(Planned {
        met: met.collect(),
        job,
        parts,
        // By what the rows take before compression: files come out smaller than the target, never larger.
        split_rows: spec.split.rows.unwrap_or(u64::MAX).min((spec.split.bytes / row_bytes).max(1)),
        split_keys: spec.split.keys.unwrap_or(u64::MAX),
    })
}

impl Planned {
    /// Encode and store the files. Nobody sees them until a commit adds them.
    pub(crate) async fn write(self, table: &Table, ids: &Ids) -> Result<Vec<DataFile>> {
        let upload = Upload::new(table);
        // Row groups that are in memory. They get their turn in the order of the file, so the one that a file
        // waits for never waits for a later one.
        let turns = &Semaphore::new(2 * cores());
        let mut jobs = Vec::new();
        for (part, counted) in &self.parts {
            let names = Arc::new(Names::new(table.metadata(), part.key.as_ref(), ids)?);
            for (at, piece) in cut(&counted.rows, self.split_rows, self.split_keys).into_iter().enumerate() {
                let (job, part, counted) = (self.job.clone(), part.clone(), counted.clone());
                let (names, upload) = (names.clone(), &upload);
                jobs.push(async move {
                    let (mut file, groups) = job.encoder.assemble()?;
                    let groups = Arc::new(groups);
                    let pieces = piece.cut(&counted.rows, job.group_rows).into_iter().enumerate();
                    let mut encoded = stream::iter(pieces.map(|(at, piece)| {
                        let (job, part) = (job.clone(), part.clone());
                        let (counted, groups) = (counted.clone(), groups.clone());
                        async move {
                            let turn = turns.acquire().await.map_err(|error| Error::Storage(error.to_string()))?;
                            let group = cpu(move || job.encode(&part, &counted, &piece, &groups, at)).await?;
                            Ok::<_, Error>((group, turn))
                        }
                    }))
                    .buffered(2 * cores());
                    while let Some((group, _turn)) = encoded.try_next().await? {
                        file = cpu(move || file.append(group).map(|()| file)).await?;
                    }
                    drop(encoded);
                    let encoded = cpu(move || file.finish(&job.encoder, HashMap::new())).await?;
                    Ok(vec![upload.store(names.path(at), names.place(encoded)).await?])
                });
            }
        }
        // One more for each core is on its way to the store.
        upload.all(stream::iter(jobs), 2 * cores()).await
    }
}

/// Divide the cells by the partitions of the table. Each transform is of the time or of one column of the
/// identity, so partitions are products of some times and some series.
fn divide(metadata: &TableMetadata, spec: &TableSpec, matrix: &Matrix) -> Result<Vec<Part>> {
    type Values = Vec<Option<Literal>>;
    let schema = metadata.current_schema();
    let partitions = metadata.default_partition_spec();
    let identity = spec.identity();
    let mut by_time = Vec::new(); // the place in the partition, and the transform
    let mut by_series = Vec::new();
    for (at, field) in partitions.fields().iter().enumerate() {
        let name = schema.name_by_field_id(field.source_id).ok_or_else(|| missing(&field.name))?;
        let transform = create_transform_function(&field.transform).map_err(ours)?;
        if Some(name) == spec.time.as_deref() {
            by_time.push((at, transform, column(schema, name)?));
        } else if let Some(part) = identity.iter().position(|column| *column == name) {
            by_series.push((at, transform, column(schema, name)?, part));
        } else {
            return Err(Error::invalid(format!("a matrix cannot be divided by {name}: it is a value")));
        }
    }
    fn group(items: impl Iterator<Item = Result<(usize, Values)>>) -> Result<Vec<(Values, Vec<usize>)>> {
        let mut groups: Vec<(Values, Vec<usize>)> = Vec::new();
        let mut places = HashMap::<Values, usize>::new();
        for item in items {
            let (at, values) = item?;
            let place = *places.entry(values).or_insert_with_key(|values| {
                groups.push((values.clone(), Vec::new()));
                groups.len() - 1
            });
            groups[place].1.push(at);
        }
        Ok(groups)
    }
    let literal = |value: Option<Datum>| value.map(|value| Literal::Primitive(value.literal().clone()));

    let times = group(matrix.times.iter().enumerate().map(|(at, &time)| {
        let values = by_time.iter().map(|(_, transform, kind)| {
            transform.transform_literal(&time_datum(kind, time)?).map(literal).map_err(ours)
        });
        Ok((at, values.collect::<Result<_>>()?))
    }))?;
    let mut order: Vec<usize> = (0..matrix.series.len()).collect();
    order.sort_unstable_by_key(|&at| &matrix.series[at]);
    let series = group(order.into_iter().map(|at| {
        let parts = matrix.series[at].components();
        // Also without a transform: the parts must be of the types of their columns.
        for (name, part) in identity.iter().zip(parts) {
            datum(column(schema, name)?, part)?;
        }
        let values = by_series.iter().map(|(_, transform, kind, part)| {
            transform.transform_literal(&datum(kind, &parts[*part])?).map(literal).map_err(ours)
        });
        Ok((at, values.collect::<Result<_>>()?))
    }))?;

    let mut parts = Vec::with_capacity(times.len() * series.len());
    for (time_values, times) in &times {
        for (series_values, series) in &series {
            let key = (!partitions.is_unpartitioned()).then(|| {
                let mut values: Values = vec![None; partitions.fields().len()];
                for ((at, ..), value) in by_time.iter().zip(time_values) {
                    values[*at] = value.clone();
                }
                for ((at, ..), value) in by_series.iter().zip(series_values) {
                    values[*at] = value.clone();
                }
                PartitionKey::new((**partitions).clone(), schema.clone(), Struct::from_iter(values))
            });
            parts.push(Part { key, times: times.clone(), series: series.clone() });
        }
    }
    Ok(parts)
}

/// Cut lines of so many rows into files. Lines stay whole unless one alone is too long.
fn cut(lines: &[u32], most_rows: u64, most_lines: u64) -> Vec<Piece> {
    let mut pieces = Vec::new();
    let (mut start, mut rows, mut count) = (0, 0u64, 0u64);
    for (at, &own) in lines.iter().enumerate() {
        let own = u64::from(own);
        if own == 0 {
            continue;
        }
        if rows > 0 && (rows + own > most_rows || count >= most_lines) {
            pieces.push(Piece { lines: start..at, skip: 0, rows });
            (rows, count) = (0, 0);
        }
        if own > most_rows {
            let skips = (0..own).step_by(most_rows as usize);
            pieces.extend(skips.map(|skip| Piece { lines: at..at + 1, skip, rows: most_rows.min(own - skip) }));
            continue;
        }
        if rows == 0 {
            start = at;
        }
        rows += own;
        count += 1;
    }
    if rows > 0 {
        pieces.push(Piece { lines: start..lines.len(), skip: 0, rows });
    }
    pieces
}

impl Job {
    /// Which of these series have a value at a time.
    fn present(&self, time: usize, series: &[usize], present: &mut [bool]) {
        let width = self.matrix.series.len();
        present.fill(false);
        for (_, values) in &self.matrix.fields {
            let row = &values[time * width..][..width];
            for (present, &at) in present.iter_mut().zip(series) {
                *present |= !row[at].is_nan();
            }
        }
    }

    fn count(&self, part: &Part) -> Counted {
        let mut met = vec![false; part.series.len()];
        let mut present = vec![false; part.series.len()];
        let mut by_series = vec![0u32; part.series.len()];
        let mut by_time = Vec::with_capacity(part.times.len());
        for &time in &part.times {
            self.present(time, &part.series, &mut present);
            for ((count, met), &present) in by_series.iter_mut().zip(&mut met).zip(&present) {
                *count += u32::from(present);
                *met |= present;
            }
            by_time.push(present.iter().map(|&present| u32::from(present)).sum());
        }
        if self.semi_dense {
            by_series
                .iter_mut()
                .zip(&met)
                .for_each(|(count, &met)| *count = if met { part.times.len() as u32 } else { 0 });
        }
        Counted { rows: if self.order == Order::Series { by_series } else { by_time }, met }
    }

    /// Encode a row group.
    fn encode(&self, part: &Part, counted: &Counted, piece: &Piece, groups: &Groups, at: usize) -> Result<Group> {
        let (mut skip, mut left) = (piece.skip, piece.rows);
        let mut start = piece.lines.start;
        let batches = std::iter::from_fn(|| {
            if left == 0 {
                return None;
            }
            let mut end = start;
            let mut rows = 0u64;
            while end < piece.lines.end && (rows == 0 || rows + u64::from(counted.rows[end]) <= CHUNK_ROWS) {
                rows += u64::from(counted.rows[end]);
                end += 1;
            }
            let columns = self.gather(part, &counted.rows, start..end, rows as usize);
            let own = left.min(rows - skip);
            let rows = columns.and_then(|columns| Ok(batch(&self.schema, columns)?.slice(skip as usize, own as usize)));
            (skip, left, start) = (0, left - own, end);
            Some(rows)
        });
        groups.encode(at, batches)
    }

    /// The columns of all cells in some lines, in the order of the table.
    fn gather(&self, part: &Part, counts: &[u32], lines: Range<usize>, rows: usize) -> Result<Vec<ArrayRef>> {
        let (times, series) = match self.order {
            Order::Series => (&*part.times, &part.series[lines.clone()]),
            Order::Time => (&part.times[lines.clone()], &*part.series),
        };
        let width = self.matrix.series.len();
        let mut present = vec![false; times.len() * series.len()];
        for (&time, present) in times.iter().zip(present.chunks_mut(series.len().max(1))) {
            if self.semi_dense {
                present.iter_mut().zip(&counts[lines.clone()]).for_each(|(present, &count)| *present = count > 0);
            } else {
                self.present(time, series, present);
            }
        }
        let mut end = 0;
        let mut starts = Vec::new();
        if self.order == Order::Series {
            for &count in &counts[lines] {
                starts.push(end);
                end += count as usize;
            }
        }
        let cells = Cells { times, series: series.len(), present, starts, rows };
        // The series and the time of each row.
        let who = cells.collect(|_, at| series[at] as u32);
        let when = cells.collect(|time, _| self.matrix.times[time]);

        let mut when = Some(when);
        let columns = self.sources.iter().zip(self.schema.fields()).map(|(source, field)| match *source {
            Source::Time => time_column(field.data_type(), when.take().unwrap_or_default()),
            Source::Field(at, codec) => {
                let (name, values) = &self.matrix.fields[at];
                let values = cells.collect(|time, at| values[time * width + series[at]]);
                encode(name, codec, field.data_type(), values)
            }
            Source::Identity(at) => {
                let part = |who: &u32| &self.matrix.series[*who as usize].components()[at];
                let number = |who: &u32| if let Component::Int(value) = part(who) { *value } else { 0 };
                Ok(match field.data_type() {
                    DataType::Int32 => {
                        Arc::new(Int32Array::from_iter_values(who.iter().map(|who| number(who) as i32))) as ArrayRef
                    }
                    DataType::Int64 => Arc::new(Int64Array::from_iter_values(who.iter().map(number))),
                    _ => Arc::new(StringArray::from_iter_values(who.iter().map(|who| match part(who) {
                        Component::Str(value) => &**value,
                        Component::Int(_) => "",
                    }))),
                })
            }
        });
        let columns: Vec<ArrayRef> = columns.collect::<Result<_>>()?;
        debug_assert!(columns.iter().all(|column| column.len() == rows));
        Ok(columns)
    }
}

/// The cells with a value among some times and series.
struct Cells<'a> {
    times: &'a [usize],
    series: usize,
    /// For each time, whether each series has a value.
    present: Vec<bool>,
    /// Where the rows of each series start, or nothing if rows go by time.
    starts: Vec<usize>,
    rows: usize,
}

impl Cells<'_> {
    /// One value for each cell, in the order of the rows. The grids are read along their own rows, which
    /// is much faster than along a series.
    fn collect<T: Copy + Default>(&self, value: impl Fn(usize, usize) -> T) -> Vec<T> {
        let lines = || self.times.iter().zip(self.present.chunks(self.series.max(1)));
        if self.starts.is_empty() {
            let mut all = Vec::with_capacity(self.rows);
            for (&time, present) in lines() {
                let here = present.iter().enumerate().filter(|(_, present)| **present);
                all.extend(here.map(|(at, _)| value(time, at)));
            }
            return all;
        }
        let mut all = vec![T::default(); self.rows];
        let mut next = self.starts.clone();
        for (&time, present) in lines() {
            for (at, (&present, next)) in present.iter().zip(&mut next).enumerate() {
                if present {
                    all[*next] = value(time, at);
                    *next += 1;
                }
            }
        }
        all
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn files_are_cut_between_lines() {
        let piece = |lines, skip, rows| Piece { lines, skip, rows };
        assert_eq!(cut(&[], 10, 10), []);
        assert_eq!(cut(&[0, 0], 10, 10), []);
        assert_eq!(cut(&[0, 3, 4, 0, 3, 1], 10, 9), [piece(1..5, 0, 10), piece(5..6, 0, 1)]);
        assert_eq!(cut(&[1, 1, 1], 10, 2), [piece(0..2, 0, 2), piece(2..3, 0, 1)]);
        assert_eq!(
            cut(&[2, 7, 1], 3, 9),
            [piece(0..1, 0, 2), piece(1..2, 0, 3), piece(1..2, 3, 3), piece(1..2, 6, 1), piece(2..3, 0, 1)]
        );
    }

    #[test]
    fn files_are_cut_into_row_groups() {
        let piece = |lines, skip, rows| Piece { lines, skip, rows };
        let lines = [9, 0, 3, 4, 2, 9];
        assert_eq!(piece(1..5, 0, 9).cut(&lines, 5), [piece(2..3, 0, 3), piece(3..4, 0, 4), piece(4..5, 0, 2)]);
        assert_eq!(piece(0..1, 4, 5).cut(&lines, 3), [piece(0..1, 4, 3), piece(0..1, 7, 2)]);
        let whole = piece(2..4, 0, 7).cut(&lines, 100);
        assert!(whole.len() == 1 && whole[0].rows == 7);
    }

    #[test]
    fn only_exact_values_are_stored() {
        let cents = |value| units("px", &[value], 100.0, 1e18);
        assert_eq!(cents(101.25), Ok(vec![10125]));
        assert_eq!(cents(0.07), Ok(vec![7]));
        assert_eq!(cents(f64::NAN), Ok(vec![0]), "it becomes a null");
        for value in [0.125, -0.0, 1e300, f64::INFINITY, 1e16] {
            assert!(cents(value).is_err(), "{value}");
        }
        assert_eq!(units("n", &[(1u64 << 62) as f64], 1.0, 2f64.powi(63)), Ok(vec![1 << 62]));
        assert!(units("n", &[2f64.powi(63)], 1.0, 2f64.powi(63)).is_err());
    }
}
