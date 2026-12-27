//! Bars: rows of a table, summed up by series and time bucket.
//!
//! `SeriesTable::aggregate` does it for any rows. A table of bars is kept up to date from the files that came to its source
//! since the last time (`SeriesTable::update_bars`): the buckets that they touch are computed again from all
//! rows of the source, and take the place of the old ones. So late rows need nothing special, and no node keeps
//! the state of a bar. A bucket whose rows were all taken out of the source by a replace keeps its bar.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_buffer::ScalarBuffer;
use arrow_ord::partition::partition;
use iceberg::spec::{NestedField, PrimitiveType, Schema, Transform, Type};
use iceberg::table::Table;
use serde::{Deserialize, Serialize};
use ticklake_core::{Component, Error, Result, SeriesKey};
use ticklake_iceberg::{Change, Committed, Divide, LiveFile, foreign_commits, iceberg, ours, watermarks};

use crate::encode::batch;
use crate::grid::time_at;
use crate::matrix::{Codec, time_column};
use crate::measure::{Kept, Measure, Program, State, col};
use crate::series::{times_of, value};
use crate::spec::{column, missing};
use crate::tail::{Fresh, Tail, read_files};
use crate::write::{arrow, newest};
use crate::{Lookup, SeriesTable, TableSpec};

/// A definition of bars. It is the same for bars that are computed now, kept by the nodes, or followed.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Bars {
    /// The length of a bucket in the unit of the time column. Buckets start at multiples of it since 1970.
    pub every: i64,
    /// The name of each field, and what it says.
    pub measures: Vec<(String, Measure)>,
    /// A column that orders rows of the same time, such as the number that a feed gives them.
    #[serde(default)]
    pub order: Option<String>,
}

const BARS: &str = "ticklake.bars";
const SOURCE: &str = "ticklake.bars-of";
/// The watermark of a table of bars: the last sequence number of its source that is in it. Every commit carries it on.
pub const UPTO: &str = "source";
/// The newest version of the map of nodes whose bars or rows are in.
pub const MAP: &str = "map";

type Bucket = (SeriesKey, i64);

impl Bars {
    /// Bars without fields. `every` is in the unit of the time column.
    pub fn new(every: i64) -> Self {
        Self { every, measures: Vec::new(), order: None }
    }

    /// Add a field.
    pub fn with(mut self, name: &str, measure: Measure) -> Self {
        self.measures.push((name.into(), measure));
        self
    }

    /// Order rows of the same time by an integer column.
    pub fn order_by(mut self, column: &str) -> Self {
        self.order = Some(column.into());
        self
    }

    /// Open, high, low and close of a price, and the volume.
    pub fn ohlcv(every: i64, price: &str, size: &str) -> Self {
        Self::new(every)
            .with("open", col(price).first())
            .with("high", col(price).max())
            .with("low", col(price).min())
            .with("close", col(price).last())
            .with("volume", col(size).sum())
    }

    /// What computes the fields.
    pub(crate) fn program(&self, spec: &TableSpec, schema: &Schema) -> Result<Program> {
        if self.every < 1 || self.measures.is_empty() {
            return Err(Error::invalid("bars need a length and a field"));
        }
        let time = spec.time.as_deref().ok_or_else(|| Error::invalid("bars need a table with a time"))?;
        let own = [spec.identity(), vec![time]].concat();
        if let Some((name, _)) = self.measures.iter().find(|(name, _)| own.contains(&name.as_str())) {
            return Err(Error::invalid(format!("a field cannot be {name:?}, which every bar has of its source")));
        }
        for name in self.measures.iter().flat_map(|(_, measure)| measure.columns()) {
            Codec::of(column(schema, name)?, name, spec)?;
        }
        if let Some(order) = &self.order
            && !matches!(column(schema, order)?, PrimitiveType::Int | PrimitiveType::Long)
        {
            return Err(Error::invalid(format!("{order} orders rows, so it must be an integer")));
        }
        Program::new(self.measures.iter().map(|(name, measure)| (name.as_str(), measure)))
    }

    /// The columns of the source that are needed.
    pub fn columns(&self, spec: &TableSpec) -> Vec<String> {
        let mut names: Vec<String> = spec.identity().into_iter().map(str::to_owned).collect();
        names.extend(spec.time.clone());
        names.extend(self.measures.iter().flat_map(|(_, measure)| measure.columns()).map(str::to_owned));
        names.extend(self.order.clone());
        let mut seen = BTreeSet::new();
        names.retain(|name| seen.insert(name.clone()));
        names
    }

    pub(crate) fn times(&self, spec: &TableSpec, rows: &RecordBatch) -> Result<Vec<i64>> {
        times_of(rows, spec.time.as_deref().unwrap_or_default())
    }

    pub(crate) fn bucket(&self, time: i64) -> i64 {
        time.div_euclid(self.every) * self.every
    }

    /// Sum up rows of a table: one row for each series and bucket, sorted, with the start of the bucket as its time.
    /// Only the buckets in `only`, if it is given.
    fn sum(
        &self,
        spec: &TableSpec,
        schema: &Schema,
        rows: &[RecordBatch],
        only: Option<&BTreeSet<Bucket>>,
    ) -> Result<RecordBatch> {
        let mut fold = Fold::new(self, spec, schema)?;
        for rows in rows {
            fold.add(rows, only)?;
        }
        fold.rows(None)
    }

    pub(crate) fn rows(
        &self,
        program: &Program,
        spec: &TableSpec,
        schema: &Schema,
        found: &BTreeMap<Bucket, Vec<Option<State>>>,
    ) -> Result<RecordBatch> {
        let time = spec.time.as_deref().unwrap_or_default();
        let target = iceberg::arrow::schema_to_arrow_schema(&self.schema(spec, schema)?).map_err(ours)?;
        let mut columns: Vec<ArrayRef> = Vec::new();
        for (at, name) in spec.identity().into_iter().enumerate() {
            let parts = || found.keys().map(|(series, _)| &series.components()[at]);
            let numbers = || parts().map(|part| if let Component::Int(value) = part { *value } else { 0 });
            let text = || parts().map(|part| if let Component::Str(value) = part { &**value } else { "" });
            columns.push(match column(schema, name)? {
                PrimitiveType::Int => {
                    Arc::new(arrow_array::Int32Array::from_iter_values(numbers().map(|value| value as i32)))
                }
                PrimitiveType::Long => Arc::new(Int64Array::from_iter_values(numbers())),
                _ => Arc::new(StringArray::from_iter_values(text())),
            });
        }
        let kind = target.field_with_name(time).map_err(arrow)?.data_type();
        columns.push(time_column(kind, found.keys().map(|(_, bucket)| *bucket).collect())?);
        for (at, (_, measure)) in self.measures.iter().enumerate() {
            let values = found.values().map(|states| program.value(at, states));
            columns.push(if measure.is_count() {
                Arc::new(Int64Array::from_iter_values(values.map(|value| value.unwrap_or(0.0) as i64)))
            } else {
                Arc::new(values.collect::<Float64Array>())
            });
        }
        batch(&Arc::new(target), columns)
    }

    /// The columns of the bars: the identity and the time of the source, and the fields.
    fn schema(&self, spec: &TableSpec, source: &Schema) -> Result<Schema> {
        let mut fields = Vec::new();
        for name in spec.identity().into_iter().chain(spec.time.as_deref()) {
            fields.push(NestedField::required(
                fields.len() as i32 + 1,
                name,
                Type::Primitive(column(source, name)?.clone()),
            ));
        }
        for (name, measure) in &self.measures {
            let id = fields.len() as i32 + 1;
            fields.push(if measure.is_count() {
                NestedField::required(id, name, Type::Primitive(PrimitiveType::Long))
            } else {
                NestedField::optional(id, name, Type::Primitive(PrimitiveType::Double))
            });
        }
        Schema::builder().with_fields(fields.into_iter().map(Arc::new)).build().map_err(ours)
    }
}

/// What some rows give to bars.
pub(crate) struct Columns {
    pub(crate) times: Vec<i64>,
    pub(crate) order: Option<Vec<i64>>,
    /// The numbers of the inputs of the program.
    pub(crate) inputs: Vec<ScalarBuffer<f64>>,
}

impl Columns {
    pub(crate) fn of(
        bars: &Bars,
        program: &Program,
        spec: &TableSpec,
        schema: &Schema,
        rows: &RecordBatch,
    ) -> Result<Self> {
        let get = |name: &str| rows.column_by_name(name).ok_or_else(|| missing(name));
        Ok(Self {
            times: bars.times(spec, rows)?,
            order: bars.order.as_deref().map(|name| integers(get(name)?)).transpose()?,
            inputs: program.inputs(|name| numbers(get(name)?, Codec::of(column(schema, name)?, name, spec)?))?,
        })
    }

    /// The time and the order of a row.
    #[inline(always)]
    pub(crate) fn at(&self, row: usize) -> (i64, i64) {
        (self.times[row], self.order.as_ref().map_or(0, |order| order[row]))
    }
}

/// Bars that grow with the rows that come. The order of the rows does not matter.
#[derive(Clone, Debug)]
pub struct Fold {
    bars: Bars,
    program: Program,
    spec: TableSpec,
    schema: Schema,
    found: BTreeMap<Bucket, Vec<Option<State>>>,
    /// The rows of functions, which need them all.
    kept: BTreeMap<(Bucket, usize), Kept>,
}

impl Fold {
    pub fn new(bars: &Bars, spec: &TableSpec, schema: &Schema) -> Result<Self> {
        let program = bars.program(spec, schema)?;
        let (bars, spec, schema) = (bars.clone(), spec.clone(), schema.clone());
        Ok(Self { bars, program, spec, schema, found: BTreeMap::new(), kept: BTreeMap::new() })
    }

    /// The start of the newest bucket.
    pub fn newest(&self) -> Option<i64> {
        self.found.keys().map(|key| key.1).max()
    }

    pub fn forget_before(&mut self, floor: i64) {
        self.found.retain(|key, _| key.1 >= floor);
        self.kept.retain(|(key, _), _| key.1 >= floor);
    }

    pub fn remove(&mut self, buckets: &BTreeSet<(SeriesKey, i64)>) {
        self.found.retain(|key, _| !buckets.contains(key));
        self.kept.retain(|(key, _), _| !buckets.contains(key));
    }

    /// Take in rows, only those of the buckets in `only` if it is given. Returns the buckets that they are of.
    pub fn add(
        &mut self,
        rows: &RecordBatch,
        only: Option<&BTreeSet<(SeriesKey, i64)>>,
    ) -> Result<BTreeSet<(SeriesKey, i64)>> {
        let mut touched = BTreeSet::new();
        if rows.num_rows() == 0 {
            return Ok(touched);
        }
        let (spec, schema) = (self.spec.clone(), self.schema.clone());
        let time = spec.time.as_deref().unwrap_or_default();
        let identity = spec.identity();
        let get = |name: &str| rows.column_by_name(name).ok_or_else(|| missing(name));
        let columns = Columns::of(&self.bars, &self.program, &spec, &schema, rows)?;
        let times = get(time)?;
        let keys = identity.iter().map(|name| get(name).cloned()).collect::<Result<Vec<_>>>()?;
        for run in partition(&keys).map_err(arrow)?.ranges() {
            let parts = keys.iter().zip(&identity).map(|(column, name)| value(column, run.start, name));
            let series = SeriesKey::new(parts.collect::<Result<Vec<_>>>()?)?;
            let mut row = run.start;
            while row < run.end {
                let bucket = self.bars.bucket(time_at(times, row).ok_or_else(|| missing(time))?);
                let mut end = row + 1;
                while end < run.end && time_at(times, end).is_some_and(|time| self.bars.bucket(time) == bucket) {
                    end += 1;
                }
                let key = (series.clone(), bucket);
                if only.is_none_or(|only| only.contains(&key)) {
                    touched.insert(key.clone());
                    let states = self.found.entry(key.clone()).or_insert_with(|| vec![None; self.program.width()]);
                    let kept = &mut self.kept;
                    let keep = |place, at, numbers| kept.entry((key.clone(), place)).or_default().push((at, numbers));
                    self.program.fold_one(&columns.inputs, row..end, |row| columns.at(row), states, keep);
                }
                row = end;
            }
        }
        Ok(touched)
    }

    /// The bars, or some of them: one row for each, sorted, with the start of the bucket as its time.
    pub fn rows(&self, only: Option<&BTreeSet<(SeriesKey, i64)>>) -> Result<RecordBatch> {
        let wanted = |key: &Bucket| only.is_none_or(|only| only.contains(key));
        let mut found: BTreeMap<Bucket, Vec<Option<State>>> = self
            .found
            .iter()
            .filter(|(key, _)| wanted(key))
            .map(|(key, states)| (key.clone(), states.clone()))
            .collect();
        for ((key, place), mut rows) in self.kept.iter().map(|(key, rows)| (key.clone(), rows.clone())) {
            if let Some(states) = found.get_mut(&key) {
                states[place] = self.program.call(place, &mut rows)?;
            }
        }
        self.bars.rows(&self.program, &self.spec, &self.schema, &found)
    }
}

fn integers(column: &ArrayRef) -> Result<Vec<i64>> {
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Int32Type, Int64Type};
    if let Some(values) = column.as_primitive_opt::<Int64Type>() {
        return Ok(values.values().to_vec());
    }
    let values = column.as_primitive_opt::<Int32Type>().ok_or_else(|| Error::invalid("an order must be an integer"))?;
    Ok(values.values().iter().map(|&value| i64::from(value)).collect())
}

/// The numbers of a column, with NaN for null.
fn numbers(column: &ArrayRef, codec: Codec) -> Result<ScalarBuffer<f64>> {
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Decimal128Type, Float32Type, Float64Type, Int32Type, Int64Type};
    let per_one = if let Codec::Units(per_one) = codec { per_one } else { 1.0 };
    let mut values: Vec<f64> = if let Some(values) = column.as_primitive_opt::<Float64Type>() {
        if column.null_count() == 0 {
            return Ok(values.values().clone());
        }
        values.values().to_vec()
    } else if let Some(values) = column.as_primitive_opt::<Float32Type>() {
        values.values().iter().map(|&value| f64::from(value)).collect()
    } else if let Some(values) = column.as_primitive_opt::<Int64Type>() {
        values.values().iter().map(|&value| value as f64 / per_one).collect()
    } else if let Some(values) = column.as_primitive_opt::<Int32Type>() {
        values.values().iter().map(|&value| f64::from(value) / per_one).collect()
    } else if let Some(values) = column.as_primitive_opt::<Decimal128Type>() {
        values.values().iter().map(|&value| value as f64 / per_one).collect()
    } else {
        return Err(Error::invalid(format!("{} is no number", column.data_type())));
    };
    if column.null_count() > 0 {
        for (_, value) in values.iter_mut().enumerate().filter(|(row, _)| column.is_null(*row)) {
            *value = f64::NAN;
        }
    }
    Ok(values.into())
}

impl SeriesTable {
    /// Bars of rows that a lookup gives, computed now.
    pub async fn aggregate(&self, lookup: &Lookup, bars: &Bars, tail: &Tail) -> Result<RecordBatch> {
        let table = self.catalog().load(self.name()).await?;
        let spec = TableSpec::of(table.metadata())?;
        let schema = table.metadata().current_schema();
        bars.program(&spec, schema)?;
        let mut lookup = lookup.clone();
        lookup.columns = Some(bars.columns(&spec));
        bars.sum(&spec, schema, &self.read_with(&lookup, tail).await?, None)
    }

    /// Create a table that keeps the bars of this one. `update_bars` fills it.
    pub async fn create_bars(&self, ids: &ticklake_store::Ids, name: &str, bars: &Bars) -> Result<SeriesTable> {
        let source = self.catalog().load(self.name()).await?;
        let of = TableSpec::of(source.metadata())?;
        let schema = source.metadata().current_schema();
        bars.program(&of, schema)?;
        let mut spec = of.clone();
        spec.unique = true;
        spec.goal = None;
        spec.units = BTreeMap::new();
        // Bars are few: a file for each day would be tiny.
        spec.partition = of.time.iter().map(|time| Divide::new(time, Transform::Month)).collect();
        let text = serde_json::to_string(bars).map_err(|error| Error::invalid(error.to_string()))?;
        let set = HashMap::from([(BARS.to_owned(), text), (SOURCE.to_owned(), self.name().to_owned())]);
        SeriesTable::create_with(self.catalog(), ids, name, &spec, bars.schema(&of, schema)?, set).await
    }

    /// If this is a table of bars: what they are, and the name of the source.
    pub async fn bars(&self) -> Result<Option<(Bars, String)>> {
        let look = || async { bars_of(&self.catalog().load(self.name()).await?) };
        self.bars.get_or_try_init(look).await.cloned()
    }

    /// The buckets of the source that changed after a sequence number: by files that came since, and by a tail.
    async fn touched(
        &self,
        source: &Table,
        bars: &Bars,
        after: i64,
        fresh: Fresh,
        lookup: &Lookup,
    ) -> Result<BTreeSet<Bucket>> {
        let spec = TableSpec::of(source.metadata())?;
        let files = self.catalog().live_files(source, source.metadata().current_snapshot()).await?;
        // A compaction keeps the number of what it joins, so its files are not new.
        let new = files.iter().filter(|file| file.entry.sequence_number().unwrap_or(0) > after);
        let new = new.map(|file: &LiveFile| file.entry.data_file().clone()).chain(fresh.files);
        let time = spec.time.clone().unwrap_or_default();
        let mut keys = lookup.clone();
        keys.columns = Some(spec.identity().into_iter().map(str::to_owned).chain([time.clone()]).collect());
        let mut rows = read_files(source, new.collect(), &keys).await?;
        rows.extend(fresh.rows);
        let mut touched = BTreeSet::new();
        let identity = spec.identity();
        for rows in rows.iter().filter(|rows| rows.num_rows() > 0) {
            let get = |name: &str| rows.column_by_name(name).cloned().ok_or_else(|| missing(name));
            let (columns, times) = (identity.iter().map(|name| get(name)).collect::<Result<Vec<_>>>()?, get(&time)?);
            for run in partition(&columns).map_err(arrow)?.ranges() {
                let parts = columns.iter().zip(&identity).map(|(column, name)| value(column, run.start, name));
                let series = SeriesKey::new(parts.collect::<Result<Vec<_>>>()?)?;
                let buckets: BTreeSet<i64> =
                    run.filter_map(|row| time_at(&times, row)).map(|time| bars.bucket(time)).collect();
                touched.extend(buckets.into_iter().map(|bucket| (series.clone(), bucket)));
            }
        }
        Ok(touched)
    }

    /// Compute buckets again from all rows of the source.
    async fn again(
        &self,
        source: &SeriesTable,
        at: &Table,
        bars: &Bars,
        touched: &BTreeSet<Bucket>,
        tail: &Tail,
    ) -> Result<RecordBatch> {
        let spec = TableSpec::of(at.metadata())?;
        let schema = at.metadata().current_schema();
        let mut lookup = Lookup::default();
        lookup.columns = Some(bars.columns(&spec));
        let (first, last) = (touched.iter().map(|key| key.1).min(), touched.iter().map(|key| key.1).max());
        let (Some(first), Some(last)) = (first, last) else { return bars.sum(&spec, schema, &[], None) };
        let kind = column(schema, spec.time.as_deref().unwrap_or_default())?;
        lookup.from = Some(crate::matrix::time_datum(kind, first)?);
        lookup.until = Some(crate::matrix::time_datum(kind, last + bars.every)?);
        let series: BTreeSet<&SeriesKey> = touched.iter().map(|key| &key.0).collect();
        if series.len() <= 200 {
            for (at, name) in spec.identity().into_iter().enumerate() {
                let values: BTreeSet<&Component> = series.iter().map(|series| &series.components()[at]).collect();
                let kind = column(schema, name)?;
                let values = values.into_iter().map(|value| crate::series::datum(kind, value));
                lookup = lookup.with(name, values.collect::<Result<Vec<_>>>()?);
            }
        }
        bars.sum(&spec, schema, &source.read_table(at, &lookup, tail).await?, Some(touched))
    }

    /// Bring a table of bars up to date with its source. Returns nothing if it is.
    pub async fn update_bars(&self, term: Option<u64>) -> Result<Option<Committed>> {
        self.update_bars_of(term, 0).await
    }

    /// The same, if rows of nodes with this version of the map may be in the source.
    pub async fn update_bars_of(&self, term: Option<u64>, map: u64) -> Result<Option<Committed>> {
        let own = self.catalog().load(self.name()).await?;
        let (bars, name) = bars_of(&own)?.ok_or_else(|| Error::invalid(format!("{} has no bars", self.name())))?;
        let source = self.sibling(&name).await?;
        let at = self.catalog().load(&name).await?;
        let Some(snapshot) = at.metadata().current_snapshot() else { return Ok(None) };
        let (after, now) = (upto(&own)?, snapshot.sequence_number());
        if now <= after {
            return Ok(None);
        }
        let touched = source.touched(&at, &bars, after, Fresh::default(), &Lookup::default()).await?;
        let rows = self.again(&source, &at, &bars, &touched, &Tail::default()).await?;
        // And all that nodes had brought by then: the bars that they have of it are not needed any more.
        let held = watermarks(&own)?;
        let mut watermarks = watermarks(&at)?;
        watermarks.insert(MAP.into(), map);
        watermarks.retain(|writer, to| held.get(writer).is_none_or(|held| held < to));
        watermarks.insert(UPTO.to_owned(), now as u64);
        let change = Change { watermarks, must_advance: true, term, ..Change::default() };
        match self.write(&rows, change).await {
            Ok(done) => Ok(Some(done)),
            // Somebody else was faster, and has these rows or newer ones.
            Err(_) if upto(&self.catalog().load(self.name()).await?)? >= now => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Whether a tail of this table and what `own` has are the bars of all rows of its source. Load `at`, the source, last.
    pub fn is_covered(&self, own: &Table, at: &Table, cover: &Cover) -> Result<bool> {
        let held = watermarks(own)?;
        let from = |writer: &str| held.get(writer).copied().unwrap_or(0);
        // Rows that no node saw.
        let foreign = foreign_commits(at)?;
        let newest = foreign.last().copied().unwrap_or(0);
        if newest > upto(own)? {
            return Ok(false);
        }
        let knows = |part: &Part| {
            part.last <= from(&part.writer)
                || (part.seen.is_some_and(|seen| seen >= newest) && !is_late(&held, &part.writer, part.map))
        };
        let is_there = |writer: &str| cover.gone.get(writer).is_some_and(|gone| *gone <= from(writer));
        let writers = watermarks(at)?;
        let mut writers = writers.iter().filter(|(writer, to)| from(writer) < **to);
        Ok(cover.parts.iter().all(knows)
            && cover.gone.keys().all(|writer| is_there(writer))
            && writers.all(|(writer, _)| is_there(writer)))
    }

    /// Read bars, with the rows of the source that are not in them yet, and those of a tail of the source. The rows
    /// are the bars whose bucket starts in the time of the lookup.
    pub async fn read_bars(&self, lookup: &Lookup, tail: &Tail) -> Result<RecordBatch> {
        let own = self.catalog().load(self.name()).await?;
        let spec = TableSpec::of(own.metadata())?;
        let mut whole = lookup.clone();
        whole.columns = None;
        let stored = self.read_table(&own, &whole, &Tail::default()).await?;
        let again = self.recent_bars(&own, lookup, tail).await?;
        let schema = again.schema();
        let mut all = stored.iter().map(|rows| batch(&schema, rows.columns().to_vec())).collect::<Result<Vec<_>>>()?;
        all.push(again);
        let all = arrow_select::concat::concat_batches(&schema, &all).map_err(arrow)?;
        let all = newest(&all, &spec, None)?;
        match &lookup.columns {
            None => Ok(all),
            Some(names) => crate::series::project(&all, names),
        }
    }

    /// The bars that a version of this table lacks or has without the newest rows of the source, and of its tail.
    pub async fn recent_bars(&self, own: &Table, lookup: &Lookup, tail: &Tail) -> Result<RecordBatch> {
        let (bars, name) = bars_of(own)?.ok_or_else(|| Error::invalid(format!("{} has no bars", self.name())))?;
        let source = self.sibling(&name).await?;
        let at = self.catalog().load(&name).await?;
        let around = self.source_lookup(lookup).await?;
        let touched = source.touched(&at, &bars, upto(own)?, tail.fresh(&at)?, &around).await?;
        let again = self.again(&source, &at, &bars, &touched, tail).await?;
        let mut whole = lookup.clone();
        whole.columns = None;
        let selection = crate::Selection::of(&whole, &TableSpec::of(own.metadata())?);
        Ok(selection.filter(&again, &TableSpec::of(own.metadata())?)?.unwrap_or_else(|| again.slice(0, 0)))
    }

    /// The bars that some new rows of the source have changed, from all of its rows. `tail` is what the source lacks.
    pub async fn bars_changed(&self, selection: &crate::Selection, new: &Tail, tail: &Tail) -> Result<RecordBatch> {
        let own = self.catalog().load(self.name()).await?;
        let (bars, name) = bars_of(&own)?.ok_or_else(|| Error::invalid(format!("{} has no bars", self.name())))?;
        let source = self.sibling(&name).await?;
        let at = self.catalog().load(&name).await?;
        let mut fresh = Fresh::default();
        for piece in &new.pieces {
            match &piece.data {
                crate::Data::Files(files) => {
                    for file in files {
                        fresh.files.push(file.open(&at)?);
                    }
                }
                crate::Data::Rows(rows) => fresh.rows.push(rows.clone()),
            }
        }
        let touched = source.touched(&at, &bars, i64::MAX, fresh, &Lookup::default()).await?;
        let again = self.again(&source, &at, &bars, &touched, tail).await?;
        Ok(selection.filter(&again, &TableSpec::of(own.metadata())?)?.unwrap_or_else(|| again.slice(0, 0)))
    }

    /// The rows of the source that make the bars of a lookup.
    pub async fn source_lookup(&self, lookup: &Lookup) -> Result<Lookup> {
        let own = self.catalog().load(self.name()).await?;
        let (bars, _) = bars_of(&own)?.ok_or_else(|| Error::invalid(format!("{} has no bars", self.name())))?;
        let mut around = lookup.clone();
        around.columns = None;
        // Any row of a bucket touches it.
        if let Some(until) = &lookup.until {
            let until = crate::grid::time_of(until).ok_or_else(|| Error::invalid("a time without a number"))?;
            let spec = TableSpec::of(own.metadata())?;
            let kind = column(own.metadata().current_schema(), spec.time.as_deref().unwrap_or_default())?;
            around.until = Some(crate::matrix::time_datum(kind, until.saturating_add(bars.every))?);
        }
        Ok(around)
    }
}

/// What the nodes say of a tail of bars. The numbers are those of the batches of the source.
#[derive(Clone, Debug, Default)]
pub struct Cover {
    /// Per writer, the last batch whose bars nobody can give any more.
    pub gone: BTreeMap<Arc<str>, u64>,
    pub parts: Vec<Part>,
}

/// The batches of a writer up to one, from that of the part before it.
#[derive(Clone, Debug)]
pub struct Part {
    pub writer: Arc<str>,
    pub last: u64,
    /// The last commit to the source without a node that their bars know, or nothing if they have none.
    pub seen: Option<i64>,
    pub map: u64,
}

/// Whether a table of bars may have newer states than those of a segment, although it does not have the segment: from the
/// next owner of a key, or from the next life of the same node. The names of writers end with the life.
pub fn is_late(held: &BTreeMap<String, u64>, writer: &str, map: u64) -> bool {
    let of = |writer: &str| writer.rsplit_once('-').map(|(node, life)| (node.to_owned(), life.parse::<u64>().ok()));
    let own = of(writer);
    held.get(MAP).is_some_and(|known| *known > map)
        || held
            .keys()
            .filter_map(|other| of(other))
            .any(|other| own.as_ref().is_some_and(|own| own.0 == other.0 && own.1 < other.1))
}

pub fn bars_of(table: &Table) -> Result<Option<(Bars, String)>> {
    let properties = table.metadata().properties();
    let (Some(bars), Some(source)) = (properties.get(BARS), properties.get(SOURCE)) else { return Ok(None) };
    let bars = serde_json::from_str(bars).map_err(|error| Error::invalid(format!("{BARS}: {error}")))?;
    Ok(Some((bars, source.clone())))
}

/// The last sequence number of the source that is in a table of bars.
pub fn upto(bars: &Table) -> Result<i64> {
    Ok(watermarks(bars)?.get(UPTO).copied().unwrap_or(0) as i64)
}
