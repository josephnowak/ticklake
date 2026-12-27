//! Bars: rows of a table, summed up by series and time bucket.
//!
//! `Bars::sum` does it for any rows. A table of bars is kept up to date from the files that came to its source
//! since the last time (`SeriesTable::update_bars`): the buckets that they touch are computed again from all
//! rows of the source, and take the place of the old ones. So late rows need nothing special, and no node keeps
//! the state of a bar. A bucket whose rows were all taken out of the source by a replace keeps its bar.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_ord::partition::partition;
use iceberg::spec::{NestedField, PrimitiveType, Schema, Transform, Type};
use iceberg::table::Table;
use serde::{Deserialize, Serialize};
use ticklake_core::{Component, Error, Result, SeriesKey};
use ticklake_iceberg::{Change, Committed, Divide, LiveFile, foreign_commits, iceberg, ours, watermarks};

use crate::encode::batch;
use crate::functions::call_function;
use crate::grid::time_at;
use crate::matrix::{Codec, time_column};
use crate::series::{times_of, value};
use crate::spec::{column, missing};
use crate::tail::{Fresh, Tail, read_files};
use crate::write::{arrow, newest};
use crate::{Lookup, SeriesTable, TableSpec};

/// What a field of a bar says of the rows in its bucket. Rows where the column is null do not count.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Measure {
    First(String),
    Last(String),
    Min(String),
    Max(String),
    Sum(String),
    /// The rows with a value.
    Count(String),
    /// The mean of the first column, weighed by the second: prices by sizes.
    Weighted(String, String),
    /// What a function of the user says: see `register_function`.
    Custom {
        function: String,
        columns: Vec<String>,
    },
}

impl Measure {
    /// The columns that it looks at.
    pub fn columns(&self) -> Vec<&str> {
        match self {
            Self::Custom { columns, .. } => columns.iter().map(String::as_str).collect(),
            Self::First(name)
            | Self::Last(name)
            | Self::Min(name)
            | Self::Max(name)
            | Self::Sum(name)
            | Self::Count(name) => {
                vec![name]
            }
            Self::Weighted(name, by) => vec![name, by],
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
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

/// What is known of one field in one bucket.
#[derive(Clone, Copy, Debug)]
pub(crate) struct State {
    /// The time and order of the row that `value` is of, for the first and the last.
    at: (i64, i64),
    value: f64,
    weight: f64,
}

type Bucket = (SeriesKey, i64);

/// The rows of a bucket, for functions that need them all: the time and order, and the numbers.
type Kept = Vec<((i64, i64), Vec<f64>)>;

impl Bars {
    /// Open, high, low and close of a price, the volume, and how many rows.
    pub fn ohlcv(every: i64, price: &str, size: &str) -> Self {
        let field = |name: &str, measure| (name.to_owned(), measure);
        let price = || price.to_owned();
        Self {
            every,
            measures: vec![
                field("open", Measure::First(price())),
                field("high", Measure::Max(price())),
                field("low", Measure::Min(price())),
                field("close", Measure::Last(price())),
                field("volume", Measure::Sum(size.to_owned())),
                field("count", Measure::Count(price())),
            ],
            order: None,
        }
    }

    pub(crate) fn check(&self, spec: &TableSpec, schema: &Schema) -> Result<()> {
        let without = |(_, measure): &(String, Measure)| measure.columns().is_empty();
        if self.every < 1 || self.measures.is_empty() || self.measures.iter().any(without) {
            return Err(Error::invalid("bars need a length and a field"));
        }
        if spec.time.is_none() {
            return Err(Error::invalid("bars need a table with a time"));
        }
        for name in self.measures.iter().flat_map(|(_, measure)| measure.columns()) {
            Codec::of(column(schema, name)?, name, spec)?;
        }
        if let Some(order) = &self.order
            && !matches!(column(schema, order)?, PrimitiveType::Int | PrimitiveType::Long)
        {
            return Err(Error::invalid(format!("{order} orders rows, so it must be an integer")));
        }
        Ok(())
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
            let states = || found.values().map(|states| states[at]);
            columns.push(match measure {
                Measure::Count(_) => Arc::new(Int64Array::from_iter_values(
                    states().map(|state| state.map_or(0, |state| state.value as i64)),
                )),
                Measure::Weighted(..) => {
                    let mean = |state: State| (state.weight != 0.0).then_some(state.value / state.weight);
                    Arc::new(states().map(|state| state.and_then(mean)).collect::<Float64Array>())
                }
                _ => Arc::new(states().map(|state| state.map(|state| state.value)).collect::<Float64Array>()),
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
            fields.push(match measure {
                Measure::Count(_) => NestedField::required(id, name, Type::Primitive(PrimitiveType::Long)),
                _ => NestedField::optional(id, name, Type::Primitive(PrimitiveType::Double)),
            });
        }
        Schema::builder().with_fields(fields.into_iter().map(Arc::new)).build().map_err(ours)
    }
}

/// What some rows give to bars.
pub(crate) struct Columns {
    pub(crate) times: Vec<i64>,
    pub(crate) order: Option<Vec<i64>>,
    /// Of each measure, the numbers of its columns.
    pub(crate) fields: Vec<Vec<Arc<Vec<f64>>>>,
}

impl Columns {
    pub(crate) fn of(bars: &Bars, spec: &TableSpec, schema: &Schema, rows: &RecordBatch) -> Result<Self> {
        let get = |name: &str| rows.column_by_name(name).ok_or_else(|| missing(name));
        // Most measures are of the same column.
        let mut known = HashMap::<&str, Arc<Vec<f64>>>::new();
        let mut fields = Vec::with_capacity(bars.measures.len());
        for (_, measure) in &bars.measures {
            let mut of = Vec::new();
            for name in measure.columns() {
                if !known.contains_key(name) {
                    let codec = Codec::of(column(schema, name)?, name, spec)?;
                    known.insert(name, Arc::new(numbers(get(name)?, codec)?));
                }
                of.push(known[name].clone());
            }
            fields.push(of);
        }
        Ok(Self {
            times: bars.times(spec, rows)?,
            order: bars.order.as_deref().map(|name| integers(get(name)?)).transpose()?,
            fields,
        })
    }
}

/// Bars that grow with the rows that come. The order of the rows does not matter.
#[derive(Clone, Debug)]
pub struct Fold {
    bars: Bars,
    spec: TableSpec,
    schema: Schema,
    found: BTreeMap<Bucket, Vec<Option<State>>>,
    /// The rows of functions, which need them all.
    kept: BTreeMap<(Bucket, usize), Kept>,
}

impl Fold {
    pub fn new(bars: &Bars, spec: &TableSpec, schema: &Schema) -> Result<Self> {
        bars.check(spec, schema)?;
        let (bars, spec, schema) = (bars.clone(), spec.clone(), schema.clone());
        Ok(Self { bars, spec, schema, found: BTreeMap::new(), kept: BTreeMap::new() })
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
        let Columns { order, fields, .. } = Columns::of(&self.bars, &spec, &schema, rows)?;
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
                    let states = self.found.entry(key.clone()).or_insert_with(|| vec![None; self.bars.measures.len()]);
                    for row in row..end {
                        let at = (time_at(times, row).unwrap_or(0), order.as_ref().map_or(0, |order| order[row]));
                        let measures = self.bars.measures.iter().zip(&fields).enumerate();
                        for (state, (place, ((_, measure), columns))) in states.iter_mut().zip(measures) {
                            if matches!(measure, Measure::Custom { .. }) {
                                let numbers = columns.iter().map(|column| column[row]).collect();
                                self.kept.entry((key.clone(), place)).or_default().push((at, numbers));
                            } else {
                                add(state, measure, at, columns[0][row], columns.get(1).map(|by| by[row]));
                            }
                        }
                    }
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
            let (Measure::Custom { function, columns }, Some(states)) =
                (&self.bars.measures[place].1, found.get_mut(&key))
            else {
                continue;
            };
            rows.sort_by_key(|row| row.0);
            let times: Vec<i64> = rows.iter().map(|row| row.0.0).collect();
            let column = |at: usize| rows.iter().map(|row| row.1[at]).collect();
            let value = call_function(function, &times, &(0..columns.len()).map(column).collect::<Vec<_>>())?;
            states[place] = (!value.is_nan()).then_some(State { at: (0, 0), value, weight: 0.0 });
        }
        self.bars.rows(&self.spec, &self.schema, &found)
    }
}

pub(crate) fn add(state: &mut Option<State>, measure: &Measure, at: (i64, i64), value: f64, by: Option<f64>) {
    if value.is_nan() || by.is_some_and(f64::is_nan) {
        return;
    }
    let weight = by.unwrap_or(0.0);
    let new = match measure {
        Measure::Count(_) => State { at, value: 1.0, weight },
        Measure::Weighted(..) => State { at, value: value * weight, weight },
        _ => State { at, value, weight },
    };
    let Some(old) = state else {
        *state = Some(new);
        return;
    };
    match measure {
        Measure::First(_) => {
            if at < old.at {
                *old = new;
            }
        }
        Measure::Last(_) => {
            if at >= old.at {
                *old = new;
            }
        }
        Measure::Min(_) => old.value = old.value.min(value),
        Measure::Max(_) => old.value = old.value.max(value),
        Measure::Custom { .. } => {}
        Measure::Sum(_) | Measure::Count(_) | Measure::Weighted(..) => {
            old.value += new.value;
            old.weight += weight;
        }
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
fn numbers(column: &ArrayRef, codec: Codec) -> Result<Vec<f64>> {
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Decimal128Type, Float32Type, Float64Type, Int32Type, Int64Type};
    let per_one = if let Codec::Units(per_one) = codec { per_one } else { 1.0 };
    let mut values: Vec<f64> = if let Some(values) = column.as_primitive_opt::<Float64Type>() {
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
    Ok(values)
}

impl SeriesTable {
    /// Bars of rows that a lookup gives, computed now.
    pub async fn sum(&self, lookup: &Lookup, bars: &Bars, tail: &Tail) -> Result<RecordBatch> {
        let table = self.catalog().load(self.name()).await?;
        let spec = TableSpec::of(table.metadata())?;
        let schema = table.metadata().current_schema();
        bars.check(&spec, schema)?;
        let mut lookup = lookup.clone();
        lookup.columns = Some(bars.columns(&spec));
        bars.sum(&spec, schema, &self.read_with(&lookup, tail).await?, None)
    }

    /// Create a table that keeps the bars of this one. `update_bars` fills it.
    pub async fn create_bars(&self, ids: &ticklake_store::Ids, name: &str, bars: &Bars) -> Result<SeriesTable> {
        let source = self.catalog().load(self.name()).await?;
        let of = TableSpec::of(source.metadata())?;
        let schema = source.metadata().current_schema();
        bars.check(&of, schema)?;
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
