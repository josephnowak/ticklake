//! Matrices: the `bulk` and `read` scenarios under `conformance/`, and random tables next to a model that
//! is too simple to be wrong.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};

use arrow_array::types::Date32Type;
use bytes::Bytes;
use iceberg::spec::{NestedField, PrimitiveType, Schema, Transform, Type};
use serde::Deserialize;
use ticklake_conformance::{Fault, load, scenarios};
use ticklake_core::{Component, Error, Result, Rng, SeriesKey, SystemClock};
use ticklake_iceberg::{Catalog, Change, Divide, Remove, Retry, iceberg, ours};
use ticklake_store::{Condition, Ids, MemoryStore, Object, ObjectMeta, ObjectStore};
use ticklake_table::{Batch, BatchSize, Calendar, Matrix, MatrixScan, Order, SeriesTable, TableSpec};

fn catalog(store: &MemoryStore) -> Catalog {
    Catalog::new(Arc::new(store.clone()), "memory://lake", Arc::new(SystemClock), Ids::seeded(3), Retry::default())
}

fn bits(values: &[f64]) -> Vec<u64> {
    // One NaN is as good as another.
    values.iter().map(|value| if value.is_nan() { u64::MAX } else { value.to_bits() }).collect()
}

// The scenarios.

/// A key, and when it was listed and delisted.
type Life = (Component, Option<String>, Option<String>);

#[derive(Deserialize)]
struct Scenario {
    name: String,
    steps: Vec<Step>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
    op: String,
    #[serde(default)]
    namespace: String,
    #[serde(default)]
    table: String,
    #[serde(rename = "axis-layout")]
    layout: Option<Layout>,
    #[serde(default)]
    fields: Vec<Field>,
    matrix: Option<Cells>,
    #[serde(default)]
    mode: String,
    #[serde(default)]
    watermarks: BTreeMap<String, u64>,
    fault: Option<Fault>,
    #[serde(default)]
    calendar: Vec<String>,
    #[serde(default, rename = "batch-rows")]
    batch_rows: usize,
    #[serde(default)]
    overlap: usize,
    keys: Option<Vec<Component>>,
    lives: Option<Vec<Life>>,
    #[serde(default)]
    expect: Expect,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
struct Layout {
    key_name: Option<String>,
    key_type: Option<String>,
    time_name: Option<String>,
    time_type: Option<String>,
    partition: Option<String>,
    order: Option<String>,
    max_rows_per_file: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Field {
    name: String,
    #[serde(default, rename = "type")]
    kind: String,
    digits: Option<u32>,
    scale: Option<u32>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Cells {
    times: Vec<String>,
    keys: Vec<Component>,
    #[serde(alias = "values")]
    fields: BTreeMap<String, Vec<Vec<Option<f64>>>>,
    #[serde(default)]
    overlap: usize,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Expect {
    error: Option<String>,
    matrix: Option<Cells>,
    data_objects: Option<usize>,
    batches: Option<Vec<Cells>>,
    /// The layout of another implementation. Ours may differ.
    #[serde(rename = "golden")]
    _golden: Option<String>,
}

/// Those that need what the Rust version does not have: groups of tables that share their keys, which it
/// leaves out, and live data, which it does not have yet.
const NOT_OURS: [&str; 2] = ["aligned_group", "read_with_tails"];

#[tokio::test]
async fn every_scenario_passes() {
    let mut failures = Vec::new();
    let mut passed = 0;
    for path in [scenarios("bulk"), scenarios("read")].concat() {
        if NOT_OURS.iter().any(|name| path.file_stem().is_some_and(|stem| stem == *name)) {
            continue;
        }
        let scenario: Scenario = load(&path);
        let store = MemoryStore::new();
        let mut run = Run { catalog: catalog(&store), store, days: true };
        for (index, step) in scenario.steps.iter().enumerate() {
            if let Err(why) = run.step(step).await {
                failures.push(format!("{} step {index} ({}): {why}", scenario.name, step.op));
                break;
            }
        }
        passed += 1;
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    assert!(passed >= 7, "only {passed}");
}

struct Run {
    catalog: Catalog,
    store: MemoryStore,
    /// Whether the time of the table is a date.
    days: bool,
}

impl Run {
    async fn step(&mut self, step: &Step) -> Result<(), String> {
        let done = self.execute(step).await;
        match (&step.expect.error, done) {
            (Some(wanted), Err(error)) if error.name() == wanted => {}
            (None, Ok(())) => {}
            (wanted, done) => return Err(format!("expected {wanted:?}, got {done:?}")),
        }
        if let Some(count) = step.expect.data_objects {
            let prefix = format!("{}/data/", step.table.replace('.', "/"));
            let found = self.store.list(&prefix).await.unwrap().len();
            if found != count {
                return Err(format!("{found} data objects, not {count}"));
            }
        }
        Ok(())
    }

    fn time(&self, text: &str) -> Result<i64> {
        let micros = iceberg::spec::Datum::timestamp_from_str(match text.len() {
            10 => format!("{text}T00:00:00"),
            _ => text.to_owned(),
        });
        let iceberg::spec::PrimitiveLiteral::Long(micros) = *micros.map_err(ours)?.literal() else { unreachable!() };
        match (self.days, micros.rem_euclid(86_400_000_000)) {
            (false, _) => Ok(micros),
            (true, 0) => Ok(micros / 86_400_000_000),
            (true, _) => Err(Error::invalid(format!("{text} is no day"))),
        }
    }

    fn times(&self, all: &[String]) -> Result<Vec<i64>> {
        all.iter().map(|text| self.time(text)).collect()
    }

    fn matrix(&self, cells: &Cells) -> Result<Matrix> {
        let grid = |rows: &Vec<Vec<Option<f64>>>| -> Vec<f64> {
            rows.iter().flatten().map(|value| value.unwrap_or(f64::NAN)).collect()
        };
        Ok(Matrix {
            times: self.times(&cells.times)?,
            series: keys(&cells.keys),
            fields: cells.fields.iter().map(|(name, rows)| (name.clone(), grid(rows).into())).collect(),
        })
    }

    async fn open(&self, step: &Step) -> Result<SeriesTable> {
        SeriesTable::open(&self.catalog, &Ids::default(), &step.table).await
    }

    async fn execute(&mut self, step: &Step) -> Result<()> {
        match step.op.as_str() {
            "create_namespace" => self.catalog.create_namespace(&step.namespace, BTreeMap::new()).await,
            "inject" => step.fault.as_ref().unwrap().inject(&self.store),
            "create_matrix_table" => {
                let layout = step.layout.as_ref().unwrap();
                self.days = layout.time_type.as_deref().unwrap_or("date") == "date";
                let (spec, schema) = table_of(layout, &step.fields);
                SeriesTable::create(&self.catalog, &Ids::seeded(5), &step.table, &spec, schema).await.map(|_| ())
            }
            "write_matrix" => {
                let matrix = Arc::new(self.matrix(step.matrix.as_ref().unwrap())?);
                let remove = if step.mode == "replace" { Remove::Partitions { since: None } } else { Remove::Nothing };
                let change = Change { remove, watermarks: step.watermarks.clone(), ..Change::default() };
                self.open(step).await?.write_matrix(matrix, change).await.map(|_| ())
            }
            "check" => {
                let table = self.open(step).await?;
                let Some(cells) = &step.expect.matrix else { return Ok(()) };
                let wanted = self.matrix(cells)?;
                let found = whole(&table, wanted.times.clone(), Some(wanted.series.clone()), None).await?;
                assert_eq!(found.series(), wanted.series);
                for (name, values) in &wanted.fields {
                    assert_eq!(bits(found.field(name).unwrap()), bits(values), "{name}");
                }
                Ok(())
            }
            "scan_matrix" => {
                let day = |text: &Option<String>| text.as_deref().map(|text| self.time(text)).transpose();
                let life = |(key, from, until): &Life| Ok((SeriesKey::new([key.clone()])?, (day(from)?, day(until)?)));
                let lives = step.lives.as_ref().map(|lives| lives.iter().map(life).collect::<Result<_>>());
                let scan = MatrixScan {
                    size: BatchSize::Rows(step.batch_rows),
                    overlap: step.overlap,
                    series: step.keys.as_deref().map(keys),
                    lives: lives.transpose()?,
                    ..MatrixScan::new(Calendar::Days(self.times(&step.calendar)?))
                };
                let mut batches = self.open(step).await?.scan_matrix(scan).await?;
                for cells in step.expect.batches.as_ref().unwrap() {
                    let wanted = self.matrix(cells)?;
                    let batch = batches.next().await?.expect("another batch");
                    assert_eq!((batch.times(), batch.overlap()), (&wanted.times[..], cells.overlap));
                    assert_eq!(batch.series(), wanted.series);
                    for (name, values) in &wanted.fields {
                        assert_eq!(bits(batch.field(name).unwrap()), bits(values), "{name}");
                    }
                }
                assert!(batches.next().await?.is_none());
                Ok(())
            }
            other => panic!("no step {other}"),
        }
    }
}

/// The values at some times, in one batch.
async fn whole(
    table: &SeriesTable,
    times: Vec<i64>,
    series: Option<Vec<SeriesKey>>,
    fields: Option<Vec<String>>,
) -> Result<Batch> {
    let mut batches =
        table.scan_matrix(MatrixScan { series, fields, ..MatrixScan::whole(Calendar::Times(times)) }).await?;
    Ok(batches.next().await?.expect("one batch"))
}

fn keys(all: &[Component]) -> Vec<SeriesKey> {
    all.iter().map(|key| SeriesKey::new([key.clone()]).unwrap()).collect()
}

fn table_of(layout: &Layout, fields: &[Field]) -> (TableSpec, Schema) {
    let key = layout.key_name.as_deref().unwrap_or("key");
    let time = layout.time_name.as_deref().unwrap_or("date");
    let mut spec = TableSpec::new(&[key], &[], Some(time));
    let period = match layout.partition.as_deref() {
        Some("day") => Transform::Day,
        Some("year") => Transform::Year,
        _ => Transform::Month,
    };
    spec.partition = vec![Divide::new(time, period)];
    spec.split.rows = layout.max_rows_per_file;
    if layout.order.as_deref() == Some("date-major") {
        spec.order = Order::Time;
    }
    let text = layout.key_type.as_deref() == Some("string");
    let kind = if spec.time.is_some() && layout.time_type.as_deref().unwrap_or("date") == "date" {
        PrimitiveType::Date
    } else {
        PrimitiveType::Timestamp
    };
    let mut columns = vec![
        NestedField::required(1, key, Type::Primitive(if text { PrimitiveType::String } else { PrimitiveType::Long })),
        NestedField::required(2, time, Type::Primitive(kind)),
    ];
    for (field, id) in fields.iter().zip(3..) {
        let kind = match field.kind.as_str() {
            "decimal" => PrimitiveType::Decimal { precision: 18, scale: field.digits.unwrap() },
            "fixed" => {
                spec.units.insert(field.name.clone(), field.scale.unwrap());
                PrimitiveType::Long
            }
            _ => PrimitiveType::Double,
        };
        columns.push(NestedField::optional(id, &field.name, Type::Primitive(kind)));
    }
    (spec, Schema::builder().with_fields(columns.into_iter().map(Arc::new)).build().unwrap())
}

// Random tables.

const DAY_US: i64 = 86_400_000_000;
const TABLE: &str = "lake.m";

/// The rows of a table, newest last: when it was written, the values, for each series and time.
type Model = BTreeMap<(SeriesKey, i64), [f64; 3]>;

fn random_spec(rng: &mut Rng, clustered: bool, days: bool) -> TableSpec {
    let mut spec = TableSpec::new(&["id"], if clustered { &["venue"] } else { &[] }, Some("time"));
    spec.partition = match rng.below(6) {
        0 => vec![],
        1 => vec![Divide::new("time", Transform::Day)],
        2 => vec![Divide::new("time", Transform::Month)],
        3 => vec![Divide::new("id", Transform::Bucket(3)), Divide::new("time", Transform::Year)],
        4 if clustered => vec![Divide::new("time", Transform::Month), Divide::new("venue", Transform::Truncate(1))],
        _ if !days => vec![Divide::new("time", Transform::Hour)],
        _ => vec![Divide::new("id", Transform::Identity)],
    };
    if rng.below(2) == 0 {
        spec.order = Order::Time;
    }
    spec.split.rows = [None, Some(3), Some(40)][rng.below(3) as usize];
    if spec.order == Order::Series && rng.below(3) == 0 {
        spec.split.keys = Some(2);
    }
    spec.units.insert("ticks".into(), 64);
    spec
}

fn random_schema(clustered: bool, days: bool) -> Schema {
    let time = if days { PrimitiveType::Date } else { PrimitiveType::Timestamp };
    let mut fields = vec![
        NestedField::optional(1, "ticks", Type::Primitive(PrimitiveType::Int)),
        NestedField::required(2, "id", Type::Primitive(PrimitiveType::Long)),
        NestedField::optional(3, "px", Type::Primitive(PrimitiveType::Decimal { precision: 12, scale: 2 })),
        NestedField::required(4, "time", Type::Primitive(time)),
        NestedField::optional(5, "vol", Type::Primitive(PrimitiveType::Double)),
    ];
    if clustered {
        fields.push(NestedField::required(6, "venue", Type::Primitive(PrimitiveType::String)));
    }
    Schema::builder().with_fields(fields.into_iter().map(Arc::new)).build().unwrap()
}

fn series(id: i64, clustered: bool) -> SeriesKey {
    let venue = ["ARCA", "BATS", "XNYS"][(id % 3) as usize];
    if clustered { SeriesKey::new([venue.into(), id.into()]).unwrap() } else { id.into() }
}

fn subset(rng: &mut Rng, all: &[i64], most: u64) -> Vec<i64> {
    let picked: BTreeSet<i64> = (0..1 + rng.below(most)).map(|_| all[rng.below(all.len() as u64) as usize]).collect();
    picked.into_iter().collect()
}

fn shuffled(rng: &mut Rng, mut all: Vec<i64>) -> Vec<i64> {
    for at in (1..all.len()).rev() {
        all.swap(at, rng.below(at as u64 + 1) as usize);
    }
    all
}

/// Write some random matrices, and keep in the model what the table should have.
async fn random_writes(rng: &mut Rng, table: &SeriesTable, times: &[i64], clustered: bool, days: bool) -> Model {
    let mut model = Model::new();
    let spec = table.spec().await.unwrap();
    // The partition of a time. All are in December 1969 or in January 1970.
    let period = |time: i64| {
        let by = spec.partition.iter().find(|by| by.column == "time").map(|by| by.by);
        let day = if days { time } else { time.div_euclid(DAY_US) };
        match by {
            None => 0,
            Some(Transform::Day) => day,
            Some(Transform::Hour) => time.div_euclid(DAY_US / 24),
            Some(_) => i64::from(day >= 0),
        }
    };
    for _ in 0..1 + rng.below(4) {
        let times = subset(rng, times, 30);
        let semi_dense = spec.order == Order::Series && rng.below(2) == 0;
        let mut empty = Vec::new();
        let ids = subset(rng, &(0..12).collect::<Vec<_>>(), 12);
        let ids = shuffled(rng, ids);
        let names: Vec<_> = ids.iter().map(|&id| series(id, clustered)).collect();
        let mut grids = [vec![], vec![], vec![]];
        for &time in &times {
            for name in &names {
                let mut value = |per_one: f64| match rng.below(3) {
                    0 => f64::NAN,
                    _ => (rng.below(20_000) as f64 - 10_000.0) / per_one,
                };
                let values = [value(64.0), value(100.0), value(7.0)];
                if values.iter().any(|value| !value.is_nan()) {
                    model.insert((name.clone(), time), values);
                } else {
                    empty.push((name.clone(), time));
                }
                for (grid, value) in grids.iter_mut().zip(values) {
                    grid.push(value);
                }
            }
        }
        let [ticks, px, vol] = grids;
        let fields = [("ticks", ticks), ("px", px), ("vol", vol)];
        let fields = fields.into_iter().map(|(name, grid)| (name.to_owned(), grid.into())).collect();
        let matrix = Arc::new(Matrix { times: times.clone(), series: names, fields });
        if semi_dense {
            // A series with a value has a row for each time of its partition.
            let has = |name: &SeriesKey, own: i64| {
                times.iter().any(|&time| period(time) == own && !empty.contains(&(name.clone(), time)))
            };
            for (name, time) in &empty {
                if has(name, period(*time)) {
                    model.insert((name.clone(), *time), [f64::NAN; 3]);
                }
            }
            table.write_semi_dense(matrix, Change::default()).await.unwrap();
        } else {
            table.write_matrix(matrix, Change::default()).await.unwrap();
        }
    }
    model
}

const FIELDS: [&str; 3] = ["ticks", "px", "vol"];

/// What a batch should be, straight from its definition.
fn check_batch(batch: &Batch, model: &Model, scan: &MatrixScan, times: &[i64], days: bool) {
    assert_eq!(batch.times(), times);
    let (unit, by_day) = match scan.calendar {
        Calendar::Days(_) if !days => (DAY_US, true),
        _ => (1, false),
    };
    let lives: Option<BTreeMap<_, _>> = scan.lives.as_ref().map(|lives| lives.iter().cloned().collect());
    let alive = |name: &SeriesKey, time: i64| match &lives {
        None => true,
        Some(lives) => {
            let (from, until) = lives[name];
            from.is_none_or(|from| from <= time) && until.is_none_or(|until| time < until)
        }
    };
    let cell = |name: &SeriesKey, time: i64| -> [f64; 3] {
        if !alive(name, time) {
            return [f64::NAN; 3];
        }
        let end = if by_day { (time + 1) * unit - 1 } else { time };
        let found = model.range((name.clone(), time * unit)..=(name.clone(), end)).next_back();
        found.map_or([f64::NAN; 3], |(_, values)| *values)
    };
    let known: BTreeSet<_> = model.keys().map(|(name, _)| name.clone()).collect();
    let all: Vec<SeriesKey> = match (&scan.series, &scan.lives) {
        (Some(series), _) => series.clone(),
        (None, Some(lives)) => lives.iter().map(|(name, _)| name.clone()).collect(),
        (None, None) => known.into_iter().collect(),
    };
    assert_eq!(batch.series(), all);
    assert_eq!(batch.shape(), (times.len(), all.len()));
    for (at, field) in FIELDS.iter().enumerate() {
        let cells = times.iter().flat_map(|&time| all.iter().map(move |name| cell(name, time)[at]));
        assert_eq!(bits(batch.field(field).unwrap()), bits(&cells.collect::<Vec<_>>()), "{field}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn random_tables_read_as_they_were_written() {
    let first: u64 = std::env::var("TICKLAKE_SEED").ok().and_then(|seed| seed.parse().ok()).unwrap_or(0);
    let count: u64 = std::env::var("TICKLAKE_SEEDS").ok().and_then(|seeds| seeds.parse().ok()).unwrap_or(40);
    for seed in first..first + count {
        let checked = tokio::spawn(random_table(seed)).await;
        assert!(checked.is_ok(), "seed {seed}: TICKLAKE_SEED={seed} TICKLAKE_SEEDS=1 repeats it");
    }
}

async fn random_table(seed: u64) {
    let rng = &mut Rng::new(seed);
    let (clustered, days) = (rng.below(2) == 0, rng.below(2) == 0);
    let store = MemoryStore::new();
    let catalog = catalog(&store);
    catalog.create_namespace("lake", BTreeMap::new()).await.unwrap();
    let spec = random_spec(rng, clustered, days);
    let schema = random_schema(clustered, days);
    let table = SeriesTable::create(&catalog, &Ids::seeded(seed), TABLE, &spec, schema).await.unwrap();
    if rng.below(2) == 0 {
        // Several pages and row groups in small files, so that parts of them are skipped.
        let small = [("write.parquet.page-row-limit", "4"), ("write.parquet.row-group-size-bytes", "600")];
        let small = small.map(|(name, value)| (name.to_owned(), value.to_owned()));
        let alter = catalog.alter(TABLE, |_, builder| builder.set_properties(small.clone().into()).map(Some));
        alter.await.unwrap();
    }
    // 50 days around 1970, and with a finer time a few times on each.
    let unit = if days { 1 } else { DAY_US };
    let each = if days { 1 } else { 3 };
    let times: Vec<i64> =
        (-20..30).flat_map(|day| (0..each).map(move |part| day * unit + part * unit / 4 + part * 7)).collect();
    let model = random_writes(rng, &table, &times, clustered, days).await;

    // Another handle knows nothing yet.
    let table = SeriesTable::open(&catalog, &Ids::seeded(9), TABLE).await.unwrap();
    for _ in 0..4 {
        let by_day = days || rng.below(2) == 0;
        let rows = if by_day { subset(rng, &(-25..35).collect::<Vec<_>>(), 40) } else { subset(rng, &times, 60) };
        let ids = subset(rng, &(0..15).collect::<Vec<_>>(), 15);
        let names: Vec<_> = shuffled(rng, ids).into_iter().map(|id| series(id, clustered)).collect();
        let mut scan =
            MatrixScan::new(if by_day { Calendar::Days(rows.clone()) } else { Calendar::Times(rows.clone()) });
        let size = 1 + rng.below(rows.len() as u64 + 1) as usize;
        scan.size = match rng.below(4) {
            0 => BatchSize::Bytes([1, 2000, 1 << 20][rng.below(3) as usize]),
            _ => BatchSize::Rows(size),
        };
        // Also longer than a batch.
        scan.overlap = [0, 1, 5, 40][rng.below(4) as usize];
        scan.prefetch = rng.below(4) as usize;
        // Whether it is true or not.
        scan.semi_dense = rng.below(3) > 0;
        match rng.below(3) {
            0 => scan.series = Some(names),
            1 => {
                let mut bound = || (rng.below(3) > 0).then(|| rows[rng.below(rows.len() as u64) as usize]);
                scan.lives = Some(names.into_iter().map(|name| (name, (bound(), bound()))).collect());
            }
            _ => {}
        }
        let mut batches = table.scan_matrix(scan.clone()).await.unwrap();
        let mut found = Vec::new();
        while let Some(batch) = batches.next().await.unwrap() {
            found.push(batch);
        }
        assert!(batches.next().await.unwrap().is_none(), "it stays at its end");
        // They are looked at when all are there: none may change those before it.
        let mut start = 0;
        for (index, batch) in found.iter().enumerate() {
            let (at, overlap) = (batch.rows(), scan.overlap.min(start));
            assert_eq!((at.start, batch.overlap()), (start - overlap, overlap));
            if let BatchSize::Rows(size) = scan.size {
                assert!(at.end - start == size || index + 1 == found.len());
            }
            assert!(at.end > start);
            check_batch(batch, &model, &scan, &rows[at.clone()], days);
            start = at.end;
        }
        assert_eq!(start, rows.len());
    }
}

/// Appends keep all rows and the newest wins, and a replace takes the whole partitions.
#[tokio::test]
async fn a_replace_takes_whole_partitions_and_a_key_finds_its_clusters() {
    let store = MemoryStore::new();
    let catalog = catalog(&store);
    catalog.create_namespace("lake", BTreeMap::new()).await.unwrap();
    let mut spec = TableSpec::new(&["id"], &["venue"], Some("time"));
    spec.partition = vec![Divide::new("time", Transform::Month)];
    spec.units.insert("ticks".into(), 64);
    let schema = random_schema(true, true);
    let table = SeriesTable::create(&catalog, &Ids::seeded(1), TABLE, &spec, schema).await.unwrap();
    let name = |venue: &str, id: i64| SeriesKey::new([venue.into(), id.into()]).unwrap();
    let matrix = |times: Vec<i64>, series: Vec<SeriesKey>, value: f64| {
        let cells = times.len() * series.len();
        let grid = |name: &str, value| (name.to_owned(), vec![value; cells].into());
        let fields = vec![grid("px", value), grid("vol", f64::NAN), grid("ticks", 0.5)];
        Arc::new(Matrix { times, series, fields })
    };
    let two = vec![name("ARCA", 7), name("BATS", 8)];
    table.write_matrix(matrix(vec![0, 1, 40], two, 1.0), Change::default()).await.unwrap();
    let replace = Change { remove: Remove::Partitions { since: None }, ..Change::default() };
    table.write_matrix(matrix(vec![1], vec![name("ARCA", 7)], 2.0), replace).await.unwrap();
    // The same id in another cluster, on another day.
    table.write_matrix(matrix(vec![2], vec![name("XNYS", 7)], 3.0), Change::default()).await.unwrap();

    let nan = f64::NAN;
    let found = whole(&table, vec![0, 1, 2, 40], Some(vec![8.into(), 7.into()]), Some(vec!["px".into()])).await;
    let found = found.unwrap();
    assert_eq!(bits(found.field("px").unwrap()), bits(&[nan, nan, nan, 2.0, nan, 3.0, 1.0, 1.0]));
    assert_eq!(found.fields().collect::<Vec<_>>(), ["px"]);
    assert_eq!(
        found.field("px").unwrap().as_ptr(),
        found.clone().field("px").unwrap().as_ptr(),
        "a clone copies nothing"
    );

    let rows = table.read(&ticklake_table::Lookup::default()).await.unwrap();
    let days = |batch: &arrow_array::RecordBatch| {
        let days = batch.column_by_name("time").unwrap().clone();
        arrow_array::cast::AsArray::as_primitive::<Date32Type>(&days).values().to_vec()
    };
    let mut days: Vec<_> = rows.iter().flat_map(days).collect();
    days.sort_unstable();
    assert_eq!(days, [1, 2, 40, 40], "one row for each cell, and ordinary reads see them");

    for (times, series) in
        [(vec![1, 1], vec![name("A", 1)]), (vec![1], vec![1.into()]), (vec![1], vec![name("A", 1); 2])]
    {
        let written = table.write_matrix(matrix(times, series, 1.0), Change::default()).await;
        assert!(matches!(written, Err(Error::InvalidRequest(_))));
    }
    let reads = [
        (vec![], None, None),
        (vec![1], Some(vec![1.into(), 1.into()]), None),
        (vec![1], Some(vec![SeriesKey::new([1.into(), 2.into(), 3.into()]).unwrap()]), None),
        (vec![1], None, Some(vec!["id".to_owned()])),
        (vec![1], None, Some(vec!["none".to_owned()])),
    ];
    for (times, series, fields) in reads {
        assert!(matches!(whole(&table, times, series, fields).await, Err(Error::InvalidRequest(_))));
    }
    let nothing = whole(&table, vec![1], Some(vec![]), None).await.unwrap();
    assert!(nothing.grids().iter().all(|grid| grid.is_empty()));
}

/// The store as a scan sees it: how many requests it made, and whether it answers.
#[derive(Debug)]
struct Counted {
    inner: MemoryStore,
    asked: AtomicUsize,
    fails: AtomicBool,
}

#[async_trait::async_trait]
impl ObjectStore for Counted {
    async fn get(&self, key: &str) -> Result<Object> {
        self.inner.get(key).await
    }
    async fn get_range(&self, key: &str, range: std::ops::Range<u64>) -> Result<Bytes> {
        if key.contains("/data/") {
            self.asked.fetch_add(1, Relaxed);
            if self.fails.load(Relaxed) {
                return Err(Error::InvalidRequest("no".into()));
            }
        }
        self.inner.get_range(key, range).await
    }
    async fn head(&self, key: &str) -> Result<ObjectMeta> {
        self.inner.head(key).await
    }
    async fn put(&self, key: &str, data: Bytes, condition: Condition) -> Result<ObjectMeta> {
        self.inner.put(key, data, condition).await
    }
    async fn put_parts(&self, key: &str, parts: Vec<Bytes>) -> Result<ObjectMeta> {
        self.inner.put_parts(key, parts).await
    }
    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> Result<()> {
        self.inner.delete(key).await
    }
}

/// Whoever is slow does not get the whole calendar into memory, whoever leaves stops it, and an error is never an early end.
#[tokio::test]
async fn a_scan_reads_only_as_far_ahead_as_it_may() {
    let inner = MemoryStore::new();
    let store = Arc::new(Counted { inner, asked: AtomicUsize::new(0), fails: AtomicBool::new(false) });
    let catalog = Catalog::new(store.clone(), "memory://lake", Arc::new(SystemClock), Ids::seeded(3), Retry::default());
    catalog.create_namespace("lake", BTreeMap::new()).await.unwrap();
    let mut spec = TableSpec::new(&["id"], &[], Some("time"));
    spec.partition = vec![Divide::new("time", Transform::Day)];
    spec.units.insert("ticks".into(), 64);
    let table = SeriesTable::create(&catalog, &Ids::seeded(1), TABLE, &spec, random_schema(false, true)).await.unwrap();
    let days: Vec<i64> = (0..40).collect();
    let grid =
        |name: &str, one: f64| (name.to_owned(), days.iter().map(|day| *day as f64 * one).collect::<Vec<_>>().into());
    let fields = vec![grid("px", 1.0), grid("vol", 2.0), grid("ticks", 3.0)];
    let matrix = Matrix { times: days.clone(), series: vec![1.into()], fields };
    table.write_matrix(Arc::new(matrix), Change::default()).await.unwrap();
    let asked = || store.asked.swap(0, Relaxed);
    let settle = async || {
        for _ in 0..200 {
            tokio::task::yield_now().await;
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    };
    asked();
    let scan = |prefetch| {
        // With their names, or it would read the list of series first.
        let (fields, series) = (Some(vec!["px".to_owned()]), Some(vec![1.into()]));
        MatrixScan {
            size: BatchSize::Rows(1),
            fields,
            series,
            prefetch,
            ..MatrixScan::new(Calendar::Days(days.clone()))
        }
    };
    let mut batches = table.scan_matrix(scan(0)).await.unwrap();
    settle().await;
    assert_eq!(asked(), 0, "nobody has asked for a batch");
    batches.next().await.unwrap().unwrap();
    // A file for each day, so this is what a batch costs.
    let one = asked();
    assert!(one > 0);
    for prefetch in [1, 3] {
        let mut batches = table.scan_matrix(scan(prefetch)).await.unwrap();
        settle().await;
        assert_eq!(asked(), prefetch * one, "{prefetch} ahead");
        batches.next().await.unwrap().unwrap();
        settle().await;
        assert_eq!(asked(), one, "one more for the one that was taken");
        drop(batches);
        settle().await;
        assert_eq!(asked(), 0, "nobody is there any more");
    }
    for prefetch in [0, 2] {
        let mut batches = table.scan_matrix(scan(prefetch)).await.unwrap();
        settle().await;
        store.fails.store(true, Relaxed);
        let mut good = 0;
        while let Ok(found) = batches.next().await {
            assert!(found.is_some(), "an error is no end");
            good += 1;
        }
        assert_eq!(good, prefetch);
        assert!(batches.next().await.is_err(), "it stays failed");
        store.fails.store(false, Relaxed);
    }
}
