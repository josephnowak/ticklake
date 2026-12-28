//! How fast matrices are written and read. The data is that of `benchmarks/matrixwrite`: each series lives
//! over one interval of 10 to 90% of the dates, with 2% of its values missing. See
//! `benchmarks/rust-matrix/run.sh`.

use std::collections::{BTreeMap, HashMap};
use std::hint::black_box;
use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use async_trait::async_trait;
use bytes::Bytes;
use iceberg::spec::{NestedField, PrimitiveType, Schema, Transform, Type};
use ticklake_core::{Result, Rng, SeriesKey, SystemClock};
use ticklake_iceberg::{Catalog, Change, Divide, Retry, iceberg, ours};
use ticklake_s3::{S3Settings, S3Store};
use ticklake_store::{Condition, ETag, Ids, LocalStore, MemoryStore, Object, ObjectMeta, ObjectStore, SharedStore};
use ticklake_table::{BatchSize, Calendar, Matrix, MatrixScan, SeriesTable, TableSpec};

/// Memory that keeps data files without hashing them, which costs more than all the rest.
#[derive(Debug, Default)]
struct Quick {
    small: MemoryStore,
    files: Mutex<HashMap<String, Vec<Bytes>>>,
}

#[async_trait]
impl ObjectStore for Quick {
    async fn get(&self, key: &str) -> Result<Object> {
        self.small.get(key).await
    }
    async fn get_range(&self, key: &str, range: Range<u64>) -> Result<Bytes> {
        if !key.contains("/data/") {
            return self.small.get_range(key, range).await;
        }
        let parts = self.files.lock().unwrap()[key].clone();
        let mut found = Vec::new();
        let mut start = 0;
        for part in parts {
            let end = start + part.len() as u64;
            let (from, to) = (range.start.max(start), range.end.min(end));
            if from == range.start && to == range.end {
                return Ok(part.slice((from - start) as usize..(to - start) as usize));
            }
            if from < to {
                found.extend_from_slice(&part[(from - start) as usize..(to - start) as usize]);
            }
            start = end;
        }
        Ok(found.into())
    }
    async fn head(&self, key: &str) -> Result<ObjectMeta> {
        self.small.head(key).await
    }
    async fn put(&self, key: &str, data: Bytes, condition: Condition) -> Result<ObjectMeta> {
        if key.contains("/data/") {
            self.put_parts(key, vec![data]).await
        } else {
            self.small.put(key, data, condition).await
        }
    }
    async fn put_parts(&self, key: &str, parts: Vec<Bytes>) -> Result<ObjectMeta> {
        let size = parts.iter().map(|part| part.len() as u64).sum();
        self.files.lock().unwrap().insert(key.into(), parts);
        Ok(ObjectMeta { key: key.into(), size, etag: ETag("".into()) })
    }
    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        self.small.list(prefix).await
    }
    async fn delete(&self, key: &str) -> Result<()> {
        self.small.delete(key).await
    }
}

fn setting(name: &str, default: usize) -> usize {
    std::env::var(name).ok().and_then(|value| value.parse().ok()).unwrap_or(default)
}

/// The values of one field at some days. Prices walk in cents, and the others are random numbers, which
/// nothing compresses.
fn values(field: usize, days: std::ops::Range<usize>, all_days: usize, series: usize, prices: bool) -> Vec<f64> {
    let mut grid = vec![f64::NAN; days.len() * series];
    let threads = std::thread::available_parallelism().map_or(1, usize::from);
    let rows = days.len().div_ceil(threads);
    std::thread::scope(|scope| {
        for (part, grid) in grid.chunks_mut(rows * series).enumerate() {
            let first = days.start + part * rows;
            scope.spawn(move || {
                for (row, grid) in grid.chunks_mut(series).enumerate() {
                    let day = first + row;
                    for (at, value) in grid.iter_mut().enumerate() {
                        let mut own = Rng::new(at as u64);
                        let length = all_days / 10 + own.below(all_days as u64 * 8 / 10) as usize;
                        let start = own.below((all_days - length) as u64 + 1) as usize;
                        let mut rng = Rng::new(((field << 48) | (day << 24) | at) as u64);
                        if (start..start + length).contains(&day) && rng.below(50) > 0 {
                            *value = if prices {
                                // A slow wave of its own and small steps.
                                let wave = ((day + at) as f64 / 60.0).sin() * 500.0;
                                (2000.0 + (at % 9000) as f64 + wave + rng.below(60) as f64).round() / 100.0
                            } else {
                                f64::from_bits(rng.next_u64() >> 12 | 0x3ff << 52) - 1.5
                            };
                        }
                    }
                }
            });
        }
    });
    grid
}

fn report(what: &str, seconds: f64, bytes: f64) {
    println!("{what:<34} {seconds:>7.2} s {:>8.2} GB/s of float64", bytes / seconds / 1e9);
}

#[test]
#[ignore = "a benchmark"]
fn matrix_speed() -> Result<()> {
    let threads = setting("THREADS", std::thread::available_parallelism().map_or(1, usize::from));
    let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(threads).enable_all().build();
    runtime.expect("a runtime").block_on(run())
}

async fn run() -> Result<()> {
    let root = std::env::var("TICKLAKE_BENCH")
        .expect("TICKLAKE_BENCH: memory, an empty directory, or s3://bucket/testing/run");
    let (days, series, count) = (setting("DAYS", 5000), setting("SERIES", 34_000), setting("FIELDS", 10));
    let prices = setting("PRICES", 0) == 1;
    let codec = std::env::var("CODEC").unwrap_or_else(|_| "zstd".into());
    let remote = root.starts_with("s3://");
    assert!(!remote || root.contains("/testing/"), "tests write under testing/<run-id>");
    let store: SharedStore = if remote {
        Arc::new(S3Store::open(&root, &S3Settings::default())?)
    } else if root == "memory" {
        Arc::new(Quick::default())
    } else {
        Arc::new(LocalStore::open(&root)?)
    };
    let url = if remote { root.clone() } else { format!("file://{root}") };
    let catalog = Catalog::new(store.clone(), &url, Arc::new(SystemClock), Ids::default(), Retry::default());

    let kind = if prices { PrimitiveType::Decimal { precision: 18, scale: 2 } } else { PrimitiveType::Double };
    let names: Vec<String> = (0..count).map(|field| format!("v{field}")).collect();
    let mut fields = vec![
        NestedField::required(1, "quote", Type::Primitive(PrimitiveType::Long)),
        NestedField::required(2, "date", Type::Primitive(PrimitiveType::Date)),
    ];
    fields
        .extend(names.iter().zip(3..).map(|(name, id)| NestedField::optional(id, name, Type::Primitive(kind.clone()))));
    let schema = Schema::builder().with_fields(fields.into_iter().map(Arc::new)).build().map_err(ours)?;
    let mut spec = TableSpec::new(&["quote"], &[], Some("date"));
    spec.partition = vec![Divide::new("date", Transform::Year)];

    let first_day = 10_957; // 2000-01-01
    let all_series: Vec<SeriesKey> = (0..series as i64).map(SeriesKey::from).collect();
    let raw = (days * series * count * 8) as f64;
    println!("{days} days x {series} series x {count} fields = {:.1} GB, {codec}, prices: {prices}", raw / 1e9);
    if setting("WRITE", 1) == 1 {
        catalog.create_namespace("bench", BTreeMap::new()).await?;
        let table = SeriesTable::create(&catalog, &Ids::default(), "bench.m", &spec, schema).await?;
        let set = [("write.parquet.compression-codec".to_owned(), codec)];
        catalog.alter("bench.m", |_, builder| builder.set_properties(set.clone().into()).map(Some)).await?;
        let mut seconds = 0.0;
        for start in (0..days).step_by(270) {
            let part = start..days.min(start + 270);
            let grid = |(field, name): (usize, &String)| {
                (name.clone(), values(field, part.clone(), days, series, prices).into())
            };
            let matrix = Arc::new(Matrix {
                times: part.clone().map(|day| first_day + day as i64).collect(),
                series: all_series.clone(),
                fields: names.iter().enumerate().map(grid).collect(),
            });
            let started = Instant::now();
            table.write_matrix(matrix, Change::default()).await?;
            seconds += started.elapsed().as_secs_f64();
        }
        report("write", seconds, raw);
        let table = catalog.load("bench.m").await?;
        let files = catalog.live_files(&table, table.metadata().current_snapshot()).await?;
        let bytes: u64 = files.iter().map(|file| file.entry.file_size_in_bytes()).sum();
        println!("{:<34} {:>7.2} GB in {} files", "stored", bytes as f64 / 1e9, files.len());
        let mut columns = BTreeMap::<i32, u64>::new();
        for (id, bytes) in files.iter().flat_map(|file| file.entry.data_file().column_sizes()) {
            *columns.entry(*id).or_default() += bytes;
        }
        println!(
            "{:<34} {:>7.2} MB, {:.2} MB",
            "of them quote and date",
            columns[&1] as f64 / 1e6,
            columns[&2] as f64 / 1e6
        );
    }
    if setting("READ", 1) == 1 {
        let table = SeriesTable::open(&catalog, &Ids::default(), "bench.m").await?;
        let times: Vec<i64> = (0..days as i64).map(|day| first_day + day).collect();

        let mut seconds = 0.0;
        for (field, name) in names.iter().enumerate() {
            let started = Instant::now();
            let whole = MatrixScan::whole(Calendar::Days(times.clone()));
            let scan = MatrixScan { series: Some(all_series.clone()), fields: Some(vec![name.clone()]), ..whole };
            let found = table.scan_matrix(scan).await?.next().await?.expect("one batch");
            seconds += started.elapsed().as_secs_f64();
            if setting("VERIFY", 0) == 1 {
                let wanted = values(field, 0..days, days, series, prices);
                let same = |(a, b): (&f64, &f64)| a.to_bits() == b.to_bits() || (a.is_nan() && b.is_nan());
                assert!(found.grids()[0].iter().zip(&wanted).all(same), "{name}");
            }
        }
        report("read, one whole field at a time", seconds, raw);

        let runs = [
            ("scan, batches of 1 GiB", BatchSize::Bytes(1 << 30), 0),
            ("scan, the same, 249 days again", BatchSize::Bytes(1 << 30), 249),
            ("scan, 250 days, 249 again", BatchSize::Rows(250), 249),
        ];
        for (what, size, overlap) in runs {
            let started = Instant::now();
            let mut batches = table
                .scan_matrix(MatrixScan { size, overlap, ..MatrixScan::new(Calendar::Days(times.clone())) })
                .await?;
            let (mut count, mut first) = (0, 0.0);
            while let Some(batch) = batches.next().await? {
                if count == 0 {
                    first = started.elapsed().as_secs_f64();
                }
                count += 1;
                black_box(batch.grids());
            }
            report(what, started.elapsed().as_secs_f64(), raw);
            println!("{:<34} {count}, the first after {first:.2} s", "batches");
        }

        let some: Vec<SeriesKey> = (0..50).map(|at| SeriesKey::from(at * series as i64 / 50)).collect();
        let started = Instant::now();
        table
            .scan_matrix(MatrixScan { series: Some(some), ..MatrixScan::whole(Calendar::Days(times)) })
            .await?
            .next()
            .await?;
        println!("{:<34} {:>7.2} s", "read, 50 series, all fields", started.elapsed().as_secs_f64());
    }
    if remote {
        for object in store.list("").await? {
            store.delete(&object.key).await?;
        }
        assert!(store.list("").await?.is_empty());
    }
    Ok(())
}
