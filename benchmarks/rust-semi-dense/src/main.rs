//! The weights of large indexes: 15 years of 34,000 securities each, by index and year.
//!
//!     rust-semi-dense indexes s3://bucket/testing/<run> 100     many indexes in one table
//!     rust-semi-dense formats /directory                        one index on a disk: Parquet, and Vortex
//!
//! A security is a member over one interval of 10 to 90% of the days, and has a weight on each of them. ROUNDED=1 rounds the
//! weights to 10 digits after the point: else nothing compresses them. What was written is deleted at the end.

mod vortex_files;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Instant;

use arrow_buffer::ScalarBuffer;
use ticklake_core::{Result, Rng, SeriesKey, SystemClock};
use ticklake_iceberg::iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
use ticklake_iceberg::{Catalog, Change, Retry, ours};
use ticklake_s3::{S3Settings, S3Store};
use ticklake_store::{Ids, LocalStore, SharedStore};
use ticklake_table::partition::{identity, year};
use ticklake_table::{Calendar, Matrix, MatrixScan, SeriesTable, TableSpec};

/// The first is Monday, 4 January 2010.
pub const FIRST: i64 = 14_613;

pub fn setting(name: &str, default: usize) -> usize {
    std::env::var(name).ok().map_or(default, |text| text.parse().expect("a number"))
}

/// Weekdays.
pub fn calendar(days: usize) -> Vec<i64> {
    (0..).map(|day| FIRST + day).filter(|day| (day - FIRST) % 7 < 5).take(days).collect()
}

pub fn year_of(day: i64) -> i64 {
    // Good enough: 1 January of each year from 2010 on.
    let mut start = 14_610;
    for year in 2010.. {
        let next = start + if year % 4 == 0 { 366 } else { 365 };
        if day < next {
            return year;
        }
        start = next;
    }
    unreachable!()
}

/// A row for each day.
pub fn weights(days: usize, series: usize) -> Vec<f64> {
    let rounded = setting("ROUNDED", 0) == 1;
    let rng = &mut Rng::new(1);
    let lives: Vec<_> = (0..series)
        .map(|_| {
            let length = days / 10 + rng.below((days * 8 / 10).max(1) as u64) as usize;
            let start = rng.below((days - length + 1) as u64) as usize;
            start..start + length
        })
        .collect();
    let mut grid = vec![f64::NAN; days * series];
    let rows = days.div_ceil(8);
    std::thread::scope(|scope| {
        for (part, grid) in grid.chunks_mut(rows * series).enumerate() {
            let lives = &lives;
            scope.spawn(move || {
                let rng = &mut Rng::new(7 + part as u64);
                for (row, cells) in grid.chunks_mut(series).enumerate() {
                    for (cell, life) in cells.iter_mut().zip(lives) {
                        if life.contains(&(part * rows + row)) {
                            let value =
                                (f64::from_bits(rng.next_u64() >> 12 | 0x3ff << 52) - 1.0) * 2.0 / series as f64;
                            *cell = if rounded { (value * 1e10).round() / 1e10 } else { value };
                        }
                    }
                }
            });
        }
    });
    grid
}

/// Say what a file system may forget, so that the next read is from the disk.
pub fn forget(directory: &std::path::Path) {
    use std::os::fd::AsRawFd;
    for entry in std::fs::read_dir(directory).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            forget(&path);
        } else {
            let file = std::fs::File::open(&path).unwrap();
            file.sync_all().unwrap();
            // SAFETY: the descriptor is open, and this only drops clean pages.
            unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
        }
    }
}

pub fn size_of(directory: &std::path::Path) -> (usize, u64) {
    let mut found = (0, 0);
    for entry in std::fs::read_dir(directory).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            let own = size_of(&path);
            found = (found.0 + own.0, found.1 + own.1);
        } else if path.extension().is_some_and(|end| end == "parquet" || end == "vortex") {
            found = (found.0 + 1, found.1 + path.metadata().unwrap().len());
        }
    }
    found
}

pub fn median(mut all: Vec<f64>) -> f64 {
    all.sort_by(f64::total_cmp);
    all[all.len() / 2]
}

/// What is read: some days, and some securities.
pub struct Question {
    pub name: &'static str,
    pub days: Vec<usize>,
    pub series: Vec<usize>,
}

pub fn questions(days: usize, series: usize) -> Vec<Question> {
    let rng = &mut Rng::new(5);
    let mut some = |count: usize, of: usize| {
        let mut found = std::collections::BTreeSet::new();
        while found.len() < count.min(of) {
            found.insert(rng.below(of as u64) as usize);
        }
        found.into_iter().collect::<Vec<_>>()
    };
    let all = |count: usize| (0..count).collect::<Vec<_>>();
    let last_year = (days - 252.min(days)..days).collect::<Vec<_>>();
    vec![
        Question { name: "all of it", days: all(days), series: all(series) },
        Question { name: "a year of all", days: last_year.clone(), series: all(series) },
        Question { name: "a day of all", days: vec![days / 2], series: all(series) },
        Question { name: "500 securities, all days", days: all(days), series: some(500, series) },
        Question { name: "50 securities, all days", days: all(days), series: some(50, series) },
        Question { name: "1 security, all days", days: all(days), series: some(1, series) },
        Question { name: "50 securities, a year", days: last_year, series: some(50, series) },
        Question { name: "50 securities, a day", days: vec![days / 2], series: some(50, series) },
        Question { name: "20 securities, 20 days anywhere", days: some(20, days), series: some(20, series) },
    ]
}

pub fn check(found: &[f64], grid: &[f64], width: usize, question: &Question) {
    assert_eq!(found.len(), question.days.len() * question.series.len());
    let wanted = question.days.iter().flat_map(|day| question.series.iter().map(move |at| grid[day * width + at]));
    let same = |(a, b): (&f64, f64)| a.to_bits() == b.to_bits() || (a.is_nan() && b.is_nan());
    assert!(found.iter().zip(wanted).all(same), "{}", question.name);
}

struct Lake {
    store: SharedStore,
    url: String,
}

impl Lake {
    fn open(url: &str) -> Result<Self> {
        let store: SharedStore = if url.starts_with("s3://") {
            assert!(url.contains("/testing/"));
            Arc::new(S3Store::open(url, &S3Settings::default())?)
        } else {
            Arc::new(LocalStore::open(url)?)
        };
        Ok(Self { store, url: if url.starts_with("s3://") { url.into() } else { format!("file://{url}") } })
    }

    /// As a new process sees it, that has read nothing.
    fn catalog(&self) -> Catalog {
        Catalog::new(self.store.clone(), &self.url, Arc::new(SystemClock), Ids::default(), Retry::default())
    }

    async fn table(&self, name: &str) -> Result<SeriesTable> {
        SeriesTable::open(&self.catalog(), &Ids::default(), name).await
    }

    async fn create(&self, name: &str) -> Result<SeriesTable> {
        let fields = [
            NestedField::required(1, "index_id", Type::Primitive(PrimitiveType::Long)),
            NestedField::required(2, "security_id", Type::Primitive(PrimitiveType::Long)),
            NestedField::required(3, "date", Type::Primitive(PrimitiveType::Date)),
            NestedField::optional(4, "weight", Type::Primitive(PrimitiveType::Double)),
        ];
        let schema = Schema::builder().with_fields(fields.map(Arc::new)).build().map_err(ours)?;
        let spec = TableSpec::new(&["security_id"], &["index_id"], Some("date"));
        let spec = spec.partition_by([identity("index_id"), year("date")]);
        SeriesTable::create(&self.catalog(), &Ids::default(), name, &spec, schema).await
    }

    async fn clean(&self) -> Result<()> {
        use futures_util::{StreamExt, TryStreamExt, stream};
        let all = self.store.list("").await?;
        let count = all.len();
        let gone = all.into_iter().map(|found| async move { self.store.delete(&found.key).await });
        stream::iter(gone).buffer_unordered(64).try_collect::<()>().await?;
        println!("deleted {count} objects, {} left", self.store.list("").await?.len());
        Ok(())
    }
}

fn key(index: i64, security: usize) -> SeriesKey {
    SeriesKey::new([index.into(), (security as i64).into()]).unwrap()
}

async fn read(
    table: &SeriesTable,
    index: i64,
    times: &[i64],
    question: &Question,
    semi_dense: bool,
) -> Result<ScalarBuffer<f64>> {
    let scan = MatrixScan {
        series: Some(question.series.iter().map(|&at| key(index, at)).collect()),
        semi_dense,
        ..MatrixScan::whole(Calendar::Days(question.days.iter().map(|&at| times[at]).collect()))
    };
    let batch = table.scan_matrix(scan).await?.next().await?.expect("a batch");
    // Shared, and not copied.
    Ok(batch.grids()[0].clone())
}

async fn write(table: &SeriesTable, index: i64, times: &[i64], grid: &Grid, semi_dense: bool) -> Result<f64> {
    let matrix = Matrix {
        times: times.to_vec(),
        series: (0..grid.width).map(|at| key(index, at)).collect(),
        fields: vec![("weight".into(), grid.values.clone())],
    };
    let begun = Instant::now();
    if semi_dense {
        table.write_semi_dense(Arc::new(matrix), Change::default()).await?;
    } else {
        table.write_matrix(Arc::new(matrix), Change::default()).await?;
    }
    Ok(begun.elapsed().as_secs_f64())
}

struct Grid {
    values: ScalarBuffer<f64>,
    width: usize,
}

async fn stored(table: &SeriesTable) -> Result<(usize, f64)> {
    let loaded = table.catalog().load(table.name()).await?;
    let files = table.catalog().live_files(&loaded, loaded.metadata().current_snapshot()).await?;
    Ok((files.len(), files.iter().map(|file| file.entry.file_size_in_bytes()).sum::<u64>() as f64 / 1e9))
}

async fn ask(lake: &Lake, name: &str, times: &[i64], grid: &Grid, indexes: i64, what: &str) -> Result<()> {
    for question in questions(times.len(), grid.width) {
        let mut line = format!("{what:<26} {:<32}", question.name);
        for semi_dense in [false, true] {
            let (mut fresh, mut again) = (Vec::new(), Vec::new());
            for round in 0..5 {
                // Those that are written: with one of them, that one.
                let index = if indexes == 1 { 11 } else { (round * 37 + 11) % indexes };
                let begun = Instant::now();
                let table = lake.table(name).await?;
                let found = read(&table, index, times, &question, semi_dense).await?;
                fresh.push(begun.elapsed().as_secs_f64());
                if round == 0 {
                    check(&found, &grid.values, grid.width, &question);
                }
                drop(found);
                let begun = Instant::now();
                read(&table, index, times, &question, semi_dense).await?;
                again.push(begun.elapsed().as_secs_f64());
            }
            let kind = if semi_dense { "semi-dense" } else { "ordinary" };
            line += &format!(" | {kind}: {:.3} s, again {:.3} s", median(fresh), median(again));
        }
        println!("{line}");
    }
    Ok(())
}

async fn indexes(url: &str, count: i64) -> Result<()> {
    let lake = Arc::new(Lake::open(url)?);
    // In a task, so that its data goes also if it panics.
    let own = lake.clone();
    let done = tokio::spawn(async move { many(&own, count).await }).await;
    lake.clean().await?;
    done.expect("it panicked")
}

async fn many(lake: &Lake, count: i64) -> Result<()> {
    let (days, width) = (setting("DAYS", 3780), setting("SERIES", 34_000));
    let times = calendar(days);
    let grid = Grid { values: weights(days, width).into(), width };
    let cells = grid.values.iter().filter(|value| !value.is_nan()).count();
    println!("{days} days x {width} securities, {:.1} M weights for each index", cells as f64 / 1e6);
    lake.catalog().create_namespace("index", BTreeMap::new()).await?;

    let plain = lake.create("index.ordinary").await?;
    println!("one index alone, ordinary   write {:.2} s", write(&plain, 11, &times, &grid, false).await?);
    let (files, size) = stored(&plain).await?;
    println!("                            {files} files, {size:.3} GB");

    let table = lake.create("index.weights").await?;
    let mut taken = Vec::new();
    for index in 0..count {
        let index = (index + 11) % count; // so that the first one is asked for
        taken.push(write(&table, index, &times, &grid, true).await?);
        let written = taken.len() as i64;
        if written == 1 || written == 10 || written == count {
            let (files, size) = stored(&table).await?;
            let last = &taken[taken.len().saturating_sub(10)..];
            println!(
                "{written} indexes: {files} files, {size:.1} GB, the last writes took {:.2} s",
                median(last.to_vec())
            );
            if written == 1 || written == count {
                ask(lake, "index.weights", &times, &grid, written.max(1), &format!("{written} indexes")).await?;
            }
        }
    }
    println!("all writes: {:.1} s, {}", taken.iter().sum::<f64>(), {
        let some = taken.iter().step_by((taken.len() / 10).max(1)).map(|one| format!("{one:.1}"));
        some.collect::<Vec<_>>().join(" ")
    });

    // A day more of every index, each in a commit of its own, and then a replace of one index.
    let next = times[days - 1] + 1;
    let row = Grid { values: grid.values.slice((days - 1) * width, width), width };
    let mut day = Vec::new();
    for index in 0..count.min(20) {
        day.push(write(&table, index, &[next], &row, true).await?);
    }
    println!("a day more of an index      {:.3} s", median(day));

    let whole = &questions(days, width)[0];
    for at_once in [2, 4, 8] {
        let table = lake.table("index.weights").await?;
        let begun = Instant::now();
        let reads = (0..at_once).map(|index| read(&table, index % count, &times, whole, true));
        let found = futures_util::future::try_join_all(reads).await?;
        let seconds = begun.elapsed().as_secs_f64();
        println!("{at_once} indexes read at once     {seconds:.2} s, {:.2} s each", seconds / found.len() as f64);
    }
    Ok(())
}

async fn formats(directory: &str) -> Result<()> {
    let (days, width) = (setting("DAYS", 3780), setting("SERIES", 34_000));
    let root = std::path::Path::new(directory);
    let times = calendar(days);
    let grid = Grid { values: weights(days, width).into(), width };
    let mut results: Vec<(String, HashMap<&str, (f64, f64)>)> = Vec::new();
    let rounds = setting("ROUNDS", 5);

    let parquet = root.join("lake");
    let lake = Lake::open(parquet.to_str().unwrap())?;
    lake.catalog().create_namespace("index", BTreeMap::new()).await?;
    let table = lake.create("index.weights").await?;
    let seconds = write(&table, 1, &times, &grid, true).await?;
    let (files, size) = size_of(&parquet);
    println!("Parquet: write {seconds:.2} s, {files} files, {:.3} GB", size as f64 / 1e9);
    for semi_dense in [false, true] {
        let mut own = HashMap::new();
        for question in questions(days, width) {
            let (mut cold, mut warm) = (Vec::new(), Vec::new());
            for round in 0..rounds {
                forget(&parquet);
                for all in [&mut cold, &mut warm] {
                    let begun = Instant::now();
                    let found = read(&table, 1, &times, &question, semi_dense).await?;
                    all.push(begun.elapsed().as_secs_f64());
                    if round == 0 {
                        check(&found, &grid.values, width, &question);
                    }
                }
            }
            own.insert(question.name, (median(cold), median(warm)));
        }
        results.push((format!("Parquet, {}", if semi_dense { "semi-dense" } else { "ordinary" }), own));
    }
    drop(table);
    std::fs::remove_dir_all(&parquet).unwrap();

    for block in [None, Some(64 << 10)] {
        let name = block.map_or("Vortex".to_owned(), |bytes: u64| format!("Vortex, blocks of {} KB", bytes >> 10));
        let at = root.join("vortex");
        std::fs::create_dir_all(&at).unwrap();
        let begun = Instant::now();
        vortex_files::write(&at, &times, &grid.values, width, block).await;
        let (files, size) = size_of(&at);
        println!("{name}: write {:.2} s, {files} files, {:.3} GB", begun.elapsed().as_secs_f64(), size as f64 / 1e9);
        let mut own = HashMap::new();
        for question in questions(days, width) {
            let (mut cold, mut warm) = (Vec::new(), Vec::new());
            for round in 0..rounds {
                forget(&at);
                for all in [&mut cold, &mut warm] {
                    let begun = Instant::now();
                    let found = vortex_files::read(&at, &times, &question).await;
                    all.push(begun.elapsed().as_secs_f64());
                    if round == 0 {
                        check(&found, &grid.values, width, &question);
                    }
                }
            }
            own.insert(question.name, (median(cold), median(warm)));
        }
        results.push((name, own));
        std::fs::remove_dir_all(&at).unwrap();
    }

    println!("\nseconds from the disk / with the files in memory");
    println!("| | {} |", results.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>().join(" | "));
    for question in questions(days, width) {
        let cells = results.iter().map(|(_, own)| format!("{:.4} / {:.4}", own[question.name].0, own[question.name].1));
        println!("| {} | {} |", question.name, cells.collect::<Vec<_>>().join(" | "));
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let arguments: Vec<String> = std::env::args().collect();
    match (arguments[1].as_str(), arguments.get(2), arguments.get(3)) {
        ("indexes", Some(url), Some(count)) => indexes(url, count.parse().unwrap()).await,
        ("formats", Some(directory), None) => formats(directory).await,
        _ => panic!("indexes URL COUNT, or formats DIRECTORY"),
    }
}
