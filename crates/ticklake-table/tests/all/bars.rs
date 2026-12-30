//! Bars, next to sums that are made by hand, and what compaction and retention leave.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type, TimestampMicrosecondType};
use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use iceberg::spec::{Datum, NestedField, PrimitiveType, Schema, Type};
use ticklake_core::{Clock, Rng, SystemClock};
use ticklake_iceberg::{Catalog, Change, Remove, Retry, iceberg};
use ticklake_store::{Ids, MemoryStore};
use ticklake_table::{
    Bars, Compaction, Data, Fold, KeyIndex, LiveFold, Lookup, Piece, Program, SeriesTable, TableSpec, Tail, col, count,
};

const MINUTE: i64 = 60_000_000;

#[derive(Clone, Debug)]
struct Tick {
    venue: &'static str,
    symbol: i64,
    time: i64,
    price: Option<f64>,
    size: f64,
    seq: i64,
}

fn schema() -> Schema {
    let field = |id, name, kind| Arc::new(NestedField::required(id, name, Type::Primitive(kind)));
    let fields = [
        field(1, "symbol", PrimitiveType::Long),
        field(2, "venue", PrimitiveType::String),
        field(3, "time", PrimitiveType::Timestamp),
        Arc::new(NestedField::optional(4, "price", Type::Primitive(PrimitiveType::Double))),
        field(5, "size", PrimitiveType::Double),
        field(6, "seq", PrimitiveType::Long),
    ];
    Schema::builder().with_fields(fields).build().unwrap()
}

fn batch(ticks: &[Tick]) -> RecordBatch {
    let columns: [(&str, ArrayRef); 6] = [
        ("symbol", Arc::new(Int64Array::from_iter_values(ticks.iter().map(|tick| tick.symbol)))),
        ("venue", Arc::new(StringArray::from_iter_values(ticks.iter().map(|tick| tick.venue)))),
        ("time", Arc::new(TimestampMicrosecondArray::from_iter_values(ticks.iter().map(|tick| tick.time)))),
        ("price", Arc::new(ticks.iter().map(|tick| tick.price).collect::<Float64Array>())),
        ("size", Arc::new(Float64Array::from_iter_values(ticks.iter().map(|tick| tick.size)))),
        ("seq", Arc::new(Int64Array::from_iter_values(ticks.iter().map(|tick| tick.seq)))),
    ];
    RecordBatch::try_from_iter(columns).unwrap()
}

fn ticks(rng: &mut Rng, first: i64, count: i64, minutes: std::ops::Range<i64>) -> Vec<Tick> {
    let one = |seq| {
        let symbol = rng.below(6) as i64;
        Tick {
            venue: ["A", "B"][(symbol % 2) as usize],
            symbol,
            // Few different times, so that the order decides.
            time: (minutes.start * 6 + rng.below(((minutes.end - minutes.start) * 6) as u64) as i64) * MINUTE / 6,
            price: (rng.below(10) > 0).then(|| rng.below(1000) as f64 / 4.0),
            size: 1.0 + rng.below(9) as f64,
            seq,
        }
    };
    (first..first + count).map(one).collect()
}

type Bar = (Option<f64>, Option<f64>, Option<f64>, Option<f64>, Option<f64>, i64, Option<f64>);

/// Straight from what each measure says.
fn by_hand(ticks: &[Tick], every: i64) -> BTreeMap<(i64, i64), Bar> {
    let mut groups = BTreeMap::<_, Vec<&Tick>>::new();
    for tick in ticks {
        groups.entry((tick.symbol, tick.time.div_euclid(every) * every)).or_default().push(tick);
    }
    let bar = |group: Vec<&Tick>| -> Bar {
        let priced: Vec<_> =
            group.iter().filter_map(|tick| Some(((tick.time, tick.seq), tick.price?, tick.size))).collect();
        let by_time = |least: bool| {
            let ordered =
                if least { priced.iter().min_by_key(|row| row.0) } else { priced.iter().max_by_key(|row| row.0) };
            ordered.map(|row| row.1)
        };
        let fold = |f: fn(f64, f64) -> f64| priced.iter().map(|row| row.1).reduce(f);
        let volume = group.iter().map(|tick| tick.size).sum();
        let weight: f64 = priced.iter().map(|row| row.2).sum();
        let mean = (weight > 0.0).then(|| priced.iter().map(|row| row.1 * row.2).sum::<f64>() / weight);
        (by_time(true), fold(f64::max), fold(f64::min), by_time(false), Some(volume), priced.len() as i64, mean)
    };
    groups.into_iter().map(|(key, group)| (key, bar(group))).collect()
}

fn found(rows: &RecordBatch) -> BTreeMap<(i64, i64), Bar> {
    let column = |name| rows.column_by_name(name).unwrap();
    let number = |name, row: usize| {
        let column = column(name).as_primitive::<Float64Type>();
        arrow_array::Array::is_valid(column, row).then(|| column.value(row))
    };
    let (symbols, times) =
        (column("symbol").as_primitive::<Int64Type>(), column("time").as_primitive::<TimestampMicrosecondType>());
    let counts = column("count").as_primitive::<Int64Type>();
    let all: BTreeMap<_, _> = (0..rows.num_rows())
        .map(|row| {
            let of = |name| number(name, row);
            let bar = (of("open"), of("high"), of("low"), of("close"), of("volume"), counts.value(row), of("vwap"));
            ((symbols.value(row), times.value(row)), bar)
        })
        .collect();
    assert_eq!(all.len(), rows.num_rows(), "each bucket once");
    all
}

async fn lake() -> (Catalog, SeriesTable, Bars) {
    let store = Arc::new(MemoryStore::new());
    let catalog = Catalog::new(store, "memory://lake", Arc::new(SystemClock), Ids::seeded(3), Retry::default());
    catalog.create_namespace("lake", BTreeMap::new()).await.unwrap();
    let spec = TableSpec::new(&["symbol"], &["venue"], Some("time"));
    let table = SeriesTable::create(&catalog, &Ids::seeded(4), "lake.ticks", &spec, schema()).await.unwrap();
    let bars = Bars::ohlcv(5 * MINUTE, "price", "size")
        .with("count", col("price").count())
        .with("vwap", col("price").weighted_mean("size"))
        .order_by("seq");
    (catalog, table, bars)
}

#[tokio::test]
async fn bars_are_what_their_ticks_say() {
    let (catalog, table, bars) = lake().await;
    let stored = table.create_bars(&Ids::seeded(5), "lake.bars", &bars).await.unwrap();
    let rng = &mut Rng::new(1);
    let mut all = Vec::new();
    // Each round has late ticks of buckets that are stored already.
    for round in 0..6 {
        let new = ticks(rng, round * 1000, 300, (round - 1).max(0) * 20..(round + 1) * 20);
        table.write(&batch(&new), Change::default()).await.unwrap();
        all.extend(new);
        let wanted = by_hand(&all, 5 * MINUTE);
        assert_eq!(found(&table.aggregate(&Lookup::default(), &bars, &Tail::default()).await.unwrap()), wanted);
        // Before and after an update a read gives the same.
        assert_eq!(found(&stored.read_bars(&Lookup::default(), &Tail::default()).await.unwrap()), wanted);
        assert!(stored.update_bars(None).await.unwrap().is_some());
        assert!(stored.update_bars(None).await.unwrap().is_none());
        let rows = stored.read(&Lookup::default()).await.unwrap();
        assert_eq!(found(&rows[0]), wanted, "round {round}");
        if round == 3 {
            // A compaction brings no new rows, and neither loses nor repeats any.
            let limits = Compaction { files: 2, ..Compaction::default() };
            assert!(table.compact(&Ids::seeded(8), limits, None).await.unwrap().is_some());
            assert!(stored.compact(&Ids::seeded(9), limits, None).await.unwrap().is_some());
            assert_eq!(found(&stored.read_bars(&Lookup::default(), &Tail::default()).await.unwrap()), wanted);
            assert_eq!(found(&stored.read(&Lookup::default()).await.unwrap()[0]), wanted);
        }
    }
    let live = ticks(rng, 9000, 200, 90..130);
    let piece = Piece { writer: "n-1".into(), last: 1, age: Default::default(), data: Data::Rows(batch(&live)) };
    let tail = Tail { pieces: vec![piece] };
    all.extend(live);
    let wanted = by_hand(&all, 5 * MINUTE);
    assert_eq!(found(&stored.read_bars(&Lookup::default(), &tail).await.unwrap()), wanted);
    // Some series, for some buckets.
    let lookup = Lookup::default()
        .with("symbol", [Datum::long(3)])
        .from(Datum::timestamp_micros(95 * MINUTE))
        .until(Datum::timestamp_micros(120 * MINUTE));
    let part = found(&stored.read_bars(&lookup, &tail).await.unwrap());
    let inside = |key: &(i64, i64)| key.0 == 3 && (95 * MINUTE..120 * MINUTE).contains(&key.1);
    assert_eq!(part, wanted.into_iter().filter(|(key, _)| inside(key)).collect());
    drop(catalog);

    // A function that needs the rows in their order: the largest step between two prices.
    let step = |_: &[i64], columns: &[Vec<f64>]| {
        let prices: Vec<f64> = columns[0].iter().copied().filter(|price| !price.is_nan()).collect();
        Ok(prices.windows(2).map(|two| (two[1] - two[0]).abs()).fold(f64::NAN, f64::max))
    };
    let custom = col("price").apply("step", []);
    let own = Bars { measures: vec![("step".into(), custom)], ..bars.clone() };
    let missing = table.aggregate(&Lookup::default(), &own, &Tail::default()).await;
    assert!(matches!(missing, Err(ticklake_core::Error::NotFound(_))));
    ticklake_table::register_function("step", Arc::new(step));
    let found = table.aggregate(&Lookup::default(), &own, &Tail::default()).await.unwrap();
    let mut groups = BTreeMap::<_, Vec<&Tick>>::new();
    for tick in all.iter().filter(|tick| tick.seq < 9000) {
        groups.entry((tick.symbol, tick.time.div_euclid(5 * MINUTE))).or_default().push(tick);
    }
    let wanted: Vec<Option<f64>> = groups
        .into_values()
        .map(|mut group| {
            group.sort_by_key(|tick| (tick.time, tick.seq));
            let prices: Vec<f64> = group.iter().filter_map(|tick| tick.price).collect();
            prices.windows(2).map(|two| (two[1] - two[0]).abs()).reduce(f64::max)
        })
        .collect();
    let mut steps: Vec<_> = found.column_by_name("step").unwrap().as_primitive::<Float64Type>().iter().collect();
    let mut wanted = wanted;
    let order = |a: &Option<f64>, b: &Option<f64>| a.partial_cmp(b).unwrap();
    steps.sort_by(order);
    wanted.sort_by(order);
    assert_eq!(steps, wanted);

    for wrong in [
        Bars { every: 0, ..bars.clone() },
        Bars { measures: vec![], ..bars.clone() },
        Bars { measures: vec![("x".into(), col("venue").sum())], ..bars.clone() },
        Bars { order: Some("price".into()), ..bars.clone() },
        bars.clone().with("open", count()),
        bars.clone().with("symbol", count()),
        bars.clone().with("x", col("nothing").sum()),
    ] {
        assert!(table.aggregate(&Lookup::default(), &wrong, &Tail::default()).await.is_err());
    }
    assert!(table.update_bars(None).await.is_err(), "it has no bars");
}

#[derive(Debug)]
struct At(i64);

impl Clock for At {
    fn now_us(&self) -> i64 {
        self.0
    }
}

/// Newer rows win, whichever files a compaction joins, and a day that is too old goes.
#[tokio::test]
async fn unique_rows_stay_the_newest_and_old_days_go() {
    let store = Arc::new(MemoryStore::new());
    let catalog = Catalog::new(store, "memory://lake", Arc::new(SystemClock), Ids::seeded(3), Retry::default());
    catalog.create_namespace("lake", BTreeMap::new()).await.unwrap();
    let mut spec = TableSpec::new(&["symbol"], &["venue"], Some("time"));
    (spec.unique, spec.keep_days) = (true, Some(3));
    spec.split.rows = Some(40);
    let table = SeriesTable::create(&catalog, &Ids::seeded(4), "lake.last", &spec, schema()).await.unwrap();
    let rng = &mut Rng::new(2);
    let mut newest = BTreeMap::new();
    for round in 0..12 {
        let new = ticks(rng, round * 1000, 60, 0..3 * 24 * 60);
        // Also within one write the later row counts.
        newest.extend(new.iter().map(|tick| ((tick.symbol, tick.time), tick.seq)));
        table.write(&batch(&new), Change::default()).await.unwrap();
        if rng.below(3) == 0 {
            let limits = Compaction { files: 2, bytes: 6_000 + rng.below(20_000), ..Compaction::default() };
            table.compact(&Ids::seeded(round as u64 + 50), limits, None).await.unwrap();
        }
        let rows = table.read(&Lookup::default()).await.unwrap();
        let column = |name| rows[0].column_by_name(name).unwrap();
        let (symbols, seqs) = (column("symbol").as_primitive::<Int64Type>(), column("seq").as_primitive::<Int64Type>());
        let times = column("time").as_primitive::<TimestampMicrosecondType>();
        let found: BTreeMap<_, _> =
            (0..rows[0].num_rows()).map(|row| ((symbols.value(row), times.value(row)), seqs.value(row))).collect();
        assert_eq!((found.len(), &found), (rows[0].num_rows(), &newest), "round {round}");
    }
    let day = 86_400_000_000;
    assert_eq!(table.retain(&At(3 * day + 5), None).await.unwrap(), 0);
    assert!(table.retain(&At(5 * day), None).await.unwrap() > 0);
    let rows = table.read(&Lookup::default().select(&["time"])).await.unwrap();
    let times = rows[0].column_by_name("time").unwrap().as_primitive::<TimestampMicrosecondType>().values().to_vec();
    assert!(!times.is_empty() && times.iter().all(|&time| time >= 2 * day));
}

/// The oldest days go until the rest fits, and the newest one stays whatever the limit is.
#[tokio::test]
async fn a_table_fits_into_its_bytes() {
    let store = Arc::new(MemoryStore::new());
    let catalog = Catalog::new(store, "memory://lake", Arc::new(SystemClock), Ids::seeded(3), Retry::default());
    catalog.create_namespace("lake", BTreeMap::new()).await.unwrap();
    let day = 86_400_000_000;
    let mut spec = TableSpec::new(&["symbol"], &["venue"], Some("time"));
    let table = SeriesTable::create(&catalog, &Ids::seeded(4), "lake.last", &spec, schema()).await.unwrap();
    let rng = &mut Rng::new(2);
    for at in 0..6 {
        let rows = batch(&ticks(rng, at * 1000, 200, at * 24 * 60..(at + 1) * 24 * 60));
        table.write(&rows, Change::default()).await.unwrap();
    }
    let size = async || {
        let now = catalog.load("lake.last").await.unwrap();
        let files = catalog.live_files(&now, now.metadata().current_snapshot()).await.unwrap();
        files.iter().map(|file| file.entry.file_size_in_bytes()).sum::<u64>()
    };
    let first_day = async || {
        let rows = table.read(&Lookup::default().select(&["time"])).await.unwrap();
        let times = |rows: &RecordBatch| {
            rows.column_by_name("time").unwrap().as_primitive::<TimestampMicrosecondType>().values().to_vec()
        };
        rows.iter().flat_map(times).min().unwrap().div_euclid(day)
    };
    let all = size().await;
    let clock = At(100 * day);
    assert_eq!(table.shrink(&clock, None).await.unwrap(), 0, "without a limit nothing goes");
    table.set_retention(|keep| keep.keep_bytes = Some(all)).await.unwrap();
    assert_eq!(table.shrink(&clock, None).await.unwrap(), 0);
    table.set_retention(|keep| keep.keep_bytes = Some(all / 2 + 200)).await.unwrap();
    assert!(table.shrink(&clock, None).await.unwrap() > 0);
    assert!(size().await <= all / 2 + 200);
    let first = first_day().await;
    assert!((3..=4).contains(&first), "{first}");
    // By the clock it is the day 4, so the later one is a mistake, and makes nothing old.
    table.set_retention(|keep| keep.keep_bytes = Some(1)).await.unwrap();
    table.shrink(&At(4 * day), None).await.unwrap();
    assert_eq!(first_day().await, 4);
    table.shrink(&clock, None).await.unwrap();
    assert_eq!(first_day().await, 5);
    // The limits are read back, changed and removed.
    let days = |keep: &mut TableSpec| (keep.keep_days, keep.keep_bytes) = (Some(u32::MAX), None);
    table.set_retention(days).await.unwrap();
    table.set_retention(|keep| keep.keep_commits_bytes = Some(7)).await.unwrap();
    let now = table.spec().await.unwrap();
    assert_eq!((now.keep_days, now.keep_bytes, now.keep_commits_bytes), (Some(u32::MAX), None, Some(7)));
    assert_eq!(table.retain(&clock, None).await.unwrap(), 0);
    let nothing = |keep: &mut TableSpec| (keep.keep_days, keep.keep_commits_bytes) = (None, None);
    table.set_retention(nothing).await.unwrap();
    assert_eq!(table.spec().await.unwrap(), spec);
    assert!(table.set_retention(|keep| keep.keep_bytes = Some(0)).await.is_err());
    // Without a division by time no file would ever be old.
    (spec.partition, spec.keep_bytes) = (Vec::new(), Some(1000));
    assert!(SeriesTable::create(&catalog, &Ids::seeded(5), "lake.whole", &spec, schema()).await.is_err());
}

/// Old commits go, the oldest first, until the files that only they have fit.
#[tokio::test]
async fn old_commits_fit_into_their_bytes() {
    let store = Arc::new(MemoryStore::new());
    let catalog = Catalog::new(store, "memory://lake", Arc::new(SystemClock), Ids::seeded(3), Retry::default());
    catalog.create_namespace("lake", BTreeMap::new()).await.unwrap();
    let spec = TableSpec::new(&["symbol"], &["venue"], Some("time"));
    let table = SeriesTable::create(&catalog, &Ids::seeded(4), "lake.last", &spec, schema()).await.unwrap();
    let rng = &mut Rng::new(2);
    let mut sizes = Vec::new();
    // Each write takes the place of the one before, so every old commit has one file of its own.
    for at in 0..5 {
        let remove = Remove::Partitions { since: None };
        table.write(&batch(&ticks(rng, at * 1000, 200, 0..60)), Change { remove, ..Change::default() }).await.unwrap();
        let now = catalog.load("lake.last").await.unwrap();
        let files = catalog.live_files(&now, now.metadata().current_snapshot()).await.unwrap();
        assert_eq!(files.len(), 1);
        sizes.push(files[0].entry.file_size_in_bytes());
    }
    let count = async || catalog.load("lake.last").await.unwrap().metadata().snapshots().count();
    let shrink = async |most, spare| catalog.shrink_snapshots("lake.last", most, spare).await.unwrap();
    let (now, hour) = (std::time::Duration::ZERO, std::time::Duration::from_secs(3600));
    let old: u64 = sizes[..4].iter().sum();
    assert_eq!(shrink(old, now).await, 0);
    assert_eq!(shrink(0, hour).await, 0, "those of the last hour stay");
    assert_eq!(shrink(old - 1, now).await, 1);
    assert_eq!(shrink(sizes[3], now).await, 2);
    assert_eq!(count().await, 2);
    assert_eq!(shrink(0, now).await, 1);
    assert_eq!((shrink(0, now).await, count().await), (0, 1), "the newest stays");
    let rows = table.read(&Lookup::default()).await.unwrap();
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 200);
}

/// How fast one core folds rows into bars of a second: as a node does with each batch, and as a read does with all of them.
#[tokio::test]
#[ignore = "a benchmark"]
async fn bar_speed() {
    let spec = TableSpec::new(&["symbol"], &["venue"], Some("time"));
    let rng = &mut Rng::new(1);
    let mut price = 1000.0;
    let mut seq = 0;
    let mut one = |keys: u64| {
        seq += 1;
        price += rng.below(3) as f64 - 1.0;
        let symbol = rng.below(keys) as i64;
        Tick {
            venue: ["A", "B"][(symbol % 2) as usize],
            symbol,
            time: seq * 10,
            price: Some(price / 4.0),
            size: 5.0,
            seq,
        }
    };
    let batches: Vec<RecordBatch> =
        (0..400).map(|_| batch(&(0..10_000).map(|_| one(5_000)).collect::<Vec<_>>())).collect();
    let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    for (name, bars) in speed_cases() {
        for _ in 0..3 {
            let mut fold = LiveFold::new(&bars, &spec, &schema()).unwrap().unwrap();
            let mut index = KeyIndex::new(&spec.identity(), spec.placement().unwrap());
            let ids: Vec<Vec<u32>> = batches.iter().map(|rows| index.number(rows).unwrap().ids).collect();
            let began = std::time::Instant::now();
            for ((rows, ids), seq) in batches.iter().zip(&ids).zip(1..) {
                let found = fold.find(rows, ids, i64::MIN, &mut BTreeSet::new()).unwrap();
                fold.add(rows, ids, found, seq).unwrap();
            }
            let live = began.elapsed().as_secs_f64();
            let began = std::time::Instant::now();
            let mut fold = Fold::new(&bars, &spec, &schema()).unwrap();
            for rows in &batches[..40] {
                fold.add(rows, None).unwrap();
            }
            let read = began.elapsed().as_secs_f64();
            println!(
                "{name:<34} node {:>6.1} M rows/s, read {:>6.1} M rows/s",
                rows as f64 / live / 1e6,
                rows as f64 / 10.0 / read / 1e6
            );
        }
    }
}

fn speed_cases() -> Vec<(&'static str, Bars)> {
    let six = Bars::ohlcv(1_000_000, "price", "size").with("count", col("price").count());
    let seven = six.clone().with("vwap", col("price").weighted_mean("size"));
    let turnover = six.clone().with("turnover", (col("price") * col("size")).sum());
    let shared = six.clone().with("range", col("price").max() - col("price").min());
    let more = six.clone().with("mean", col("price").mean()).with("std", col("price").std());
    vec![
        ("open to count, 6 measures", six),
        ("and vwap, 7 measures", seven),
        ("and sum(price * size)", turnover),
        ("and max - min", shared),
        ("and mean and std", more),
    ]
}

/// Expressions of rows and of results, with nulls, next to sums by hand: in a read, in a node, and over groups of rows.
#[tokio::test]
async fn expressions_say_what_they_mean() {
    let spec = TableSpec::new(&["symbol"], &["venue"], Some("time"));
    let bars = Bars::new(MINUTE)
        .with("turnover", (col("price") * col("size")).sum())
        .with("mean", (col("price") + 2.0 / 4.0).mean())
        .with("std", col("price").std())
        .with("var", col("price").var())
        .with("range", (col("price").max() - col("price").min()) / col("price").first())
        .with("rows", count())
        .with("priced", col("price").count())
        .with("half", count() / 2.0)
        .order_by("seq");
    let rng = &mut Rng::new(5);
    let mut all = ticks(rng, 0, 400, 0..20);
    // One bar with a single price, and one without any.
    all.push(Tick { venue: "A", symbol: 0, time: 30 * MINUTE, price: Some(4.0), size: 1.0, seq: 900 });
    all.push(Tick { venue: "A", symbol: 0, time: 31 * MINUTE, price: None, size: 1.0, seq: 901 });
    let mut groups = BTreeMap::<(i64, i64), Vec<&Tick>>::new();
    for tick in &all {
        groups.entry((tick.symbol, tick.time.div_euclid(MINUTE) * MINUTE)).or_default().push(tick);
    }
    let wanted = groups.values_mut().map(|group| {
        group.sort_by_key(|tick| (tick.time, tick.seq));
        let prices: Vec<f64> = group.iter().filter_map(|tick| tick.price).collect();
        let n = prices.len() as f64;
        let some = |value: f64| (n > 0.0).then_some(value);
        let mean = prices.iter().sum::<f64>() / n;
        let var = (n > 1.0).then(|| prices.iter().map(|price| (price - mean).powi(2)).sum::<f64>() / (n - 1.0));
        let turnover = group.iter().filter_map(|tick| Some(tick.price? * tick.size)).sum();
        let (most, least) =
            (prices.iter().copied().fold(f64::MIN, f64::max), prices.iter().copied().fold(f64::MAX, f64::min));
        let range = prices.first().map(|first| (most - least) / first).filter(|range| !range.is_nan());
        let rows = group.len() as f64;
        [some(turnover), some(mean + 0.5), var.map(f64::sqrt), var, range, Some(rows), Some(n), Some(rows / 2.0)]
    });
    let wanted: Vec<_> = wanted.collect();
    let near = |a: Option<f64>, b: Option<f64>| match (a, b) {
        (Some(a), Some(b)) => a == b || (a - b).abs() <= 1e-9 * a.abs().max(1.0),
        _ => a == b,
    };
    let check = |rows: &RecordBatch, how: &str| {
        let column = |name| rows.column_by_name(name).unwrap();
        let keys = column("symbol").as_primitive::<Int64Type>().values().iter().copied();
        let times = column("time").as_primitive::<TimestampMicrosecondType>().values().iter().copied();
        let mut order: Vec<(usize, (i64, i64))> = keys.zip(times).enumerate().collect();
        order.sort_by_key(|row| row.1);
        assert_eq!(order.iter().map(|row| row.1).collect::<Vec<_>>(), groups.keys().copied().collect::<Vec<_>>());
        for ((row, key), wanted) in order.into_iter().zip(&wanted) {
            for ((name, _), wanted) in bars.measures.iter().zip(wanted) {
                let column = column(name);
                let found = match column.as_primitive_opt::<Float64Type>() {
                    Some(values) => arrow_array::Array::is_valid(values, row).then(|| values.value(row)),
                    None => Some(column.as_primitive::<Int64Type>().value(row) as f64),
                };
                assert!(near(found, *wanted), "{how}: {name} of {key:?} is {found:?}, and not {wanted:?}");
            }
        }
    };
    let mut fold = Fold::new(&bars, &spec, &schema()).unwrap();
    let mut live = LiveFold::new(&bars, &spec, &schema()).unwrap().unwrap();
    let mut index = KeyIndex::new(&spec.identity(), spec.placement().unwrap());
    for (part, seq) in all.chunks(37).zip(1..) {
        let rows = batch(part);
        fold.add(&rows, None).unwrap();
        let ids = index.number(&rows).unwrap().ids;
        let found = live.find(&rows, &ids, i64::MIN, &mut BTreeSet::new()).unwrap();
        live.add(&rows, &ids, found, seq).unwrap();
    }
    check(&fold.rows(None).unwrap(), "a read");
    let places = live.after(0).into_iter().map(|(place, _)| place);
    check(&live.rows(places, |id| index.series(id).clone()).unwrap(), "a node");

    // Over groups of rows, as joins and sessions do it.
    let program = Program::new(bars.measures.iter().map(|(name, measure)| (name.as_str(), measure))).unwrap();
    let inputs = program.inputs(|name| {
        let value = |tick: &Tick| if name == "price" { tick.price.unwrap_or(f64::NAN) } else { tick.size };
        Ok(all.iter().map(value).collect())
    });
    let (inputs, times) = (inputs.unwrap(), all.iter().map(|tick| tick.time).collect::<Vec<_>>());
    for (group, wanted) in groups.values().zip(&wanted) {
        let rows: Vec<usize> =
            group.iter().map(|tick| all.iter().position(|other| other.seq == tick.seq).unwrap()).collect();
        let found = program.over(&inputs, &rows, &times).unwrap();
        assert!(found.iter().zip(wanted).all(|(a, b)| near(*a, *b)), "{found:?} {wanted:?}");
    }
}
