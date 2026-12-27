//! Bars, next to sums that are made by hand, and what compaction and retention leave.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type, TimestampMicrosecondType};
use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use iceberg::spec::{Datum, NestedField, PrimitiveType, Schema, Type};
use ticklake_core::{Clock, Rng, SystemClock};
use ticklake_iceberg::{Catalog, Change, Retry, iceberg};
use ticklake_store::{Ids, MemoryStore};
use ticklake_table::{Bars, Compaction, Data, Lookup, Measure, Piece, SeriesTable, TableSpec, Tail};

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
    let mut bars = Bars::ohlcv(5 * MINUTE, "price", "size");
    bars.measures.push(("vwap".into(), Measure::Weighted("price".into(), "size".into())));
    bars.order = Some("seq".into());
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
        assert_eq!(found(&table.sum(&Lookup::default(), &bars, &Tail::default()).await.unwrap()), wanted);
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
    let custom = Measure::Custom { function: "step".into(), columns: vec!["price".into()] };
    let own = Bars { measures: vec![("step".into(), custom)], ..bars.clone() };
    let missing = table.sum(&Lookup::default(), &own, &Tail::default()).await;
    assert!(matches!(missing, Err(ticklake_core::Error::NotFound(_))));
    ticklake_table::register_function("step", Arc::new(step));
    let found = table.sum(&Lookup::default(), &own, &Tail::default()).await.unwrap();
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
        Bars { measures: vec![("x".into(), Measure::Sum("venue".into()))], ..bars.clone() },
        Bars { order: Some("price".into()), ..bars.clone() },
    ] {
        assert!(table.sum(&Lookup::default(), &wrong, &Tail::default()).await.is_err());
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
