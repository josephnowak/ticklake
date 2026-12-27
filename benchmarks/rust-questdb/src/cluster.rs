//! Several nodes, of which somebody else kills some meanwhile (`cluster.py`). Producers send without a pause, one subscriber
//! listens live, one is `durable`, and somebody reads. Each second says what everybody got. At the end every row must be there
//! once, and every bar must have all of its rows.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering::Relaxed};

use arrow_array::types::Float64Type;
use ticklake::iceberg::iceberg::spec::Datum;
use ticklake::table::{Bars, Lookup, Measure};

use super::*;

const PRODUCERS: i64 = 4;
/// Of each producer.
const KEYS: i64 = 1_000;
const TICKS: &str = "bench.ticks";
const BARS: &str = "bench.bars";

fn batch(producer: i64, first: i64, count: i64, end: i64, span: i64) -> RecordBatch {
    let ones = || first..first + count;
    let key = |n: i64| producer + PRODUCERS * (n * 7919 % KEYS);
    let columns: [(&str, ArrayRef); 4] = [
        ("key", Arc::new(Int64Array::from_iter_values(ones().map(key)))),
        ("time", Arc::new(TimestampMicrosecondArray::from_iter_values(ones().map(|n| end - span + (n - first) * span / count)))),
        // No two rows have the same.
        ("n", Arc::new(Int64Array::from_iter_values(ones().map(|n| n * PRODUCERS + producer)))),
        ("price", Arc::new(Float64Array::from_iter_values(ones().map(|n| (n % 1_000) as f64 / 4.0)))),
    ];
    RecordBatch::try_from_iter(columns).unwrap()
}

fn numbers(rows: &RecordBatch, name: &str) -> Vec<i64> {
    let column = rows.column_by_name(name).unwrap();
    // The highest and the last are floats, also of whole numbers.
    match column.as_primitive_opt::<Float64Type>() {
        Some(floats) => floats.values().iter().map(|n| *n as i64).collect(),
        None => column.as_primitive::<Int64Type>().values().to_vec(),
    }
}

/// How often each number came.
#[derive(Default)]
struct Counts(Vec<u8>);

impl Counts {
    fn add(&mut self, rows: &RecordBatch) {
        for n in numbers(rows, "n") {
            let n = n as usize;
            if self.0.len() <= n {
                self.0.resize((n + 1).next_power_of_two(), 0);
            }
            self.0[n] = self.0[n].saturating_add(1);
        }
    }

    /// Rows that are missing, and rows that came more than once.
    fn faults(&self, sent: &[i64]) -> (usize, usize) {
        let rows = sent.iter().enumerate().flat_map(|(at, sent)| (0..*sent).map(move |n| n * PRODUCERS + at as i64));
        let missing = rows.filter(|n| self.0.get(*n as usize).is_none_or(|count| *count == 0)).count();
        (missing, self.0.iter().filter(|count| **count > 1).count())
    }
}

#[derive(Default)]
struct Second {
    accepted: AtomicU64,
    /// The longest time in microseconds until a batch was accepted, a row was seen, and a bar was.
    wait: AtomicI64,
    seen: AtomicI64,
    bar: AtomicI64,
    read: AtomicI64,
    errors: AtomicU64,
}

/// The node that leads, and all others: `who` prints them for the script that kills.
pub async fn who(url: &str) {
    let nodes = connect(url).await.nodes().await.unwrap();
    let states = nodes.values().filter_map(|(_, state)| state.as_ref());
    let leads = states.clone().find(|state| state.leads).map(|state| state.node.clone());
    let rows: BTreeMap<_, _> = states.map(|state| (state.node.clone(), state.memory)).collect();
    println!("{}", json!({"leads": leads, "memory": rows}));
}

/// `rate` is the rows per second of all producers together, each of which sends every 10 ms.
pub async fn run(url: &str, seconds: u64, rate: i64) {
    let client = connect(url).await;
    let field = |id, name: &str, kind| Arc::new(NestedField::required(id, name, Type::Primitive(kind)));
    let fields = [
        field(1, "key", PrimitiveType::Long),
        field(2, "time", PrimitiveType::Timestamp),
        field(3, "n", PrimitiveType::Long),
        field(4, "price", PrimitiveType::Double),
    ];
    let schema = Schema::builder().with_fields(fields).build().unwrap();
    let table = client.create_table(TICKS, &TableSpec::new(&["key"], &[], Some("time")), schema).await.unwrap();
    let mut bars = Bars::ohlcv(1_000_000, "price", "price");
    bars.measures.push(("last_n".into(), Measure::Max("n".into())));
    table.create_bars(&shared(url).await.ids, BARS, &bars).await.unwrap();

    let ending = Arc::new(AtomicBool::new(false));
    let second = Arc::new(Second::default());
    let begun = Instant::now();
    let mut feeds = Vec::new();
    for producer in 0..PRODUCERS {
        let settings = ProducerSettings { ahead: 1 << 20, buffer_bytes: 2 << 30, ..ProducerSettings::default() };
        let mut feed = connect(url).await.producer(TICKS, &format!("p{producer}"), settings).await.unwrap();
        let (ending, second) = (ending.clone(), second.clone());
        feeds.push(tokio::spawn(async move {
            let (each, start, mut next) = (rate / PRODUCERS / 100, now(), 0);
            for number in 1.. {
                if ending.load(Relaxed) {
                    break;
                }
                let end = start + number * 10_000;
                tokio::time::sleep(Duration::from_micros((end - now()).max(0) as u64)).await;
                feed.write(&batch(producer, next, each, end, 10_000)).await.unwrap();
                next += each;
                if number % 10 == 0 {
                    // Until all that was sent is accepted. During a failover that is as long as it takes.
                    feed.receive().await.unwrap();
                    second.wait.fetch_max(now() - end, Relaxed);
                    second.accepted.fetch_add(each as u64 * 10, Relaxed);
                }
            }
            feed.flush().await.unwrap();
            next
        }));
    }

    // Newest time of each batch against now. A bar has the time of its bucket, so its newest row number stands for it.
    let mut live = connect(url).await.subscribe(TICKS, Selection::default(), Start::default()).await.unwrap();
    let seen = second.clone();
    let listener = tokio::spawn(async move {
        loop {
            if let Ok(Some(rows)) = live.next(Duration::from_secs(1)).await {
                let times = rows.column_by_name("time").unwrap().as_primitive::<TimestampMicrosecondType>();
                seen.seen.fetch_max(now() - times.values().iter().copied().max().unwrap(), Relaxed);
            }
        }
    });
    let history = Start { history: true, durable: false };
    let mut follow = connect(url).await.subscribe(BARS, Selection::default(), history).await.unwrap();
    let states = Arc::new(Mutex::new(BTreeMap::<(i64, i64), (i64, i64)>::new()));
    let (seen, held) = (second.clone(), states.clone());
    let follower = tokio::spawn(async move {
        loop {
            match follow.next(Duration::from_secs(1)).await {
                Ok(Some(rows)) => {
                    let times = rows.column_by_name("time").unwrap().as_primitive::<TimestampMicrosecondType>().values();
                    // A bar of a bucket that has just begun cannot be older than its start.
                    seen.bar.fetch_max(now() - times.iter().copied().max().unwrap() - 1_000_000, Relaxed);
                    let (keys, counts, last) = (numbers(&rows, "key"), numbers(&rows, "count"), numbers(&rows, "last_n"));
                    let mut held = held.lock().unwrap();
                    for (at, key) in keys.into_iter().enumerate() {
                        held.insert((key, times[at]), (counts[at], last[at]));
                    }
                }
                Ok(None) => {}
                Err(error) => {
                    println!("{}", json!({"follower": error.to_string()}));
                    tokio::time::sleep(Duration::from_millis(300)).await;
                }
            }
        }
    });
    let all = Start { history: true, durable: true };
    let mut durable = connect(url).await.subscribe(TICKS, Selection::default(), all).await.unwrap();
    let once = Arc::new(Mutex::new(Counts::default()));
    let counts = once.clone();
    let keeper = tokio::spawn(async move {
        loop {
            match durable.next(Duration::from_secs(1)).await {
                Ok(Some(rows)) => counts.lock().unwrap().add(&rows),
                Ok(None) => {}
                Err(error) => {
                    println!("{}", json!({"durable": error.to_string()}));
                    tokio::time::sleep(Duration::from_millis(300)).await;
                }
            }
        }
    });
    let (asks, looks) = (connect(url).await, second.clone());
    let reader = tokio::spawn(async move {
        for key in (0..PRODUCERS * KEYS).cycle().step_by(37) {
            let start = Instant::now();
            let since = Datum::timestamp_micros(now() - 5_000_000);
            let lookup = Lookup::default().with("key", [Datum::long(key)]).from(since);
            if asks.read(TICKS, &lookup).await.is_err() || asks.read(BARS, &lookup).await.is_err() {
                looks.errors.fetch_add(1, Relaxed);
            }
            looks.read.fetch_max(start.elapsed().as_micros() as i64, Relaxed);
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    });

    for at in 1..=seconds {
        tokio::time::sleep_until((begun + Duration::from_secs(at)).into()).await;
        let ms = |of: &AtomicI64| of.swap(0, Relaxed) / 1_000;
        println!(
            "{}",
            json!({
                "at": at, "clock": now() / 1_000_000, "accepted": second.accepted.swap(0, Relaxed), "wait_ms": ms(&second.wait),
                "seen_ms": ms(&second.seen), "bar_ms": ms(&second.bar), "two_reads_ms": ms(&second.read),
                "read_errors": second.errors.swap(0, Relaxed),
            })
        );
    }
    ending.store(true, Relaxed);
    let mut sent = Vec::new();
    for feed in feeds {
        sent.push(feed.await.unwrap());
    }
    reader.abort();
    let rows: i64 = sent.iter().sum();
    // Whoever listens gets a moment for the last rows.
    let mut heard = (usize::MAX, 0);
    for _ in 0..60 {
        heard = once.lock().unwrap().faults(&sent);
        if heard.0 == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    keeper.abort();
    listener.abort();

    let bars_of = |rows: &[RecordBatch]| {
        let mut found = BTreeMap::new();
        for rows in rows {
            let times = rows.column_by_name("time").unwrap().as_primitive::<TimestampMicrosecondType>().values();
            let (keys, counts, last) = (numbers(rows, "key"), numbers(rows, "count"), numbers(rows, "last_n"));
            found.extend((0..keys.len()).map(|at| ((keys[at], times[at]), (counts[at], last[at]))));
        }
        found
    };
    let everything = Lookup::default();
    let start = Instant::now();
    let through_nodes = bars_of(&client.read(BARS, &everything).await.unwrap());
    let read_bars = start.elapsed();
    let mut wanted = BTreeMap::<(i64, i64), (i64, i64)>::new();
    client.promote(BARS).await.unwrap();
    let mut stored = Counts::default();
    for rows in client.table(TICKS).await.unwrap().read(&everything).await.unwrap() {
        stored.add(&rows);
        let times = rows.column_by_name("time").unwrap().as_primitive::<TimestampMicrosecondType>().values();
        for ((key, time), n) in numbers(&rows, "key").into_iter().zip(times).zip(numbers(&rows, "n")) {
            let bar = wanted.entry((key, time.div_euclid(1_000_000) * 1_000_000)).or_default();
            *bar = (bar.0 + 1, n.max(bar.1));
        }
    }
    let in_iceberg = bars_of(&client.table(BARS).await.unwrap().read(&everything).await.unwrap());
    let odd = |found: &BTreeMap<(i64, i64), (i64, i64)>| {
        let other = wanted.iter().filter(|(bar, state)| found.get(*bar) != Some(*state)).count();
        other + found.keys().filter(|bar| !wanted.contains_key(*bar)).count()
    };
    let faults = stored.faults(&sent);
    for _ in 0..60 {
        if odd(&states.lock().unwrap()) == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    follower.abort();
    println!(
        "{}",
        json!({
            "rows": rows, "in_iceberg": {"missing": faults.0, "twice": faults.1},
            "durable_subscriber": {"missing": heard.0, "twice": heard.1}, "bars": wanted.len(),
            "odd_bars": {"through_nodes": odd(&through_nodes), "in_iceberg": odd(&in_iceberg), "follower": odd(&states.lock().unwrap())},
            "read_all_bars_ms": read_bars.as_millis() as u64,
        })
    );
}
