//! How fast live rows come in, go out to receivers and are found in memory. One process, over TCP and TLS on loopback:
//!
//!     cargo run --release -p ticklake --example memory -- [keys] [seconds]
//!
//! A row is an option, its underlying, a time, a price and a size. The keys of a batch are in no order.

#![allow(clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use ticklake::core::Rng;
use ticklake::iceberg::iceberg::spec::{Datum, NestedField, PrimitiveType, Schema, Type};
use ticklake::node::{Client, ProducerSettings, Start};
use ticklake::table::{Lookup, Selection, TableSpec};
use ticklake::{Serve, open_store, serve, share};

const TABLE: &str = "market.trades";

/// Trades of the options from `first` on.
fn trades(rng: &mut Rng, first: i64, keys: u64, count: usize, at: i64) -> RecordBatch {
    let options: Vec<i64> = (0..count).map(|_| first + rng.below(keys) as i64).collect();
    let names: Vec<String> = options.iter().map(|option| format!("U{}", option % 97)).collect();
    let columns: [(&str, ArrayRef); 5] = [
        ("underlying", Arc::new(StringArray::from_iter_values(names))),
        ("option_id", Arc::new(Int64Array::from(options))),
        ("time", Arc::new(TimestampMicrosecondArray::from_iter_values((0..count as i64).map(|row| at + row)))),
        ("price", Arc::new(Float64Array::from_iter_values((0..count).map(|row| row as f64)))),
        ("size", Arc::new(Float64Array::from_iter_values((0..count).map(|_| 1.0)))),
    ];
    RecordBatch::try_from_iter(columns).unwrap()
}

fn quantiles(mut times: Vec<Duration>) -> String {
    times.sort_unstable();
    let at = |part: usize| times[(times.len() * part / 100).min(times.len() - 1)].as_secs_f64() * 1e3;
    format!("{:.3} ms (p50), {:.3} ms (p99)", at(50), at(99))
}

async fn count(client: &Client, selection: Selection, seen: Arc<AtomicU64>) -> tokio::task::JoinHandle<()> {
    let mut rows = client.subscribe(TABLE, selection, Start::default()).await.unwrap();
    rows.next(Duration::from_millis(10)).await.unwrap();
    tokio::spawn(async move {
        loop {
            if let Some(rows) = rows.next(Duration::from_secs(1)).await.unwrap() {
                seen.fetch_add(rows.num_rows() as u64, Relaxed);
            }
        }
    })
}

#[tokio::main]
async fn main() {
    let mut args = std::env::args().skip(1).map(|arg| arg.parse::<u64>().unwrap());
    let (keys, seconds) = (args.next().unwrap_or(5_000), args.next().unwrap_or(5));
    let directory = std::env::temp_dir().join(format!("ticklake-memory-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let url = format!("file://{}/lake", directory.display());
    let connect = async || Client::new(share(open_store(&url).await.unwrap(), &url, None));
    let client = connect().await;
    let field = |id, name, kind| Arc::new(NestedField::required(id, name, Type::Primitive(kind)));
    let fields = [
        field(1, "underlying", PrimitiveType::String),
        field(2, "option_id", PrimitiveType::Long),
        field(3, "time", PrimitiveType::Timestamp),
        field(4, "price", PrimitiveType::Double),
        field(5, "size", PrimitiveType::Double),
    ];
    let schema = Schema::builder().with_fields(fields).build().unwrap();
    client.create_table(TABLE, &TableSpec::new(&["option_id"], &["underlying"], Some("time")), schema).await.unwrap();
    let mut settings = Serve::new("a");
    settings.limits.memory_bytes = 4 << 30;
    let node = serve(share(open_store(&url).await.unwrap(), &url, None), settings).await.unwrap();
    node.ready(Duration::from_secs(60)).await.unwrap();
    println!("{keys} keys, {seconds} s each");
    let start = 1_767_225_600_000_000;
    let rng = &mut Rng::new(1);

    // What limits the rows that are in the store: a segment.
    let table = client.table(TABLE).await.unwrap();
    for count in [100_000, 1_000_000] {
        let rows = trades(rng, 0, keys, count, start);
        let begun = Instant::now();
        table.prepare(&rows, true).await.unwrap();
        println!("a segment of {count:>7} rows takes {:?}", begun.elapsed());
    }

    // One row at a time, from the producer to a receiver.
    let mut feed = client.producer(TABLE, "one", ProducerSettings::default()).await.unwrap();
    let mut live = client.subscribe(TABLE, Selection::default(), Start::default()).await.unwrap();
    live.next(Duration::from_millis(10)).await.unwrap();
    let (mut written, mut seen) = (Vec::new(), Vec::new());
    for at in 0..2_000 {
        let row = trades(rng, 0, 1, 1, start + at);
        let begun = Instant::now();
        feed.write(&row).await.unwrap();
        written.push(begun.elapsed());
        live.next(Duration::from_secs(5)).await.unwrap().unwrap();
        seen.push(begun.elapsed());
    }
    live.close().await.unwrap();
    println!("a row is received by the node in {}", quantiles(written));
    println!("a row is with a receiver in      {}", quantiles(seen));

    // As fast as it goes, with some producers and some receivers of everything.
    let mut run = 0;
    for (batch, producers, receivers) in [(100, 1, 0), (10_000, 1, 0), (10_000, 4, 0), (10_000, 1, 1), (10_000, 1, 4)] {
        run += 1;
        let share = keys / producers;
        let mut feeds = Vec::new();
        for number in 0..producers {
            let (client, name) = (connect().await, format!("feed-{run}-{number}"));
            let settings = ProducerSettings { take_over: true, ..ProducerSettings::default() };
            let mut feed = client.producer(TABLE, &name, settings).await.unwrap();
            let first = (number * share) as i64;
            let batches: Vec<_> = (0..50).map(|at| trades(rng, first, share, batch, start + at)).collect();
            // The keys are known from here on.
            for batch in &batches {
                feed.write(batch).await.unwrap();
            }
            feeds.push((feed, batches));
        }
        let mut counts = Vec::new();
        for _ in 0..receivers {
            let (seen, receiver) = (Arc::new(AtomicU64::new(0)), connect().await);
            counts.push((seen.clone(), count(&receiver, Selection::default(), seen).await));
        }
        let begun = Instant::now();
        let tasks: Vec<_> = feeds
            .into_iter()
            .map(|(mut feed, batches)| {
                tokio::spawn(async move {
                    let mut sent = 0;
                    for batch in batches.iter().cycle() {
                        if begun.elapsed() >= Duration::from_secs(seconds) {
                            break;
                        }
                        feed.write(batch).await.unwrap();
                        sent += batch.num_rows();
                    }
                    let received = begun.elapsed().as_secs_f64();
                    feed.flush().await.unwrap();
                    (sent as f64 / received, sent as f64 / begun.elapsed().as_secs_f64())
                })
            })
            .collect();
        let (mut received, mut durable) = (0.0, 0.0);
        for task in tasks {
            let (fast, slow) = task.await.unwrap();
            (received, durable) = (received + fast, durable + slow);
        }
        let passed = begun.elapsed().as_secs_f64();
        let out: u64 = counts.iter().map(|(seen, _)| seen.load(Relaxed)).sum();
        for (_, task) in counts {
            task.abort();
        }
        println!(
            "{producers} producers, batches of {batch:>6}, {receivers} receivers: in {:>6.2} M rows/s, in the store {:>6.2}, out {:>6.2}",
            received / 1e6,
            durable / 1e6,
            out as f64 / passed / 1e6
        );
    }

    // What only the memory of the node is asked for.
    let one = |option: i64| Selection {
        values: BTreeMap::from([
            ("option_id".to_owned(), BTreeSet::from([option.into()])),
            ("underlying".to_owned(), BTreeSet::from([format!("U{}", option % 97).as_str().into()])),
        ]),
        ..Selection::default()
    };
    let nodes = client.nodes().await.unwrap();
    let held: usize = nodes.values().filter_map(|(_, state)| Some(state.as_ref()?.memory)).sum();
    println!("in the memory of the node: {:.0} MB", held as f64 / 1e6);
    let (mut rows, mut last, mut all) = (Vec::new(), Vec::new(), Vec::new());
    for at in 0..200 {
        let selection = one(rng.below(keys) as i64);
        let begun = Instant::now();
        client.recent(TABLE, &selection, false).await.unwrap();
        rows.push(begun.elapsed());
        let begun = Instant::now();
        client.recent(TABLE, &selection, true).await.unwrap();
        last.push(begun.elapsed());
        if at < 20 {
            let begun = Instant::now();
            client.recent(TABLE, &Selection::default(), true).await.unwrap();
            all.push(begun.elapsed());
        }
    }
    println!("all rows of one key in memory:     {}", quantiles(rows));
    println!("the last row of one key:           {}", quantiles(last));
    println!("the last row of every key:         {}", quantiles(all));

    // Reads of one key. The rows are in the memory of the node, and in the store.
    let mut times = Vec::new();
    for _ in 0..30 {
        let option = rng.below(keys) as i64;
        let lookup = Lookup::default()
            .with("option_id", [Datum::long(option)])
            .with("underlying", [Datum::string(format!("U{}", option % 97))]);
        let begun = Instant::now();
        client.read(TABLE, &lookup).await.unwrap();
        times.push(begun.elapsed());
    }
    println!("a read of one key, with the store: {}", quantiles(times));
    node.node.stop().await.unwrap();
    std::fs::remove_dir_all(directory).unwrap();
}
