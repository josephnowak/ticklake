//! The same rows into Ticklake and into QuestDB (QWP over WebSocket). Each server is a process of its own on this
//! machine, and `SERVER_PID` names it, so that its CPU time is known. `run.sh` starts them. One line of JSON per case.
//!
//!     rust-questdb node URL FLUSH_MS FLUSH_MB tls|plain|zmq|quic [LOG_DIRECTORY]
//!     rust-questdb cpu PID PORT
//!     rust-questdb read ticklake|questdb URL|CONNECTION ROWS
//!     rust-questdb bulk ticklake URL ROWS_IN_MILLIONS DAYS sorted|mixed MEMORY_MB
//!     rust-questdb bulk questdb CONNECTION ROWS_IN_MILLIONS DAYS sorted|mixed SENDERS [DIRECTORY]
//!     rust-questdb cluster URL SECONDS ROWS_PER_SECOND | who URL
//!     rust-questdb delete s3://BUCKET/testing/ticklake-RUN
//!     rust-questdb ticklake URL       SHAPE PRODUCERS BATCH SECONDS [ROWS_PER_SECOND WINDOW_MS [RECEIVERS]]
//!     rust-questdb questdb CONNECTION SHAPE PRODUCERS BATCH SECONDS [ROWS_PER_SECOND WINDOW_MS]
//!
//! `ADDRESS` is where a node listens, for clients on other machines. `SERVER_PID` can also be the address of a `cpu` there.
//! A SHAPE of Ticklake with `+bars` also has a table with bars of a second, which the node keeps. `NAME` is that of a node.
//! `MEMORY_GB` is the limit of a node, 6 if it is not set. `AHEAD` is how many batches of a producer of Ticklake can be on their way,
//! and `BUFFER_MB` what it keeps until that is on the store, 1024 if it is not set.
//!
//! Without a rate each producer sends as fast as it can. With one, a single producer gives away at the end of each window
//! the rows that came in it, and somebody waits for them on the other side.

mod bulk;
mod cluster;
mod reads;
mod wires;

use std::collections::VecDeque;
use std::io::{Read, Write};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use arrow_array::cast::AsArray;
use arrow_array::types::{Int64Type, TimestampMicrosecondType};
use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use questdb::QuestDb;
use questdb::egress::column::ColumnView;
use questdb::ingress::AckLevel;
use questdb::ingress::column_sender::Chunk;
use serde_json::json;
use ticklake::core::Rng;
use ticklake::iceberg::iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
use ticklake::node::{Client, Node, NodeConfig, ProducerSettings, Shared, Start};
use ticklake::table::{Bars, Lookup, Selection, TableSpec};
use ticklake::{Serve, open_store, serve, share};

const WAIT: Duration = Duration::from_secs(120);
/// Batches that are made before the clock starts, and sent again and again with new times.
const MADE: usize = 32;

fn now() -> i64 {
    SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap().as_micros() as i64
}

async fn shared(url: &str) -> Shared {
    let mut shared = share(open_store(url).await.unwrap(), url, None);
    shared.network = Arc::new(wires::AnyNetwork::default());
    shared
}

async fn connect(url: &str) -> Client {
    Client::new(shared(url).await)
}

/// User and system time of a process, in seconds.
fn cpu(pid: &str) -> f64 {
    if pid.contains(':') {
        let mut said = String::new();
        std::net::TcpStream::connect(pid).unwrap().read_to_string(&mut said).unwrap();
        return said.parse().unwrap();
    }
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
    let fields: Vec<&str> = stat.rsplit(") ").next().unwrap().split(' ').collect();
    (fields[11].parse::<f64>().unwrap() + fields[12].parse::<f64>().unwrap()) / 100.0
}

/// ticks: 5,000 keys in no order, 2 values. few: 10 keys, one per batch, 2 values. wide: 5,000 keys, 64 values.
#[derive(Clone, Copy)]
struct Shape {
    keys: u64,
    one_key: bool,
    values: usize,
}

impl Shape {
    fn of(name: &str) -> Self {
        match name {
            "ticks" => Self { keys: 5_000, one_key: false, values: 2 },
            "few" => Self { keys: 10, one_key: true, values: 2 },
            "wide" => Self { keys: 5_000, one_key: false, values: 64 },
            _ => panic!("ticks, few or wide"),
        }
    }
}

fn names(shape: Shape) -> Vec<String> {
    (0..shape.values).map(|value| format!("value_{value:02}")).collect()
}

struct Batch {
    options: Vec<i64>,
    underlyings: Vec<i8>,
    values: Vec<Vec<f64>>,
}

impl Batch {
    /// The keys of one producer: two producers never write the same one.
    fn new(rng: &mut Rng, shape: Shape, producer: u64, producers: u64, rows: usize) -> Self {
        let share = (shape.keys / producers).max(1);
        let first = producer * share;
        let one = first + rng.below(share);
        let options: Vec<i64> =
            (0..rows).map(|_| if shape.one_key { one } else { first + rng.below(share) } as i64).collect();
        let underlyings = options.iter().map(|option| (option % 97) as i8).collect();
        // Prices in cents.
        let values = (0..shape.values).map(|_| (0..rows).map(|_| rng.below(100_000) as f64 / 100.0).collect());
        Self { options, underlyings, values: values.collect() }
    }

    fn arrow(&self, names: &[String]) -> RecordBatch {
        let underlyings = self.underlyings.iter().map(|underlying| format!("U{underlying}"));
        let mut columns: Vec<(&str, ArrayRef)> = vec![
            ("underlying", Arc::new(StringArray::from_iter_values(underlyings))),
            ("option_id", Arc::new(Int64Array::from(self.options.clone()))),
            ("time", Arc::new(TimestampMicrosecondArray::from(vec![0; self.options.len()]))),
        ];
        for (name, values) in names.iter().zip(&self.values) {
            columns.push((name, Arc::new(Float64Array::from(values.clone()))));
        }
        RecordBatch::try_from_iter(columns).unwrap()
    }
}

/// Times that end at `last`, and are spread over `span`.
fn times(rows: usize, last: i64, span: i64) -> Vec<i64> {
    (1..=rows as i64).map(|row| last - span + span * row / rows as i64).collect()
}

/// Other prices in cents each time that a batch is sent. The same ones again would make files of Ticklake tiny, while QuestDB
/// does not compress its tables.
fn fresh(seed: u64, columns: usize, rows: usize) -> Vec<Vec<f64>> {
    let mut some = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let mut next = || {
        some ^= some << 13;
        some ^= some >> 7;
        some ^= some << 17;
        (((some >> 32) * 100_000) >> 32) as f64 / 100.0
    };
    (0..columns).map(|_| (0..rows).map(|_| next()).collect()).collect()
}

/// A batch of Ticklake with these values.
fn with_values(batch: RecordBatch, values: Vec<Vec<f64>>) -> RecordBatch {
    let mut columns = batch.columns().to_vec();
    for (column, values) in columns[3..].iter_mut().zip(values) {
        *column = Arc::new(Float64Array::from(values));
    }
    RecordBatch::try_new(batch.schema(), columns).unwrap()
}

fn with_times(batch: &RecordBatch, times: Vec<i64>) -> RecordBatch {
    let mut columns = batch.columns().to_vec();
    columns[2] = Arc::new(TimestampMicrosecondArray::from(times));
    RecordBatch::try_new(batch.schema(), columns).unwrap()
}

/// What was given away and not seen yet: the time of the newest row of each batch.
#[derive(Default)]
struct Seen {
    waiting: Mutex<VecDeque<i64>>,
    ages: Mutex<Vec<i64>>,
}

impl Seen {
    fn upto(&self, time: i64) {
        let (now, mut waiting) = (now(), self.waiting.lock().unwrap());
        while waiting.front().is_some_and(|&first| first <= time) {
            self.ages.lock().unwrap().push(now - waiting.pop_front().unwrap());
        }
    }
}

fn quantiles(mut ages: Vec<i64>) -> serde_json::Value {
    if ages.is_empty() {
        return json!(null);
    }
    ages.sort_unstable();
    let at = |part: usize| ages[(ages.len() * part / 100).min(ages.len() - 1)] as f64 / 1e3;
    json!({"p50": at(50), "p99": at(99), "max": at(100)})
}

#[derive(Clone)]
struct Case {
    system: String,
    shape: String,
    producers: u64,
    batch: usize,
    seconds: u64,
    rate: u64,
    window: u64,
    receivers: u64,
}

impl Case {
    /// `spans`: until all was sent, accepted, durable and visible.
    fn show(&self, sent: usize, spans: [Option<Duration>; 4], used: [f64; 2], accepted: Vec<i64>, seen: Vec<i64>) {
        let speed = |span: Option<Duration>| span.map(|span| (sent as f64 / span.as_secs_f64() / 1e4).round() / 1e2);
        println!(
            "{}",
            json!({
                "system": self.system, "shape": self.shape, "producers": self.producers, "batch": self.batch,
                "rate": self.rate, "window_ms": self.window, "receivers": self.receivers, "rows": sent,
                "sent_m": speed(spans[0]), "accepted_m": speed(spans[1]),
                "durable_m": speed(spans[2]), "visible_m": speed(spans[3]),
                "server_cpu_s_per_m": (used[0] / sent as f64 * 1e9).round() / 1e3,
                "client_cpu_s_per_m": (used[1] / sent as f64 * 1e9).round() / 1e3,
                "accepted_ms": quantiles(accepted), "seen_ms": quantiles(seen),
            })
        );
    }

    /// The end of the next window, and how long it is until then. If the last batch took longer than a window, this one is
    /// over already, and its rows are late by so much.
    fn window(&self, begun: i64, number: i64) -> (i64, Duration) {
        let end = begun + (number + 1) * self.window as i64 * 1_000;
        (end, Duration::from_micros((end - now()).max(0) as u64))
    }
}

async fn ticklake(url: &str, case: Case) {
    let shape = Shape::of(case.shape.trim_end_matches("+bars"));
    let names = names(shape);
    let client = connect(url).await;
    let table = format!("bench.t{}", now());
    let field = |id, name: &str, kind| Arc::new(NestedField::required(id, name, Type::Primitive(kind)));
    let mut fields = vec![
        field(1, "underlying", PrimitiveType::String),
        field(2, "option_id", PrimitiveType::Long),
        field(3, "time", PrimitiveType::Timestamp),
    ];
    fields.extend((4..).zip(&names).map(|(id, name)| field(id, name, PrimitiveType::Double)));
    let schema = Schema::builder().with_fields(fields).build().unwrap();
    let spec = TableSpec::new(&["option_id"], &["underlying"], Some("time"));
    let ticks = client.create_table(&table, &spec, schema).await.unwrap();
    let bars = case.shape.ends_with("+bars").then(|| format!("{table}_bars"));
    if let Some(bars) = &bars {
        let of = Bars::ohlcv(1_000_000, &names[0], &names[1]).with("count", ticklake::count());
        ticks.create_bars(&shared(url).await.ids, bars, &of).await.unwrap();
    }
    let mut feeds = Vec::new();
    for producer in 0..case.producers {
        let rng = &mut Rng::new(producer + 1);
        let batches: Vec<_> =
            (0..MADE).map(|_| Batch::new(rng, shape, producer, case.producers, case.batch).arrow(&names)).collect();
        // With a rate each batch is waited for, to know how long it took.
        let ahead = std::env::var("AHEAD").map_or(1 << 20, |ahead| ahead.parse().unwrap());
        let ahead = if case.rate > 0 { 0 } else { ahead };
        let buffer = std::env::var("BUFFER_MB").map_or(1 << 10, |size| size.parse::<usize>().unwrap()) << 20;
        let settings = ProducerSettings { buffer_bytes: buffer, ahead, ..ProducerSettings::default() };
        let mut feed = connect(url).await.producer(&table, &format!("p{producer}"), settings).await.unwrap();
        for batch in &batches {
            feed.write(&with_times(batch, times(case.batch, now(), 1_000))).await.unwrap();
        }
        feed.flush().await.unwrap();
        feeds.push((feed, batches));
    }
    // They want all rows, each over a connection of its own.
    let receivers = if case.rate > 0 { case.receivers.max(1) } else { 0 };
    let all: Vec<_> = (0..receivers).map(|_| Arc::new(Seen::default())).collect();
    let mut watches = Vec::new();
    for seen in &all {
        let mut live = connect(url).await.subscribe(&table, Selection::default(), Start::default()).await.unwrap();
        live.next(Duration::from_millis(500)).await.unwrap();
        let seen = seen.clone();
        watches.push(tokio::spawn(async move {
            loop {
                if let Some(rows) = live.next(Duration::from_secs(1)).await.unwrap() {
                    let times = rows.column_by_name("time").unwrap().as_primitive::<TimestampMicrosecondType>();
                    seen.upto(times.values().iter().copied().max().unwrap());
                }
            }
        }));
    }
    let server = std::env::var("SERVER_PID").unwrap();
    let used = [cpu(&server), cpu("self")];
    let (begun, start) = (Instant::now(), now());
    let tasks: Vec<_> = feeds
        .into_iter()
        .zip(0u64..)
        .map(|((mut feed, batches), producer)| {
            let (case, all) = (case.clone(), all.clone());
            tokio::spawn(async move {
                let (mut sent, mut ages, mut last) = (0, Vec::new(), now());
                for (number, batch) in (0..).zip(batches.iter().cycle()) {
                    if begun.elapsed() >= Duration::from_secs(case.seconds) {
                        break;
                    }
                    let mut end = now();
                    let mut span = end - last;
                    last = end;
                    if case.rate > 0 {
                        let (at, wait) = case.window(start, number);
                        // The timer of tokio counts in whole milliseconds.
                        tokio::task::block_in_place(|| std::thread::sleep(wait));
                        (end, span) = (at, case.window as i64 * 1_000);
                        all.iter().for_each(|seen| seen.waiting.lock().unwrap().push_back(end));
                    }
                    let values = fresh(((producer + 1) << 40) + number as u64, shape.values, case.batch);
                    let rows = with_values(with_times(batch, times(case.batch, end, span)), values);
                    feed.write(&rows).await.unwrap();
                    if case.rate > 0 {
                        ages.push(now() - end);
                    }
                    sent += case.batch;
                }
                let sending = begun.elapsed();
                feed.receive().await.unwrap();
                // A row that a node has received can be read.
                let received = begun.elapsed();
                feed.flush().await.unwrap();
                (sent, [sending, received, begun.elapsed()], ages)
            })
        })
        .collect();
    let (mut sent, mut spans, mut ages) = (0, [Duration::ZERO; 3], Vec::new());
    for task in tasks {
        let done = task.await.unwrap();
        sent += done.0;
        for (all, one) in spans.iter_mut().zip(done.1) {
            *all = one.max(*all);
        }
        ages.extend(done.2);
    }
    let [sending, received, durable] = spans;
    let used = [cpu(&server) - used[0], cpu("self") - used[1]];
    if receivers > 0 {
        tokio::time::sleep(Duration::from_millis(500)).await;
        watches.iter().for_each(|watch| watch.abort());
        assert!(all.iter().all(|seen| seen.waiting.lock().unwrap().is_empty()), "some rows were never seen");
    }
    if let Some(bars) = &bars {
        let start = Instant::now();
        let found = client.read(bars, &Lookup::default().select(&["count"])).await.unwrap();
        let took = start.elapsed();
        let counts = found.iter().flat_map(|rows| rows.column(0).as_primitive::<Int64Type>().values());
        // The producers send each batch once before the clock starts.
        let all = sent as i64 + (case.producers * MADE as u64 * case.batch as u64) as i64;
        assert_eq!(counts.sum::<i64>(), all, "every row is in a bar");
        eprintln!("all bars read in {took:?}");
    }
    let seen = all.iter().flat_map(|seen| std::mem::take(&mut *seen.ages.lock().unwrap())).collect();
    case.show(sent, [Some(sending), Some(received), Some(durable), Some(received)], used, ages, seen);
}

fn one(db: &QuestDb, sql: &str) -> Option<i64> {
    let mut reader = db.borrow_reader().unwrap();
    let mut cursor = reader.execute(sql).unwrap();
    let mut found = None;
    while let Some(batch) = cursor.next_batch().unwrap() {
        if batch.row_count() > 0 {
            found = match batch.column(0).unwrap() {
                ColumnView::Long(column) if !column.is_null(0) => Some(column.value(0)),
                _ => None,
            };
        }
    }
    found
}

fn questdb(connection: &str, case: Case) {
    let shape = Shape::of(&case.shape);
    let (names, producers) = (names(shape), case.producers);
    let local = connection.contains("request_durable_ack=local");
    let settings = format!("{connection};sender_pool_min={producers};sender_pool_max={producers};");
    let db = QuestDb::connect(&settings).unwrap();
    let table = format!("t{}", now());
    let values: String = names.iter().map(|name| format!(", {name} DOUBLE")).collect();
    let made = format!(
        "CREATE TABLE {table} (underlying SYMBOL CAPACITY 256, option_id LONG, time TIMESTAMP{values}) \
         TIMESTAMP(time) PARTITION BY HOUR WAL"
    );
    let run = |sql: &str| {
        let mut reader = db.borrow_reader().unwrap();
        let mut cursor = reader.execute(sql).unwrap();
        while cursor.next_batch().unwrap().is_some() {}
    };
    run(&made);
    let (mut bytes, mut offsets) = (Vec::new(), vec![0]);
    for underlying in 0..97 {
        bytes.extend_from_slice(format!("U{underlying}").as_bytes());
        offsets.push(bytes.len() as i32);
    }
    let make = |producer| {
        let rng = &mut Rng::new(producer + 1);
        (0..MADE).map(|_| Batch::new(rng, shape, producer, producers, case.batch)).collect::<Vec<_>>()
    };
    let inputs: Vec<_> = (0..producers).map(make).collect();
    // A macro, so that the type of a sender needs no name.
    macro_rules! send {
        ($sender:expr, $batch:expr, $times:expr, $values:expr) => {{
            let (batch, times): (&Batch, Vec<i64>) = ($batch, $times);
            let all: &[Vec<f64>] = $values;
            let mut chunk = Chunk::new(&table);
            chunk.symbol_i8("underlying", &batch.underlyings, &offsets, &bytes, None).unwrap();
            chunk.column_i64("option_id", &batch.options, None).unwrap();
            for (name, values) in names.iter().zip(all) {
                chunk.column_f64(name, values, None).unwrap();
            }
            chunk.at_micros(&times).unwrap();
            $sender.flush(&mut chunk).unwrap();
        }};
    }
    let mut warm = 0;
    for batches in &inputs {
        let mut sender = db.borrow_sender().unwrap();
        for batch in batches {
            send!(sender, batch, times(case.batch, now(), 1_000), &batch.values);
            warm += case.batch;
        }
        sender.wait(AckLevel::Ok, WAIT).unwrap();
    }
    let visible = |rows: usize| {
        while one(&db, &format!("SELECT count() FROM {table}")) != Some(rows as i64) {
            std::thread::sleep(Duration::from_millis(2));
        }
    };
    visible(warm);
    let server = std::env::var("SERVER_PID").unwrap();
    let used = [cpu(&server), cpu("self")];
    let (seen, over) = (Seen::default(), AtomicBool::new(false));
    let (begun, start) = (Instant::now(), now());
    let (mut sent, mut spans, mut ages) = (0, [Duration::ZERO; 4], Vec::new());
    let work = |producer: u64, batches: &Vec<Batch>| {
        let mut sender = db.borrow_sender().unwrap();
        let (mut sent, mut ages, mut last) = (0, Vec::new(), now());
        for (number, batch) in (0..).zip(batches.iter().cycle()) {
            if begun.elapsed() >= Duration::from_secs(case.seconds) {
                break;
            }
            let mut end = now();
            let mut span = end - last;
            last = end;
            if case.rate > 0 {
                let (at, wait) = case.window(start, number);
                std::thread::sleep(wait);
                (end, span) = (at, case.window as i64 * 1_000);
                seen.waiting.lock().unwrap().push_back(end);
            }
            let values = fresh(((producer + 1) << 40) + number as u64, shape.values, case.batch);
            send!(sender, batch, times(case.batch, end, span), &values);
            if case.rate > 0 {
                sender.wait(if local { AckLevel::LocalDurable } else { AckLevel::Ok }, WAIT).unwrap();
                ages.push(now() - end);
            }
            sent += case.batch;
        }
        let sending = begun.elapsed();
        sender.wait(AckLevel::Ok, WAIT).unwrap();
        let accepted = begun.elapsed();
        if local {
            sender.wait(AckLevel::LocalDurable, WAIT).unwrap();
        }
        (sent, [sending, accepted, begun.elapsed()], ages)
    };
    std::thread::scope(|scope| {
        // Asking all the time costs the server something: NO_POLL shows how much.
        if case.rate > 0 && std::env::var("NO_POLL").is_err() {
            scope.spawn(|| {
                let newest = format!("SELECT cast(max(time) AS LONG) FROM {table}");
                while !over.load(SeqCst) {
                    if let Some(time) = one(&db, &newest) {
                        seen.upto(time);
                    }
                    std::thread::sleep(Duration::from_millis(1));
                }
            });
        }
        let threads: Vec<_> = (0..).zip(&inputs).map(|(at, batches)| scope.spawn(move || work(at, batches))).collect();
        for thread in threads {
            let done = thread.join().unwrap();
            sent += done.0;
            for (all, one) in spans.iter_mut().zip(done.1) {
                *all = one.max(*all);
            }
            ages.extend(done.2);
        }
        visible(warm + sent);
        spans[3] = begun.elapsed();
        std::thread::sleep(Duration::from_millis(20));
        over.store(true, SeqCst);
    });
    let used = [cpu(&server) - used[0], cpu("self") - used[1]];
    let mut spans = spans.map(Some);
    if !local {
        // Accepted rows are in the memory of the operating system, and nobody knows when they are on the disk.
        spans[2] = None;
    }
    let seen = std::mem::take(&mut *seen.ages.lock().unwrap());
    case.show(sent, spans, used, ages, seen);
    run(&format!("DROP TABLE {table}"));
}

async fn node(url: &str, flush_ms: u64, flush_mb: usize, net: &str, log: Option<&String>) {
    let mut settings = Serve::new(&std::env::var("NAME").unwrap_or("a".into()));
    settings.encrypt = net == "tls";
    settings.log = log.map(Into::into);
    settings.limits.memory_bytes = std::env::var("MEMORY_GB").map_or(6, |gb| gb.parse().unwrap()) << 30;
    settings.limits.flush_every = Duration::from_millis(flush_ms);
    settings.limits.flush_bytes = flush_mb << 20;
    let address = std::env::var("ADDRESS").unwrap_or("127.0.0.1:7420".into());
    if net == "zmq" || net == "quic" {
        // As `serve` does it, with another listener.
        let mut config = NodeConfig::new("a", &format!("{net}://{address}"));
        config.limits = settings.limits;
        let node = Node::new(config, shared(url).await).unwrap();
        let (own, zmq) = (node.clone(), net == "zmq");
        tokio::spawn(async move {
            if zmq { wires::serve_zmq(&address, own).await } else { wires::serve_quic(&address, own).await }
        });
        let own = node.clone();
        tokio::spawn(async move { own.run().await });
        while !node.is_active() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        return stop(&node).await;
    }
    settings.bind = address;
    let node = serve(shared(url).await, settings).await.unwrap();
    node.ready(Duration::from_secs(60)).await.unwrap();
    stop(&node.node).await;
}

async fn stop(node: &Arc<Node>) {
    println!("ready");
    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).unwrap().recv().await;
    node.stop().await.unwrap();
}

/// Delete what a run has left on S3.
async fn delete(url: &str) {
    assert!(url.contains("/testing/ticklake-"), "only runs of this benchmark are deleted");
    let store = open_store(url).await.unwrap();
    let mut gone = 0;
    for _ in 0..5 {
        let found = store.list("").await.unwrap();
        if found.is_empty() {
            break;
        }
        for part in found.chunks(64) {
            let mut work = tokio::task::JoinSet::new();
            for object in part {
                let (store, key) = (store.clone(), object.key.clone());
                work.spawn(async move { store.delete(&key).await });
            }
            work.join_all().await.into_iter().for_each(|done| done.unwrap());
        }
        gone += found.len();
    }
    println!("{}", json!({"deleted": gone, "left": store.list("").await.unwrap().len()}));
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let number = |at: usize| args.get(at).map_or(0, |arg| arg.parse::<u64>().unwrap());
    let runtime = tokio::runtime::Runtime::new().unwrap();
    if args[0] == "node" {
        return runtime.block_on(node(&args[1], number(2), number(3) as usize, &args[4], args.get(5)));
    }
    if args[0] == "cpu" {
        let listener = std::net::TcpListener::bind(format!("0.0.0.0:{}", args[2])).unwrap();
        for stream in listener.incoming() {
            write!(stream.unwrap(), "{}", cpu(&args[1])).unwrap();
        }
        return;
    }
    if args[0] == "read" {
        return match args[1].as_str() {
            "ticklake" => runtime.block_on(reads::ticklake(&args[2], number(3) as usize)),
            _ => reads::questdb(&args[2], number(3) as usize),
        };
    }
    if args[0] == "bulk" {
        let (rows, days, sorted) = (number(3) * 1_000_000, number(4), args[5] == "sorted");
        return match args[1].as_str() {
            "ticklake" => runtime.block_on(bulk::ticklake(&args[2], rows, days, sorted, number(6) as usize)),
            _ => bulk::questdb(&args[2], rows, days, sorted, number(6), args.get(7)),
        };
    }
    if args[0] == "cluster" {
        return runtime.block_on(cluster::run(&args[1], number(2), number(3) as i64));
    }
    if args[0] == "who" {
        return runtime.block_on(cluster::who(&args[1]));
    }
    if args[0] == "delete" {
        return runtime.block_on(delete(&args[1]));
    }
    let mut case = Case {
        system: args[0].clone(),
        shape: args[2].clone(),
        producers: number(3),
        batch: number(4) as usize,
        seconds: number(5),
        rate: number(6),
        window: number(7),
        receivers: number(8),
    };
    if case.rate > 0 {
        case.batch = (case.rate * case.window / 1_000).max(1) as usize;
        assert_eq!(case.producers, 1, "a rate is of one producer");
    }
    match args[0].as_str() {
        "ticklake" => runtime.block_on(ticklake(&args[1], case)),
        "questdb" => questdb(&args[1], case),
        other => panic!("{other}?"),
    }
}
