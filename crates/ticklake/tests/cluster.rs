//! Real nodes with real sockets and files, in one process: what the simulator cannot see.

#![allow(clippy::unwrap_used)]

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use ticklake::core::Error;
use ticklake::iceberg::iceberg::spec::{Datum, NestedField, PrimitiveType, Schema, Type};
use ticklake::node::{Client, Overflow, ProducerSettings, Request, Start, ask};
use ticklake::table::{Lookup, Selection, TableSpec};
use ticklake::{Grant, Identity, Rights, Running, Serve, open_store, serve, share};

const TABLE: &str = "market.trades";

fn schema() -> Schema {
    let field = |id, name, kind| Arc::new(NestedField::required(id, name, Type::Primitive(kind)));
    let fields = [
        field(1, "underlying", PrimitiveType::String),
        field(2, "option", PrimitiveType::Long),
        field(3, "time", PrimitiveType::Timestamp),
        field(4, "n", PrimitiveType::Long),
    ];
    Schema::builder().with_fields(fields).build().unwrap()
}

fn rows(range: std::ops::Range<i64>) -> RecordBatch {
    let names = ["SPX", "NDX", "VIX"];
    let columns: [(&str, ArrayRef); 4] = [
        ("underlying", Arc::new(StringArray::from_iter_values(range.clone().map(|n| names[(n % 40 % 3) as usize])))),
        ("option", Arc::new(Int64Array::from_iter_values(range.clone().map(|n| n % 40)))),
        ("time", Arc::new(TimestampMicrosecondArray::from_iter_values(range.clone().map(|n| n * 1000)))),
        ("n", Arc::new(Int64Array::from_iter_values(range))),
    ];
    RecordBatch::try_from_iter(columns).unwrap()
}

fn numbers(batches: &[RecordBatch]) -> Vec<i64> {
    let column = |batch: &RecordBatch| batch.column_by_name("n").unwrap().as_primitive::<Int64Type>().values().to_vec();
    let mut all: Vec<i64> = batches.iter().flat_map(column).collect();
    all.sort_unstable();
    all
}

/// In a directory, or under `TICKLAKE_LAKE` (`s3://bucket/testing/<run-id>`), whose objects are deleted.
struct Lake {
    directory: std::path::PathBuf,
    url: String,
}

impl Drop for Lake {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

impl Lake {
    fn new() -> Self {
        let directory =
            std::env::temp_dir().join(format!("ticklake-{:032x}", ticklake_store::Ids::default().next().unwrap()));
        std::fs::create_dir_all(&directory).unwrap();
        let url = match std::env::var("TICKLAKE_LAKE") {
            Ok(url) => {
                assert!(url.contains("/testing/"), "tests write under testing/<run-id>");
                format!("{url}/{:032x}", ticklake_store::Ids::default().next().unwrap())
            }
            Err(_) => format!("file://{}/lake", directory.display()),
        };
        Self { url, directory }
    }

    async fn client(&self, identity: Option<Identity>) -> Client {
        Client::new(share(open_store(&self.url).await.unwrap(), &self.url, identity))
    }

    async fn node(&self, name: &str, log: bool, identity: Option<Identity>) -> Running {
        let mut settings = Serve::new(name);
        settings.log = log.then(|| self.directory.join(name));
        if log {
            settings.limits.flush_every = Duration::from_secs(3600); // only the log has the rows
        }
        let shared = share(open_store(&self.url).await.unwrap(), &self.url, identity);
        let running = serve(shared, settings).await.unwrap();
        running.ready(Duration::from_secs(40)).await.unwrap();
        running
    }

    /// Delete what is in a bucket. A directory goes by itself.
    async fn clean(&self) {
        if self.url.starts_with("s3://") {
            let store = open_store(&self.url).await.unwrap();
            for object in store.list("").await.unwrap() {
                store.delete(&object.key).await.unwrap();
            }
        }
    }

    async fn table(&self, client: &Client) {
        let mut spec = TableSpec::new(&["option"], &["underlying"], Some("time"));
        spec.split.keys = Some(20);
        client.create_table(TABLE, &spec, schema()).await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_travel_through_a_cluster_that_changes() {
    let lake = Lake::new();
    let client = lake.client(None).await;
    lake.table(&client).await;
    let a = lake.node("a", false, None).await;
    let mut producer = client.producer(TABLE, "feed", ProducerSettings::default()).await.unwrap();
    let start = Start { history: true, durable: true };
    let mut live = client.subscribe(TABLE, Selection::default(), start).await.unwrap();

    producer.write(&rows(0..1000)).await.unwrap();
    // Rows are there before they are published.
    assert_eq!(numbers(&client.read(TABLE, &Lookup::default()).await.unwrap()), (0..1000).collect::<Vec<_>>());
    let one = client.read(TABLE, &Lookup::default().with("option", [Datum::long(7)])).await.unwrap();
    assert_eq!(numbers(&one), (0..25).map(|i| 7 + 40 * i).collect::<Vec<_>>());

    let b = lake.node("b", false, None).await;
    producer.write(&rows(1000..2000)).await.unwrap();
    a.node.leave().await.unwrap();
    drop(a);
    producer.write(&rows(2000..3000)).await.unwrap();
    producer.flush().await.unwrap();
    assert_eq!(client.nodes().await.unwrap().keys().map(|name| &**name).collect::<Vec<_>>(), ["b"]);
    client.promote(TABLE).await.unwrap();
    let history = client.table(TABLE).await.unwrap().read(&Lookup::default()).await.unwrap();
    assert_eq!(numbers(&history), (0..3000).collect::<Vec<_>>(), "any engine sees them in Iceberg");
    client.maintain(TABLE).await.unwrap();
    assert_eq!(numbers(&client.read(TABLE, &Lookup::default()).await.unwrap()), (0..3000).collect::<Vec<_>>());

    let mut seen = Vec::new();
    while seen.len() < 3000 {
        seen.extend(numbers(&[live.next(Duration::from_secs(20)).await.unwrap().expect("more rows")]));
    }
    seen.sort_unstable();
    assert_eq!(seen, (0..3000).collect::<Vec<_>>());
    live.close().await.unwrap();
    b.node.stop().await.unwrap();
    assert_eq!(numbers(&client.read(TABLE, &Lookup::default()).await.unwrap()).len(), 3000, "without any node");
    lake.clean().await;
}

/// Another producer's key is refused alone, also if its rows went together with others. Once it is free, it can be written.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_key_is_refused_alone_until_it_is_free() {
    let lake = Lake::new();
    let client = lake.client(None).await;
    let mut spec = TableSpec::new(&["option"], &["underlying"], Some("time"));
    spec.claim_idle_s = Some(1);
    client.create_table(TABLE, &spec, schema()).await.unwrap();
    let node = lake.node("a", false, None).await;
    let producer = async |name: &str, ahead| {
        client.producer(TABLE, name, ProducerSettings { ahead, ..ProducerSettings::default() }).await.unwrap()
    };
    let count = async || client.read(TABLE, &Lookup::default()).await.map(|rows| numbers(&rows).len()).unwrap();
    let mut first = producer("first", 0).await;
    first.write(&rows(0..3)).await.unwrap();
    let mut waiting = 3;
    for ahead in [0, 100] {
        let mut second = producer("second", ahead).await;
        // Options 0 to 39, three of which belong to the first one.
        let mut told = 0;
        for part in 0..10 {
            told += usize::from(matches!(second.write(&rows(40..80).slice(part * 4, 4)).await, Err(Error::Claimed(_))));
        }
        told += usize::from(matches!(second.receive().await, Err(Error::Claimed(_))));
        assert!(told > 0);
        waiting += 37;
        assert_eq!(count().await, waiting, "all but three rows, with {ahead} ahead");
    }
    assert_eq!(client.retire(TABLE, &[0.into()]).await.unwrap(), 1);
    producer("second", 0).await.write(&rows(80..81)).await.unwrap();
    assert!(matches!(first.write(&rows(0..1)).await, Err(Error::Claimed(_))), "it has the key no more");
    // Nothing comes of option 1 for more than a second.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    producer("third", 0).await.write(&rows(81..82)).await.unwrap();
    assert_eq!(count().await, waiting + 2);
    node.node.stop().await.unwrap();
}

/// Nodes publish seldom, but at once if somebody waits for it or if a producer has no room left.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nodes_publish_when_somebody_needs_it() {
    let lake = Lake::new();
    let client = lake.client(None).await;
    lake.table(&client).await;
    let node = lake.node("a", false, None).await;
    let began = std::time::Instant::now();
    let settings = ProducerSettings { buffer_bytes: 200_000, ..ProducerSettings::default() };
    let mut feed = client.producer(TABLE, "feed", settings).await.unwrap();
    for part in 0..20 {
        feed.write(&rows(part * 1000..(part + 1) * 1000)).await.unwrap();
    }
    feed.flush().await.unwrap();
    assert_eq!(feed.buffered(), 0);
    assert!(began.elapsed() < Duration::from_secs(25), "{:?}", began.elapsed());
    node.node.stop().await.unwrap();
}

/// With nobody there, a producer that must not wait goes on, and counts what it gave up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_producer_that_drops_never_waits() {
    let lake = Lake::new();
    let client = lake.client(None).await;
    lake.table(&client).await;
    let node = lake.node("a", false, None).await;
    let settings =
        ProducerSettings { overflow: Overflow::Drop, buffer_bytes: 3_000_000, ..ProducerSettings::default() };
    let mut feed = client.producer(TABLE, "feed", settings).await.unwrap();
    feed.write(&rows(0..1000)).await.unwrap();
    feed.receive().await.unwrap();
    // It crashes.
    drop(node);
    let began = std::time::Instant::now();
    let mut slowest = Duration::ZERO;
    for part in 1..200 {
        let one = std::time::Instant::now();
        let _ = feed.write(&rows(part * 1000..(part + 1) * 1000)).await;
        slowest = slowest.max(one.elapsed());
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(slowest < Duration::from_millis(200), "{slowest:?} of {:?}", began.elapsed());
    assert!(feed.buffered() <= 3_100_000 && feed.lost() > 50_000, "{} {}", feed.buffered(), feed.lost());
    // What it still has comes to the next node, the newest rows among it.
    let node = lake.node("a", false, None).await;
    while feed.flush().await.is_err() {}
    let found = numbers(&client.read(TABLE, &Lookup::default()).await.unwrap());
    assert_eq!(found.len() as u64 + feed.lost(), 200_000);
    assert_eq!(found.last(), Some(&199_999));
    node.node.stop().await.unwrap();
}

/// How fast rows come in and are found, over TCP and TLS with everything in one process.
#[test]
#[ignore = "a benchmark"]
fn ingest_speed() {
    let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
    runtime.block_on(async {
        let lake = Lake::new();
        let client = lake.client(None).await;
        lake.table(&client).await;
        let node = lake.node("a", false, None).await;
        let mut producer = client.producer(TABLE, "feed", ProducerSettings::default()).await.unwrap();
        producer.write(&rows(0..40)).await.unwrap(); // the series are known from here on
        for (size, count) in [(1, 2_000), (100, 2_000), (10_000, 1_000)] {
            let batches: Vec<_> = (0..count).map(|at| rows(at * size..(at + 1) * size)).collect();
            let mut times = Vec::with_capacity(batches.len());
            let began = std::time::Instant::now();
            for batch in &batches {
                let sent = std::time::Instant::now();
                producer.write(batch).await.unwrap();
                times.push(sent.elapsed());
            }
            let received = began.elapsed().as_secs_f64();
            producer.flush().await.unwrap();
            let durable = began.elapsed().as_secs_f64();
            times.sort_unstable();
            let total = (size * count) as f64;
            println!(
                "batches of {size:>6}: {:>10.0} rows/s received, {:>10.0} rows/s with the last in the store; a write takes {:?} (p50), {:?} (p99)",
                total / received,
                total / durable,
                times[times.len() / 2],
                times[times.len() * 99 / 100],
            );
        }
        let one = Lookup::default().with("option", [Datum::long(7)]).with("underlying", [Datum::string("NDX")]);
        for what in ["before", "after"] {
            let mut times = Vec::new();
            for _ in 0..10 {
                let began = std::time::Instant::now();
                client.read(TABLE, &one).await.unwrap();
                times.push(began.elapsed());
            }
            times.sort_unstable();
            println!("one series of 40, {what} the promotion: {:?} (p50)", times[5]);
            client.promote(TABLE).await.unwrap();
        }
        let mut live = client.subscribe(TABLE, Selection::default(), Start::default()).await.unwrap();
        live.next(Duration::from_millis(10)).await.unwrap();
        let mut times = Vec::new();
        for at in 0..200 {
            let began = std::time::Instant::now();
            producer.write(&rows(at..at + 1)).await.unwrap();
            live.next(Duration::from_secs(5)).await.unwrap().unwrap();
            times.push(began.elapsed());
        }
        times.sort_unstable();
        println!("from a producer to a subscriber: {:?} (p50), {:?} (p99)", times[100], times[198]);
        node.node.stop().await.unwrap();
        lake.clean().await;
    });
}

/// A node with a log dies before it has published anything, and its next start has every row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_log_brings_back_what_was_received() {
    let lake = Lake::new();
    let client = lake.client(None).await;
    lake.table(&client).await;
    let node = lake.node("a", true, None).await;
    let mut producer = client.producer(TABLE, "feed", ProducerSettings::default()).await.unwrap();
    for part in 0..10 {
        producer.write(&rows(part * 100..(part + 1) * 100)).await.unwrap();
    }
    drop(producer);
    drop(node);
    let _again = lake.node("a", true, None).await;
    assert_eq!(numbers(&client.read(TABLE, &Lookup::default()).await.unwrap()), (0..1000).collect::<Vec<_>>());
}

/// If the disk of the log fails, a row that was confirmed is not lost all the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nothing_is_confirmed_that_the_log_does_not_have() {
    let lake = Lake::new();
    let client = lake.client(None).await;
    lake.table(&client).await;
    let node = lake.node("a", true, None).await;
    let mut producer = client.producer(TABLE, "feed", ProducerSettings::default()).await.unwrap();
    producer.write(&rows(0..100)).await.unwrap();
    // The next rows need a new file, and there is none to be had.
    producer.flush().await.unwrap();
    let own = std::fs::read_dir(lake.directory.join("a")).unwrap().next().unwrap().unwrap().path();
    let life = std::fs::read_dir(own).unwrap().next().unwrap().unwrap().path();
    std::fs::remove_dir_all(&life).unwrap();
    std::fs::write(&life, "no directory").unwrap();
    producer.write(&rows(100..200)).await.unwrap();
    let nodes = client.nodes().await.unwrap();
    let work = &nodes.values().next().unwrap().1.as_ref().unwrap().work;
    assert!(work.iter().any(|work| work.work == "log" && work.table == TABLE && work.failing_ms > 0), "{work:?}");
    // The producer and the node die together, so nobody else has them.
    drop(producer);
    drop(node);
    std::fs::remove_file(&life).unwrap();
    let _again = lake.node("a", true, None).await;
    assert_eq!(numbers(&client.read(TABLE, &Lookup::default()).await.unwrap()), (0..200).collect::<Vec<_>>());
}

/// What cannot be read of a log is kept, and the node starts with the rest.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_damaged_log_is_kept() {
    let lake = Lake::new();
    let client = lake.client(None).await;
    lake.table(&client).await;
    let node = lake.node("a", true, None).await;
    let mut producer = client.producer(TABLE, "feed", ProducerSettings::default()).await.unwrap();
    for part in 0..10 {
        producer.write(&rows(part * 100..(part + 1) * 100)).await.unwrap();
    }
    drop(producer);
    drop(node);
    let find = |directory: &std::path::Path| std::fs::read_dir(directory).unwrap().next().unwrap().unwrap().path();
    let own = find(&lake.directory.join("a"));
    let file = find(&find(&find(&own)));
    let mut data = std::fs::read(&file).unwrap();
    let middle = data.len() / 2;
    data[middle] ^= 1;
    std::fs::write(&file, data).unwrap();
    let _again = lake.node("a", true, None).await;
    let found = numbers(&client.read(TABLE, &Lookup::default()).await.unwrap());
    assert!(found.len() >= 300 && found.len() < 1000, "{}", found.len());
    assert_eq!(found, (0..found.len() as i64).collect::<Vec<_>>());
    let names = std::fs::read_dir(&own).unwrap().map(|entry| entry.unwrap().file_name().into_string().unwrap());
    assert!(names.into_iter().any(|name| name.starts_with("damaged-")));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn strangers_get_no_answer() {
    let lake = Lake::new();
    let store = open_store(&lake.url).await.unwrap();
    let admin = Rights::grant(&store, "nodes", Grant { admin: true, ..Grant::default() }).await.unwrap();
    let reader = Grant { read: vec!["market.*".into()], ..Grant::default() };
    let reader = Rights::grant(&store, "reader", reader).await.unwrap();
    let owner = lake.client(Some(admin.clone())).await;
    lake.table(&owner).await;
    let _node = lake.node("a", false, Some(admin)).await;
    owner.producer(TABLE, "feed", ProducerSettings::default()).await.unwrap().write(&rows(0..10)).await.unwrap();

    let guest = lake.client(Some(reader.clone())).await;
    assert_eq!(numbers(&guest.read(TABLE, &Lookup::default()).await.unwrap()), (0..10).collect::<Vec<_>>());
    let mut producer = guest.producer(TABLE, "other", ProducerSettings::default()).await.unwrap();
    assert!(matches!(producer.write(&rows(10..20)).await, Err(Error::Forbidden(_))));
    let unknown = lake.client(None).await;
    assert!(matches!(unknown.read(TABLE, &Lookup::default()).await, Err(Error::Forbidden(_))));

    // Who has the address but not the secret, or meets another certificate.
    let members = owner.nodes().await.unwrap();
    let endpoint = members.values().next().unwrap().0.endpoint.clone();
    let parts: Vec<&str> = endpoint.split('#').collect();
    assert_eq!(parts.len(), 3);
    let (zeros, network) = ("0".repeat(64), ticklake::TcpNetwork::new(Some(reader)));
    let ping = |endpoint: String| {
        let network = &network;
        async move { ask(network, &endpoint, Request::Ping { take_load: false }, Duration::from_secs(5)).await }
    };
    assert!(ping(endpoint.clone()).await.is_ok());
    for wrong in
        [format!("{}#{}#x", parts[0], parts[1]), format!("{}#{zeros}#{}", parts[0], parts[2]), parts[0].to_owned()]
    {
        assert!(matches!(ping(wrong).await, Err(Error::Unavailable(_))));
    }
    let names: BTreeSet<_> = members.keys().map(|name| name.to_string()).collect();
    assert_eq!(names, BTreeSet::from(["a".to_owned()]));
}
