//! Real nodes with real sockets and files, in one process: what the simulator cannot see.

#![allow(clippy::unwrap_used)]

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use async_trait::async_trait;
use bytes::Bytes;
use ticklake::core::{Component, Error, Rng, SeriesKey};
use ticklake::iceberg::iceberg::spec::{Datum, NestedField, PrimitiveType, Schema, Type};
use ticklake::node::{Client, ProducerSettings, Request, Start, Subscription, ask};
use ticklake::table::{Lookup, Selection, TableSpec};
use ticklake::{Grant, Identity, Listener, Result, Rights, Running, Serve, TcpNetwork, open_store, serve, share};
use ticklake_store::{Condition, Object, ObjectMeta, ObjectStore, SharedStore};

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

/// Many that follow a table, with all kinds of selections, while keys appear and others come and go: each has exactly the
/// rows that it wants, in their order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_follower_has_its_own_rows() {
    struct Follower {
        live: Subscription,
        wanted: Selection,
        since: i64,
        until: Option<i64>,
        found: Vec<i64>,
    }
    let lake = Lake::new();
    let client = lake.client(None).await;
    lake.table(&client).await;
    let node = lake.node("a", false, None).await;
    let mut feed = client.producer(TABLE, "feed", ProducerSettings::default()).await.unwrap();
    let mut rng = Rng::new(11);
    let names = ["SPX", "NDX", "VIX", "none"];
    let mut followers: Vec<Follower> = Vec::new();
    let mut sent = 0;
    for round in 0..60 {
        for _ in 0..rng.below(4) {
            let mut wanted = Selection::default();
            if rng.below(3) > 0 {
                let options = (0..rng.below(4)).map(|_| Component::from(rng.below(45) as i64));
                wanted.values.insert("option".into(), options.collect());
            }
            if rng.below(3) == 0 {
                let some = (0..1 + rng.below(2)).map(|_| Component::from(names[rng.below(4) as usize]));
                wanted.values.insert("underlying".into(), some.collect());
            }
            if rng.below(4) == 0 {
                wanted.from = Some((sent + rng.below(200) as i64) * 1000);
                wanted.until = wanted.from.map(|from| from + rng.below(300_000) as i64);
            }
            if rng.below(4) == 0
                && let Some(other) = followers.last()
            {
                wanted = other.wanted.clone(); // some want the same
            }
            let mut live = client.subscribe(TABLE, wanted.clone(), Start::default()).await.unwrap();
            assert!(live.next(Duration::from_millis(1)).await.unwrap().is_none());
            followers.push(Follower { live, wanted, since: sent, until: None, found: Vec::new() });
        }
        if round % 5 == 4
            && let Some(gone) = followers.iter_mut().filter(|follower| follower.until.is_none()).nth(1)
        {
            // What is on its way to it may be lost, so it takes everything first.
            while let Some(rows) = gone.live.next(Duration::from_millis(200)).await.unwrap() {
                gone.found.extend(in_order(&rows));
            }
            gone.until = Some(sent);
            let again = client.subscribe(TABLE, gone.wanted.clone(), Start::default()).await.unwrap();
            std::mem::replace(&mut gone.live, again).close().await.unwrap();
        }
        // The first batches have only some of the 40 options.
        let count = [1, 7, 90][rng.below(3) as usize];
        feed.write(&rows(sent..sent + count)).await.unwrap();
        feed.receive().await.unwrap();
        sent += count;
    }
    let all = rows(0..sent);
    let identity = ["underlying", "option"];
    let (one, two) = (all.column(0).as_string::<i32>(), all.column(1).as_primitive::<Int64Type>());
    let (mut had, mut none) = (0, 0);
    for follower in &mut followers {
        let Follower { live, wanted, since, until, found } = follower;
        let inside = |n: &i64| {
            let series = SeriesKey::new([one.value(*n as usize).into(), two.value(*n as usize).into()]).unwrap();
            let time = n * 1000;
            wanted.wants(&identity, &series)
                && wanted.from.is_none_or(|from| from <= time)
                && wanted.until.is_none_or(|end| time < end)
        };
        let expected: Vec<i64> = (*since..until.unwrap_or(sent)).filter(inside).collect();
        while until.is_none() && found.len() < expected.len() {
            let rows = live.next(Duration::from_secs(20)).await.unwrap().expect("more rows");
            found.extend(in_order(&rows));
        }
        assert_eq!(*found, expected, "{wanted:?} since {since}");
        (had, none) = (had + usize::from(!found.is_empty()), none + usize::from(found.is_empty()));
    }
    assert!(had > 20 && none > 3, "{had} had rows, and {none} had none");
    node.node.stop().await.unwrap();
}

fn in_order(rows: &RecordBatch) -> Vec<i64> {
    rows.column_by_name("n").unwrap().as_primitive::<Int64Type>().values().to_vec()
}

/// Counts what is asked of a store.
#[derive(Debug)]
struct Counted(SharedStore, AtomicUsize);

impl Counted {
    fn one(&self) -> &SharedStore {
        self.1.fetch_add(1, Relaxed);
        &self.0
    }
}

#[async_trait]
impl ObjectStore for Counted {
    async fn get(&self, key: &str) -> Result<Object> {
        self.one().get(key).await
    }
    async fn get_range(&self, key: &str, range: std::ops::Range<u64>) -> Result<Bytes> {
        self.one().get_range(key, range).await
    }
    async fn head(&self, key: &str) -> Result<ObjectMeta> {
        self.one().head(key).await
    }
    async fn put(&self, key: &str, data: Bytes, condition: Condition) -> Result<ObjectMeta> {
        self.one().put(key, data, condition).await
    }
    async fn put_parts(&self, key: &str, parts: Vec<Bytes>) -> Result<ObjectMeta> {
        self.one().put_parts(key, parts).await
    }
    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        self.one().list(prefix).await
    }
    async fn delete(&self, key: &str) -> Result<()> {
        self.one().delete(key).await
    }
}

/// Whoever follows a table asks the scheduler who is there, and the store only at first and when the scheduler is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_leaves_the_store_alone() {
    let lake = Lake::new();
    let client = lake.client(None).await;
    lake.table(&client).await;
    let a = lake.node("a", false, None).await;
    let store = Arc::new(Counted(open_store(&lake.url).await.unwrap(), AtomicUsize::new(0)));
    let follower = Client::new(share(store.clone(), &lake.url, None));
    let mut live = follower.subscribe(TABLE, Selection::default(), Start::default()).await.unwrap();
    assert!(live.next(Duration::from_secs(1)).await.unwrap().is_none());
    let before = store.1.load(Relaxed);
    assert!(live.next(Duration::from_secs(7)).await.unwrap().is_none());
    assert_eq!(store.1.load(Relaxed), before);

    // Another node comes, and then the scheduler dies: it hears of both.
    let b = lake.node("b", false, None).await;
    tokio::time::sleep(Duration::from_secs(4)).await; // it takes its keys
    drop(a);
    let mut feed = client.producer(TABLE, "feed", ProducerSettings::default()).await.unwrap();
    feed.write(&rows(0..400)).await.unwrap();
    feed.flush().await.unwrap();
    let mut found = Vec::new();
    while found.len() < 400 {
        found.extend(in_order(&live.next(Duration::from_secs(40)).await.unwrap().expect("more rows")));
    }
    found.sort_unstable();
    found.dedup();
    assert_eq!(found, (0..400).collect::<Vec<_>>());
    b.node.stop().await.unwrap();
}

/// A node with as many clients as it can have says so to the next one, and still answers the other nodes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_full_node_says_so() {
    let lake = Lake::new();
    let client = lake.client(None).await;
    lake.table(&client).await;
    let running = lake.node("a", false, None).await;
    let mut listener = Listener::bind("127.0.0.1:0", None, true).await.unwrap();
    listener.limit(Some(40)); // 16 are kept, and 4 of them are for the cluster
    let endpoint = listener.endpoint.clone();
    let serving = tokio::spawn(listener.serve(running.node.clone(), Arc::new(Rights::default())));
    let recent = || Request::Recent { table: TABLE.into(), selection: Selection::default(), last: false };
    let ping = || Request::Ping { take_load: false };
    let patience = Duration::from_secs(5);
    let mut clients: Vec<TcpNetwork> = (0..24).map(|_| TcpNetwork::new(None)).collect();
    for one in &clients {
        assert!(ask(one, &endpoint, recent(), patience).await.is_ok());
    }
    let next = TcpNetwork::new(None);
    assert!(ask(&next, &endpoint, ping(), patience).await.is_ok(), "a node may ask");
    let refused = ask(&next, &endpoint, recent(), patience).await.unwrap_err();
    assert!(refused.to_string().contains("as many clients"), "{refused}");
    // One goes, and there is room.
    clients.pop();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(ask(&next, &endpoint, recent(), patience).await.is_ok());
    serving.abort();
    running.node.stop().await.unwrap();
}
