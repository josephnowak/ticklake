//! Many programs that follow live rows of one node: what they cost it, and how late the rows come.
//!
//!     rust-mirrors case URL key=value ...      one line of JSON
//!     rust-mirrors node URL                    started by `case`, a process of its own on its own cores
//!     rust-mirrors delete s3://BUCKET/testing/ticklake-RUN
//!
//! | Key | |
//! |---|---|
//! | `count` | receivers |
//! | `want` | `all` rows, the `same` 10 keys, 10 keys of its `own`, half of the keys (`half`, others for each), or `none` that has rows |
//! | `connections` | how many connections they share. By default each has its own, as separate programs have |
//! | `rate`, `window` | rows per second of one producer, and the ms between its batches. A rate of 0: no producer |
//! | `seconds` | how long it is measured |
//! | `kill` | after so many seconds the node is killed, and started again at once |
//! | `stuck=1` | the receivers take their places and then never ask again |
//! | `files` | how many files and connections the node may have open |
//! | `soft` | the same, but it may raise this by itself up to `files` |
//!
//! A receiver is a subscription, which is what a mirror has on the node. It counts its rows, and at the end each one must have had
//! exactly those that were written for it.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant, SystemTime};

use arrow_array::cast::AsArray;
use arrow_array::types::TimestampMicrosecondType;
use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use async_trait::async_trait;
use bytes::Bytes;
use serde_json::json;
use ticklake::core::Rng;
use ticklake::iceberg::iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
use ticklake::node::{Client, ProducerSettings, Start};
use ticklake::table::{Selection, TableSpec};
use ticklake::{Result, Serve, open_store, serve, share};
use ticklake_store::{Condition, Object, ObjectMeta, ObjectStore, SharedStore};

const KEYS: u64 = 5_000;
/// Batches that are made before the clock starts, and sent again and again with new times.
const MADE: usize = 64;
/// Of the 4 cores with 2 threads each: two for the node, half of one for the producer, the rest for the receivers.
const NODE_CORES: &str = "0,4,1,5";
const PRODUCER_CORES: &[usize] = &[2];
const RECEIVER_CORES: &[usize] = &[6, 3, 7];

fn now() -> i64 {
    SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap().as_micros() as i64
}

/// Counts what the receivers ask of S3.
#[derive(Debug)]
struct Counted {
    inner: SharedStore,
    asked: Arc<AtomicU64>,
}

impl Counted {
    fn one(&self) -> &SharedStore {
        self.asked.fetch_add(1, Relaxed);
        &self.inner
    }
}

#[async_trait]
impl ObjectStore for Counted {
    async fn get(&self, key: &str) -> Result<Object> {
        self.one().get(key).await
    }
    async fn get_range(&self, key: &str, range: Range<u64>) -> Result<Bytes> {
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

/// How late rows were, in steps of 5%.
#[derive(Debug)]
struct Ages(Vec<AtomicU64>);

impl Ages {
    fn new() -> Self {
        Self((0..500).map(|_| AtomicU64::new(0)).collect())
    }

    fn add(&self, age: i64) {
        let at = ((age.max(1) as f64).ln() / 1.05f64.ln()) as usize;
        self.0[at.min(499)].fetch_add(1, Relaxed);
    }

    fn quantiles(&self) -> serde_json::Value {
        let counts: Vec<u64> = self.0.iter().map(|count| count.load(Relaxed)).collect();
        let all: u64 = counts.iter().sum();
        if all == 0 {
            return json!(null);
        }
        let at = |part: f64| {
            let mut left = (all as f64 * part).ceil() as u64;
            let found = counts.iter().position(|&count| {
                let last = left <= count;
                left = left.saturating_sub(count);
                last
            });
            round(1.05f64.powf(found.unwrap_or(499) as f64 + 0.5) / 1e3)
        };
        json!([at(0.5), at(0.99), at(1.0)])
    }
}

fn round(value: f64) -> f64 {
    let scale = if value.abs() < 1.0 { 1e3 } else { 1e2 };
    (value * scale).round() / scale
}

/// What a process uses: CPU in seconds, and memory in MB.
fn cpu(pid: u32) -> f64 {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
    let fields: Vec<&str> = stat.rsplit(") ").next().unwrap().split(' ').collect();
    (fields[11].parse::<f64>().unwrap() + fields[12].parse::<f64>().unwrap()) / 100.0
}

fn memory(pid: u32, what: &str) -> f64 {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
    let line = status.lines().find(|line| line.starts_with(what)).unwrap();
    line.split_whitespace().nth(1).unwrap().parse::<f64>().unwrap() / 1024.0
}

fn open_files(pid: u32) -> usize {
    std::fs::read_dir(format!("/proc/{pid}/fd")).map_or(0, Iterator::count)
}

fn runtime(cores: &'static [usize]) -> tokio::runtime::Runtime {
    let pin = move || {
        // SAFETY: a set of CPUs is plain data, and it is of this thread.
        unsafe {
            let mut set: libc::cpu_set_t = std::mem::zeroed();
            cores.iter().for_each(|&core| libc::CPU_SET(core, &mut set));
            assert_eq!(libc::sched_setaffinity(0, size_of::<libc::cpu_set_t>(), &set), 0);
        }
    };
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.worker_threads(cores.len()).on_thread_start(pin).enable_all().build().unwrap()
}

struct Case(BTreeMap<String, String>);

impl Case {
    fn number(&self, name: &str, default: u64) -> u64 {
        self.0.get(name).map_or(default, |text| text.parse().unwrap())
    }
}

/// A node that dies with this process.
struct NodeProcess(Child);

impl NodeProcess {
    fn start(url: &str, files: u64, soft: u64) -> Self {
        let own = std::env::current_exe().unwrap();
        let script =
            format!("ulimit -n {files}; ulimit -Sn {soft}; exec taskset -c {NODE_CORES} {} node {url}", own.display());
        let mut child = Command::new("sh").args(["-c", &script]).stdout(Stdio::piped()).spawn().unwrap();
        let mut line = String::new();
        std::io::BufRead::read_line(&mut std::io::BufReader::new(child.stdout.take().unwrap()), &mut line).unwrap();
        assert_eq!(line, "ready\n", "the node did not start");
        Self(child)
    }

    fn pid(&self) -> u32 {
        self.0.id()
    }
}

impl Drop for NodeProcess {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn node(url: &str) {
    let mut settings = Serve::new("a");
    // The usual settings, with a log on the disk and TLS.
    settings.bind = "127.0.0.1:0".into();
    let shared = share(open_store(url).await.unwrap(), url, None);
    let running = serve(shared, settings).await.unwrap();
    running.ready(Duration::from_secs(120)).await.unwrap();
    println!("ready");
    std::future::pending::<()>().await;
}

fn batches(rows: usize) -> Vec<(RecordBatch, Vec<i64>)> {
    let rng = &mut Rng::new(1);
    let one = |_| {
        let keys: Vec<i64> = (0..rows).map(|_| rng.below(KEYS) as i64).collect();
        let prices: Vec<f64> = (0..rows).map(|_| rng.below(100_000) as f64 / 100.0).collect();
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("underlying", Arc::new(StringArray::from_iter_values(keys.iter().map(|key| format!("U{}", key % 97))))),
            ("option_id", Arc::new(Int64Array::from(keys.clone()))),
            ("time", Arc::new(TimestampMicrosecondArray::from(vec![0; rows]))),
            ("price", Arc::new(Float64Array::from(prices.clone()))),
            ("size", Arc::new(Float64Array::from(prices))),
        ];
        (RecordBatch::try_from_iter(columns).unwrap(), keys)
    };
    (0..MADE).map(one).collect()
}

fn at_time(batch: &RecordBatch, time: i64) -> RecordBatch {
    let mut columns = batch.columns().to_vec();
    columns[2] = Arc::new(TimestampMicrosecondArray::from(vec![time; batch.num_rows()]));
    RecordBatch::try_new(batch.schema(), columns).unwrap()
}

fn keys_of(want: &str, receiver: u64) -> Option<BTreeSet<i64>> {
    let rng = &mut Rng::new(1_000 + receiver);
    let mut some = |count: usize| {
        let mut found = BTreeSet::new();
        while found.len() < count {
            found.insert(rng.below(KEYS) as i64);
        }
        found
    };
    match want {
        "all" => None,
        "same" => Some((0..10).map(|key| key * 7).collect()),
        "own" => Some(some(10)),
        "half" => Some(some(KEYS as usize / 2)),
        "none" => Some([1_000_000 + receiver as i64].into()),
        _ => panic!("all, same, own, half or none"),
    }
}

/// What one receiver had.
#[derive(Debug, Default)]
struct Had {
    rows: AtomicU64,
    /// When rows came last, and the longest time without any. Both in microseconds.
    last: AtomicI64,
    silence: AtomicI64,
    /// When it had rows again that were written after the node was killed.
    back: AtomicI64,
}

fn case(url: &str, case: &Case) {
    let count = case.number("count", 1);
    let want = case.0.get("want").map_or("all", String::as_str).to_owned();
    let (rate, window) = (case.number("rate", 100_000), case.number("window", 10));
    let (seconds, kill) = (case.number("seconds", 20), case.number("kill", 0));
    let (files, stuck) = (case.number("files", 1 << 20), case.number("stuck", 0) == 1);
    let connections = case.number("connections", count).max(1);
    let soft = case.number("soft", files);

    let mut process = NodeProcess::start(url, files, soft);
    let receiving = runtime(RECEIVER_CORES);
    let producing = runtime(PRODUCER_CORES);
    let table = format!("bench.t{}", now());

    let (store, asked) = receiving.block_on(async {
        let store = open_store(url).await.unwrap();
        let client = Client::new(share(store.clone(), url, None));
        let field = |id, name: &str, kind| Arc::new(NestedField::required(id, name, Type::Primitive(kind)));
        let fields = vec![
            field(1, "underlying", PrimitiveType::String),
            field(2, "option_id", PrimitiveType::Long),
            field(3, "time", PrimitiveType::Timestamp),
            field(4, "price", PrimitiveType::Double),
            field(5, "size", PrimitiveType::Double),
        ];
        let schema = Schema::builder().with_fields(fields).build().unwrap();
        let spec = TableSpec::new(&["option_id"], &["underlying"], Some("time"));
        client.create_table(&table, &spec, schema).await.unwrap();
        let asked = Arc::new(AtomicU64::new(0));
        (Arc::new(Counted { inner: store, asked: asked.clone() }) as SharedStore, asked)
    });

    // The producer writes all keys once, so that the node knows them.
    let rows = (rate * window / 1_000).max(1) as usize;
    let made = batches(rows);
    let mut feed = producing.block_on(async {
        let client = Client::new(share(open_store(url).await.unwrap(), url, None));
        let mut feed = client.producer(&table, "p", ProducerSettings::default()).await.unwrap();
        let keys: Vec<i64> = (0..KEYS as i64).collect();
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("underlying", Arc::new(StringArray::from_iter_values(keys.iter().map(|key| format!("U{}", key % 97))))),
            ("option_id", Arc::new(Int64Array::from(keys.clone()))),
            ("time", Arc::new(TimestampMicrosecondArray::from(vec![now(); KEYS as usize]))),
            ("price", Arc::new(Float64Array::from(vec![1.0; KEYS as usize]))),
            ("size", Arc::new(Float64Array::from(vec![1.0; KEYS as usize]))),
        ];
        feed.write(&RecordBatch::try_from_iter(columns).unwrap()).await.unwrap();
        feed.flush().await.unwrap();
        feed
    });
    let alone = memory(process.pid(), "VmRSS");

    // Everybody comes at once.
    let ages = Arc::new(Ages::new());
    let killed = Arc::new(AtomicI64::new(i64::MAX));
    let has: Vec<Arc<Had>> = (0..count).map(|_| Arc::default()).collect();
    let failed = Arc::new(AtomicU64::new(0));
    let ended = Arc::new(AtomicBool::new(false));
    let shares: Vec<_> = (0..connections).map(|_| share(store.clone(), url, None)).collect();
    let begun = Instant::now();
    let (there, watches) = receiving.block_on(async {
        let mut taking = tokio::task::JoinSet::new();
        for receiver in 0..count {
            let (table, want) = (table.clone(), want.clone());
            let shared = shares[(receiver % connections) as usize].clone();
            taking.spawn(async move {
                let mut selection = Selection::default();
                if let Some(keys) = keys_of(&want, receiver) {
                    selection.values.insert("option_id".into(), keys.into_iter().map(Into::into).collect());
                }
                loop {
                    let live = Client::new(shared.clone()).subscribe(&table, selection.clone(), Start::default()).await;
                    let Ok(mut live) = live else {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        continue;
                    };
                    // This takes the place.
                    if live.next(Duration::from_millis(1)).await.is_ok() {
                        return (receiver, live);
                    }
                }
            });
        }
        let mut there = Vec::new();
        let mut watches = Vec::new();
        let late = tokio::time::sleep(Duration::from_secs(120));
        tokio::pin!(late);
        while there.len() < count as usize {
            let (receiver, mut live) = tokio::select! {
                Some(done) = taking.join_next() => done.unwrap(),
                () = &mut late => break,
            };
            there.push(begun.elapsed().as_secs_f64());
            let (had, ages, failed) = (has[receiver as usize].clone(), ages.clone(), failed.clone());
            let (killed, ended) = (killed.clone(), ended.clone());
            watches.push(tokio::spawn(async move {
                if stuck {
                    std::future::pending::<()>().await;
                }
                loop {
                    match live.next(Duration::from_secs(1)).await {
                        Ok(Some(rows)) => {
                            let times = rows.column_by_name("time").unwrap().as_primitive::<TimestampMicrosecondType>();
                            let (now, first) = (now(), times.value(0));
                            ages.add(now - first);
                            had.rows.fetch_add(rows.num_rows() as u64, Relaxed);
                            let last = had.last.swap(now, Relaxed);
                            if last > 0 && !ended.load(Relaxed) {
                                had.silence.fetch_max(now - last, Relaxed);
                            }
                            if first > killed.load(Relaxed) && had.back.load(Relaxed) == 0 {
                                had.back.store(now, Relaxed);
                            }
                        }
                        Ok(None) => {}
                        Err(_) => {
                            failed.fetch_add(1, Relaxed);
                            tokio::time::sleep(Duration::from_millis(200)).await;
                        }
                    }
                }
            }));
        }
        (there, watches)
    });
    std::thread::sleep(Duration::from_secs(3));
    let connected = [memory(process.pid(), "VmRSS"), open_files(process.pid()) as f64];

    let begun = Instant::now();
    let (used, own, requests) = (cpu(process.pid()), cpu(std::process::id()), asked.load(Relaxed));
    let (sent, accepted) = (Arc::new(AtomicU64::new(0)), Arc::new(Ages::new()));
    let writing = (rate > 0).then(|| {
        let (sent, accepted) = (sent.clone(), accepted.clone());
        let made: Vec<RecordBatch> = made.iter().map(|(batch, _)| batch.clone()).collect();
        producing.spawn(async move {
            let start = now();
            for number in 0..(seconds * 1_000 / window) {
                let end = start + (number as i64 + 1) * window as i64 * 1_000;
                tokio::task::block_in_place(|| std::thread::sleep(Duration::from_micros((end - now()).max(0) as u64)));
                // A producer that is late says so in its rows: their time is when they should have been sent.
                feed.write(&at_time(&made[number as usize % MADE], end)).await.unwrap();
                accepted.add(now() - end);
                sent.fetch_add(1, Relaxed);
            }
            let sending = now() - start;
            feed.receive().await.unwrap();
            feed.flush().await.unwrap();
            sending
        })
    });

    let mut most = 0f64;
    let mut before = None;
    while begun.elapsed() < Duration::from_secs(seconds) {
        std::thread::sleep(Duration::from_millis(250));
        most = most.max(memory(process.pid(), "VmRSS"));
        if kill > 0 && before.is_none() && begun.elapsed() >= Duration::from_secs(kill) {
            before = Some(cpu(process.pid()) - used);
            killed.store(now(), Relaxed);
            drop(process);
            process = NodeProcess::start(url, files, soft);
        }
    }
    let took = begun.elapsed().as_secs_f64();
    let node_cpu = if kill > 0 { cpu(process.pid()) + before.unwrap_or(0.0) } else { cpu(process.pid()) - used };
    let own_cpu = cpu(std::process::id()) - own;
    let requests = asked.load(Relaxed) - requests;
    let sending = writing.map(|writing| producing.block_on(writing).unwrap());
    ended.store(true, Relaxed);

    // Whoever is behind may catch up. Then everybody must have exactly what was written for them.
    let sent = sent.load(Relaxed);
    let mut by_key = vec![0u64; KEYS as usize];
    for number in 0..sent {
        made[number as usize % MADE].1.iter().for_each(|&key| by_key[key as usize] += 1);
    }
    let expected: Vec<u64> = (0..count)
        .map(|receiver| match keys_of(&want, receiver) {
            None => by_key.iter().sum(),
            Some(keys) => keys.iter().filter_map(|&key| by_key.get(key as usize)).sum(),
        })
        .collect();
    let wrong = || {
        let pairs = || has.iter().zip(&expected);
        let less = pairs().filter(|(had, expected)| had.rows.load(Relaxed) < **expected).count();
        let more = pairs().filter(|(had, expected)| had.rows.load(Relaxed) > **expected).count();
        (less, more)
    };
    let waiting = Instant::now();
    while !stuck && wrong().0 > 0 && waiting.elapsed() < Duration::from_secs(60) {
        std::thread::sleep(Duration::from_millis(100));
    }
    let (less, more) = wrong();
    watches.iter().for_each(|watch| watch.abort());

    let mut backs: Vec<f64> = has
        .iter()
        .map(|had| had.back.load(Relaxed))
        .filter(|&back| back > 0)
        .map(|back| (back - killed.load(Relaxed)) as f64 / 1e6)
        .collect();
    backs.sort_by(f64::total_cmp);
    let mut silences: Vec<i64> = has.iter().map(|had| had.silence.load(Relaxed)).collect();
    silences.sort_unstable();
    let bytes = expected.iter().sum::<u64>() as f64 * 41.0;
    let mut said = json!({
        "case": case.0,
        "all_there_s": there.last().map(|&last| round(last)), "there": there.len(),
        "node_cores": round(node_cpu / took), "client_cores": round(own_cpu / took),
        "node_mb": {"alone": round(alone), "connected": round(connected[0]), "most": round(most)},
        "node_files": connected[1],
        "sent_mb_s": round(bytes / 1e6 / seconds as f64),
        "late_ms_p50_p99_max": ages.quantiles(), "accepted_ms_p50_p99_max": accepted.quantiles(),
        "producer_took_s": sending.map(|sending| round(sending as f64 / 1e6)),
        "s3_requests_per_s": round(requests as f64 / took),
        "receivers_with_less": less, "with_more": more, "errors": failed.load(Relaxed),
        "longest_silence_s": silences.last().map(|&one| round(one as f64 / 1e6)),
    });
    if kill > 0 {
        said["back_s_first_middle_last"] = json!(backs.first().map(|first| [
            round(*first),
            round(backs[backs.len() / 2]),
            round(*backs.last().unwrap())
        ]));
        said["back"] = json!(backs.len());
    }
    println!("{said}");
    drop(process);
    std::process::exit(0);
}

/// Delete what a run has left on S3.
async fn delete(url: &str) {
    assert!(url.contains("/testing/ticklake-"), "only runs of this benchmark are deleted");
    let store = open_store(url).await.unwrap();
    for _ in 0..5 {
        let found = store.list("").await.unwrap();
        for part in found.chunks(64) {
            let mut work = tokio::task::JoinSet::new();
            for object in part {
                let (store, key) = (store.clone(), object.key.clone());
                work.spawn(async move { store.delete(&key).await });
            }
            work.join_all().await.into_iter().for_each(|done| done.unwrap());
        }
        if found.is_empty() {
            break;
        }
    }
    println!("{} objects left", store.list("").await.unwrap().len());
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let run = || tokio::runtime::Runtime::new().unwrap();
    match (args[0].as_str(), &args[1]) {
        ("node", url) => run().block_on(node(url)),
        ("delete", url) => run().block_on(delete(url)),
        ("case", url) => {
            let pairs = args[2..].iter().map(|pair| pair.split_once('=').expect("key=value"));
            case(url, &Case(pairs.map(|(key, value)| (key.into(), value.into())).collect()));
        }
        _ => panic!("case, node or delete"),
    }
}
