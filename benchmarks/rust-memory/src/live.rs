//! All at once, as in a node: producers send, segments go to S3 while more rows come, and somebody reads.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Condvar, LazyLock, Mutex, RwLock};
use std::time::{Duration, Instant};

use arrow_array::cast::AsArray;
use arrow_array::types::TimestampMicrosecondType;
use arrow_array::{Float64Array, RecordBatch, TimestampMicrosecondArray};
use bytes::Bytes;
use ticklake::core::Rng;
use ticklake::node::{Client, ProducerSettings, decode_batches, encode_batches};
use ticklake::table::Selection;
use ticklake::{Serve, open_store, serve, share};
use ticklake_store::Condition;

use crate::durable::{Place, place, wipe};
use crate::layouts::{Input, Keys, Layout, layout};
use crate::{START, known, name, quantile, quotes};

fn setting(name: &str, usual: usize) -> usize {
    std::env::var(name).map_or(usual, |value| value.parse().unwrap())
}

pub static KEYS: LazyLock<usize> = LazyLock::new(|| setting("KEYS", 5_000));
/// How many values the column has by which keys are clustered. There is none if it is 0.
pub static CLUSTERS: LazyLock<usize> = LazyLock::new(|| setting("CLUSTERS", 0));
/// Of a thousand rows, how many have a time from before those that came already.
pub static LATE: LazyLock<usize> = LazyLock::new(|| setting("LATE", 0));
pub static PRODUCERS: LazyLock<usize> = LazyLock::new(|| setting("PRODUCERS", 4));
/// About the 64 MiB at which a node publishes.
const SEGMENT: usize = 1_200_000;
/// Rows that are not durable. Producers wait when there are more, as they do at the limit of a node.
const MOST: usize = 10_000_000;
const SENDING: Duration = Duration::from_secs(12);
/// All producers together, if they do not send as fast as they can.
const PACE: f64 = 1_000_000.0;

pub const WAYS: [&str; 8] =
    ["batches", "batches+join", "batches+sort", "one", "keys/column", "keys/row", "keys/row/16", "node"];

/// What the producers send, as it comes from the network. The keys come again and again, each time later and with other
/// values: the same ones would make a large file tiny, and its compression and upload would cost nothing.
pub struct Frames {
    producer: u64,
    frames: Vec<Bytes>,
    span: i64,
    batch: usize,
}

impl Frames {
    pub fn new(producer: usize, batch: usize) -> Self {
        let rng = &mut Rng::new(31 + producer as u64);
        let count = 400_000 / batch;
        let frame = |at: usize| {
            // Not at midnight: rows that are late would be of the day before, which is another partition.
            let first = START + 3_600_000_000 + (at * batch) as i64;
            let rows = quotes(rng, *KEYS / *PRODUCERS, batch, first, |key| key * *PRODUCERS + producer);
            Bytes::copy_from_slice(&encode_batches(&[rows]).unwrap())
        };
        Self { producer: producer as u64, frames: (0..count).map(frame).collect(), span: (count * batch) as i64, batch }
    }

    pub fn get(&self, at: usize) -> RecordBatch {
        let rows = decode_batches(self.frames[at % self.frames.len()].clone()).unwrap().remove(0);
        let later = (at / self.frames.len()) as i64 * self.span;
        let times = rows.column(1).as_primitive::<TimestampMicrosecondType>();
        let mut times: Vec<i64> = times.values().iter().map(|time| time + later).collect();
        let mut columns = rows.columns().to_vec();
        // Prices in cents, the ask a little above the bid, and whole sizes.
        let first = (at * self.batch) as u64 + (self.producer << 48);
        let (mut bid, mut ask) = (Vec::with_capacity(self.batch), Vec::with_capacity(self.batch));
        let (mut bid_size, mut ask_size) = (Vec::with_capacity(self.batch), Vec::with_capacity(self.batch));
        for row in first..first + self.batch as u64 {
            let some = mixed(row);
            if (some % 1_000) < *LATE as u64 {
                times[(row - first) as usize] -= (some >> 56) as i64 * 100;
            }
            let cents = (some & 0xffff_ffff) * 100_000 >> 32;
            bid.push(cents as f64 / 100.0);
            ask.push((cents + 1 + (some >> 32 & 15)) as f64 / 100.0);
            bid_size.push((1 + (some >> 36 & 1023)) as f64);
            ask_size.push((1 + (some >> 46 & 1023)) as f64);
        }
        columns[1] = Arc::new(TimestampMicrosecondArray::from(times));
        for (column, values) in columns[2..].iter_mut().zip([bid, ask, bid_size, ask_size]) {
            *column = Arc::new(Float64Array::from(values));
        }
        RecordBatch::try_new(rows.schema(), columns).unwrap()
    }
}

/// A number that looks random (splitmix64).
fn mixed(number: u64) -> u64 {
    let mut some = number.wrapping_add(1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    some = (some ^ some >> 30).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    some = (some ^ some >> 27).wrapping_mul(0x94D0_49BB_1331_11EB);
    some ^ some >> 31
}

/// When a producer may send its next batch.
pub struct Pace {
    begun: Instant,
    each: Option<Duration>,
}

impl Pace {
    pub fn new(is_paced: bool, batch: usize) -> Self {
        let each = Duration::from_secs_f64((batch * *PRODUCERS) as f64 / PACE);
        Self { begun: Instant::now(), each: is_paced.then_some(each) }
    }

    pub fn wait(&self, at: usize) -> Duration {
        let due = self.each.map(|each| self.begun + each * at as u32);
        due.map_or(Duration::ZERO, |due| due.saturating_duration_since(Instant::now()))
    }
}

struct Part {
    rows: AtomicUsize,
    layout: Arc<dyn Layout>,
}

struct Memory {
    active: Arc<Part>,
    going: VecDeque<Arc<Part>>,
}

/// The processor time and the memory of this process.
pub fn used() -> (f64, f64) {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap();
    let fields: Vec<f64> = stat.rsplit(')').next().unwrap().split(' ').filter_map(|field| field.parse().ok()).collect();
    let pages = std::fs::read_to_string("/proc/self/statm").unwrap();
    // The state of the process is a letter, so these are the 14th and 15th of the file.
    ((fields[10] + fields[11]) / 100.0, pages.split(' ').nth(1).unwrap().parse::<f64>().unwrap() * 4096.0 / 1e6)
}

/// The largest memory until it is told to stop.
pub fn watch(done: Arc<AtomicBool>) -> std::thread::JoinHandle<f64> {
    let before = used().1;
    std::thread::spawn(move || {
        let mut most: f64 = 0.0;
        while !done.load(Relaxed) {
            most = most.max(used().1);
            std::thread::sleep(Duration::from_millis(20));
        }
        most - before
    })
}

struct Result {
    rows: usize,
    sending: f64,
    durable: f64,
    cpu: f64,
    memory_mb: f64,
    write_us: Vec<f64>,
    key_us: Vec<f64>,
    last_us: Vec<f64>,
    save_ms: Vec<f64>,
}

pub async fn run(url: &str, way: &str, batch: usize, together: usize, is_paced: bool) {
    let frames: Vec<Arc<Frames>> = (0..*PRODUCERS).map(|producer| Arc::new(Frames::new(producer, batch))).collect();
    let mut found = if way == "node" {
        node(url, frames, is_paced).await
    } else {
        let place = Arc::new(place(url).await);
        let way = way.to_owned();
        let runtime = tokio::runtime::Handle::current();
        tokio::task::spawn_blocking(move || model(&runtime, place, &way, frames, together, is_paced)).await.unwrap()
    };
    let mut at = |values: &str, share: f64| {
        let values = match values {
            "write" => &mut found.write_us,
            "key" => &mut found.key_us,
            "last" => &mut found.last_us,
            _ => &mut found.save_ms,
        };
        if values.is_empty() { String::from("null") } else { format!("{:.1}", quantile(values, share)) }
    };
    let times = format!(
        "\"write_us\": {}, \"write_p99_us\": {}, \"key_us\": {}, \"key_p99_us\": {}, \"last100_us\": {}, \"last100_p99_us\": {}, \
         \"save_ms\": {}, \"save_max_ms\": {}",
        at("write", 0.5),
        at("write", 0.99),
        at("key", 0.5),
        at("key", 0.99),
        at("last", 0.5),
        at("last", 0.99),
        at("save", 0.5),
        at("save", 1.0)
    );
    println!(
        "{{\"mode\": \"live\", \"way\": \"{way}\", \"batch\": {batch}, \"segments_at_once\": {together}, \"paced\": {is_paced}, \
         \"accepted_m_s\": {:.2}, \"durable_m_s\": {:.2}, \"cpu_s_per_m_rows\": {:.3}, \"memory_mb\": {:.0}, {times}}}",
        found.rows as f64 / found.sending / 1e6,
        found.rows as f64 / found.durable / 1e6,
        found.cpu / (found.rows as f64 / 1e6),
        found.memory_mb
    );
    wipe(url).await;
}

fn model(
    runtime: &tokio::runtime::Handle,
    place: Arc<Place>,
    way: &str,
    frames: Vec<Arc<Frames>>,
    together: usize,
    is_paced: bool,
) -> Result {
    let (index, names): (_, Keys) = known(*KEYS);
    let index = Mutex::new(index);
    let part = || Arc::new(Part { rows: AtomicUsize::new(0), layout: layout(way, &names) });
    let memory = RwLock::new(Memory { active: part(), going: VecDeque::new() });
    // Rows that are not durable, and whether somebody may go on.
    let held = (Mutex::new(0usize), Condvar::new());
    let (sealed, mut segments) = tokio::sync::mpsc::unbounded_channel::<(Arc<Part>, Instant)>();
    let is_over = AtomicBool::new(false);
    let done = Arc::new(AtomicBool::new(false));
    let watcher = watch(done.clone());
    let (cpu, begun) = (used().0, Instant::now());
    let seal = |memory: &mut Memory| {
        let full = std::mem::replace(&mut memory.active, part());
        memory.going.push_back(full.clone());
        let _ = sealed.send((full, Instant::now()));
    };
    let mut result = std::thread::scope(|scope| {
        let (memory, held, index, is_over, seal) = (&memory, &held, &index, &is_over, &seal);
        let writing: Vec<_> = frames
            .iter()
            .map(|frames| {
                scope.spawn(move || {
                    let (mut times, mut at) = (Vec::new(), 0);
                    let pace = Pace::new(is_paced, frames.batch);
                    while begun.elapsed() < SENDING {
                        std::thread::sleep(pace.wait(at));
                        let started = Instant::now();
                        let rows = frames.get(at);
                        at += 1;
                        {
                            let mut waiting = held.0.lock().unwrap();
                            while *waiting > MOST {
                                waiting = held.1.wait(waiting).unwrap();
                            }
                            *waiting += frames.batch;
                        }
                        let ids = Arc::new(index.lock().unwrap().number(&rows).unwrap().ids);
                        let is_full = {
                            let memory = memory.read().unwrap();
                            memory.active.layout.append(Input { rows, ids });
                            memory.active.rows.fetch_add(frames.batch, Relaxed) + frames.batch >= SEGMENT
                        };
                        if is_full {
                            let mut memory = memory.write().unwrap();
                            if memory.active.rows.load(Relaxed) >= SEGMENT {
                                seal(&mut memory);
                            }
                        }
                        times.push(started.elapsed().as_secs_f64() * 1e6);
                    }
                    (at * frames.batch, times)
                })
            })
            .collect();
        let reading = scope.spawn(move || {
            let (mut keys, mut lasts, rng) = (Vec::new(), Vec::new(), &mut Rng::new(5));
            while !is_over.load(Relaxed) {
                let parts: Vec<Arc<Part>> = {
                    let memory = memory.read().unwrap();
                    memory.going.iter().chain([&memory.active]).cloned().collect()
                };
                let id = rng.below(*KEYS as u64) as u32;
                let started = Instant::now();
                parts.iter().for_each(|part| drop(std::hint::black_box(part.layout.of_key(id, i64::MIN))));
                keys.push(started.elapsed().as_secs_f64() * 1e6);
                let ids: Vec<u32> = (0..100).map(|_| rng.below(*KEYS as u64) as u32).collect();
                let started = Instant::now();
                parts.iter().for_each(|part| drop(std::hint::black_box(part.layout.last(&ids))));
                lasts.push(started.elapsed().as_secs_f64() * 1e6);
                drop(parts);
                std::thread::sleep(Duration::from_millis(5));
            }
            (keys, lasts)
        });
        let saving = scope.spawn(move || {
            let (mut times, mut saved) = (Vec::new(), 0);
            let mut on_way = VecDeque::new();
            let mut is_open = true;
            while is_open || !on_way.is_empty() {
                while is_open && on_way.len() < together {
                    let next = if on_way.is_empty() {
                        segments.blocking_recv().ok_or(())
                    } else {
                        match segments.try_recv() {
                            Ok(next) => Ok(next),
                            Err(tokio::sync::mpsc::error::TryRecvError::Empty) => break,
                            Err(_) => Err(()),
                        }
                    };
                    let Ok((part, since)) = next else { panic!("the producers are gone") };
                    if part.rows.load(Relaxed) == 0 {
                        is_open = false;
                        break;
                    }
                    let place = place.clone();
                    on_way.push_back((
                        runtime.spawn(async move {
                            let rows = tokio::task::spawn_blocking(move || part.layout.rows()).await.unwrap();
                            assert!(!place.table.prepare(&rows, true).await.unwrap().is_empty());
                            rows.num_rows()
                        }),
                        since,
                    ));
                }
                // In their order: what is durable has no gap.
                let Some((job, since)) = on_way.pop_front() else { continue };
                let rows = runtime.block_on(async {
                    let rows = job.await.unwrap();
                    let body = Bytes::from(vec![b' '; 4096]);
                    place.store.put("manifest", body, Condition::Always).await.unwrap();
                    rows
                });
                times.push(since.elapsed().as_secs_f64() * 1e3);
                saved += rows;
                let gone = memory.write().unwrap().going.pop_front();
                drop(gone);
                *held.0.lock().unwrap() -= rows;
                held.1.notify_all();
            }
            (saved, times)
        });
        let mut result = Result {
            rows: 0,
            sending: 0.0,
            durable: 0.0,
            cpu: 0.0,
            memory_mb: 0.0,
            write_us: Vec::new(),
            key_us: Vec::new(),
            last_us: Vec::new(),
            save_ms: Vec::new(),
        };
        for writer in writing {
            let (rows, times) = writer.join().unwrap();
            result.rows += rows;
            result.write_us.extend(times);
        }
        result.sending = begun.elapsed().as_secs_f64();
        is_over.store(true, Relaxed);
        (result.key_us, result.last_us) = reading.join().unwrap();
        seal(&mut memory.write().unwrap());
        // An empty one says that nothing more comes.
        let _ = sealed.send((part(), Instant::now()));
        let (saved, times) = saving.join().unwrap();
        assert_eq!(saved, result.rows, "all rows that were accepted are durable");
        result.durable = begun.elapsed().as_secs_f64();
        result.save_ms = times;
        result
    });
    done.store(true, Relaxed);
    result.memory_mb = watcher.join().unwrap();
    result.cpu = used().0 - cpu;
    result
}

async fn node(url: &str, frames: Vec<Arc<Frames>>, is_paced: bool) -> Result {
    let table = place(url).await;
    let mut settings = Serve::new("a");
    // The others have no log either.
    settings.log = None;
    let node = serve(share(open_store(url).await.unwrap(), url, None), settings).await.unwrap();
    node.ready(Duration::from_secs(60)).await.unwrap();
    let client = Client::new(share(open_store(url).await.unwrap(), url, None));
    let mut feeds = Vec::new();
    for (producer, frames) in frames.iter().enumerate() {
        let settings = ProducerSettings { ahead: if is_paced { 0 } else { 256 }, ..ProducerSettings::default() };
        let mut feed = client.producer("market.quotes", &format!("feed-{producer}"), settings).await.unwrap();
        // All keys first: new ones are commits, which are not the question here.
        let own = *KEYS / *PRODUCERS;
        let all: Vec<_> =
            (0..own).map(|key| quotes(&mut Rng::new(1), 1, 1, START - 1, |_| key * *PRODUCERS + producer)).collect();
        feed.write(&arrow_select::concat::concat_batches(&all[0].schema(), &all).unwrap()).await.unwrap();
        feed.flush().await.unwrap();
        feeds.push((feed, frames.clone()));
    }
    let done = Arc::new(AtomicBool::new(false));
    let watcher = watch(done.clone());
    let (cpu, begun) = (used().0, Instant::now());
    let writing: Vec<_> = feeds
        .into_iter()
        .map(|(mut feed, frames)| {
            tokio::spawn(async move {
                let (mut times, mut at) = (Vec::new(), 0);
                let pace = Pace::new(is_paced, frames.batch);
                while begun.elapsed() < SENDING {
                    let wait = pace.wait(at);
                    if !wait.is_zero() {
                        tokio::time::sleep(wait).await;
                    }
                    let started = Instant::now();
                    feed.write(&frames.get(at)).await.unwrap();
                    at += 1;
                    times.push(started.elapsed().as_secs_f64() * 1e6);
                }
                feed.receive().await.unwrap();
                let sending = begun.elapsed().as_secs_f64();
                feed.flush().await.unwrap();
                (at * frames.batch, times, sending)
            })
        })
        .collect();
    let is_over = Arc::new(AtomicBool::new(false));
    let reading = tokio::spawn({
        let is_over = is_over.clone();
        async move {
            let (mut keys, mut lasts, mut rng) = (Vec::new(), Vec::new(), Rng::new(5));
            let mut some = |count: usize| {
                let own: BTreeSet<_> =
                    (0..count).map(|_| name(rng.below(*KEYS as u64) as usize).as_str().into()).collect();
                Selection { values: BTreeMap::from([("symbol".to_owned(), own)]), ..Selection::default() }
            };
            while !is_over.load(Relaxed) && begun.elapsed() < SENDING {
                let (one, many) = (some(1), some(100));
                let started = Instant::now();
                client.recent("market.quotes", &one, false).await.unwrap();
                keys.push(started.elapsed().as_secs_f64() * 1e6);
                let started = Instant::now();
                client.recent("market.quotes", &many, true).await.unwrap();
                lasts.push(started.elapsed().as_secs_f64() * 1e6);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            (keys, lasts)
        }
    });
    let (mut rows, mut write_us, mut sending) = (0, Vec::new(), 0.0_f64);
    for writer in writing {
        let (own, times, until) = writer.await.unwrap();
        rows += own;
        write_us.extend(times);
        sending = sending.max(until);
    }
    let durable = begun.elapsed().as_secs_f64();
    is_over.store(true, Relaxed);
    let (key_us, last_us) = reading.await.unwrap();
    done.store(true, Relaxed);
    let (memory_mb, cpu) = (watcher.join().unwrap(), used().0 - cpu);
    node.node.stop().await.unwrap();
    drop(table);
    Result { rows, sending, durable, cpu, memory_mb, write_us, key_us, last_us, save_ms: Vec::new() }
}

/// Each way in a process of its own, so that none has the memory of another.
pub fn all(url: &str, is_reversed: bool) {
    let mut jobs = Vec::new();
    for (batch, is_paced) in [(100, false), (1_000, false), (100, true)] {
        for way in WAYS {
            let each: &[usize] = if way == "node" || is_paced { &[1] } else { &[1, 4] };
            jobs.extend(each.iter().map(|&together| (way, batch, together, is_paced)));
        }
    }
    if is_reversed {
        jobs.reverse();
    }
    for (at, (way, batch, together, is_paced)) in jobs.into_iter().enumerate() {
        let own = format!("{url}-{}-{at}", u8::from(is_reversed));
        let args = ["one-live", &own, way, &batch.to_string(), &together.to_string(), &is_paced.to_string()];
        let done = std::process::Command::new(std::env::current_exe().unwrap()).args(args).status().unwrap();
        if !done.success() {
            println!("# failed: {way} {batch} {together} {is_paced}");
        }
    }
}
