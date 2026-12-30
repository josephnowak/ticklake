//! How should a node keep the rows that are not published yet? One producer after another way to do it, on the same rows:
//!
//!     rust-memory alone [KEYS BATCH]     time to append, to read and to publish, with one thread
//!     rust-memory space [KEYS BATCH]     bytes, as the allocator counts them
//!     rust-memory threads                several producers at once, with and without a reader
//!     rust-memory node                   the node of ticklake as it is, over TCP
//!     rust-memory live s3://bucket/testing/ticklake-RUN      all at once: producers, a reader, and segments that go to S3
//!     rust-memory saves URL LAYOUT BATCH SECONDS LIMIT_MB PACED     all rows go to S3 every some seconds, or at a size
//!     rust-memory once URL LAYOUT MILLIONS   one save of so many rows: how much more memory it takes than the rows
//!     rust-memory durable s3://bucket/testing/ticklake-RUN   from memory to files on S3, which it deletes at the end
//!
//! Every line of the output is JSON. All layouts must give the same rows, or it stops.

mod durable;
mod layouts;
mod live;
mod node;
mod saves;

use std::alloc::{GlobalAlloc, Layout as Shape, System};
use std::hint::black_box;
use std::sync::atomic::{AtomicBool, AtomicIsize, Ordering::Relaxed};
use std::sync::{Arc, Barrier, Mutex};
use std::time::Instant;

use arrow_array::cast::AsArray;
use arrow_array::types::Float64Type;
use arrow_array::{ArrayRef, Float64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use layouts::{CLUSTER, Input, Keys, LAYOUTS, NAMES, Names, layout};
use ticklake::core::Rng;
use ticklake::node::{decode_batches, encode_batches};
use ticklake::table::{KeyIndex, TableSpec};

/// Counts what is held, but only when asked: several threads would wait for each other here.
struct Counted;
static COUNT: AtomicBool = AtomicBool::new(false);
static HELD: AtomicIsize = AtomicIsize::new(0);
static MOST: AtomicIsize = AtomicIsize::new(0);

fn count(pointer: *mut u8, sign: isize) {
    // SAFETY: it came from the allocator of the system. With the 8 bytes that it keeps for itself.
    let bytes = unsafe { libc::malloc_usable_size(pointer.cast()) } as isize + 8;
    let held = HELD.fetch_add(sign * bytes, Relaxed) + sign * bytes;
    MOST.fetch_max(held, Relaxed);
}

// SAFETY: everything goes to the allocator of the system.
unsafe impl GlobalAlloc for Counted {
    unsafe fn alloc(&self, shape: Shape) -> *mut u8 {
        let pointer = unsafe { System.alloc(shape) };
        if COUNT.load(Relaxed) {
            count(pointer, 1);
        }
        pointer
    }
    unsafe fn dealloc(&self, pointer: *mut u8, shape: Shape) {
        if COUNT.load(Relaxed) {
            count(pointer, -1);
        }
        unsafe { System.dealloc(pointer, shape) }
    }
    unsafe fn realloc(&self, pointer: *mut u8, shape: Shape, size: usize) -> *mut u8 {
        if COUNT.load(Relaxed) {
            count(pointer, -1);
        }
        let pointer = unsafe { System.realloc(pointer, shape, size) };
        if COUNT.load(Relaxed) {
            count(pointer, 1);
        }
        pointer
    }
}

#[global_allocator]
static ALLOCATOR: Counted = Counted;

pub const START: i64 = 1_767_225_600_000_000;

pub fn name(key: usize) -> String {
    format!("SYM{key:06}")
}

/// What a key belongs to, in an order that is not that of the names.
fn cluster(key: usize) -> String {
    format!("U{:04}", key.wrapping_mul(7_919) % *live::CLUSTERS)
}

/// Quotes, a microsecond apart. Some keys have many more than others: the first percent of them has a tenth of all rows.
pub fn quotes(rng: &mut Rng, keys: usize, rows: usize, first: i64, of: impl Fn(usize) -> usize) -> RecordBatch {
    let mut unit = || (rng.next_u64() >> 11) as f64 / (1u64 << 53) as f64;
    let picks: Vec<usize> = (0..rows).map(|_| of((unit().powi(2) * keys as f64) as usize)).collect();
    let mut number = || -> ArrayRef { Arc::new(Float64Array::from_iter_values((0..rows).map(|_| unit()))) };
    let mut columns: Vec<(&str, ArrayRef)> = vec![
        (NAMES[0], Arc::new(StringArray::from_iter_values(picks.iter().map(|&key| name(key))))),
        (NAMES[1], Arc::new(TimestampMicrosecondArray::from_iter_values(first..first + rows as i64))),
        (NAMES[2], number()),
        (NAMES[3], number()),
        (NAMES[4], number()),
        (NAMES[5], number()),
    ];
    if *live::CLUSTERS > 0 {
        let clusters = picks.iter().map(|&key| cluster(key));
        columns.push((CLUSTER, Arc::new(StringArray::from_iter_values(clusters))));
    }
    // As a node gets them: in the memory of the frame that came in, which has no room to spare.
    let frame = encode_batches(&[RecordBatch::try_from_iter(columns).unwrap()]).unwrap();
    decode_batches(bytes::Bytes::copy_from_slice(&frame)).unwrap().remove(0)
}

/// All keys, numbered in an order that has nothing to do with their names.
fn known(keys: usize) -> (KeyIndex, Keys) {
    let clustered: &[&str] = if *live::CLUSTERS > 0 { &[CLUSTER] } else { &[] };
    let spec = TableSpec::new(&["symbol"], clustered, Some("time"));
    let mut index = KeyIndex::new(&spec.identity(), spec.placement().unwrap());
    let mut order: Vec<usize> = (0..keys).collect();
    let rng = &mut Rng::new(3);
    (1..keys).rev().for_each(|at| order.swap(at, rng.below(at as u64 + 1) as usize));
    let clusters: Vec<String> =
        if clustered.is_empty() { Vec::new() } else { order.iter().map(|&key| cluster(key)).collect() };
    let names: Vec<String> = order.into_iter().map(name).collect();
    let column: ArrayRef = Arc::new(StringArray::from_iter_values(&names));
    let mut columns = vec![("symbol", column)];
    if !clusters.is_empty() {
        columns.push((CLUSTER, Arc::new(StringArray::from_iter_values(&clusters))));
    }
    index.number(&RecordBatch::try_from_iter(columns).unwrap()).unwrap();
    (index, Arc::new(Names::new(names, clusters)))
}

pub fn quantile(times: &mut [f64], part: f64) -> f64 {
    times.sort_by(f64::total_cmp);
    times[((times.len() as f64 * part) as usize).min(times.len() - 1)]
}

fn sum(rows: &RecordBatch) -> (usize, f64) {
    // Of sizes, and not by their order.
    let bits = rows.column(4).as_primitive::<Float64Type>().values().iter().map(|value| (value * 1e6).floor());
    (rows.num_rows(), bits.sum())
}

/// Microseconds: the middle and the slowest percent.
fn ask(times: usize, mut act: impl FnMut(usize) -> RecordBatch) -> (f64, f64) {
    let mut each: Vec<f64> = (0..times)
        .map(|at| {
            let begun = Instant::now();
            black_box(act(at));
            begun.elapsed().as_secs_f64() * 1e6
        })
        .collect();
    (quantile(&mut each, 0.5), quantile(&mut each, 0.99))
}

fn shapes() -> Vec<(usize, usize)> {
    let own: Vec<usize> = std::env::args().skip(2).map(|word| word.parse().expect("a number")).collect();
    match own[..] {
        [keys, batch] => vec![(keys, batch)],
        _ => [100, 5_000, 100_000]
            .into_iter()
            .flat_map(|keys| [1, 10, 100, 1_000, 10_000].map(move |batch| (keys, batch)))
            .collect(),
    }
}

/// At most what a node takes between two segments: 2 M rows are more than 64 MB.
fn batches(batch: usize) -> usize {
    (2_000_000 / batch).min(50_000)
}

fn alone() {
    for (keys, batch) in shapes() {
        let ((mut index, names), rng) = (known(keys), &mut Rng::new(7));
        let count = batches(batch);
        let rows: Vec<RecordBatch> =
            (0..count).map(|at| quotes(rng, keys, batch, START + (at * batch) as i64, |key| key)).collect();
        let begun = Instant::now();
        let ids: Vec<Vec<u32>> = rows.iter().map(|rows| index.number(rows).unwrap().ids).collect();
        let total = count * batch;
        let number_ns = begun.elapsed().as_nanos() as f64 / total as f64;
        let input: Vec<Input> =
            rows.into_iter().zip(ids).map(|(rows, ids)| Input { rows, ids: Arc::new(ids) }).collect();
        let place = |key: usize| names.iter().position(|own| *own == name(key)).unwrap() as u32;
        let hot = place(0);
        let some: Vec<u32> = (0..100).map(|_| rng.below(keys as u64) as u32).collect();
        let many: Vec<u32> = {
            let mut many: Vec<u32> = (0..100).map(|_| rng.below(keys as u64) as u32).collect();
            many.sort_unstable();
            many.dedup();
            many
        };
        let recent = START + (total - total / 100) as i64;
        let mut before: Option<(Vec<(usize, f64)>, RecordBatch)> = None;
        // REVERSE=1 shows whether it matters which one comes first.
        let mut order = LAYOUTS;
        if std::env::var_os("REVERSE").is_some() {
            order.reverse();
        }
        for kind in order {
            let (mut appends, mut publishes, mut held) = (Vec::new(), Vec::new(), None);
            for _ in 0..5 {
                drop(held.take());
                let own = input.clone();
                let layout = layout(kind, &names);
                let begun = Instant::now();
                own.into_iter().for_each(|rows| layout.append(rows));
                appends.push(begun.elapsed().as_nanos() as f64 / total as f64);
                held = Some(layout);
            }
            let layout = held.unwrap();
            let few = if count > 5_000 { 30 } else { 100 };
            let one = ask(few, |at| layout.of_key(some[at], i64::MIN));
            let busy = ask(few.min(50), |_| layout.of_key(hot, i64::MIN));
            let late = ask(few, |at| layout.of_key(some[at], recent));
            let group = ask(20, |_| layout.of_keys(&many));
            let last = ask(few, |_| layout.last(&many));
            let mut file = None;
            for _ in 0..3 {
                let begun = Instant::now();
                file = Some(layout.publish());
                publishes.push(begun.elapsed().as_nanos() as f64 / total as f64);
            }
            let file = file.unwrap();
            let mut found =
                vec![sum(&layout.of_key(hot, i64::MIN)), sum(&layout.of_keys(&many)), sum(&layout.last(&many))];
            found.extend(
                some.iter()
                    .take(10)
                    .flat_map(|&id| [sum(&layout.of_key(id, i64::MIN)), sum(&layout.of_key(id, recent))]),
            );
            match &before {
                None => before = Some((found, file)),
                Some((known, first)) => assert!(*known == found && *first == file, "{kind} has other rows"),
            }
            println!(
                "{{\"mode\": \"alone\", \"keys\": {keys}, \"batch\": {batch}, \"batches\": {count}, \"layout\": \"{kind}\", \
                 \"number_ns\": {number_ns:.1}, \"append_ns\": {:.2}, \"publish_ns\": {:.2}, \"key_us\": {:.2}, \"key_p99_us\": {:.2}, \
                 \"hot_us\": {:.2}, \"recent_us\": {:.2}, \"keys100_us\": {:.2}, \"last100_us\": {:.2}}}",
                quantile(&mut appends, 0.5),
                quantile(&mut publishes, 0.5),
                one.0,
                one.1,
                busy.0,
                late.0,
                group.0,
                last.0
            );
        }
    }
}

fn space() {
    for (keys, batch) in shapes() {
        let (mut index, names) = known(keys);
        let count = batches(batch);
        for kind in LAYOUTS {
            let rng = &mut Rng::new(7);
            HELD.store(0, Relaxed);
            COUNT.store(true, Relaxed);
            let layout = layout(kind, &names);
            for at in 0..count {
                let rows = quotes(rng, keys, batch, START + (at * batch) as i64, |key| key);
                let ids = Arc::new(index.number(&rows).unwrap().ids);
                layout.append(Input { rows, ids });
            }
            let held = HELD.load(Relaxed);
            MOST.store(held, Relaxed);
            drop(layout.publish());
            let most = MOST.load(Relaxed);
            COUNT.store(false, Relaxed);
            drop(layout);
            let total = (count * batch) as f64;
            println!(
                "{{\"mode\": \"space\", \"keys\": {keys}, \"batch\": {batch}, \"batches\": {count}, \"layout\": \"{kind}\", \
                 \"bytes_per_row\": {:.1}, \"publish_peak_per_row\": {:.1}}}",
                held as f64 / total,
                most as f64 / total
            );
        }
    }
}

/// Producers at once, each with keys of its own, as in ticklake. `spread`: a batch has rows of many keys. Otherwise of one.
fn threads() {
    const KEYS: usize = 5_000;
    const BATCH: usize = 100;
    const EACH: usize = 10_000;
    for spread in [true, false] {
        for writers in [1, 2, 4, 8] {
            let (index, names) = known(KEYS);
            let index = Mutex::new(index);
            let input: Vec<Vec<RecordBatch>> = (0..writers)
                .map(|writer| {
                    let rng = &mut Rng::new(11 + writer as u64);
                    let own = KEYS / writers;
                    (0..EACH)
                        .map(|at| {
                            let first = START + (at * BATCH) as i64;
                            let one = rng.below(own as u64) as usize * writers + writer;
                            quotes(rng, own, BATCH, first, |key| if spread { key * writers + writer } else { one })
                        })
                        .collect()
                })
                .collect();
            let numbered: Vec<Vec<Input>> = input
                .iter()
                .map(|own| {
                    let ids = |rows: &RecordBatch| Arc::new(index.lock().unwrap().number(rows).unwrap().ids);
                    own.iter().map(|rows| Input { ids: ids(rows), rows: rows.clone() }).collect()
                })
                .collect();
            for (lookup, reads) in [(false, false), (false, true), (true, false)] {
                for kind in ["batches", "batches+sort", "one", "keys/row", "keys/row/16"] {
                    let (mut speeds, mut reads_us) = (Vec::new(), Vec::new());
                    for _ in 0..3 {
                        let layout = layout(kind, &names);
                        let start = Barrier::new(writers + 1);
                        let done = AtomicBool::new(false);
                        let own = numbered.clone();
                        let seconds = std::thread::scope(|scope| {
                            let writing: Vec<_> = own
                                .into_iter()
                                .map(|own| {
                                    let (layout, start, index) = (&layout, &start, &index);
                                    scope.spawn(move || {
                                        start.wait();
                                        for mut rows in own {
                                            if lookup {
                                                // All share the index of the keys, as the producers of a node do.
                                                rows.ids =
                                                    Arc::new(index.lock().unwrap().number(&rows.rows).unwrap().ids);
                                            }
                                            layout.append(rows);
                                        }
                                    })
                                })
                                .collect();
                            let reader = reads.then(|| {
                                scope.spawn(|| {
                                    let (mut each, rng) = (Vec::new(), &mut Rng::new(5));
                                    while !done.load(Relaxed) {
                                        let begun = Instant::now();
                                        black_box(layout.of_key(rng.below(KEYS as u64) as u32, i64::MIN));
                                        each.push(begun.elapsed().as_secs_f64() * 1e6);
                                        // One that asks without a pause can keep the lock from the writers for good.
                                        std::thread::sleep(std::time::Duration::from_millis(1));
                                    }
                                    each
                                })
                            });
                            start.wait();
                            let begun = Instant::now();
                            writing.into_iter().for_each(|writer| writer.join().unwrap());
                            let seconds = begun.elapsed().as_secs_f64();
                            done.store(true, Relaxed);
                            if let Some(reader) = reader {
                                reads_us.extend(reader.join().unwrap());
                            }
                            seconds
                        });
                        let total = writers * EACH * BATCH;
                        assert_eq!(layout.publish().num_rows(), total, "{kind} lost rows");
                        speeds.push(total as f64 / seconds / 1e6);
                    }
                    let read = if reads_us.is_empty() {
                        String::from("null, \"read_p99_us\": null")
                    } else {
                        format!(
                            "{:.1}, \"read_p99_us\": {:.1}",
                            quantile(&mut reads_us, 0.5),
                            quantile(&mut reads_us, 0.99)
                        )
                    };
                    println!(
                        "{{\"mode\": \"threads\", \"spread\": {spread}, \"writers\": {writers}, \"lookup\": {lookup}, \"reader\": {reads}, \
                         \"layout\": \"{kind}\", \"m_rows_s\": {:.2}, \"read_us\": {read}}}",
                        quantile(&mut speeds, 0.5)
                    );
                }
            }
        }
    }
}

fn main() {
    match std::env::args().nth(1).as_deref() {
        Some("alone") => alone(),
        Some("space") => space(),
        Some("threads") => threads(),
        Some("node") => node::run(),
        Some("durable") => durable::run(&std::env::args().nth(2).unwrap()),
        Some("live") => {
            let args: Vec<String> = std::env::args().collect();
            live::all(&args[2], false);
            live::all(&args[2], true);
        }
        Some("one-live") => {
            let args: Vec<String> = std::env::args().skip(2).collect();
            let run =
                live::run(&args[0], &args[1], args[2].parse().unwrap(), args[3].parse().unwrap(), args[4] == "true");
            tokio::runtime::Runtime::new().unwrap().block_on(run);
        }
        Some("saves") => {
            let args: Vec<String> = std::env::args().skip(2).collect();
            let case = saves::Case {
                way: args[1].clone(),
                batch: args[2].parse().unwrap(),
                every: args[3].parse().unwrap(),
                limit_mb: args[4].parse().unwrap(),
                is_paced: args[5] == "true",
            };
            tokio::runtime::Runtime::new().unwrap().block_on(saves::run(&args[0], case));
        }
        Some("once") => {
            let args: Vec<String> = std::env::args().skip(2).collect();
            let millions = args[2].parse().unwrap();
            tokio::runtime::Runtime::new().unwrap().block_on(saves::once(&args[0], &args[1], millions));
        }
        Some("wipe") => {
            let url = std::env::args().nth(2).unwrap();
            tokio::runtime::Runtime::new().unwrap().block_on(durable::wipe(&url));
        }
        _ => eprintln!("alone, space, threads, node, durable, live, saves, once or wipe"),
    }
}
