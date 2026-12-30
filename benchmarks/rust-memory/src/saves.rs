//! Rows collect in memory, and every some seconds, or at a size, all of them go to S3 while more come. What does that cost
//! the producers? Rows that are in order by key are written as they are; others are put together and sorted first.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use ticklake::core::Rng;
use ticklake::table::{FileRef, RowGroup, size_of};
use ticklake_store::Condition;

use crate::durable::{place, wipe};
use crate::layouts::{Input, Layout, layout};
use crate::live::{CLUSTERS, Frames, KEYS, LATE, PRODUCERS, Pace, used, watch};
use crate::{known, quantile};

struct Part {
    rows: AtomicUsize,
    layout: Arc<dyn Layout>,
}

pub struct Case {
    pub way: String,
    pub batch: usize,
    pub every: f64,
    pub limit_mb: usize,
    pub is_paced: bool,
}

/// When a batch was in memory, and how long that took. Seconds since the start.
type Written = (f32, f32);

pub async fn run(url: &str, case: Case) {
    let frames: Vec<Arc<Frames>> = (0..*PRODUCERS).map(|at| Arc::new(Frames::new(at, case.batch))).collect();
    let row_bytes = size_of(&frames[0].get(0)) / case.batch;
    let place = Arc::new(place(url).await);
    let runtime = tokio::runtime::Handle::current();
    let own = place.clone();
    let (accepted, written, sent) =
        tokio::task::spawn_blocking(move || work(&runtime, &own, &case, &frames, row_bytes)).await.unwrap();
    // What the files say of themselves, and what the store has of them.
    let number = |text: &str, name: &str| -> u64 {
        let after = text.split_once(&format!("\"{name}\":")).expect(name).1.trim_start();
        after.split(|letter: char| !letter.is_ascii_digit()).next().unwrap().parse().unwrap()
    };
    let rows: u64 = written.iter().map(|file| number(&file.file, "record_count")).sum();
    let bytes: u64 = written.iter().map(|file| number(&file.file, "file_size_in_bytes")).sum();
    let found = place.store.list("market/quotes/data/").await.unwrap();
    let stored: u64 = found.iter().map(|object| object.size).sum();
    assert_eq!((rows, bytes, written.len()), (accepted as u64, stored, found.len()), "all rows are on S3");
    println!(
        "{{\"mode\": \"check\", \"rows\": {rows}, \"files\": {}, \"stored_gb\": {:.2}, \"sent_gb\": {:.2}}}",
        found.len(),
        stored as f64 / 1e9,
        sent as f64 / 1e9
    );
    wipe(url).await;
}

/// One save with nothing else going on: how much more memory it takes than the rows themselves, as the allocator counts.
pub async fn once(url: &str, way: &str, millions: usize) {
    const BATCH: usize = 1_000;
    let place = place(url).await;
    let rows = millions * 1_000_000;
    let (index, names) = known(*KEYS);
    let index = Mutex::new(index);
    let full = Arc::new(Part { rows: AtomicUsize::new(rows), layout: layout(way, &names) });
    // One producer for each core, only to be done sooner.
    std::thread::scope(|scope| {
        for at in 0..*PRODUCERS {
            let (index, full) = (&index, &full);
            scope.spawn(move || {
                let frames = Frames::new(at, BATCH);
                for number in 0..rows / BATCH / *PRODUCERS {
                    let rows = frames.get(number);
                    let ids = Arc::new(index.lock().unwrap().number(&rows).unwrap().ids);
                    full.layout.append(Input { rows, ids });
                }
            });
        }
    });
    let held = used().1;
    crate::HELD.store(0, Relaxed);
    crate::MOST.store(0, Relaxed);
    crate::COUNT.store(true, Relaxed);
    let (begun, cpu) = (Instant::now(), used().0);
    let files = save(&place, full.clone(), rows).await;
    let (took, cpu) = (begun.elapsed().as_secs_f64(), used().0 - cpu);
    crate::COUNT.store(false, Relaxed);
    let found = place.store.list("market/quotes/data/").await.unwrap();
    let stored: u64 = found.iter().map(|object| object.size).sum();
    println!(
        "{{\"mode\": \"once\", \"way\": \"{way}\", \"rows_m\": {millions}, \"held_mb\": {held:.0}, \"extra_mb\": {:.0}, \
         \"save_s\": {took:.2}, \"m_rows_s\": {:.1}, \"cpu_s\": {cpu:.1}, \"files\": {}, \"stored_mb\": {:.0}}}",
        crate::MOST.load(Relaxed) as f64 / 1e6,
        millions as f64 / took,
        files.len(),
        stored as f64 / 1e6
    );
    wipe(url).await;
}

#[allow(clippy::too_many_lines)]
fn work(
    runtime: &tokio::runtime::Handle,
    place: &Arc<crate::durable::Place>,
    case: &Case,
    frames: &[Arc<Frames>],
    row_bytes: usize,
) -> (usize, Vec<FileRef>, u64) {
    let sent = sent_bytes();
    let files = Mutex::new(Vec::new());
    let files = &files;
    let (index, names) = known(*KEYS);
    let index = Mutex::new(index);
    let fresh = || Arc::new(Part { rows: AtomicUsize::new(0), layout: layout(&case.way, &names) });
    let active = RwLock::new(fresh());
    let limit = (case.limit_mb << 20) / row_bytes;
    // Producers wait at twice the limit: one that is saved, and one that fills.
    let held = (Mutex::new(0usize), Condvar::new());
    let sending = Duration::from_secs_f64((case.every * 3.5).max(12.0));
    let is_over = AtomicBool::new(false);
    let done = Arc::new(AtomicBool::new(false));
    let watcher = watch(done.clone());
    let (cpu, begun) = (used().0, Instant::now());
    let (written, reads, saves) = std::thread::scope(|scope| {
        let (active, held, index, is_over, fresh) = (&active, &held, &index, &is_over, &fresh);
        let writers: Vec<_> = frames
            .iter()
            .map(|frames| {
                scope.spawn(move || {
                    let mut all: Vec<Written> = Vec::new();
                    let pace = Pace::new(case.is_paced, case.batch);
                    while begun.elapsed() < sending {
                        std::thread::sleep(pace.wait(all.len()));
                        let started = begun.elapsed();
                        let rows = frames.get(all.len());
                        {
                            let mut waiting = held.0.lock().unwrap();
                            while *waiting > 2 * limit {
                                waiting = held.1.wait(waiting).unwrap();
                            }
                            *waiting += case.batch;
                        }
                        let ids = Arc::new(index.lock().unwrap().number(&rows).unwrap().ids);
                        {
                            let active = active.read().unwrap();
                            active.layout.append(Input { rows, ids });
                            active.rows.fetch_add(case.batch, Relaxed);
                        }
                        let ended = begun.elapsed();
                        all.push((ended.as_secs_f32(), (ended - started).as_secs_f32()));
                    }
                    all
                })
            })
            .collect();
        let reader = scope.spawn(move || {
            let (mut all, rng) = (Vec::new(), &mut Rng::new(5));
            while !is_over.load(Relaxed) {
                let part = active.read().unwrap().clone();
                let started = Instant::now();
                drop(std::hint::black_box(part.layout.of_key(rng.below(*KEYS as u64) as u32, i64::MIN)));
                all.push(started.elapsed().as_secs_f64() * 1e6);
                drop(part);
                std::thread::sleep(Duration::from_millis(10));
            }
            all
        });
        let saver = scope.spawn(move || {
            // From when to when, and how many rows.
            let mut saves: Vec<(f64, f64, usize)> = Vec::new();
            let mut due = case.every;
            loop {
                let is_last = loop {
                    let is_last = is_over.load(Relaxed);
                    if is_last
                        || begun.elapsed().as_secs_f64() >= due
                        || active.read().unwrap().rows.load(Relaxed) >= limit
                    {
                        break is_last;
                    }
                    std::thread::sleep(Duration::from_millis(2));
                };
                let started = begun.elapsed().as_secs_f64();
                due = started + case.every;
                let next = fresh();
                let full = std::mem::replace(&mut *active.write().unwrap(), next);
                let rows = full.rows.load(Relaxed);
                if rows > 0 {
                    files.lock().unwrap().extend(runtime.block_on(save(place, full.clone(), rows)));
                    saves.push((started, begun.elapsed().as_secs_f64(), rows));
                    drop(full);
                    *held.0.lock().unwrap() -= rows;
                    held.1.notify_all();
                }
                if is_last {
                    return saves;
                }
            }
        });
        let written: Vec<Vec<Written>> = writers.into_iter().map(|writer| writer.join().unwrap()).collect();
        is_over.store(true, Relaxed);
        (written, reader.join().unwrap(), saver.join().unwrap())
    });
    let durable = begun.elapsed().as_secs_f64();
    done.store(true, Relaxed);
    let (memory, cpu) = (watcher.join().unwrap(), used().0 - cpu);
    report(case, &written, reads, &saves, [sending.as_secs_f64(), durable, memory, cpu]);
    let accepted = saves.iter().map(|save| save.2).sum();
    (accepted, std::mem::take(&mut *files.lock().unwrap()), sent_bytes() - sent)
}

async fn save(place: &crate::durable::Place, full: Arc<Part>, rows: usize) -> Vec<FileRef> {
    let files = if full.layout.is_in_order() {
        // As many row groups as a node makes of a segment, each made when a core is free for it.
        let cores = std::thread::available_parallelism().unwrap().get();
        let parts = rows.div_ceil(64 << 10).min(cores).max(rows.div_ceil(1 << 20));
        // Each of them in pieces of about 64K rows, one at a time.
        let pieces = rows.div_ceil(parts * (64 << 10));
        let group = |part: usize| {
            let full = full.clone();
            let piece = move |at: usize| Ok(full.layout.group(part * pieces + at, parts * pieces).unwrap());
            RowGroup { rows: rows / parts, batches: Box::new((0..pieces).map(piece)) }
        };
        place.table.prepare_in_order((0..parts).map(group).collect()).await.unwrap()
    } else {
        let all = tokio::task::spawn_blocking(move || full.layout.rows()).await.unwrap();
        place.table.prepare(&all, true).await.unwrap()
    };
    assert!(!files.is_empty());
    place.store.put("manifest", Bytes::from(vec![b' '; 4096]), Condition::Always).await.unwrap();
    files
}

/// What this machine has sent to others.
fn sent_bytes() -> u64 {
    let all = std::fs::read_to_string("/proc/net/dev").unwrap();
    let lines = all.lines().filter_map(|line| line.split_once(':')).filter(|(name, _)| name.trim() != "lo");
    lines.map(|(_, own)| own.split_whitespace().nth(8).unwrap().parse::<u64>().unwrap()).sum()
}

fn report(case: &Case, written: &[Vec<Written>], mut reads: Vec<f64>, saves: &[(f64, f64, usize)], times: [f64; 4]) {
    let [sending, durable, memory, cpu] = times;
    let rows = written.iter().map(Vec::len).sum::<usize>() * case.batch;
    assert_eq!(rows, saves.iter().map(|save| save.2).sum::<usize>(), "all rows that were accepted are durable");
    // Only while producers send.
    let spans: Vec<(f64, f64)> =
        saves.iter().map(|save| (save.0, save.1.min(sending))).filter(|(from, to)| from < to).collect();
    let is_saving = |at: f64| {
        let next = spans.partition_point(|span| span.0 <= at);
        next > 0 && at < spans[next - 1].1
    };
    let saving: f64 = spans.iter().map(|(from, to)| to - from).sum();
    let (mut in_save, mut others) = (Vec::new(), Vec::new());
    for &(at, took) in written.iter().flatten() {
        if is_saving(f64::from(at)) { &mut in_save } else { &mut others }.push(f64::from(took) * 1e6);
    }
    let speed =
        |all: &[f64], seconds: f64| if seconds < 0.1 { -1.0 } else { (all.len() * case.batch) as f64 / seconds / 1e6 };
    let (during, between) = (speed(&in_save, saving), speed(&others, sending - saving));
    let at = |all: &mut Vec<f64>, share: f64| if all.is_empty() { -1.0 } else { quantile(all, share) };
    // The last one is what was left, and may be small.
    let mut took: Vec<f64> = saves.iter().map(|save| save.1 - save.0).collect();
    let mut each: Vec<f64> = saves.iter().map(|save| save.2 as f64 / (save.1 - save.0) / 1e6).collect();
    println!(
        "{{\"mode\": \"saves\", \"keys\": {}, \"clusters\": {}, \"late\": {}, \"producers\": {}, \"way\": \"{}\", \"batch\": {}, \"every_s\": {}, \"limit_mb\": {}, \"paced\": {}, \
         \"accepted_m_s\": {:.2}, \"durable_m_s\": {:.2}, \"during_m_s\": {during:.2}, \"between_m_s\": {between:.2}, \
         \"saving_share\": {:.2}, \"saves\": {}, \"save_s\": {:.2}, \"save_max_s\": {:.2}, \"save_m_s\": {:.2}, \
         \"write_during_p50_us\": {:.1}, \"write_during_p99_us\": {:.1}, \"write_between_p50_us\": {:.1}, \
         \"write_between_p99_us\": {:.1}, \"longest_ms\": {:.1}, \"key_us\": {:.1}, \"key_p99_us\": {:.1}, \
         \"memory_mb\": {memory:.0}, \"cpu_s_per_m_rows\": {:.3}}}",
        *KEYS,
        *CLUSTERS,
        *LATE,
        *PRODUCERS,
        case.way,
        case.batch,
        case.every,
        case.limit_mb,
        case.is_paced,
        rows as f64 / sending / 1e6,
        rows as f64 / durable / 1e6,
        saving / sending,
        saves.len(),
        at(&mut took, 0.5),
        at(&mut took, 1.0),
        at(&mut each, 0.5),
        at(&mut in_save, 0.5),
        at(&mut in_save, 0.99),
        at(&mut others, 0.5),
        at(&mut others, 0.99),
        at(&mut in_save, 1.0).max(at(&mut others, 1.0)) / 1e3,
        at(&mut reads, 0.5),
        at(&mut reads, 0.99),
        cpu / (rows as f64 / 1e6)
    );
}
