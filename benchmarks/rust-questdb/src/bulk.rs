//! History, as much as there is: into Ticklake in one commit, and into QuestDB over some connections.
//!
//! The rows are ticks of some days in the order of time, 5,000 keys in no order within it, with prices that walk by cents and
//! whole sizes. They are made while they are loaded, on threads of their own, and how long that takes alone is shown too.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Instant;

use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use questdb::QuestDb;
use questdb::ingress::AckLevel;
use questdb::ingress::column_sender::Chunk;
use serde_json::json;
use ticklake::iceberg::iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
use ticklake::table::{Load, TableSpec};
use tokio::sync::{Mutex, mpsc};

use crate::{WAIT, connect, cpu, now, one};

const KEYS: u64 = 5_000;
const ROWS: u64 = 250_000;
const DAY: i64 = 86_400_000_000;
/// 2026-01-05
const START: i64 = 20_458 * DAY;

struct Ticks {
    options: Vec<i64>,
    underlyings: Vec<i8>,
    times: Vec<i64>,
    prices: Vec<f64>,
    sizes: Vec<f64>,
}

/// The batch `number` of so many rows of so many days. In no order of time, each batch has rows of all days.
fn ticks(number: u64, rows: u64, days: u64, sorted: bool) -> Ticks {
    let mut state = number.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let mut below = |limit: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        ((u128::from(state) * u128::from(limit)) >> 64) as u64
    };
    let span = days as i64 * DAY;
    let options: Vec<i64> = (0..ROWS).map(|_| below(KEYS) as i64).collect();
    let underlyings = options.iter().map(|option| (option % 97) as i8).collect();
    let time = |row: u64| {
        let place = if sorted { number * ROWS + row } else { below(rows) };
        START + (i128::from(place) * i128::from(span) / i128::from(rows)) as i64
    };
    let times = (0..ROWS).map(time).collect();
    let price = |option: &i64| (10_000 + option * 7 + (number % 100) as i64) as f64 / 100.0;
    let prices = options.iter().map(|option| price(option) + below(20) as f64 / 100.0).collect();
    let sizes = (0..ROWS).map(|_| (1 + below(50)) as f64).collect();
    Ticks { options, underlyings, times, prices, sizes }
}

/// Batches in their order, made by some threads ahead of their use.
fn made<T: Send + 'static>(
    rows: u64,
    days: u64,
    sorted: bool,
    turn: impl Fn(Ticks) -> T + Send + Sync + 'static,
) -> mpsc::Receiver<T> {
    let (sender, receiver) = mpsc::channel(4);
    std::thread::spawn(move || {
        let count = rows.div_ceil(ROWS);
        for first in (0..count).step_by(4) {
            let four: Vec<T> = std::thread::scope(|scope| {
                let turn = &turn;
                let make = |number| scope.spawn(move || turn(ticks(number, rows, days, sorted)));
                let threads: Vec<_> = (first..count.min(first + 4)).map(make).collect();
                threads.into_iter().map(|thread| thread.join().unwrap()).collect()
            });
            for one in four {
                if sender.blocking_send(one).is_err() {
                    return;
                }
            }
        }
    });
    receiver
}

fn arrow(ticks: Ticks) -> RecordBatch {
    let names: Vec<String> = (0..97).map(|underlying| format!("U{underlying}")).collect();
    let underlyings = ticks.underlyings.iter().map(|&underlying| &names[underlying as usize]);
    let columns: [(&str, ArrayRef); 5] = [
        ("underlying", Arc::new(StringArray::from_iter_values(underlyings))),
        ("option_id", Arc::new(Int64Array::from(ticks.options))),
        ("time", Arc::new(TimestampMicrosecondArray::from(ticks.times))),
        ("price", Arc::new(Float64Array::from(ticks.prices))),
        ("size", Arc::new(Float64Array::from(ticks.sizes))),
    ];
    RecordBatch::try_from_iter(columns).unwrap()
}

/// The most memory that this process ever had, in GB.
fn peak() -> f64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let line = status.lines().find(|line| line.starts_with("VmHWM")).unwrap();
    line.split_whitespace().nth(1).unwrap().parse::<f64>().unwrap() / 1e6
}

pub async fn ticklake(url: &str, rows: u64, days: u64, sorted: bool, memory: usize) {
    let mut batches = made(rows, days, sorted, arrow);
    let begun = Instant::now();
    while batches.recv().await.is_some() {}
    let making = begun.elapsed().as_secs_f64();

    let client = connect(url).await;
    let name = format!("bench.b{}", now());
    let field = |id, name: &str, kind| Arc::new(NestedField::required(id, name, Type::Primitive(kind)));
    let fields = [
        field(1, "underlying", PrimitiveType::String),
        field(2, "option_id", PrimitiveType::Long),
        field(3, "time", PrimitiveType::Timestamp),
        field(4, "price", PrimitiveType::Double),
        field(5, "size", PrimitiveType::Double),
    ];
    let schema = Schema::builder().with_fields(fields).build().unwrap();
    let spec = TableSpec::new(&["option_id"], &["underlying"], Some("time"));
    let table = client.create_table(&name, &spec, schema).await.unwrap();
    let batches = made(rows, days, sorted, arrow);
    let batches = futures_util::stream::unfold(batches, async |mut batches| {
        batches.recv().await.map(|batch| (Ok(batch), batches))
    });
    let (begun, used) = (Instant::now(), cpu("self"));
    table.load(batches, &Load { memory_bytes: memory << 20, ..Load::default() }).await.unwrap();
    let seconds = begun.elapsed().as_secs_f64();
    let used = cpu("self") - used;
    let loaded = table.catalog().load(&name).await.unwrap();
    let files = table.catalog().live_files(&loaded, loaded.metadata().current_snapshot()).await.unwrap();
    let count: u64 = files.iter().map(|file| file.entry.data_file().record_count()).sum();
    assert_eq!(count, rows.div_ceil(ROWS) * ROWS);
    let bytes: u64 = files.iter().map(|file| file.entry.file_size_in_bytes()).sum();
    show("ticklake", count, seconds, making, used, bytes, files.len(), sorted);
}

#[allow(clippy::too_many_arguments)]
fn show(system: &str, rows: u64, seconds: f64, making: f64, used: f64, bytes: u64, files: usize, sorted: bool) {
    let millions = rows as f64 / 1e6;
    let round = |value: f64| (value * 100.0).round() / 100.0;
    println!(
        "{}",
        json!({
            "system": system, "bulk": true, "sorted": sorted, "rows_m": millions, "seconds": round(seconds),
            "rows_m_per_s": round(millions / seconds), "making_alone_s": round(making),
            "cpu_s_per_m": (used / millions * 1e3).round() / 1e3, "stored_gb": round(bytes as f64 / 1e9),
            "bytes_per_row": round(bytes as f64 / rows as f64), "files": files, "peak_gb": round(peak()),
        })
    );
}

/// `directory` has the tables of the server.
pub fn questdb(connection: &str, rows: u64, days: u64, sorted: bool, senders: u64, directory: Option<&String>) {
    let db = QuestDb::connect(&format!("{connection};sender_pool_min={senders};sender_pool_max={senders};")).unwrap();
    let table = format!("b{}", now());
    let run = |sql: &str| {
        let mut reader = db.borrow_reader().unwrap();
        let mut cursor = reader.execute(sql).unwrap();
        while cursor.next_batch().unwrap().is_some() {}
    };
    run(&format!(
        "CREATE TABLE {table} (underlying SYMBOL CAPACITY 256, option_id LONG, time TIMESTAMP, price DOUBLE, size DOUBLE) \
         TIMESTAMP(time) PARTITION BY DAY WAL"
    ));
    let (mut bytes, mut offsets) = (Vec::new(), vec![0]);
    for underlying in 0..97 {
        bytes.extend_from_slice(format!("U{underlying}").as_bytes());
        offsets.push(bytes.len() as i32);
    }
    let server = std::env::var("SERVER_PID").unwrap();
    let batches = Mutex::new(made(rows, days, sorted, |ticks| ticks));
    let sent = AtomicU64::new(0);
    let (begun, used) = (Instant::now(), cpu("self") + cpu(&server));
    std::thread::scope(|scope| {
        for _ in 0..senders {
            scope.spawn(|| {
                let mut sender = db.borrow_sender().unwrap();
                loop {
                    let Some(ticks) = batches.blocking_lock().blocking_recv() else { break };
                    // Its best size.
                    for start in (0..ROWS as usize).step_by(50_000) {
                        let own = start..start + 50_000;
                        let mut chunk = Chunk::new(&table);
                        let names = &ticks.underlyings[own.clone()];
                        chunk.symbol_i8("underlying", names, &offsets, &bytes, None).unwrap();
                        chunk.column_i64("option_id", &ticks.options[own.clone()], None).unwrap();
                        chunk.column_f64("price", &ticks.prices[own.clone()], None).unwrap();
                        chunk.column_f64("size", &ticks.sizes[own.clone()], None).unwrap();
                        chunk.at_micros(&ticks.times[own]).unwrap();
                        sender.flush(&mut chunk).unwrap();
                    }
                    sent.fetch_add(ROWS, Relaxed);
                }
                sender.wait(AckLevel::Ok, WAIT).unwrap();
            });
        }
    });
    let accepted = begun.elapsed().as_secs_f64();
    let sent = sent.into_inner();
    while one(&db, &format!("SELECT count() FROM {table}")) != Some(sent as i64) {
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    let seconds = begun.elapsed().as_secs_f64();
    let used = cpu("self") + cpu(&server) - used;
    let bytes = directory.map_or(0, |directory| {
        let done = std::process::Command::new("du").args(["-sb", directory]).output().unwrap();
        String::from_utf8(done.stdout).unwrap().split_whitespace().next().unwrap().parse().unwrap()
    });
    show("questdb", sent, seconds, accepted, used, bytes, 0, sorted);
    run(&format!("DROP TABLE {table}"));
}
