//! The same questions to both, on the same rows: 5,000 keys, 2 values, in one hour that ends now. All answers come to the client.
//! Each is asked while nothing else happens, and while a million rows per second come in. "Recent" is what a node of Ticklake has in
//! memory, and "history" what is read from the files of the table. QuestDB has one way for both.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use questdb::QuestDb;
use questdb::ingress::AckLevel;
use questdb::ingress::column_sender::Chunk;
use serde_json::json;
use ticklake::core::{Rng, SeriesKey};
use ticklake::iceberg::iceberg::spec::{Datum, NestedField, PrimitiveType, Schema, Type};
use ticklake::node::{Client, Keep, Producer, ProducerSettings};
use ticklake::table::{Lookup, Selection, TableSpec};

use crate::{Batch, Shape, connect, names, now, one, quantiles, times, with_times};

const KEYS: u64 = 5_000;
const BATCH: usize = 50_000;
const HOUR: i64 = 3_600_000_000;
const MINUTE: i64 = 60_000_000;
const TIMES: usize = 1_000;
/// For questions with larger answers, or from files.
const FEWER: usize = 200;
/// Of live rows: so many every 10 ms.
const LIVE: usize = 10_000;

fn batches(count: usize, rows: usize) -> Vec<Batch> {
    let rng = &mut Rng::new(7);
    (0..count).map(|_| Batch::new(rng, Shape::of("ticks"), 0, 1, rows)).collect()
}

fn show(system: &str, state: &str, question: &str, ages: Vec<i64>, rows: usize) {
    println!("{}", json!({"read": question, "system": system, "state": state, "ms": quantiles(ages), "rows": rows}));
}

fn count(rows: &[RecordBatch]) -> usize {
    rows.iter().map(RecordBatch::num_rows).sum()
}

async fn asked<F: Future<Output = usize>>(state: &str, question: &str, times: usize, ask: impl Fn(i64) -> F) {
    let (rng, mut ages, mut rows) = (&mut Rng::new(11), Vec::new(), 0);
    for _ in 0..times {
        let key = rng.below(KEYS) as i64;
        let begun = Instant::now();
        rows = ask(key).await;
        ages.push(begun.elapsed().as_micros() as i64);
    }
    show("ticklake", state, question, ages, rows);
}

async fn ask_ticklake(client: &Client, table: &str, state: &str, all: bool) {
    let selection = |key: i64| Selection {
        values: BTreeMap::from([("option_id".to_owned(), BTreeSet::from([key.into()]))]),
        ..Selection::default()
    };
    let lookup = |key: i64| Lookup::default().with("option_id", [Datum::long(key)]);
    let recent = async |selection: Selection, last: bool| count(&client.recent(table, &selection, last).await.unwrap());
    let read = async |lookup: Lookup| count(&client.read(table, &lookup).await.unwrap());
    asked(state, "recent: last row of a key", TIMES, |key| recent(selection(key), true)).await;
    asked(state, "recent: last row of every key", FEWER, |_| recent(Selection::default(), true)).await;
    asked(state, "recent: a key, last minute", TIMES, |key| {
        recent(Selection { from: Some(now() - MINUTE), ..selection(key) }, false)
    })
    .await;
    asked(state, "recent: a key, whole hour", TIMES, |key| recent(selection(key), false)).await;
    asked(state, "history: a key, last minute", FEWER, |key| {
        read(lookup(key).from(Datum::timestamp_micros(now() - MINUTE)))
    })
    .await;
    asked(state, "history: a key, whole hour", FEWER, |key| read(lookup(key))).await;
    if all {
        asked(state, "history: every row", 10, |_| read(Lookup::default())).await;
    }
}

/// Live rows until it is told to stop. Gives the producer back.
fn live(
    mut feed: Producer,
    batches: Arc<Vec<RecordBatch>>,
    over: Arc<AtomicBool>,
) -> tokio::task::JoinHandle<Producer> {
    tokio::spawn(async move {
        let mut next = Instant::now();
        for batch in batches.iter().cycle() {
            if over.load(SeqCst) {
                break;
            }
            next += Duration::from_millis(10);
            tokio::task::block_in_place(|| std::thread::sleep(next.saturating_duration_since(Instant::now())));
            feed.write(&with_times(batch, times(LIVE, now(), 10_000))).await.unwrap();
        }
        feed
    })
}

pub async fn ticklake(url: &str, rows: usize) {
    let names = names(Shape::of("ticks"));
    let client = connect(url).await;
    let table = format!("bench.r{}", now());
    let field = |id, name: &str, kind| Arc::new(NestedField::required(id, name, Type::Primitive(kind)));
    let mut fields = vec![
        field(1, "underlying", PrimitiveType::String),
        field(2, "option_id", PrimitiveType::Long),
        field(3, "time", PrimitiveType::Timestamp),
    ];
    fields.extend((4..).zip(&names).map(|(id, name)| field(id, name, PrimitiveType::Double)));
    let schema = Schema::builder().with_fields(fields).build().unwrap();
    client.create_table(&table, &TableSpec::new(&["option_id"], &["underlying"], Some("time")), schema).await.unwrap();
    let mut feed = connect(url).await.producer(&table, "one", ProducerSettings::default()).await.unwrap();
    let parts = (rows / BATCH) as i64;
    let start = now() - HOUR;
    for (part, batch) in (1..).zip(batches(parts as usize, BATCH)) {
        let end = start + HOUR * part / parts;
        feed.write(&with_times(&batch.arrow(&names), times(BATCH, end, HOUR / parts))).await.unwrap();
    }
    feed.flush().await.unwrap();
    ask_ticklake(&client, &table, "quiet", true).await;
    client.promote(&table).await.unwrap();
    client.maintain(&table).await.unwrap();
    ask_ticklake(&client, &table, "quiet, compacted", true).await;

    // A mirror of the 100 newest rows of every key, in this process.
    let small: Arc<Vec<RecordBatch>> = Arc::new(batches(32, LIVE).iter().map(|batch| batch.arrow(&names)).collect());
    let mirror =
        client.mirror(&table, Selection::default(), Keep { rows: Some(100), time: None }, false).await.unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    let single = batches(1, 1).remove(0).arrow(&names);
    let mut ages = Vec::new();
    for _ in 0..1_000 {
        let seen = mirror.received().unwrap();
        let begun = Instant::now();
        feed.write(&with_times(&single, vec![now()])).await.unwrap();
        mirror.wait(seen, Duration::from_secs(5)).await.unwrap();
        ages.push(begun.elapsed().as_micros() as i64);
    }
    show("ticklake", "quiet", "mirror: a row arrives", ages, 1);
    let over = Arc::new(AtomicBool::new(false));
    let task = live(feed, small.clone(), over.clone());
    tokio::time::sleep(Duration::from_secs(1)).await;
    // How old the newest row of the mirror is. Rows come every 10 ms.
    let mut ages = Vec::new();
    let mut seen = mirror.received().unwrap();
    for _ in 0..300 {
        let more = mirror.wait(seen, Duration::from_secs(5)).await.unwrap();
        let at = now();
        let last = mirror.last().unwrap();
        let time = last.column_by_name("time").unwrap();
        let time = arrow_array::cast::AsArray::as_primitive::<arrow_array::types::TimestampMicrosecondType>(time);
        ages.push(at - time.values().iter().max().unwrap());
        seen = more;
    }
    show("ticklake", "live", "mirror: age of the newest batch", ages, LIVE);
    let key = |option: i64| SeriesKey::new(vec![format!("U{}", option % 97).as_str().into(), option.into()]).unwrap();
    asked("live", "mirror: rows of a key", 1_000, |option| {
        let found = mirror.rows(Some(&[key(option)])).unwrap().num_rows();
        async move { found }
    })
    .await;
    asked("live", "mirror: last row of every key", FEWER, |_| {
        let found = mirror.last().unwrap().num_rows();
        async move { found }
    })
    .await;
    drop(mirror);
    ask_ticklake(&client, &table, "live", false).await;
    over.store(true, SeqCst);
    task.await.unwrap().flush().await.unwrap();
}

fn read(db: &QuestDb, sql: &str) -> usize {
    let mut reader = db.borrow_reader().unwrap();
    let mut cursor = reader.execute(sql).unwrap();
    let mut rows = 0;
    while let Some(batch) = cursor.next_batch().unwrap() {
        rows += batch.row_count();
    }
    rows
}

fn ask_questdb(db: &QuestDb, state: &str, all: bool) {
    let ask = |question: &str, times: usize, sql: &dyn Fn(u64) -> String| {
        let (rng, mut ages, mut rows) = (&mut Rng::new(11), Vec::new(), 0);
        for _ in 0..times {
            let sql = sql(rng.below(KEYS));
            let begun = Instant::now();
            rows = read(db, &sql);
            ages.push(begun.elapsed().as_micros() as i64);
        }
        show("questdb", state, question, ages, rows);
    };
    ask("last row of a key", TIMES, &|key| {
        format!("SELECT * FROM r WHERE option_id = 'O{key}' LATEST ON time PARTITION BY option_id")
    });
    ask("last row of every key", FEWER, &|_| "SELECT * FROM r LATEST ON time PARTITION BY option_id".into());
    ask("a key, last minute", TIMES, &|key| {
        format!("SELECT * FROM r WHERE option_id = 'O{key}' AND time >= cast({} AS TIMESTAMP)", now() - MINUTE)
    });
    ask("a key, whole hour", TIMES, &|key| format!("SELECT * FROM r WHERE option_id = 'O{key}'"));
    if all {
        ask("every row", 10, &|_| "SELECT * FROM r".into());
    }
}

pub fn questdb(connection: &str, rows: usize) {
    let names = names(Shape::of("ticks"));
    let db = QuestDb::connect(&format!("{connection};sender_pool_min=1;sender_pool_max=1;")).unwrap();
    // The key as an indexed symbol, which is how QuestDB finds the rows of one.
    read(
        &db,
        "CREATE TABLE r (underlying SYMBOL CAPACITY 256, option_id SYMBOL CAPACITY 8192 INDEX, time TIMESTAMP, \
         value_00 DOUBLE, value_01 DOUBLE) TIMESTAMP(time) PARTITION BY HOUR WAL",
    );
    let words = |letter: &str, count: u64| {
        let (mut bytes, mut offsets) = (Vec::new(), vec![0]);
        for word in 0..count {
            bytes.extend_from_slice(format!("{letter}{word}").as_bytes());
            offsets.push(bytes.len() as i32);
        }
        (bytes, offsets)
    };
    let (underlyings, options) = (words("U", 97), words("O", KEYS));
    let mut sender = db.borrow_sender().unwrap();
    macro_rules! send {
        ($batch:expr, $times:expr) => {{
            let (batch, times): (&Batch, Vec<i64>) = ($batch, $times);
            let codes: Vec<i16> = batch.options.iter().map(|&option| option as i16).collect();
            let mut chunk = Chunk::new("r");
            chunk.symbol_i8("underlying", &batch.underlyings, &underlyings.1, &underlyings.0, None).unwrap();
            chunk.symbol_i16("option_id", &codes, &options.1, &options.0, None).unwrap();
            for (name, values) in names.iter().zip(&batch.values) {
                chunk.column_f64(name, values, None).unwrap();
            }
            chunk.at_micros(&times).unwrap();
            sender.flush(&mut chunk).unwrap();
        }};
    }
    let parts = (rows / BATCH) as i64;
    let start = now() - HOUR;
    for (part, batch) in (1..).zip(batches(parts as usize, BATCH)) {
        send!(&batch, times(BATCH, start + HOUR * part / parts, HOUR / parts));
    }
    sender.wait(AckLevel::Ok, Duration::from_secs(60)).unwrap();
    while one(&db, "SELECT count() FROM r") != Some(rows as i64) {
        std::thread::sleep(Duration::from_millis(20));
    }
    ask_questdb(&db, "quiet", true);
    let over = AtomicBool::new(false);
    let small = batches(32, LIVE);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            std::thread::sleep(Duration::from_secs(1));
            ask_questdb(&db, "live", false);
            over.store(true, SeqCst);
        });
        let mut next = Instant::now();
        for batch in small.iter().cycle() {
            if over.load(SeqCst) {
                break;
            }
            next += Duration::from_millis(10);
            std::thread::sleep(next.saturating_duration_since(Instant::now()));
            send!(batch, times(LIVE, now(), 10_000));
        }
        sender.wait(AckLevel::Ok, Duration::from_secs(60)).unwrap();
    });
}
