//! The node as it is: the same rows in few or in many batches, none of them published, asked for by a client over TCP.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use ticklake::iceberg::iceberg::spec::{Datum, NestedField, PrimitiveType, Schema, Type};
use ticklake::node::{Client, ProducerSettings};
use ticklake::table::{Lookup, Selection, TableSpec};
use ticklake::{Serve, open_store, serve, share};

use crate::{NAMES, START, name, quantile, quotes};

const KEYS: usize = 5_000;
const ROWS: usize = 500_000;
/// Keys that come one after the other.
const NEW: usize = 1_000;
const TABLE: &str = "market.quotes";

#[tokio::main]
pub async fn run() {
    for batch in [10, 100, 1_000, 10_000] {
        one(batch).await;
    }
}

/// The memory of the process, in bytes.
fn resident() -> f64 {
    let pages = std::fs::read_to_string("/proc/self/statm").unwrap();
    pages.split(' ').nth(1).unwrap().parse::<f64>().unwrap() * 4096.0
}

async fn one(batch: usize) {
    let directory = std::env::temp_dir().join(format!("ticklake-memory-{}-{batch}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let url = format!("file://{}/lake", directory.display());
    let client = Client::new(share(open_store(&url).await.unwrap(), &url, None));
    let kinds = [PrimitiveType::String, PrimitiveType::Timestamp].into_iter().chain(vec![PrimitiveType::Double; 4]);
    let fields = NAMES.iter().zip(kinds).enumerate();
    let fields =
        fields.map(|(at, (name, kind))| Arc::new(NestedField::required(at as i32 + 1, *name, Type::Primitive(kind))));
    let schema = Schema::builder().with_fields(fields).build().unwrap();
    client.create_table(TABLE, &TableSpec::new(&["symbol"], &[], Some("time")), schema).await.unwrap();
    let mut settings = Serve::new("a");
    settings.log = None;
    settings.limits.memory_bytes = 8 << 30;
    settings.limits.flush_bytes = 8 << 30;
    settings.limits.flush_every = Duration::from_secs(3_600);
    let node = serve(share(open_store(&url).await.unwrap(), &url, None), settings).await.unwrap();
    node.ready(Duration::from_secs(60)).await.unwrap();

    let rng = &mut ticklake::core::Rng::new(7);
    // Each is received before the next is sent, so none of them go together.
    let settings = ProducerSettings { ahead: 0, buffer_bytes: 1 << 30, ..ProducerSettings::default() };
    let mut feed = client.producer(TABLE, "feed", settings).await.unwrap();
    let rows: Vec<_> =
        (0..ROWS / batch).map(|at| quotes(rng, KEYS, batch, START + (at * batch) as i64, |key| key)).collect();
    // New keys go to the store first, which is not measured here.
    let all: Vec<_> = (0..KEYS).map(|key| quotes(rng, 1, 1, START - KEYS as i64 + key as i64, |_| key)).collect();
    let all = arrow_select::concat::concat_batches(&all[0].schema(), &all).unwrap();
    feed.write(&all).await.unwrap();
    // Some more, one after the other: each goes to the store before its batch is confirmed.
    let some: Vec<_> = (0..NEW).map(|at| quotes(rng, 1, 1, START - NEW as i64 + at as i64, |_| KEYS + at)).collect();
    let mut news = Vec::new();
    for part in some.chunks(NEW / 4) {
        let begun = Instant::now();
        for rows in part {
            feed.write(rows).await.unwrap();
        }
        news.push(begun.elapsed().as_secs_f64() * 1e3 / part.len() as f64);
    }
    let resident = resident();
    let begun = Instant::now();
    for rows in &rows {
        feed.write(rows).await.unwrap();
    }
    let write_us = begun.elapsed().as_secs_f64() * 1e6 / rows.len() as f64;
    let grown = (self::resident() - resident) / ROWS as f64;
    let held: usize =
        client.nodes().await.unwrap().values().filter_map(|(_, state)| Some(state.as_ref()?.memory)).sum();

    let (mut memory, mut last, mut read, mut newest, mut found) = (Vec::new(), Vec::new(), Vec::new(), Vec::new(), 0);
    for _ in 0..40 {
        let key = name(rng.below(KEYS as u64) as usize);
        let values = BTreeMap::from([("symbol".to_owned(), BTreeSet::from([key.as_str().into()]))]);
        let selection = Selection { values, ..Selection::default() };
        let lookup = Lookup::default().with("symbol", [Datum::string(&key)]);
        let time = |to: &mut Vec<f64>, begun: Instant| to.push(begun.elapsed().as_secs_f64() * 1e3);
        let begun = Instant::now();
        found +=
            client.recent(TABLE, &selection, false).await.unwrap().iter().map(|rows| rows.num_rows()).sum::<usize>();
        time(&mut memory, begun);
        let begun = Instant::now();
        client.recent(TABLE, &selection, true).await.unwrap();
        time(&mut last, begun);
        let begun = Instant::now();
        found -= client.read(TABLE, &lookup).await.unwrap().iter().map(|rows| rows.num_rows()).sum::<usize>();
        time(&mut read, begun);
        let begun = Instant::now();
        client.last(TABLE, &lookup).await.unwrap();
        time(&mut newest, begun);
    }
    assert_eq!(found, 0, "both ways to read give the same rows");
    let begun = Instant::now();
    feed.flush().await.unwrap();
    println!(
        "{{\"mode\": \"node\", \"keys\": {KEYS}, \"rows\": {ROWS}, \"batch\": {batch}, \"batches\": {}, \"write_us\": {write_us:.1}, \
         \"new_key_ms_first\": {:.2}, \"new_key_ms_last\": {:.2}, \
         \"node_bytes_per_row\": {:.1}, \"resident_per_row\": {grown:.1}, \"recent_ms\": {:.2}, \"recent_last_ms\": {:.2}, \"read_ms\": {:.2}, \"last_ms\": {:.2}, \
         \"flush_ms\": {:.0}}}",
        rows.len(),
        news[0],
        news[3],
        held as f64 / ROWS as f64,
        quantile(&mut memory, 0.5),
        quantile(&mut last, 0.5),
        quantile(&mut read, 0.5),
        quantile(&mut newest, 0.5),
        begun.elapsed().as_secs_f64() * 1e3
    );
    node.node.stop().await.unwrap();
    std::fs::remove_dir_all(directory).unwrap();
}
