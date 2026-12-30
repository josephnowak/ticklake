//! From the memory of a node to files on S3: what a segment costs until all of it is durable.

use std::sync::Arc;
use std::time::Instant;

use arrow_array::RecordBatch;
use arrow_select::concat::concat_batches;
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use ticklake::core::Rng;
use ticklake::iceberg::iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
use ticklake::node::Client;
use ticklake::table::{KeyIndex, SeriesTable, TableSpec};
use ticklake::{open_store, share};
use ticklake_store::{Condition, SharedStore};

use crate::layouts::{ByRow, CLUSTER, Input, Keys, Layout, NAMES, PerKey};
use crate::live::CLUSTERS;
use crate::{START, known, quantile, quotes};

const KEYS: usize = 5_000;
const BATCH: usize = 1_000;
const RUNS: usize = 7;

/// A segment in both forms.
struct Segment {
    batches: Vec<RecordBatch>,
    keys: Arc<PerKey<ByRow>>,
}

pub struct Place {
    pub store: SharedStore,
    pub table: Arc<SeriesTable>,
}

pub async fn place(url: &str) -> Place {
    let store = open_store(url).await.unwrap();
    let client = Client::new(share(store.clone(), url, None));
    let kinds = [PrimitiveType::String, PrimitiveType::Timestamp].into_iter().chain(vec![PrimitiveType::Double; 4]);
    let fields = NAMES.iter().zip(kinds).enumerate();
    let fields =
        fields.map(|(at, (name, kind))| Arc::new(NestedField::required(at as i32 + 1, *name, Type::Primitive(kind))));
    let mut fields: Vec<_> = fields.collect();
    let mut clusters = Vec::new();
    if *CLUSTERS > 0 {
        let kind = Type::Primitive(PrimitiveType::String);
        fields.push(Arc::new(NestedField::required(fields.len() as i32 + 1, CLUSTER, kind)));
        clusters.push(CLUSTER);
    }
    let schema = Schema::builder().with_fields(fields).build().unwrap();
    let spec = TableSpec::new(&["symbol"], &clusters, Some("time"));
    Place { table: client.create_table("market.quotes", &spec, schema).await.unwrap(), store }
}

fn segments(count: usize, rows: usize) -> (Vec<Arc<Segment>>, KeyIndex) {
    let (mut index, names): (KeyIndex, Keys) = known(KEYS);
    let rng = &mut Rng::new(17);
    let mut time = START;
    let made = (0..count).map(|_| {
        let keys = Arc::new(PerKey::<ByRow>::new(&names, 1));
        let batches = (0..rows / BATCH).map(|_| {
            let rows = quotes(rng, KEYS, BATCH, time, |key| key);
            time += BATCH as i64;
            keys.append(Input { ids: Arc::new(index.number(&rows).unwrap().ids), rows: rows.clone() });
            rows
        });
        Arc::new(Segment { batches: batches.collect(), keys })
    });
    (made.collect(), index)
}

/// Write a segment as `parts` files at once, or as a node does today if it is 0. The last call is the manifest that names them.
async fn write(place: &Place, segment: &Arc<Segment>, parts: usize, manifest: usize) -> f64 {
    let mut gather_ms = 0.0;
    let files: usize = if parts == 0 {
        let begun = Instant::now();
        let rows = concat_batches(&segment.batches[0].schema(), &segment.batches).unwrap();
        gather_ms = begun.elapsed().as_secs_f64() * 1e3;
        place.table.prepare(&rows, true).await.unwrap().len()
    } else {
        let jobs = (0..parts).map(|part| {
            let (segment, table) = (segment.clone(), place.table.clone());
            async move {
                let own = tokio::task::spawn_blocking(move || {
                    let begun = Instant::now();
                    (segment.keys.part(part, parts), begun.elapsed().as_secs_f64() * 1e3)
                });
                let (rows, ms) = own.await.unwrap();
                (table.prepare(&rows, true).await.unwrap().len(), ms)
            }
        });
        let done = futures_util::future::join_all(jobs).await;
        gather_ms = done.iter().map(|(_, ms)| *ms).fold(gather_ms, f64::max);
        done.iter().map(|(files, _)| files).sum()
    };
    assert!(files > 0);
    let body = Bytes::from(vec![b' '; 4096]);
    place.store.put(&format!("manifests/{manifest}"), body, Condition::Always).await.unwrap();
    gather_ms
}

async fn stored(place: &Place) -> (usize, u64) {
    let found = place.store.list("market/quotes/data/").await.unwrap();
    (found.len(), found.iter().map(|object| object.size).sum())
}

fn name(parts: usize) -> String {
    if parts == 0 { "batches, as today".into() } else { format!("keys/row, {parts} at once") }
}

#[tokio::main]
pub async fn run(url: &str) {
    assert!(url.contains("/testing/ticklake-"), "it deletes what it has written");
    let (memory, s3) = (place("memory://lake").await, place(url).await);
    let mut manifest = 0;
    for rows in [1_200_000, 5_000_000] {
        let (all, mut index) = segments(1, rows);
        let segment = &all[0];
        // What the lookup of keys takes, in rows as they come and in rows by key: the files need it again today.
        let whole = concat_batches(&segment.batches[0].schema(), &segment.batches).unwrap();
        for (order, rows) in [("as they came", &whole), ("by key", &segment.keys.part(0, 1))] {
            let begun = Instant::now();
            index.number(rows).unwrap();
            let ms = begun.elapsed().as_secs_f64() * 1e3;
            println!(
                "{{\"mode\": \"lookup\", \"rows\": {}, \"order\": \"{order}\", \"ms\": {ms:.1}}}",
                rows.num_rows()
            );
        }
        // One run of each after the other, so that a slow moment of S3 is not that of one way.
        let ways = [0, 1, 2, 4, 8];
        let mut times = vec![[Vec::new(), Vec::new(), Vec::new()]; ways.len()];
        let mut sizes = vec![(0, 0); ways.len()];
        for run in 0..RUNS {
            for (at, &parts) in ways.iter().enumerate() {
                for (to, place) in [(0, &memory), (1, &s3)] {
                    let before = if run == 0 { stored(place).await } else { (0, 0) };
                    manifest += 1;
                    let begun = Instant::now();
                    let gather = write(place, segment, parts, manifest).await;
                    times[at][to].push(begun.elapsed().as_secs_f64() * 1e3);
                    if to == 1 {
                        times[at][2].push(gather);
                        if run == 0 {
                            let after = stored(place).await;
                            sizes[at] = (after.0 - before.0, after.1 - before.1);
                        }
                    }
                }
            }
        }
        for ((parts, mut times), (files, bytes)) in ways.iter().zip(times).zip(sizes) {
            println!(
                "{{\"mode\": \"segment\", \"rows\": {rows}, \"way\": \"{}\", \"gather_ms\": {:.1}, \"without_store_ms\": {:.1}, \
                 \"s3_ms\": {:.1}, \"s3_max_ms\": {:.1}, \"files\": {files}, \"bytes_per_row\": {:.1}}}",
                name(*parts),
                quantile(&mut times[2], 0.5),
                quantile(&mut times[0], 0.5),
                quantile(&mut times[1], 0.5),
                quantile(&mut times[1], 1.0),
                bytes as f64 / rows as f64
            );
        }
    }
    // Many segments: one after the other, as today, or several on their way.
    let (all, _) = segments(12, 1_200_000);
    let ways = [(0, 1), (0, 2), (0, 4), (1, 1), (1, 4), (8, 1), (8, 2), (8, 4)];
    let mut speeds = vec![Vec::new(); ways.len()];
    for _ in 0..3 {
        for (at, &(parts, together)) in ways.iter().enumerate() {
            let begun = Instant::now();
            let jobs = all.iter().enumerate().map(|(n, segment)| {
                let s3 = &s3;
                async move { Ok::<_, ()>(write(s3, segment, parts, 1_000_000 + n).await) }
            });
            stream::iter(jobs).buffered(together).try_collect::<Vec<_>>().await.unwrap();
            speeds[at].push(12.0 * 1.2 / begun.elapsed().as_secs_f64());
        }
    }
    for ((parts, together), mut speeds) in ways.into_iter().zip(speeds) {
        println!(
            "{{\"mode\": \"sustained\", \"way\": \"{}\", \"segments_at_once\": {together}, \"m_rows_s\": {:.2}}}",
            name(parts),
            quantile(&mut speeds, 0.5)
        );
    }
    wipe(url).await;
}

/// Delete what a run has written.
pub async fn wipe(url: &str) {
    assert!(url.contains("/testing/ticklake-"), "only runs of this benchmark are deleted");
    let store = open_store(url).await.unwrap();
    let found = store.list("").await.unwrap();
    let gone = found.iter().map(|object| store.delete(&object.key));
    stream::iter(gone).buffer_unordered(64).try_collect::<Vec<_>>().await.unwrap();
    let left = store.list("").await.unwrap().len();
    if left > 0 {
        println!("# {left} objects are left");
    }
}
