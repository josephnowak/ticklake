//! What is made on top of a cluster: books, live bars, what was known, time travel and staged loads.

#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type, TimestampMicrosecondType};
use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use futures_util::stream;
use ticklake::core::{Clock, Error, SystemClock};
use ticklake::finance::{BookSpec, Side};
use ticklake::iceberg::iceberg::spec::{Datum, NestedField, PrimitiveType, Schema, Type};
use ticklake::node::{Client, Keep, ProducerSettings, ReplaySettings, Start, decode_chunk, encode_chunk};
use ticklake::table::{Bars, Lookup, Selection, TableSpec, Tail, count};
use ticklake::{Serve, open_store, serve, share};

struct Lake {
    directory: std::path::PathBuf,
    url: String,
    client: Client,
}

impl Drop for Lake {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

async fn lake() -> Lake {
    let name = format!("ticklake-{:032x}", ticklake_store::Ids::default().next().unwrap());
    let directory = std::env::temp_dir().join(name);
    std::fs::create_dir_all(&directory).unwrap();
    let url = format!("file://{}/lake", directory.display());
    let client = Client::new(share(open_store(&url).await.unwrap(), &url, None));
    Lake { directory, url, client }
}

const MINUTE: i64 = 60_000_000;
const DAY: i64 = 86_400_000_000;

type Delta = (i64, i64, i64, &'static str, Option<&'static str>, Option<f64>, Option<f64>);

fn deltas(rows: &[Delta]) -> RecordBatch {
    let columns: [(&str, ArrayRef); 8] = [
        ("symbol", Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0)))),
        ("time", Arc::new(TimestampMicrosecondArray::from_iter_values(rows.iter().map(|row| row.1)))),
        ("seq", Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2)))),
        ("action", Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3)))),
        ("side", Arc::new(rows.iter().map(|row| row.4).collect::<StringArray>())),
        ("price", Arc::new(rows.iter().map(|row| row.5).collect::<Float64Array>())),
        ("size", Arc::new(rows.iter().map(|row| row.6).collect::<Float64Array>())),
        ("order_id", Arc::new(rows.iter().map(|_| None::<i64>).collect::<Int64Array>())),
    ];
    RecordBatch::try_from_iter(columns).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_book_is_the_same_with_and_without_snapshots() {
    let lake = lake().await;
    let client = &lake.client;
    let spec = BookSpec { name: "market.book".into(), level: 2, every: 60 * MINUTE, lateness: 10 * MINUTE };
    client.create_book(&spec, &[("symbol".into(), PrimitiveType::Long)], &[]).await.unwrap();
    // Three days of changes, up to now.
    let now = SystemClock.now_us();
    let start = now - 2 * DAY - 3 * 60 * MINUTE;
    let mut rng = ticklake::core::Rng::new(1);
    let mut rows = Vec::new();
    for seq in 0..3000 {
        let side = if rng.below(2) == 0 { "B" } else { "A" };
        let price = if side == "B" { 100 - rng.below(8) } else { 101 + rng.below(8) } as f64;
        // Symbol 3 stops on the first day.
        let symbol = if seq < 500 { 1 + rng.below(3) } else { 1 + rng.below(2) } as i64;
        rows.push((
            symbol,
            start + seq * (now - start) / 3000,
            seq,
            "set",
            Some(side),
            Some(price),
            Some(rng.below(4) as f64),
        ));
    }
    let deltas_table = client.table("market.book_deltas").await.unwrap();
    deltas_table.write(&deltas(&rows[..2900]), Default::default()).await.unwrap();
    let times: Vec<i64> = (0..12).map(|at| start + at * (now - start) / 11).collect();
    let books = async |symbol: i64| {
        let lookup = Lookup::default().with("symbol", [Datum::long(symbol)]);
        let books = client.books_at("market.book", &lookup, &times).await.unwrap();
        books.iter().map(|book| (book.side(Side::Bid), book.side(Side::Ask), book.seq)).collect::<Vec<_>>()
    };
    let by_hand = |symbol: i64, rows: &[Delta]| {
        let mut wanted = Vec::new();
        for &time in &times {
            let mut sides = [BTreeMap::new(), BTreeMap::new()];
            let mut last = None;
            for row in rows.iter().filter(|row| row.0 == symbol && row.1 <= time) {
                let side = &mut sides[usize::from(row.4 == Some("A"))];
                side.insert(row.5.unwrap() as i64, row.6.unwrap());
                last = Some(row.2);
            }
            let levels = |side: &BTreeMap<i64, f64>| {
                side.iter()
                    .filter(|(_, size)| **size > 0.0)
                    .map(|(price, size)| (*price as f64, *size))
                    .collect::<Vec<_>>()
            };
            let bids: Vec<_> = levels(&sides[0]).into_iter().rev().collect();
            wanted.push((bids, levels(&sides[1]), last));
        }
        wanted
    };
    let plain = |books: Vec<(Vec<ticklake::finance::Level>, Vec<ticklake::finance::Level>, Option<i64>)>| {
        let levels =
            |side: &[ticklake::finance::Level]| side.iter().map(|level| (level.price, level.size)).collect::<Vec<_>>();
        books.iter().map(|(bids, asks, seq)| (levels(bids), levels(asks), *seq)).collect::<Vec<_>>()
    };
    for symbol in 1..=3 {
        assert_eq!(plain(books(symbol).await), by_hand(symbol, &rows[..2900]), "without snapshots");
    }
    let made = client.advance_book("market.book").await.unwrap().unwrap();
    assert!(made <= now - 10 * MINUTE && made > now - 130 * MINUTE);
    assert_eq!(client.advance_book("market.book").await.unwrap(), None);
    let snapshots = client.table("market.book_snapshots").await.unwrap().read(&Lookup::default()).await.unwrap();
    assert!(snapshots.iter().map(RecordBatch::num_rows).sum::<usize>() > 200);

    // The rest comes live, and the feed repeats some of it.
    let mut settings = Serve::new("a");
    settings.limits.flush_every = Duration::from_millis(200);
    let shared = share(open_store(&lake.url).await.unwrap(), &lake.url, None);
    let node = serve(shared, settings).await.unwrap();
    node.ready(Duration::from_secs(30)).await.unwrap();
    let mut feed = client.producer("market.book_deltas", "feed", ProducerSettings::default()).await.unwrap();
    feed.write(&deltas(&rows[2850..])).await.unwrap();
    for symbol in 1..=3 {
        assert_eq!(plain(books(symbol).await), by_hand(symbol, &rows), "with snapshots and live changes");
    }

    // A change that is a day late is missing from the snapshots, until they are made again.
    let (late, at) = (10_000, start + DAY + 1);
    rows.push((1, at, late, "set", Some("B"), Some(50.0), Some(7.0)));
    feed.write(&deltas(&rows[3000..])).await.unwrap();
    rows.sort_by_key(|row| (row.1, row.2));
    let is_seen = async || {
        let lookup = Lookup::default().with("symbol", [Datum::long(1)]);
        let books = client.books_at("market.book", &lookup, &[now]).await.unwrap();
        books[0].side(Side::Bid).iter().any(|level| (level.price, level.size) == (50.0, 7.0))
    };
    assert!(!is_seen().await);
    client.rebuild_book("market.book", at).await.unwrap();
    assert!(is_seen().await);
    assert_eq!(plain(books(1).await), by_hand(1, &rows), "its number is higher than those after it");

    // A row without a price stops nobody, and the snapshots know of it.
    let bad = [(2, now - MINUTE * 11, 20_000, "set", Some("B"), None, Some(1.0))];
    deltas_table.write(&deltas(&bad), Default::default()).await.unwrap();
    client.rebuild_book("market.book", start).await.unwrap();
    let of = |symbol: i64| Lookup::default().with("symbol", [Datum::long(symbol)]);
    let unknown = async |symbol: i64| client.books_at("market.book", &of(symbol), &[now]).await.unwrap()[0].unknown;
    assert_eq!((unknown(1).await, unknown(2).await), (0, 1));
    let nobody = client.books_at("market.book", &of(99), &[now]).await;
    assert!(matches!(nobody, Err(ticklake::core::Error::NotFound(_))), "{nobody:?}");
    let before = client.books_at("market.book", &of(1), &[start - DAY]).await.unwrap();
    assert!(before[0].is_empty(), "it has changes, but only later");
    node.node.stop().await.unwrap();
}

fn schema() -> Schema {
    let field = |id, name, kind| Arc::new(NestedField::required(id, name, Type::Primitive(kind)));
    let fields = [
        field(1, "symbol", PrimitiveType::Long),
        field(2, "time", PrimitiveType::Timestamp),
        field(3, "price", PrimitiveType::Double),
        Arc::new(NestedField::optional(4, "known", Type::Primitive(PrimitiveType::Timestamp))),
    ];
    Schema::builder().with_fields(fields).build().unwrap()
}

type Tick = (i64, i64, f64, Option<i64>);

fn ticks(rows: &[Tick]) -> RecordBatch {
    let columns: [(&str, ArrayRef); 4] = [
        ("symbol", Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0)))),
        ("time", Arc::new(TimestampMicrosecondArray::from_iter_values(rows.iter().map(|row| row.1)))),
        ("price", Arc::new(Float64Array::from_iter_values(rows.iter().map(|row| row.2)))),
        ("known", Arc::new(rows.iter().map(|row| row.3).collect::<TimestampMicrosecondArray>())),
    ];
    RecordBatch::try_from_iter(columns).unwrap()
}

fn prices(rows: &RecordBatch) -> Vec<f64> {
    let mut all = rows.column_by_name("price").unwrap().as_primitive::<Float64Type>().values().to_vec();
    all.sort_by(f64::total_cmp);
    all
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn revisions_versions_and_staged_loads() {
    let lake = lake().await;
    let client = &lake.client;
    let mut spec = TableSpec::new(&["symbol"], &[], Some("time"));
    spec.known_at = Some("known".into());
    let table = client.create_table("ref.eps", &spec, schema()).await.unwrap();
    // Period 1 is revised after period 2 came out.
    let rows = [(1, 1, 1.0, Some(10)), (1, 2, 2.0, Some(20)), (1, 1, 1.5, Some(30)), (2, 1, 9.0, Some(15))];
    table.write(&ticks(&rows), Default::default()).await.unwrap();
    let known = async |as_of, all| prices(&client.read_known("ref.eps", &Lookup::default(), as_of, all).await.unwrap());
    assert!(known(5, false).await.is_empty());
    assert_eq!(known(20, false).await, [1.0, 2.0, 9.0]);
    assert_eq!(known(30, false).await, [1.5, 2.0, 9.0]);
    assert_eq!(known(30, true).await, [1.0, 1.5, 2.0, 9.0]);
    assert_eq!(prices(&client.last("ref.eps", &Lookup::default()).await.unwrap()), [2.0, 9.0]);

    // A row that does not say when it became known gets the time of its writing.
    let before = SystemClock.now_us();
    tokio::time::sleep(Duration::from_millis(20)).await;
    table.write(&ticks(&[(1, 3, 3.0, None)]), Default::default()).await.unwrap();
    assert_eq!(known(before, false).await, [1.5, 2.0, 9.0]);
    assert_eq!(known(SystemClock.now_us(), false).await, [1.5, 2.0, 3.0, 9.0]);

    // The table as it was before that.
    let then = client.pin_as_of("ref.eps", before).await.unwrap();
    assert_eq!(then.read(&Lookup::default()).await.unwrap().iter().map(RecordBatch::num_rows).sum::<usize>(), 4);
    assert!(client.pin_as_of("ref.eps", 0).await.is_err());

    // Many workers write files, and one commit adds them all, once.
    let mut files = Vec::new();
    for worker in 0..5 {
        let rows: Vec<Tick> = (0..100).map(|at| (worker, DAY + at, at as f64, Some(1))).collect();
        files.extend(table.stage(stream::iter([Ok(ticks(&rows))]), 1 << 30).await.unwrap());
    }
    let count = async || table.read(&Lookup::default()).await.unwrap().iter().map(RecordBatch::num_rows).sum::<usize>();
    assert_eq!(count().await, 5);
    for _ in 0..2 {
        table.publish(&files, false, Some("load-1".into())).await.unwrap();
        assert_eq!(count().await, 505);
    }
    let again = table.stage(stream::iter([Ok(ticks(&[(1, DAY, 7.0, None)]))]), 1 << 30).await.unwrap();
    table.publish(&again, true, None).await.unwrap();
    assert_eq!(count().await, 6, "the day was replaced");
    assert_eq!(table.first_time(&Tail::default()).await.unwrap(), Some(1));
}

/// The last state of every bar that a follower gave is what the table says at the end.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bars_are_followed_live() {
    let lake = lake().await;
    let client = &lake.client;
    let table =
        client.create_table("market.ticks", &TableSpec::new(&["symbol"], &[], Some("time")), schema()).await.unwrap();
    let first: Vec<Tick> = (0..200).map(|at| (at % 3, at * MINUTE / 7, at as f64, None)).collect();
    table.write(&ticks(&first), Default::default()).await.unwrap();
    let mut settings = Serve::new("a");
    settings.limits.flush_every = Duration::from_millis(200);
    let shared = share(open_store(&lake.url).await.unwrap(), &lake.url, None);
    let node = serve(shared, settings).await.unwrap();
    node.ready(Duration::from_secs(30)).await.unwrap();

    let bars = Bars::ohlcv(5 * MINUTE, "price", "price").with("count", count());
    let selection = Selection { from: Some(0), ..Selection::default() };
    let mut live = client.follow_bars("market.ticks", selection, bars.clone(), true, 3).await.unwrap();
    let mut feed = client.producer("market.ticks", "feed", ProducerSettings::default()).await.unwrap();
    for part in 0..6 {
        let rows: Vec<Tick> =
            (0..100).map(|at| (at % 3, (part * 100 + at) * MINUTE / 5, (at * 7 % 31) as f64, None)).collect();
        feed.write(&ticks(&rows)).await.unwrap();
    }
    // Very late rows, of bars that are no longer in the memory of the follower.
    feed.write(&ticks(&[(1, 3, 1000.0, None), (2, 6 * MINUTE, -5.0, None)])).await.unwrap();
    feed.flush().await.unwrap();
    let state = |rows: &RecordBatch, all: &mut BTreeMap<(i64, i64), (f64, f64, i64)>| {
        let column = |name: &str| rows.column_by_name(name).unwrap();
        let (symbols, times) =
            (column("symbol").as_primitive::<Int64Type>(), column("time").as_primitive::<TimestampMicrosecondType>());
        let (highs, volumes) =
            (column("high").as_primitive::<Float64Type>(), column("volume").as_primitive::<Float64Type>());
        let counts = column("count").as_primitive::<Int64Type>();
        for row in 0..rows.num_rows() {
            all.insert(
                (symbols.value(row), times.value(row)),
                (highs.value(row), volumes.value(row), counts.value(row)),
            );
        }
    };
    let mut wanted = BTreeMap::new();
    state(&client.aggregate("market.ticks", &Lookup::default(), &bars).await.unwrap(), &mut wanted);
    let mut found = BTreeMap::new();
    for _ in 0..50 {
        if found == wanted {
            break;
        }
        if let Some(rows) = live.next(Duration::from_secs(1)).await.unwrap() {
            state(&rows, &mut found);
        }
    }
    assert_eq!(found, wanted);
    live.close().await.unwrap();
    node.node.stop().await.unwrap();
}

/// The node that has the ticks has their bars, sends them to a mirror, and publishes both together. The scheduler does nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_keeps_the_bars_of_its_keys() {
    let lake = lake().await;
    let client = &lake.client;
    let table =
        client.create_table("market.ticks", &TableSpec::new(&["symbol"], &[], Some("time")), schema()).await.unwrap();
    // Before the node starts: it has to read these for the bars that they are in.
    let first: Vec<Tick> = (0..200).map(|at| (at % 3, at * MINUTE / 7, at as f64, None)).collect();
    table.write(&ticks(&first), Default::default()).await.unwrap();
    let bars = Bars::ohlcv(5 * MINUTE, "price", "price").with("count", count());
    table.create_bars(&ticklake_store::Ids::default(), "market.bars", &bars).await.unwrap();
    let mut settings = Serve::new("a");
    settings.limits.flush_every = Duration::from_millis(200);
    settings.maintenance.promote_every = Duration::from_secs(3600);
    let shared = share(open_store(&lake.url).await.unwrap(), &lake.url, None);
    let node = serve(shared, settings).await.unwrap();
    node.ready(Duration::from_secs(30)).await.unwrap();

    let selection = Selection { from: Some(0), ..Selection::default() };
    let mirror = client.mirror("market.bars", selection, Keep::default(), false).await.unwrap();
    let mut feed = client.producer("market.ticks", "feed", ProducerSettings::default()).await.unwrap();
    // A microsecond later than the others: of two rows of one time either can be the first.
    for part in 0..6 {
        let rows: Vec<Tick> =
            (0..100).map(|at| (at % 3, (part * 100 + at) * MINUTE / 5 + 1, (at * 7 % 31) as f64, None)).collect();
        feed.write(&ticks(&rows)).await.unwrap();
    }
    // Very late, of a bar that the node has forgotten.
    feed.write(&ticks(&[(1, 3, 1000.0, None)])).await.unwrap();
    feed.flush().await.unwrap();

    let everything = Lookup::default();
    let sorted = |rows: &[RecordBatch]| {
        let rows = arrow_select::concat::concat_batches(&rows[0].schema(), rows).unwrap();
        let rows = ticklake::table::last_of(&rows, &["symbol", "time"], None).unwrap();
        (0..rows.num_columns()).map(|at| format!("{:?}", rows.column(at))).collect::<Vec<_>>()
    };
    let wanted = sorted(&[client.aggregate("market.ticks", &everything, &bars).await.unwrap()]);
    assert_eq!(sorted(&client.read("market.bars", &everything).await.unwrap()), wanted);
    let mut same = false;
    for _ in 0..100 {
        same = sorted(&[mirror.rows(None).unwrap()]) == wanted;
        if same {
            break;
        }
        mirror.wait(mirror.received().unwrap(), Duration::from_millis(100)).await.unwrap();
    }
    assert!(same, "the mirror has the bars of all rows");

    let store = open_store(&lake.url).await.unwrap();
    let manifests = ticklake::node::Manifest::all(&store, "market.ticks").await.unwrap();
    let segments: Vec<_> = manifests.iter().flat_map(|found| &found.body.segments).collect();
    assert!(!segments.is_empty() && segments.iter().all(|segment| !segment.bars["market.bars"].is_empty()));

    let refused = match client.producer("market.bars", "feed", ProducerSettings::default()).await {
        Ok(mut feed) => feed.write(&client.read("market.bars", &everything).await.unwrap()[0]).await.err(),
        Err(error) => Some(error),
    };
    assert!(matches!(refused, Some(Error::InvalidRequest(_))), "{refused:?}");

    client.promote("market.bars").await.unwrap();
    let stored = client.table("market.bars").await.unwrap().read(&everything).await.unwrap();
    assert_eq!(sorted(&stored), wanted, "in Iceberg alone");
    node.node.stop().await.unwrap();
}

/// The parts of a read, a mirror and a replay all have the rows that a read has.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reads_are_divided_mirrored_and_replayed() {
    let lake = lake().await;
    let client = &lake.client;
    let mut settings = Serve::new("a");
    settings.limits.flush_every = Duration::from_secs(3600);
    let shared = share(open_store(&lake.url).await.unwrap(), &lake.url, None);
    let node = serve(shared, settings).await.unwrap();
    node.ready(Duration::from_secs(30)).await.unwrap();
    let everything = Lookup::default();
    for unique in [false, true] {
        let name = if unique { "market.unique" } else { "market.plain" };
        let mut spec = TableSpec::new(&["symbol"], &[], Some("time"));
        spec.unique = unique;
        let table = client.create_table(name, &spec, schema()).await.unwrap();
        // Four writes over five days. In the later ones half of the cells were there before.
        for part in 0..4 {
            let rows: Vec<Tick> = (0..300)
                .map(|at| ((part * 150 + at) % 7, (part * 150 + at) * DAY / 150, (part * 1000 + at) as f64, None))
                .collect();
            table.write(&ticks(&rows), Default::default()).await.unwrap();
        }
        let selection = Selection { from: Some(0), ..Selection::default() };
        let mirror = client.mirror(name, selection, Keep { rows: Some(40), time: None }, false).await.unwrap();
        let mut feed = client.producer(name, "feed", ProducerSettings::default()).await.unwrap();
        let live: Vec<Tick> =
            (0..50).map(|at| ((580 + at) % 7, (580 + at) * DAY / 150, 9000.0 + at as f64, None)).collect();
        feed.write(&ticks(&live)).await.unwrap();

        let whole: Vec<f64> = client.read(name, &everything).await.unwrap().iter().flat_map(prices).collect();
        let sorted = |mut all: Vec<f64>| {
            all.sort_by(f64::total_cmp);
            all
        };
        let whole = sorted(whole);
        assert_eq!(whole.len(), if unique { 750 } else { 1250 });
        let pinned = client.pin(name).await.unwrap();
        for lookup in [everything.clone(), everything.clone().select(&["price"])] {
            let chunks = pinned.split(&lookup, 200).await.unwrap();
            assert!(chunks.len() > 2, "{}", chunks.len());
            let mut found = Vec::new();
            for chunk in &chunks {
                // As another process would have it.
                let chunk = decode_chunk(encode_chunk(chunk).unwrap().into()).unwrap();
                found.extend(client.read_chunk(&chunk).await.unwrap().iter().flat_map(prices));
            }
            assert_eq!(sorted(found), whole, "unique: {unique}");
        }
        let one = everything.clone().with("symbol", [Datum::long(3)]).from(Datum::timestamp_micros(DAY));
        let mut found = Vec::new();
        for chunk in pinned.split(&one, 50).await.unwrap() {
            found.extend(client.read_chunk(&chunk).await.unwrap().iter().flat_map(prices));
        }
        let wanted = client.read(name, &one).await.unwrap();
        assert_eq!(sorted(found), sorted(wanted.iter().flat_map(prices).collect()));

        let mut replay =
            client.replay(name, &everything, &ReplaySettings { batch_rows: 100, ..Default::default() }).await.unwrap();
        let (mut played, mut last) = (Vec::new(), i64::MIN);
        while let Some(rows) = replay.next().await.unwrap() {
            for time in ticklake::table::times_of(&rows, "time").unwrap() {
                assert!(time >= last);
                last = time;
            }
            played.extend(prices(&rows));
        }
        assert_eq!(sorted(played), whole);

        let all = if unique { 800 } else { 1250 };
        for _ in 0..100 {
            if mirror.received().unwrap() >= all {
                break;
            }
            mirror.wait(mirror.received().unwrap(), Duration::from_millis(100)).await.unwrap();
        }
        let newest = client.last(name, &everything).await.unwrap();
        assert_eq!(prices(&mirror.last().unwrap()), prices(&newest));
        let kept = mirror.rows(None).unwrap();
        assert_eq!(kept.num_rows(), 7 * 40);
        assert!(prices(&kept).ends_with(&prices(&ticks(&live))));
    }

    // Two seconds of data in a tenth of one.
    let table =
        client.create_table("market.slow", &TableSpec::new(&["symbol"], &[], Some("time")), schema()).await.unwrap();
    let rows: Vec<Tick> = (0..200).map(|at| (1, at * 10_000, at as f64, None)).collect();
    table.write(&ticks(&rows), Default::default()).await.unwrap();
    let how = ReplaySettings { speed: Some(20.0), ..Default::default() };
    let mut replay = client.replay("market.slow", &everything, &how).await.unwrap();
    let begun = std::time::Instant::now();
    let mut parts = 0;
    while replay.next().await.unwrap().is_some() {
        parts += 1;
    }
    assert!(begun.elapsed() >= Duration::from_millis(99) && parts > 1);
    node.node.stop().await.unwrap();
}

/// What the memory of the nodes says is what was sent, before and after it was published.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_memory_of_nodes_answers() {
    let lake = lake().await;
    let client = &lake.client;
    client.create_table("market.ticks", &TableSpec::new(&["symbol"], &[], Some("time")), schema()).await.unwrap();
    let mut settings = Serve::new("a");
    settings.limits.flush_every = Duration::from_millis(100);
    let node = serve(share(open_store(&lake.url).await.unwrap(), &lake.url, None), settings).await.unwrap();
    node.ready(Duration::from_secs(30)).await.unwrap();
    let mut feed = client.producer("market.ticks", "feed", ProducerSettings::default()).await.unwrap();
    let mut rng = ticklake::core::Rng::new(5);
    let mut all: Vec<Tick> = Vec::new();
    let sorted = |rows: &[RecordBatch]| {
        let mut found: Vec<f64> = rows.iter().flat_map(prices).collect();
        found.sort_by(f64::total_cmp);
        found
    };
    for round in 0..40 {
        // Late rows, rows of the same time, and small and large batches.
        let count = [1, 30, 700][rng.below(3) as usize];
        let rows: Vec<Tick> = (0..count)
            .map(|at| (rng.below(20) as i64, round * 1_000 + rng.below(3_000) as i64, (all.len() + at) as f64, None))
            .collect();
        feed.write(&ticks(&rows)).await.unwrap();
        all.extend(&rows);
        if round % 7 == 3 {
            feed.flush().await.unwrap();
        }
        let one = rng.below(21) as i64;
        let some = [one, rng.below(21) as i64];
        for symbols in [Some(vec![one]), Some(some.to_vec()), None] {
            let mut selection = Selection::default();
            if let Some(symbols) = &symbols {
                selection.values = [("symbol".to_owned(), symbols.iter().map(|&one| one.into()).collect())].into();
            }
            for bounds in [None, Some((round * 500, round * 1_000))] {
                (selection.from, selection.until) = (bounds.map(|bounds| bounds.0), bounds.map(|bounds| bounds.1));
                let own: Vec<&Tick> = all
                    .iter()
                    .filter(|row| symbols.as_ref().is_none_or(|symbols| symbols.contains(&row.0)))
                    .filter(|row| bounds.is_none_or(|(from, until)| (from..until).contains(&row.1)))
                    .collect();
                let mut wanted: Vec<f64> = own.iter().map(|row| row.2).collect();
                wanted.sort_by(f64::total_cmp);
                assert_eq!(sorted(&client.recent("market.ticks", &selection, false).await.unwrap()), wanted);
                let mut newest = BTreeMap::<i64, (i64, f64)>::new();
                for row in own {
                    let held = newest.entry(row.0).or_insert((row.1, row.2));
                    if row.1 >= held.0 {
                        *held = (row.1, row.2);
                    }
                }
                let mut wanted: Vec<f64> = newest.values().map(|row| row.1).collect();
                wanted.sort_by(f64::total_cmp);
                let found = client.recent("market.ticks", &selection, true).await.unwrap();
                assert_eq!(sorted(&found), wanted, "round {round}: {selection:?}");
            }
        }
    }
    node.node.stop().await.unwrap();
}

/// A table that nobody writes any more gives its place in memory to one that is written.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_quiet_table_gives_its_memory_away() {
    let lake = lake().await;
    let client = &lake.client;
    let mut settings = Serve::new("a");
    settings.limits.memory_bytes = 1 << 20;
    let node = serve(share(open_store(&lake.url).await.unwrap(), &lake.url, None), settings).await.unwrap();
    node.ready(Duration::from_secs(30)).await.unwrap();
    // 25 bytes each, so 10,000 are a quarter of the memory.
    let rows: Vec<Tick> = (0..10_000).map(|at| (at % 50, at, at as f64, None)).collect();
    let count = async |table: &str| {
        let found = client.recent(table, &Selection::default(), false).await.unwrap();
        found.iter().map(RecordBatch::num_rows).sum::<usize>()
    };
    for (table, parts) in [("market.quiet", 3), ("market.busy", 3)] {
        client.create_table(table, &TableSpec::new(&["symbol"], &[], Some("time")), schema()).await.unwrap();
        let mut feed = client.producer(table, "feed", ProducerSettings::default()).await.unwrap();
        for _ in 0..parts {
            feed.write(&ticks(&rows)).await.unwrap();
            feed.flush().await.unwrap();
        }
        assert_eq!(count(table).await, 30_000, "the newest rows are in memory");
    }
    assert!(count("market.quiet").await < 30_000, "the oldest rows had to leave");
    node.node.stop().await.unwrap();
}

/// Rows that a subscriber can no longer get are an error, and never a silent gap.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subscriber_that_was_away_too_long_is_told() {
    let lake = lake().await;
    let client = &lake.client;
    client.create_table("market.ticks", &TableSpec::new(&["symbol"], &[], Some("time")), schema()).await.unwrap();
    let mut settings = Serve::new("a");
    // It loses its place with the first rows, and segments go as soon as Iceberg has them.
    (settings.limits.queue_bytes, settings.limits.keep) = (1, Duration::ZERO);
    settings.limits.flush_every = Duration::from_millis(20);
    settings.maintenance.promote_every = Duration::from_millis(10);
    let node = serve(share(open_store(&lake.url).await.unwrap(), &lake.url, None), settings).await.unwrap();
    node.ready(Duration::from_secs(30)).await.unwrap();
    let durable = Start { durable: true, ..Start::default() };
    let mut live = client.subscribe("market.ticks", Selection::default(), durable).await.unwrap();
    assert!(live.next(Duration::from_millis(1)).await.unwrap().is_none());
    let mut feed = client.producer("market.ticks", "feed", ProducerSettings::default()).await.unwrap();
    for at in 0..40 {
        feed.write(&ticks(&[(1, at, 1.0, None)])).await.unwrap();
        feed.flush().await.unwrap();
        if at == 0 {
            let rows = live.next(Duration::from_secs(20)).await.unwrap().unwrap();
            assert_eq!(rows.num_rows(), 1, "what is still there is given");
        } else {
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    }
    let told = async {
        loop {
            match live.next(Duration::from_secs(1)).await {
                Ok(_) => {}
                Err(error) => return error,
            }
        }
    };
    let error = tokio::time::timeout(Duration::from_secs(20), told).await.unwrap();
    assert!(matches!(error, Error::Outdated(_)), "{error}");
    node.node.stop().await.unwrap();
}

/// Of several revisions of a row the last one counts, also if they come to Iceberg together.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_last_revision_counts() {
    let lake = lake().await;
    let client = &lake.client;
    let mut spec = TableSpec::new(&["symbol"], &[], Some("time"));
    spec.unique = true;
    let table = client.create_table("market.ticks", &spec, schema()).await.unwrap();
    let start = async || {
        let mut settings = Serve::new("a");
        settings.limits.flush_every = Duration::from_millis(20);
        settings.maintenance.promote_every = Duration::from_secs(3600);
        let node = serve(share(open_store(&lake.url).await.unwrap(), &lake.url, None), settings).await.unwrap();
        node.ready(Duration::from_secs(30)).await.unwrap();
        node
    };
    let mut revision = 0.0;
    // The second life of the node has the same keys under the same map.
    for _ in 0..2 {
        let node = start().await;
        let mut feed = client.producer("market.ticks", "feed", ProducerSettings::default()).await.unwrap();
        for _ in 0..6 {
            revision += 1.0;
            let rows: Vec<Tick> = (0..20).map(|symbol| (symbol, 1, revision, None)).collect();
            feed.write(&ticks(&rows)).await.unwrap();
            feed.flush().await.unwrap();
            assert_eq!(prices(&client.last("market.ticks", &Lookup::default()).await.unwrap()), [revision; 20]);
        }
        node.node.stop().await.unwrap();
    }
    let node = start().await;
    client.promote("market.ticks").await.unwrap();
    let stored = table.read(&Lookup::default()).await.unwrap();
    assert_eq!(stored.iter().flat_map(prices).collect::<Vec<_>>(), [revision; 20]);
    node.node.stop().await.unwrap();
}

/// What the first page of the documentation shows, with several keys, times of all kinds, and what cannot work.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scan_is_narrowed_step_by_step() {
    let own = lake().await;
    let lake = ticklake::Lake::open(&own.url).await.unwrap();
    let columns = ticklake::table::arrow_schema(&schema()).unwrap();
    let spec = TableSpec::new(&["symbol"], &[], Some("time"));
    let table = lake.create_table("market.ticks", &spec, &columns).await.unwrap();
    let hour = 3_600_000_000;
    let of = |hours: std::ops::Range<i64>| -> Vec<_> {
        hours.flat_map(|at| (1..=3).map(move |symbol| (symbol, at * hour, (symbol * 100 + at) as f64, None))).collect()
    };
    table.write(&ticks(&of(0..24))).await.unwrap();
    let node = lake.serve("a").await.unwrap();
    let mut feed = table.producer("feed").await.unwrap();
    feed.write(&ticks(&of(24..48))).await.unwrap();
    feed.receive().await.unwrap();

    let count = async |rows: ticklake::TableScan| {
        rows.collect().await.unwrap().iter().map(RecordBatch::num_rows).sum::<usize>()
    };
    let some = || table.scan();
    assert_eq!(count(some()).await, 3 * 48);
    assert_eq!(count(some().with("symbol", [1, 3])).await, 2 * 48);
    assert_eq!(count(some().with("symbol", [1, 3]).with("symbol", [3, 2])).await, 48, "both must hold");
    assert_eq!(count(some().with("symbol", Vec::<i64>::new())).await, 0, "none of them");
    assert_eq!(count(some().between("1970-01-01T23:00:00Z", "1970-01-02T01:00:00Z")).await, 3 * 2);
    assert_eq!(count(some().from(47 * hour)).await, 3);
    let later = std::time::UNIX_EPOCH + Duration::from_secs(3600);
    assert_eq!(count(some().with("symbol", [2]).until(later)).await, 1);
    let calendar = ticklake::Calendar::Times(vec![0, 23 * hour, 47 * hour, 48 * hour]);
    let grid = ticklake::MatrixRead { fields: Some(vec!["price".into()]), ..ticklake::MatrixRead::whole(calendar) };
    let batch = table.read_matrix(grid).await.unwrap();
    let values = batch.field("price").unwrap();
    assert_eq!(
        (batch.shape(), &values[..9]),
        ((4, 3), &[100.0, 200.0, 300.0, 123.0, 223.0, 323.0, 147.0, 247.0, 347.0][..])
    );
    assert!(values[9..].iter().all(|value| value.is_nan()));
    let rows = some().with("symbol", [2]).columns(["price"]).collect().await.unwrap();
    assert!(rows.iter().all(|rows| rows.num_columns() == 1));
    assert_eq!(some().with("symbol", [1, 2]).last().await.unwrap().num_rows(), 2);
    assert!(matches!(some().with("price", [1]).collect().await, Err(Error::InvalidRequest(_))));
    assert!(matches!(some().from("soon").collect().await, Err(Error::InvalidRequest(_))));
    assert!(matches!(some().columns(["price"]).subscribe(Start::default()).await, Err(Error::InvalidRequest(_))));

    let mut live = some().with("symbol", [2]).subscribe(Start { history: true, ..Start::default() }).await.unwrap();
    let mut found = 0;
    while found < 48 {
        found += live.next(Duration::from_secs(20)).await.unwrap().expect("the rows of now").num_rows();
    }
    assert_eq!(found, 48);
    node.stop().await.unwrap();
}
