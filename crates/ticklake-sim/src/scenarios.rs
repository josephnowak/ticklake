//! Small clusters in which one thing happens, and what must come of it, in simulated time. So a slow machine changes nothing,
//! and a limit of 200 ms is about how the code waits, and not about who else works on the machine.

#![cfg(test)]
#![allow(clippy::unwrap_used)]

use std::sync::{Arc, PoisonError};
use std::time::Duration;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use ticklake_core::Error;
use ticklake_iceberg::{Catalog, Retry};
use ticklake_node::{Client, Node, NodeConfig, Overflow, ProducerSettings, Shared};
use ticklake_store::{Ids, MemoryStore};
use ticklake_table::{Age, Data, Lookup, Piece, Selection, SeriesTable, TableSpec};
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep};

use crate::cluster::{SimNetwork, TABLE, Wires, numbers, schema};
use crate::{Dice, SimClock, SimStore, Weather};

/// The store has no faults. Calls take as long as in the other simulations.
struct Small {
    dice: Dice,
    began: Instant,
    memory: MemoryStore,
    wires: Arc<Wires>,
}

impl Small {
    fn run(play: impl AsyncFnOnce(Self)) {
        ticklake_table::run_inline();
        crate::run(async {
            let (memory, wires) = (MemoryStore::new(), Arc::default());
            play(Self { dice: Dice::new(1), began: Instant::now(), memory, wires }).await;
        });
    }

    fn machine(&self, name: &str) -> Shared {
        let store = Arc::new(SimStore {
            inner: self.memory.clone(),
            dice: self.dice.clone(),
            weather: Weather { error: 0.0, lost: 0.0, unanswered: 0.0, slow: 0.0 },
            calm: Arc::default(),
        });
        let clock = Arc::new(SimClock::new(self.began, 0));
        let ids = Ids::seeded(self.dice.below(u64::MAX));
        Shared {
            catalog: Catalog::new(store.clone(), "sim://lake", clock.clone(), ids.clone(), Retry::default()),
            store,
            clock,
            ids,
            network: Arc::new(SimNetwork { wires: self.wires.clone(), dice: self.dice.clone(), own: name.into() }),
        }
    }

    async fn client(&self) -> (Client, Arc<SeriesTable>) {
        self.client_with(|spec| spec.split.keys = Some(20)).await
    }

    async fn client_with(&self, change: impl FnOnce(&mut TableSpec)) -> (Client, Arc<SeriesTable>) {
        let client = Client::new(self.machine("client"));
        let mut spec = TableSpec::new(&["option"], &["underlying"], Some("time"));
        change(&mut spec);
        let table = client.create_table(TABLE, &spec, schema()).await.unwrap();
        (client, table)
    }

    async fn start(&self, name: &str) -> JoinHandle<()> {
        let node = Node::new(NodeConfig::new(name, name), self.machine(name)).unwrap();
        self.wires.nodes.lock().unwrap_or_else(PoisonError::into_inner).insert(name.into(), node.clone());
        let work = tokio::spawn({
            let node = node.clone();
            async move { node.run().await }
        });
        for _ in 0..600 {
            if node.is_active() {
                return work;
            }
            sleep(Duration::from_millis(100)).await;
        }
        panic!("{name} does not come up");
    }

    fn crash(&self, name: &str, work: &JoinHandle<()>) {
        self.wires.nodes.lock().unwrap_or_else(PoisonError::into_inner).remove(name);
        work.abort();
    }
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

fn sorted(batches: &[RecordBatch]) -> Vec<i64> {
    let mut found = numbers(batches);
    found.sort_unstable();
    found
}

/// Another producer's key is refused alone, also if its rows went together with others. Once it is free, it can be written.
#[test]
fn a_key_is_refused_alone_until_it_is_free() {
    Small::run(async |world| {
        let (client, _) = world.client_with(|spec| spec.claim_idle_s = Some(60)).await;
        world.start("a").await;
        let producer = async |name: &str, ahead| {
            client.producer(TABLE, name, ProducerSettings { ahead, ..ProducerSettings::default() }).await.unwrap()
        };
        let count = async || client.read(TABLE, &Lookup::default()).await.map(|rows| numbers(&rows).len()).unwrap();
        let mut first = producer("first", 0).await;
        first.write(&rows(0..3)).await.unwrap();
        let mut waiting = 3;
        for ahead in [0, 100] {
            let mut second = producer("second", ahead).await;
            // Options 0 to 39, three of which belong to the first one.
            let mut told = 0;
            for part in 0..10 {
                let done = second.write(&rows(40..80).slice(part * 4, 4)).await;
                told += usize::from(matches!(done, Err(Error::Claimed(_))));
            }
            told += usize::from(matches!(second.receive().await, Err(Error::Claimed(_))));
            assert!(told > 0);
            waiting += 37;
            assert_eq!(count().await, waiting, "all but three rows, with {ahead} ahead");
        }
        assert_eq!(client.retire(TABLE, &[0.into()]).await.unwrap(), 1);
        producer("second", 0).await.write(&rows(80..81)).await.unwrap();
        assert!(matches!(first.write(&rows(0..1)).await, Err(Error::Claimed(_))), "it has the key no more");
        // Nothing comes of option 1 for more than a minute.
        sleep(Duration::from_secs(90)).await;
        producer("third", 0).await.write(&rows(81..82)).await.unwrap();
        assert_eq!(count().await, waiting + 2);
    });
}

/// Nodes publish seldom, but at once if somebody waits for it or if a producer has no room left.
#[test]
fn nodes_publish_when_somebody_needs_it() {
    Small::run(async |world| {
        let (client, _) = world.client().await;
        world.start("a").await;
        let settings = ProducerSettings { buffer_bytes: 200_000, ..ProducerSettings::default() };
        let mut feed = client.producer(TABLE, "feed", settings).await.unwrap();
        let began = Instant::now();
        for part in 0..20 {
            feed.write(&rows(part * 1000..(part + 1) * 1000)).await.unwrap();
        }
        feed.flush().await.unwrap();
        assert_eq!(feed.buffered(), 0);
        // By itself it would publish after 30 s.
        assert!(began.elapsed() < Duration::from_secs(25), "{:?}", began.elapsed());
    });
}

/// With nobody there, a producer that must not wait goes on, and counts what it gave up.
#[test]
fn a_producer_that_drops_never_waits() {
    Small::run(async |world| {
        let (client, _) = world.client().await;
        let work = world.start("a").await;
        let settings =
            ProducerSettings { overflow: Overflow::Drop, buffer_bytes: 3_000_000, ..ProducerSettings::default() };
        let mut feed = client.producer(TABLE, "feed", settings).await.unwrap();
        feed.write(&rows(0..1000)).await.unwrap();
        feed.receive().await.unwrap();
        world.crash("a", &work);
        let mut slowest = Duration::ZERO;
        for part in 1..200 {
            let one = Instant::now();
            let _ = feed.write(&rows(part * 1000..(part + 1) * 1000)).await;
            slowest = slowest.max(one.elapsed());
            sleep(Duration::from_millis(5)).await;
        }
        assert!(slowest < Duration::from_millis(200), "{slowest:?}");
        assert!(feed.buffered() <= 3_100_000 && feed.lost() > 50_000, "{} {}", feed.buffered(), feed.lost());
        // What it still has comes to the next node, the newest rows among it.
        world.start("a").await;
        let mut last = feed.flush().await;
        for _ in 0..20 {
            if last.is_ok() {
                break;
            }
            last = feed.flush().await;
        }
        last.unwrap();
        let found = sorted(&client.read(TABLE, &Lookup::default()).await.unwrap());
        assert_eq!(found.len() as u64 + feed.lost(), 200_000);
        assert_eq!(found.last(), Some(&199_999));
    });
}

/// A table is deleted with its files while nodes have rows of it, and one of them dies before or while that happens. Then nothing
/// of it is left, and another table of the same name has its own rows alone, also once the dead node is back.
#[test]
fn a_deleted_table_leaves_nothing() {
    // Which node dies, if any, and when: before the deletion, or so many milliseconds after it begins.
    let times = [None, Some(1), Some(20), Some(60), Some(200)];
    let deaths = ["a", "b"].into_iter().flat_map(|name| times.map(|at| Some((name, at))));
    let cases = [None].into_iter().chain(deaths).flat_map(|death| [(death, true), (death, false)]);
    // Without a manifest of its own, only what it is told makes a node let go of its rows.
    let cases = cases.flat_map(|(death, at_once)| [(death, at_once, true), (death, at_once, false)]);
    for (death, at_once, is_published) in cases {
        Small::run(async |world| {
            let (client, _) = world.client().await;
            let mut nodes = Vec::new();
            for name in ["a", "b", "c"] {
                nodes.push((name, world.start(name).await));
            }
            sleep(Duration::from_secs(5)).await;
            let mut feed = client.producer(TABLE, "feed", ProducerSettings::default()).await.unwrap();
            if is_published {
                feed.write(&rows(0..1000)).await.unwrap();
                feed.flush().await.unwrap();
                client.promote(TABLE).await.unwrap();
                feed.write(&rows(1000..2000)).await.unwrap();
                feed.flush().await.unwrap();
            }
            feed.write(&rows(2000..3000)).await.unwrap();
            drop(feed);
            let crash = |name: &str| {
                let work = &nodes.iter().find(|(node, _)| *node == name).unwrap().1;
                world.crash(name, work);
            };
            let delete = async || {
                // As the guide says: if it fails, call it again.
                for _ in 0..5 {
                    match client.drop_table(TABLE, true).await {
                        Ok(()) | Err(Error::NotFound(_)) => return,
                        Err(_) => sleep(Duration::from_secs(5)).await,
                    }
                }
                panic!("the table cannot be deleted, with {death:?}");
            };
            match death {
                Some((name, Some(at))) => {
                    let die = async {
                        sleep(Duration::from_millis(at)).await;
                        crash(name);
                    };
                    tokio::join!(delete(), die);
                }
                other => {
                    if let Some((name, _)) = other {
                        crash(name);
                    }
                    delete().await;
                }
            }
            let left = async |prefix: &str| {
                let store = world.machine("client").store;
                store.list(prefix).await.unwrap().into_iter().map(|found| found.key).collect::<Vec<_>>()
            };
            // Another table can have the name at once, or after longer than a node waits before it publishes.
            for _ in 0..if at_once { 0 } else { 2 } {
                assert_eq!(left("market/").await, [""; 0], "{death:?} {at_once} {is_published}");
                assert_eq!(left("nodes/manifests/").await, [""; 0], "{death:?} {at_once} {is_published}");
                sleep(Duration::from_secs(40)).await;
            }
            // The old client goes on, and does not know the series of the new table.
            let mut spec = TableSpec::new(&["option"], &["underlying"], Some("time"));
            spec.split.keys = Some(20);
            client.create_table(TABLE, &spec, schema()).await.unwrap();
            let read = async |lookup: &Lookup| sorted(&client.read(TABLE, lookup).await.unwrap());
            assert_eq!(read(&Lookup::default()).await, [0; 0], "{death:?} {at_once} {is_published}");
            if let Some((name, _)) = death {
                world.start(name).await;
            }
            let mut feed = client.producer(TABLE, "feed", ProducerSettings::default()).await.unwrap();
            feed.write(&rows(5000..5100)).await.unwrap();
            assert_eq!(
                read(&Lookup::default()).await,
                (5000..5100).collect::<Vec<_>>(),
                "{death:?} {at_once} {is_published}"
            );
            feed.flush().await.unwrap();
            client.promote(TABLE).await.unwrap();
            sleep(Duration::from_secs(60)).await;
            assert_eq!(
                read(&Lookup::default()).await,
                (5000..5100).collect::<Vec<_>>(),
                "{death:?} {at_once} {is_published}"
            );
            assert_eq!(client.unpromoted(TABLE).await.unwrap(), 0, "{death:?} {at_once} {is_published}");
        });
    }
}

/// A key moves to another node, and the first one still has its old rows in memory. Those of the new owner count.
#[test]
fn the_memory_of_the_nodes_has_unique_rows_once() {
    Small::run(async |world| {
        let (client, _) = world.client_with(|spec| spec.unique = true).await;
        world.start("b").await;
        let mut feed = client.producer(TABLE, "feed", ProducerSettings::default()).await.unwrap();
        let mut versions = 0;
        let mut write = async || {
            // The same series and times each time.
            let mut columns = rows(0..200).columns().to_vec();
            columns[3] = Arc::new(Int64Array::from_iter_values((0..200).map(|n| versions * 1000 + n)));
            versions += 1;
            feed.write(&RecordBatch::try_new(rows(0..200).schema(), columns).unwrap()).await.unwrap();
        };
        write().await;
        write().await;
        let recent = async |last| sorted(&client.recent(TABLE, &Selection::default(), last).await.unwrap());
        assert_eq!(recent(false).await, (1000..1200).collect::<Vec<_>>());
        // One of a lower name and one of a higher, so that the order of names cannot help.
        world.start("a").await;
        world.start("c").await;
        sleep(Duration::from_secs(20)).await;
        write().await;
        assert_eq!(recent(false).await, (2000..2200).collect::<Vec<_>>());
        assert_eq!(recent(true).await, (2160..2200).collect::<Vec<_>>());
        assert_eq!(sorted(&client.read(TABLE, &Lookup::default()).await.unwrap()), (2000..2200).collect::<Vec<_>>());
    });
}

/// Whoever comes back after a while reads many missed pieces at the same time, and gets them in their order.
#[test]
fn many_pieces_are_read_together() {
    Small::run(async |world| {
        let (_, table) = world.client().await;
        let mut pieces = Vec::new();
        for part in 0..100 {
            let files = table.prepare(&rows(part * 40..(part + 1) * 40), true).await.unwrap();
            let data = Data::Files(files);
            pieces.push(Piece { writer: "a".into(), last: part as u64, age: Age::default(), data });
        }
        let began = Instant::now();
        table.read_each(&Selection::default(), &pieces[..1]).await.unwrap();
        let one = began.elapsed();
        let began = Instant::now();
        let found = table.read_each(&Selection::default(), &pieces).await.unwrap();
        assert!(began.elapsed() < one * 10, "{:?} for 100 pieces, and {one:?} for one", began.elapsed());
        for (part, rows) in (0..).zip(&found) {
            assert_eq!(sorted(rows), (part * 40..(part + 1) * 40).collect::<Vec<_>>());
        }
    });
}
