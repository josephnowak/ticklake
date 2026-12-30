//! Small clusters in which one thing happens, and what must come of it, in simulated time. So a slow machine changes nothing,
//! and a limit of 200 ms is about how the code waits, and not about who else works on the machine.

#![cfg(test)]
#![allow(clippy::unwrap_used)]

use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use async_trait::async_trait;
use bytes::Bytes;
use ticklake_control::{Members, TableMap};
use ticklake_core::{Error, Result, SeriesKey};
use ticklake_iceberg::iceberg::spec::{
    Datum, MAIN_BRANCH, Operation, Snapshot, Summary, TableMetadata, TableMetadataBuilder,
};
use ticklake_iceberg::{Catalog, Retry, watermarks};
use ticklake_node::{
    Client, Maintenance, Manifest, Node, NodeConfig, Overflow, ProducerSettings, ReplaySettings, Request, Shared,
    Start, Subscription, ask,
};
use ticklake_store::{Condition, Ids, MemoryStore, Object, ObjectMeta, ObjectStore, SharedStore};
use ticklake_table::{Age, Claim, Data, Lookup, Piece, Selection, SeriesTable, TableSpec};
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
        self.start_with(NodeConfig::new(name, name)).await
    }

    async fn start_with(&self, config: NodeConfig) -> JoinHandle<()> {
        let own = self.machine(&config.name);
        self.start_on(config, own).await
    }

    async fn start_on(&self, config: NodeConfig, machine: Shared) -> JoinHandle<()> {
        let name = &*config.name.to_string();
        let node = Node::new(config, machine).unwrap();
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

    /// A machine whose requests are counted, and whose reads of some data files take long.
    fn counted(&self, name: &str, slow: Option<(&'static str, Duration)>) -> (Shared, Counting) {
        let store = Counting { inner: self.memory.clone(), seen: Arc::default(), slow, is_down: Arc::default() };
        let own = self.machine(name);
        let shared = Arc::new(store.clone());
        let catalog = Catalog::new(shared.clone(), "sim://lake", own.clock.clone(), own.ids.clone(), Retry::default());
        (Shared { catalog, store: shared, ..own }, store)
    }

    async fn members(&self) -> Vec<String> {
        let found = Members::store(Arc::new(self.memory.clone())).read().await.unwrap().unwrap();
        found.body.nodes.keys().map(ToString::to_string).collect()
    }

    async fn map_version(&self) -> u64 {
        let maps = TableMap::store(Arc::new(self.memory.clone()), TABLE).unwrap();
        maps.read().await.unwrap().unwrap().version
    }

    fn crash(&self, name: &str, work: &JoinHandle<()>) {
        self.wires.nodes.lock().unwrap_or_else(PoisonError::into_inner).remove(name);
        work.abort();
    }
}

/// Knows what was read, and how many bytes.
#[derive(Clone, Debug)]
struct Counting {
    inner: MemoryStore,
    seen: Arc<Mutex<Vec<(String, u64)>>>,
    slow: Option<(&'static str, Duration)>,
    /// Data files cannot be read.
    is_down: Arc<AtomicBool>,
}

impl Counting {
    async fn note(&self, key: &str, size: u64) {
        self.seen.lock().unwrap().push((key.into(), size));
        if let Some((part, time)) = self.slow
            && key.contains(part)
            && key.ends_with(".parquet")
        {
            sleep(time).await;
        }
    }

    fn take(&self) -> Vec<(String, u64)> {
        std::mem::take(&mut self.seen.lock().unwrap())
    }
}

#[async_trait]
impl ObjectStore for Counting {
    async fn get(&self, key: &str) -> Result<Object> {
        let found = self.inner.get(key).await;
        self.note(key, found.as_ref().map_or(0, |found| found.data.len() as u64)).await;
        found
    }
    async fn get_range(&self, key: &str, range: Range<u64>) -> Result<Bytes> {
        self.note(key, range.end - range.start).await;
        if self.is_down.load(Relaxed) && key.ends_with(".parquet") {
            return Err(Error::Storage("down".into()));
        }
        self.inner.get_range(key, range).await
    }
    async fn head(&self, key: &str) -> Result<ObjectMeta> {
        self.note(key, 0).await;
        self.inner.head(key).await
    }
    async fn put(&self, key: &str, data: Bytes, condition: Condition) -> Result<ObjectMeta> {
        self.inner.put(key, data, condition).await
    }
    async fn put_parts(&self, key: &str, parts: Vec<Bytes>) -> Result<ObjectMeta> {
        self.inner.put_parts(key, parts).await
    }
    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        self.note(prefix, 0).await;
        self.inner.list(prefix).await
    }
    async fn delete(&self, key: &str) -> Result<()> {
        self.inner.delete(key).await
    }
}

fn rows(range: Range<i64>) -> RecordBatch {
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

/// A node dies for good while the scheduler has to move keys away from it: to one that has just come, or because it was
/// leaving. The others take over all the same.
#[test]
fn a_dead_node_is_replaced_whatever_else_waits_for_it() {
    for leaves in [false, true] {
        Small::run(async |world| {
            let (client, _) = world.client().await;
            world.start("a").await;
            let dies = world.start("b").await;
            sleep(Duration::from_secs(10)).await;
            let mut feed = client.producer(TABLE, "feed", ProducerSettings::default()).await.unwrap();
            feed.write(&rows(0..400)).await.unwrap();
            let before = world.map_version().await;
            if leaves {
                let node = world.wires.nodes.lock().unwrap().get("b").cloned().unwrap();
                let leaving = tokio::spawn(async move { node.leave().await });
                let is_leaving = async || {
                    let found = Members::store(Arc::new(world.memory.clone())).read().await.unwrap().unwrap();
                    found.body.nodes.values().any(|member| member.leaving)
                };
                while !is_leaving().await {
                    sleep(Duration::from_millis(2)).await;
                }
                leaving.abort();
            }
            world.crash("b", &dies);
            if !leaves {
                world.start("c").await;
            }
            sleep(Duration::from_secs(40)).await;
            assert_eq!(world.members().await, if leaves { vec!["a"] } else { vec!["a", "c"] }, "leaves: {leaves}");
            feed.write(&rows(400..800)).await.unwrap();
            feed.flush().await.unwrap();
            let found = client.read(TABLE, &Lookup::default()).await.unwrap();
            assert_eq!(sorted(&found), (0..800).collect::<Vec<_>>());
            // Each move is a version, and trying in vain is not a hundred.
            assert!(world.map_version().await < before + 12, "{before} and then {}", world.map_version().await);
        });
    }
}

/// Somebody who asks for what is not there costs the scheduler nothing: it does not write all maps again.
#[test]
fn a_wrong_question_does_not_disturb_the_scheduler() {
    Small::run(async |world| {
        let (client, _) = world.client().await;
        world.start("a").await;
        let mut feed = client.producer(TABLE, "feed", ProducerSettings::default()).await.unwrap();
        feed.write(&rows(0..40)).await.unwrap();
        let before = world.map_version().await;
        let network = world.machine("client").network;
        for _ in 0..5 {
            let request = Request::Ensure { table: "market.none".into() };
            let reply = ask(&*network, "a", request, Duration::from_secs(5)).await;
            assert!(matches!(reply, Err(Error::NotFound(_))), "{reply:?}");
        }
        assert_eq!(world.map_version().await, before);
    });
}

/// A node dies with rows in its log, and others get them from the producer. Its disk comes back before its manifest is
/// deleted, or long after: the log is old in both cases.
#[test]
fn an_old_log_brings_nothing_back() {
    for late in [false, true] {
        Small::run(async |world| {
            let root = std::env::temp_dir().join(ticklake_store::random_id().unwrap());
            let (client, table) = world.client().await;
            let config = |name: &str| {
                let mut config = NodeConfig::new(name, name);
                config.maintenance = Maintenance {
                    promote_every: Duration::from_secs(5),
                    maintain_every: Duration::from_secs(20),
                    grace: Duration::from_secs(60),
                    ..Maintenance::default()
                };
                config.log = (name == "b").then(|| root.clone());
                config
            };
            world.start_with(config("a")).await;
            let dies = world.start_with(config("b")).await;
            sleep(Duration::from_secs(10)).await;
            let mut feed = client.producer(TABLE, "feed", ProducerSettings::default()).await.unwrap();
            // A real thread writes the log, so the time must be real until it has.
            tokio::time::resume();
            feed.write(&rows(0..400)).await.unwrap();
            feed.receive().await.unwrap();
            tokio::time::pause();
            world.crash("b", &dies);
            feed.flush().await.unwrap();
            sleep(Duration::from_secs(if late { 200 } else { 20 })).await;
            let store: SharedStore = Arc::new(world.memory.clone());
            let kept = Manifest::all(&store, TABLE).await.unwrap().iter().any(|found| &*found.body.node == "b");
            assert_eq!(kept, !late, "whether the manifest is still there");
            world.start_with(config("b")).await;
            sleep(Duration::from_secs(20)).await;
            client.promote(TABLE).await.unwrap();
            std::fs::remove_dir_all(&root).unwrap();
            assert_eq!(sorted(&table.read(&Lookup::default()).await.unwrap()), (0..400).collect::<Vec<_>>());
        });
    }
}

/// Old snapshots are forgotten by the clock of the cluster, whatever the machine says, also if whoever wrote last is ahead.
#[test]
fn snapshots_expire_by_our_clock() {
    Small::run(async |world| {
        let (_, table) = world.client().await;
        for part in 0..3 {
            table.write(&rows(part * 40..(part + 1) * 40), Default::default()).await.unwrap();
            sleep(Duration::from_secs(100)).await;
        }
        let own = world.machine("behind");
        // Ten minutes behind, and ten in front.
        for (error_us, keep, left) in [(-600_000_000, 0, 3), (0, 250, 2), (600_000_000, 60, 1)] {
            let clock = Arc::new(SimClock::new(world.began, error_us));
            let catalog = Catalog::new(own.store.clone(), "sim://lake", clock, own.ids.clone(), Retry::default());
            catalog.expire_snapshots(TABLE, Duration::from_secs(keep)).await.unwrap();
            // A change that is not about snapshots, by each clock.
            catalog.repartition(TABLE, &[]).await.unwrap();
            let now = catalog.load(TABLE).await.unwrap();
            assert_eq!(now.metadata().snapshots().count(), left, "with an error of {error_us}");
            let log = now.metadata().history();
            assert!(log.iter().all(|entry| entry.timestamp_ms > 1_700_000_000_000), "{log:?}");
        }
        assert_eq!(sorted(&table.read(&Lookup::default()).await.unwrap()), (0..120).collect::<Vec<_>>());
    });
}

/// A compaction of one table takes minutes. The others are published in time all the same.
#[test]
fn a_long_compaction_delays_no_other_table() {
    Small::run(async |world| {
        let (client, table) = world.client().await;
        let mut spec = TableSpec::new(&["option"], &["underlying"], Some("time"));
        spec.split.keys = Some(20);
        let big = client.create_table("market.big", &spec, schema()).await.unwrap();
        for part in 0..12 {
            big.write(&rows(part * 40..(part + 1) * 40), Default::default()).await.unwrap();
        }
        let mut config = NodeConfig::new("a", "a");
        config.limits.flush_every = Duration::from_secs(2);
        config.maintenance = Maintenance {
            promote_every: Duration::from_secs(10),
            maintain_every: Duration::from_secs(60),
            quiet: None,
            ..Maintenance::default()
        };
        let (machine, _) = world.counted("a", Some(("market/big/", Duration::from_secs(5))));
        world.start_on(config, machine).await;
        let mut feed = client.producer(TABLE, "feed", ProducerSettings::default()).await.unwrap();
        for part in 0..180 {
            feed.write(&rows(part * 40..(part + 1) * 40)).await.unwrap();
            sleep(Duration::from_secs(5)).await;
        }
        let commits = async |table: &SeriesTable| {
            let now = table.catalog().load(table.name()).await.unwrap();
            now.metadata().snapshots().map(|snapshot| snapshot.timestamp_ms()).collect::<Vec<_>>()
        };
        let mut times = commits(&table).await;
        times.sort_unstable();
        let longest = times.windows(2).map(|pair| pair[1] - pair[0]).max().unwrap();
        assert!(times.len() > 40 && longest < 30_000, "{} commits, and {longest} ms without one", times.len());
        assert!(commits(&big).await.len() > 12, "the large one was compacted meanwhile");
    });
}

/// A node starts again many times. What the table knows of its old lives goes, and no row comes twice or is lost.
#[test]
fn old_lives_are_forgotten() {
    Small::run(async |world| {
        let (client, table) = world.client().await;
        for life in 0..12 {
            let mut config = NodeConfig::new("a", "a");
            config.maintenance = Maintenance {
                promote_every: Duration::from_secs(5),
                maintain_every: Duration::from_secs(20),
                grace: Duration::from_secs(60),
                ..Maintenance::default()
            };
            let work = world.start_with(config).await;
            let mut feed = client.producer(TABLE, "feed", ProducerSettings::default()).await.unwrap();
            feed.write(&rows(life * 40..(life + 1) * 40)).await.unwrap();
            feed.flush().await.unwrap();
            sleep(Duration::from_secs(100)).await;
            let node = world.wires.nodes.lock().unwrap().get("a").cloned().unwrap();
            node.stop().await.unwrap();
            world.crash("a", &work);
        }
        let now = table.catalog().load(TABLE).await.unwrap();
        let known = watermarks(&now).unwrap();
        assert!((1..=4).contains(&known.len()), "{known:?}");
        assert_eq!(sorted(&table.read(&Lookup::default()).await.unwrap()), (0..480).collect::<Vec<_>>());
    });
}

/// A table is dropped without its files while a node has rows of it, by us or by another engine. The producer hears it, and
/// the node can stop.
#[test]
fn a_node_lets_go_of_a_dropped_table() {
    for told in [true, false] {
        Small::run(async |world| {
            let (client, table) = world.client().await;
            world.start("a").await;
            let mut feed = client.producer(TABLE, "feed", ProducerSettings::default()).await.unwrap();
            feed.write(&rows(0..40)).await.unwrap();
            client.promote(TABLE).await.unwrap();
            feed.write(&rows(40..80)).await.unwrap();
            if told {
                client.drop_table(TABLE, false).await.unwrap();
                assert!(matches!(client.drop_table(TABLE, false).await, Err(Error::NotFound(_))));
            } else {
                table.catalog().drop_table(TABLE).await.unwrap();
                sleep(Duration::from_secs(40)).await;
            }
            let write = async {
                feed.write(&rows(80..120)).await?;
                feed.flush().await
            };
            let done = write.await;
            assert!(matches!(done, Err(Error::NotFound(_))), "told: {told}, {done:?}");
            let node = world.wires.nodes.lock().unwrap().get("a").cloned().unwrap();
            node.stop().await.unwrap();
            let data = Arc::new(world.memory.clone()).list("market/").await.unwrap();
            assert!(data.iter().any(|found| found.key.ends_with(".parquet")), "the files stay");
        });
    }
}

/// A read by key alone looks into the list of series once, and new keys cost no more in a long list than in a short one.
#[test]
fn the_list_of_series_is_read_once() {
    Small::run(async |world| {
        let (_, table) = world.client().await;
        table.write(&rows(0..400), Default::default()).await.unwrap();
        world.start("a").await;
        sleep(Duration::from_secs(5)).await;
        let (machine, seen) = world.counted("reader", None);
        let client = Client::new(machine);
        let lookup = Lookup::default().with("option", [Datum::long(5)]);
        client.table(TABLE).await.unwrap();
        for (is_first, most) in [(true, 1), (false, 0)] {
            seen.take();
            assert_eq!(numbers(&client.read(TABLE, &lookup).await.unwrap()).len(), 10);
            let all = seen.take();
            let is_list = |key: &str| key.contains("__series") && key.ends_with(".parquet");
            let files: HashSet<_> = all.iter().filter(|(key, _)| is_list(key)).map(|(key, _)| key).collect();
            assert_eq!(files.len(), most, "first: {is_first}, {all:?}");
            assert!(all.len() < 36, "{} requests, first: {is_first}", all.len());
        }

        let name = |id: i64| SeriesKey::new(["SPX".into(), id.into()]).unwrap();
        let claim = Claim { producer: "feed".into(), take_over: false };
        let (machine, seen) = world.counted("node", None);
        let mut costs = Vec::new();
        for (at, listed) in [(1, 1_000), (2, 50_000)] {
            let loaded = machine.catalog.load(TABLE).await.unwrap();
            let start = at * 1_000_000;
            table.enlist_series(&loaded, (start..start + listed).map(name).collect(), None).await.unwrap();
            let node = SeriesTable::open(&machine.catalog, &machine.ids, TABLE).await.unwrap();
            node.enlist_series(&loaded, [name(start - 1)].into(), Some(&claim)).await.unwrap();
            // Another process takes a key, which this one must learn.
            let other = Claim { producer: "other".into(), take_over: false };
            table.enlist_series(&loaded, [name(start - 2)].into(), Some(&other)).await.unwrap();
            seen.take();
            sleep(Duration::from_millis(100)).await;
            let taken = node.enlist_series(&loaded, [name(start - 2)].into(), Some(&claim)).await.unwrap();
            assert_eq!(taken, [(name(start - 2), "other".into())]);
            let new = (0..10).map(|n| name(start - 100 + n)).collect();
            assert_eq!(node.enlist_series(&loaded, new, Some(&claim)).await.unwrap(), []);
            costs.push(
                seen.take().iter().filter(|(key, _)| key.ends_with(".parquet")).map(|(_, size)| size).sum::<u64>(),
            );
        }
        assert!(costs[1] < 2 * costs[0].max(1) && costs[1] < 20_000, "{costs:?}");
    });
}

/// A producer writes, and then hears nothing of its last rows until the node that had them has ended and its manifest was
/// deleted, as over a weekend. They are not stored twice, and if the node had not stored them they come again.
#[test]
fn a_producer_that_was_silent_for_long_sends_nothing_twice() {
    for is_stored in [true, false] {
        Small::run(async |world| {
            let (client, table) = world.client().await;
            let config = |name: &str| {
                let mut config = NodeConfig::new(name, name);
                config.maintenance = Maintenance {
                    promote_every: Duration::from_secs(5),
                    maintain_every: Duration::from_secs(20),
                    grace: Duration::from_secs(60),
                    ..Maintenance::default()
                };
                config
            };
            let work = world.start_with(config("a")).await;
            let mut feed = client.producer(TABLE, "feed", ProducerSettings::default()).await.unwrap();
            feed.write(&rows(0..400)).await.unwrap();
            feed.receive().await.unwrap();
            if is_stored {
                let node = world.wires.nodes.lock().unwrap().get("a").cloned().unwrap();
                node.stop().await.unwrap();
            }
            world.crash("a", &work);
            world.start_with(config("b")).await;
            sleep(Duration::from_secs(300)).await;
            let store: SharedStore = Arc::new(world.memory.clone());
            let manifests = Manifest::all(&store, TABLE).await.unwrap();
            assert!(manifests.iter().all(|found| &*found.body.node != "a"), "the manifest is gone");
            feed.write(&rows(400..440)).await.unwrap();
            feed.flush().await.unwrap();
            client.promote(TABLE).await.unwrap();
            let found = sorted(&table.read(&Lookup::default()).await.unwrap());
            assert_eq!(found, (0..440).collect::<Vec<_>>(), "stored: {is_stored}");
            assert_eq!(feed.lost(), 0);
        });
    }
}

/// A subscriber hears nothing until the node that had rows for it has ended and its manifest was deleted. It is told that it
/// has missed them. One that had them all, or that begins only then, goes on.
#[test]
fn a_subscriber_that_was_away_for_too_long_is_told() {
    for missed in [true, false] {
        Small::run(async |world| {
            let (client, _) = world.client().await;
            let config = |name: &str| {
                let mut config = NodeConfig::new(name, name);
                config.maintenance = Maintenance {
                    promote_every: Duration::from_secs(5),
                    maintain_every: Duration::from_secs(20),
                    grace: Duration::from_secs(60),
                    ..Maintenance::default()
                };
                config
            };
            let work = world.start_with(config("a")).await;
            let mut feed = client.producer(TABLE, "feed", ProducerSettings::default()).await.unwrap();
            let start = Start { history: true, durable: false };
            let mut early = client.subscribe(TABLE, Selection::default(), start).await.unwrap();
            let all = async |subscription: &mut Subscription| {
                let mut found = Vec::new();
                while let Some(rows) = subscription.next(Duration::from_secs(5)).await? {
                    found.extend(numbers(&[rows]));
                }
                found.sort_unstable();
                Ok::<_, Error>(found)
            };
            feed.write(&rows(0..40)).await.unwrap();
            assert_eq!(all(&mut early).await.unwrap(), (0..40).collect::<Vec<_>>());
            if missed {
                feed.write(&rows(40..80)).await.unwrap();
            }
            feed.flush().await.unwrap();
            let node = world.wires.nodes.lock().unwrap().get("a").cloned().unwrap();
            node.stop().await.unwrap();
            world.crash("a", &work);
            world.start_with(config("b")).await;
            sleep(Duration::from_secs(300)).await;
            let mut late = client.subscribe(TABLE, Selection::default(), start).await.unwrap();
            assert_eq!(all(&mut late).await.unwrap().len(), if missed { 80 } else { 40 });
            feed.write(&rows(80..120)).await.unwrap();
            let found = all(&mut early).await;
            if missed {
                assert!(matches!(found, Err(Error::Outdated(_))), "{found:?}");
            } else {
                assert_eq!(found.unwrap(), (80..120).collect::<Vec<_>>());
            }
            // It takes its place again, and that is no reason to believe that it has missed something.
            world.start_with(config("c")).await;
            sleep(Duration::from_secs(20)).await;
            feed.write(&rows(120..160)).await.unwrap();
            assert_eq!(all(&mut late).await.unwrap(), (80..160).collect::<Vec<_>>());
        });
    }
}

/// One call can bring several batches. An error says that they are kept, and that is true of all of them.
#[test]
fn a_write_that_fails_keeps_all_of_its_batches() {
    Small::run(async |world| {
        let (client, table) = world.client().await;
        let work = world.start("a").await;
        let settings = ProducerSettings { patience: Duration::from_secs(2), ..ProducerSettings::default() };
        let mut feed = client.producer(TABLE, "feed", settings).await.unwrap();
        feed.write(&rows(0..40)).await.unwrap();
        world.crash("a", &work);
        let failed = feed.write_all(&[rows(40..80), rows(80..120), rows(120..160)]).await;
        assert!(matches!(failed, Err(Error::Unavailable(_))), "{failed:?}");
        world.start("a").await;
        for _ in 0..30 {
            if feed.flush().await.is_ok() {
                break;
            }
        }
        client.promote(TABLE).await.unwrap();
        assert_eq!(sorted(&table.read(&Lookup::default()).await.unwrap()), (0..160).collect::<Vec<_>>());
        // If one of them is wrong, none is taken.
        let wrong = rows(170..180).project(&[0, 1, 2]).unwrap();
        assert!(matches!(feed.write_all(&[rows(160..170), wrong]).await, Err(Error::InvalidRequest(_))));
        assert_eq!(feed.buffered(), 0);
    });
}

/// Another engine appends to a table with live rows. Its snapshot does not say how far the nodes are, and no row may come twice
/// or be missing for that.
#[test]
fn a_commit_of_another_engine_doubles_no_live_rows() {
    Small::run(async |world| {
        let (client, table) = world.client().await;
        let mut config = NodeConfig::new("a", "a");
        config.maintenance.promote_every = Duration::from_secs(5);
        world.start_with(config).await;
        let mut feed = client.producer(TABLE, "feed", ProducerSettings::default()).await.unwrap();
        let mut wanted = Vec::new();
        for round in 0..3 {
            let first = round * 1000;
            feed.write(&rows(first..first + 200)).await.unwrap();
            feed.flush().await.unwrap();
            client.promote(TABLE).await.unwrap();
            table.write(&rows(first + 500..first + 540), Default::default()).await.unwrap();
            // A snapshot as others make it: with these files, and with nothing that only we know. Their library would take the time
            // of the machine.
            let theirs = |metadata: &TableMetadata, builder: TableMetadataBuilder| {
                let last = metadata.current_snapshot().unwrap();
                let snapshot = Snapshot::builder()
                    .with_snapshot_id(last.snapshot_id() / 2 + 1)
                    .with_parent_snapshot_id(Some(last.snapshot_id()))
                    .with_sequence_number(metadata.next_sequence_number())
                    .with_timestamp_ms(last.timestamp_ms() + 1)
                    .with_manifest_list(last.manifest_list())
                    .with_summary(Summary { operation: Operation::Append, additional_properties: HashMap::new() })
                    .with_schema_id(metadata.current_schema_id())
                    .build();
                builder.set_branch_snapshot(snapshot, MAIN_BRANCH).map(Some)
            };
            table.catalog().alter(TABLE, theirs).await.unwrap();
            wanted.extend((first..first + 200).chain(first + 500..first + 540));
            assert_eq!(sorted(&client.read(TABLE, &Lookup::default()).await.unwrap()), wanted, "live, {round}");
            client.promote(TABLE).await.unwrap();
            sleep(Duration::from_secs(30)).await;
            assert_eq!(sorted(&table.read(&Lookup::default()).await.unwrap()), wanted, "stored, {round}");
        }
    });
}

/// A replay goes on after an error with the files that it could not read.
#[test]
fn a_replay_can_try_again() {
    Small::run(async |world| {
        let (_, table) = world.client().await;
        let day = |day: i64| {
            let own = rows(day * 40..day * 40 + 40);
            let times = (0..40).map(|n| day * 86_400_000_000 + n);
            let mut columns = own.columns().to_vec();
            columns[2] = Arc::new(TimestampMicrosecondArray::from_iter_values(times));
            RecordBatch::try_new(own.schema(), columns).unwrap()
        };
        for at in 0..3 {
            table.write(&day(at), Default::default()).await.unwrap();
        }
        let (machine, store) = world.counted("reader", None);
        let client = Client::new(machine);
        let mut replay = client.replay(TABLE, &Lookup::default(), &ReplaySettings::default()).await.unwrap();
        let mut found = numbers(&[replay.next().await.unwrap().unwrap()]);
        store.is_down.store(true, Relaxed);
        assert!(replay.next().await.is_err());
        store.is_down.store(false, Relaxed);
        while let Some(rows) = replay.next().await.unwrap() {
            found.extend(numbers(&[rows]));
        }
        assert_eq!(found, (0..120).collect::<Vec<_>>());
    });
}
