//! A whole cluster: nodes that crash, stop for a while, lose the network and leave, and clients that write,
//! read and listen meanwhile. The code is the real one, except for the wires and the store.
//!
//! What must hold:
//! * **Nothing is lost and nothing counts twice.** At the end, the table has every row that a producer wrote,
//!   once, although nodes died with rows in memory.
//! * **Reads see what was confirmed.** A read that starts after a `flush` has all of its rows, and no row
//!   twice, whatever moves or is published meanwhile.
//! * **A durable subscription gives each row once**, also across failovers.
//! * **Bars are those of all rows**: at the end in Iceberg alone, through the nodes and at a follower. A read meanwhile has in
//!   each bar what was confirmed, and nothing twice, also of rows that a bulk write brings.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type, TimestampMicrosecondType};
use arrow_array::{Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use async_trait::async_trait;
use ticklake_core::{Error, Result, SeriesKey};
use ticklake_iceberg::iceberg::spec::{Datum, NestedField, PrimitiveType, Schema, Type};
use ticklake_iceberg::{Catalog, Retry};
use ticklake_node::{
    Client, Limits, Maintenance, Network, Node, NodeConfig, Overflow, ProducerSettings, Reply, Request, Shared, Start,
};
use ticklake_store::{Ids, MemoryStore};
use ticklake_table::{Bars, Compaction, Lookup, Selection, TableSpec, col, count};
use tokio::time::{Instant, sleep, timeout};

use crate::{Dice, SimClock, SimStore, Weather};

pub(crate) const TABLE: &str = "market.trades";
const BARS: &str = "market.bars";
/// In microseconds. Of about 200 rows, one comes in each millisecond.
const EVERY: i64 = 200_000;
const NODES: usize = 4;
const PRODUCERS: usize = 3;
const SYMBOLS: u64 = 24;
const CLOCK_ERROR_US: u64 = 1_400_000;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Outcome {
    pub rows: usize,
    pub reads: u64,
    pub crashes: u64,
    pub moves: usize,
    pub delivered: usize,
    /// A digest of all that happened, and when.
    pub history: u64,
}

/// The machines that can be reached, and what the wires do.
#[derive(Debug, Default)]
pub(crate) struct Wires {
    pub(crate) nodes: Mutex<HashMap<String, Arc<Node>>>,
    /// Machines that nobody reaches, and that reach nobody.
    cut: Mutex<BTreeSet<String>>,
}

/// The network as one machine sees it.
#[derive(Clone, Debug)]
pub(crate) struct SimNetwork {
    pub(crate) wires: Arc<Wires>,
    pub(crate) dice: Dice,
    pub(crate) own: String,
}

impl SimNetwork {
    fn is_cut(&self, endpoint: &str) -> bool {
        let cut = self.wires.cut.lock().unwrap_or_else(PoisonError::into_inner);
        endpoint != self.own && (cut.contains(endpoint) || cut.contains(&self.own))
    }
}

#[async_trait]
impl Network for SimNetwork {
    async fn call(&self, endpoint: &str, request: Request) -> Result<Reply> {
        let never = || async {
            sleep(Duration::from_secs(3600)).await;
            Err(Error::Unavailable("nothing came back".into()))
        };
        sleep(self.dice.millis(1..20)).await;
        if self.is_cut(endpoint) || self.dice.chance(0.002) {
            return never().await;
        }
        let node = self.wires.nodes.lock().unwrap_or_else(PoisonError::into_inner).get(endpoint).cloned();
        let Some(node) = node else { return Err(Error::Unavailable(format!("{endpoint} refuses"))) };
        if self.dice.chance(0.004) {
            // It hangs on the way, and arrives when the caller may have given up and done something else.
            let later = self.dice.millis(100..9_000);
            tokio::spawn(async move {
                sleep(later).await;
                let _ = node.handle(request).await;
            });
            return never().await;
        }
        // The work goes on at the other side if the caller gives up.
        let again = self.dice.chance(0.002).then(|| (node.clone(), request.clone(), self.dice.millis(10..3_000)));
        let work = tokio::spawn(async move { node.handle(request).await });
        if let Some((node, request, later)) = again {
            tokio::spawn(async move {
                sleep(later).await;
                let _ = node.handle(request).await;
            });
        }
        let reply = work.await.map_err(|_| Error::Unavailable("the node broke".into()))?;
        sleep(self.dice.millis(1..20)).await;
        if self.is_cut(endpoint) || self.dice.chance(0.002) {
            return never().await;
        }
        reply
    }
}

/// The first, the last, the sum and the count of the numbers in a bar.
type Bar = (i64, i64, i64, i64);

fn bars_in(batches: &[RecordBatch]) -> Vec<((i64, i64), Bar)> {
    let mut found = Vec::new();
    for batch in batches {
        let column = |name| batch.column_by_name(name).expect("a column");
        // Measures of whole numbers may be floats.
        let whole = |name| {
            let numbers: &dyn arrow_array::Array = column(name);
            match numbers.as_primitive_opt::<Int64Type>() {
                Some(numbers) => numbers.values().to_vec(),
                None => numbers.as_primitive::<Float64Type>().values().iter().map(|n| *n as i64).collect(),
            }
        };
        let times = column("time").as_primitive::<TimestampMicrosecondType>().values().to_vec();
        let (options, first, last) = (whole("option"), whole("first"), whole("last"));
        let (sum, count) = (whole("sum"), whole("count"));
        found.extend((0..times.len()).map(|at| ((options[at], times[at]), (first[at], last[at], sum[at], count[at]))));
    }
    found
}

struct World {
    dice: Dice,
    began: Instant,
    memory: MemoryStore,
    weather: Weather,
    wires: Arc<Wires>,
    /// Every row that was given to a producer: its number, and the producer.
    written: RefCell<BTreeSet<i64>>,
    /// Those that every read must have: what a flush has confirmed, and if no node dies, all that was received.
    confirmed: RefCell<BTreeSet<i64>>,
    /// The options whose producer has flushed some rows of them.
    claimed: RefCell<BTreeSet<i64>>,
    /// Nodes come and leave, and none dies or loses the network.
    peaceful: bool,
    /// How long what nothing names is kept. A short one, so that also lives are forgotten in a history of minutes.
    grace: Duration,
    delivered: RefCell<BTreeMap<i64, u32>>,
    /// The option and the time of each row, and those that a bulk write brought.
    facts: RefCell<BTreeMap<i64, (i64, i64)>>,
    loaded: RefCell<BTreeSet<i64>>,
    /// The newest state of each bar that the follower has.
    followed: RefCell<BTreeMap<(i64, i64), Bar>>,
    next: Cell<i64>,
    crashes: Cell<u64>,
    reads: Cell<u64>,
    ending: Cell<bool>,
    calm: Arc<AtomicBool>,
    trouble: RefCell<Vec<String>>,
    note: RefCell<String>,
}

/// Nobody is away for so long.
const LONG: Duration = Duration::from_secs(900);

pub fn simulate(seed: u64, minutes: u64) -> Result<Outcome, String> {
    ticklake_table::run_inline();
    crate::run(async move {
        let dice = Dice::new(seed);
        let peaceful = seed.is_multiple_of(4);
        let rate = |limit: f64| if peaceful { 0.0 } else { limit * dice.below(101) as f64 / 100.0 };
        let weather = Weather { error: rate(0.02), lost: rate(0.01), unanswered: rate(0.02), slow: rate(0.02) };
        let world = Rc::new(World {
            began: Instant::now(),
            memory: MemoryStore::new(),
            weather,
            wires: Arc::default(),
            written: RefCell::default(),
            confirmed: RefCell::default(),
            claimed: RefCell::default(),
            peaceful,
            grace: if seed % 3 == 1 { Duration::from_secs(120) } else { LONG },
            delivered: RefCell::default(),
            facts: RefCell::default(),
            loaded: RefCell::default(),
            followed: RefCell::default(),
            next: Cell::new(0),
            crashes: Cell::new(0),
            reads: Cell::new(0),
            ending: Cell::new(false),
            calm: Arc::default(),
            trouble: RefCell::default(),
            note: RefCell::default(),
            dice,
        });
        let machines = tokio::task::LocalSet::new();
        machines.run_until(world.play(Duration::from_secs(minutes * 60))).await
    })
}

pub(crate) fn schema() -> Schema {
    let field = |id, name, kind| Arc::new(NestedField::required(id, name, Type::Primitive(kind)));
    let fields = [
        field(1, "underlying", PrimitiveType::String),
        field(2, "option", PrimitiveType::Long),
        field(3, "time", PrimitiveType::Timestamp),
        field(4, "n", PrimitiveType::Long),
    ];
    Schema::builder().with_fields(fields).build().expect("a schema")
}

pub(crate) fn numbers(batches: &[RecordBatch]) -> Vec<i64> {
    let column =
        |batch: &RecordBatch| batch.column_by_name("n").expect("n").as_primitive::<Int64Type>().values().to_vec();
    batches.iter().flat_map(column).collect()
}

impl World {
    /// What a machine shares: a store with faults, a clock that is a little wrong, and the wires.
    fn machine(&self, endpoint: &str, faults: bool) -> Shared {
        let calm = Weather { error: 0.0, lost: 0.0, unanswered: 0.0, slow: 0.0 };
        let mut weather = if faults { self.weather } else { calm };
        if endpoint == "reader" || endpoint == "follower" {
            // One read is a hundred requests, and the client of a real store repeats those that fail.
            weather.error /= 50.0;
        }
        let store = Arc::new(SimStore {
            inner: self.memory.clone(),
            dice: self.dice.clone(),
            weather,
            calm: self.calm.clone(),
        });
        let error = self.dice.below(2 * CLOCK_ERROR_US + 1) as i64 - CLOCK_ERROR_US as i64;
        let clock = Arc::new(SimClock::new(self.began, error));
        let ids = Ids::seeded(self.dice.below(u64::MAX));
        let retry = Retry { attempts: 30, ..Retry::default() };
        Shared {
            catalog: Catalog::new(store.clone(), "sim://lake", clock.clone(), ids.clone(), retry),
            store,
            clock,
            ids,
            network: Arc::new(SimNetwork { wires: self.wires.clone(), dice: self.dice.clone(), own: endpoint.into() }),
        }
    }

    /// Say what happens, if somebody replays a seed to understand it.
    fn tell(&self, what: impl FnOnce() -> String) {
        if std::env::var("TICKLAKE_EXPLAIN").is_ok() {
            println!("at {:?}: {:.6000}", self.began.elapsed(), what());
        }
    }

    fn wrong(&self, what: String) {
        self.trouble.borrow_mut().push(format!("at {:?}: {what}", self.began.elapsed()));
    }

    async fn play(self: Rc<Self>, length: Duration) -> Result<Outcome, String> {
        let client = Client::new(self.machine("client", false));
        let mut spec = TableSpec::new(&["option"], &["underlying"], Some("time"));
        spec.split.keys = Some(8);
        client.create_table(TABLE, &spec, schema()).await.map_err(|error| error.to_string())?;
        for index in 0..NODES {
            tokio::task::spawn_local(self.clone().node(index));
        }
        let bars = tokio::task::spawn_local(self.clone().bars());
        let loader = tokio::task::spawn_local(self.clone().loader());
        let mut producers = Vec::new();
        for index in 0..PRODUCERS {
            producers.push(tokio::task::spawn_local(self.clone().producer(index)));
        }
        let reader = tokio::task::spawn_local(self.clone().reader());
        let listener = tokio::task::spawn_local(self.clone().listener());

        sleep(length).await;
        self.ending.set(true);
        self.calm.store(true, Ordering::Relaxed);
        // The weather calms down, and everything must come to rest.
        let rest = async {
            for producer in producers {
                producer.await.map_err(|error| format!("a producer broke: {error}"))?;
            }
            reader.await.map_err(|error| format!("the reader broke: {error}"))?;
            loader.await.map_err(|error| format!("the loader broke: {error}"))?;
            let follower = bars.await.map_err(|error| format!("the reader of bars broke: {error}"))?;
            client.promote(TABLE).await.map_err(|error| format!("the last promotion: {error}"))?;
            let table = client.table(TABLE).await.map_err(|error| error.to_string())?;
            let found = table.read(&Lookup::default()).await.map_err(|error| error.to_string())?;
            // First through the nodes, before the scheduler has made them all.
            let written = self.written.borrow().clone();
            let live = client.read(BARS, &Lookup::default()).await.map_err(|error| format!("bars: {error}"))?;
            self.compare_bars("the last read of bars", &bars_in(&live), &written, &written);
            client.promote(BARS).await.map_err(|error| format!("the last bars: {error}"))?;
            let bars = client.table(BARS).await.map_err(|error| error.to_string())?;
            let bars = bars.read(&Lookup::default()).await.map_err(|error| error.to_string())?;
            self.compare_bars("the table of bars", &bars_in(&bars), &written, &written);
            Ok::<_, String>((numbers(&found), follower))
        };
        let (found, follower) =
            timeout(Duration::from_secs(1800), rest).await.map_err(|_| "it never came to rest".to_owned())??;
        let written = self.written.borrow().clone();
        self.compare("the table", &found, &written, &written);
        self.maintain(&client, &written).await?;
        // The listener gets a moment for the last rows.
        for _ in 0..3_000 {
            if self.delivered.borrow().len() >= written.len() - self.loaded.borrow().len() {
                break;
            }
            sleep(Duration::from_millis(100)).await;
        }
        listener.abort();
        // A follower hears of the rows of a bulk write only when the bar changes again.
        let wanted = |with: &BTreeSet<i64>| {
            let other: BTreeSet<(i64, i64)> = self.sums(&self.loaded.borrow()).into_keys().collect();
            let mut bars = self.sums(with);
            bars.retain(|bar, _| !other.contains(bar));
            bars
        };
        let wanted = wanted(&written);
        let same = || {
            let followed = self.followed.borrow();
            wanted.iter().filter(|(bar, state)| followed.get(*bar) != Some(*state)).count()
        };
        for _ in 0..600 {
            if same() == 0 {
                break;
            }
            sleep(Duration::from_millis(100)).await;
        }
        follower.abort();
        if same() > 0 {
            let followed = self.followed.borrow();
            let odd = wanted.iter().find(|(bar, state)| followed.get(*bar) != Some(*state));
            let has = odd.and_then(|(bar, _)| followed.get(bar));
            self.wrong(format!("the follower has {} old bars, such as {odd:?} as {has:?}", same()));
        }
        let delivered: Vec<i64> = {
            let delivered = self.delivered.borrow();
            delivered.iter().flat_map(|(n, count)| std::iter::repeat_n(*n, *count as usize)).collect()
        };
        let live: BTreeSet<i64> = written.difference(&self.loaded.borrow()).copied().collect();
        self.compare("the subscription", &delivered, &live, &written);
        if std::env::var("TICKLAKE_EXPLAIN").is_ok() && delivered.len() < written.len() {
            self.explain(&written).await;
        }
        if let Some(first) = self.trouble.borrow().first() {
            return Err(format!("{first} ({} problems)", self.trouble.borrow().len()));
        }
        let moves = self.moves().await;
        Ok(Outcome {
            rows: written.len(),
            reads: self.reads.get(),
            crashes: self.crashes.get(),
            moves,
            delivered: delivered.len(),
            history: self.dice.history(),
        })
    }

    /// Compact, forget and clean once more, when nothing disturbs it. It must work, and every row must still be there. While
    /// the cluster runs nobody sees that it fails, because it is tried again.
    async fn maintain(&self, client: &Client, written: &BTreeSet<i64>) -> Result<(), String> {
        for name in [TABLE, BARS] {
            let until = Instant::now() + Duration::from_secs(120);
            while let Err(error) = client.maintain(name).await {
                if !matches!(error, Error::Unavailable(_) | Error::StaleTerm(_) | Error::Outdated(_))
                    || Instant::now() > until
                {
                    return Err(format!("the maintenance of {name}: {error}"));
                }
                sleep(Duration::from_secs(1)).await;
            }
        }
        let table = client.table(TABLE).await.map_err(|error| error.to_string())?;
        let found = table.read(&Lookup::default()).await.map_err(|error| format!("after maintenance: {error}"))?;
        self.compare("the table after maintenance", &numbers(&found), written, written);
        Ok(())
    }

    /// Print where the rows are that the subscription did not give.
    async fn explain(&self, written: &BTreeSet<i64>) {
        let client = Client::new(self.machine("client", false));
        let table = client.table(TABLE).await.expect("the table");
        let missing: BTreeSet<i64> =
            written.iter().filter(|n| !self.delivered.borrow().contains_key(n)).copied().collect();
        println!("the listener saw {}", self.note.borrow());
        let store: ticklake_store::SharedStore = Arc::new(self.memory.clone());
        for found in ticklake_node::Manifest::all(&store, TABLE).await.expect("manifests") {
            let manifest = found.body;
            let (writer, last) = (manifest.writer(), manifest.last);
            for segment in manifest.segments {
                let data = ticklake_table::Data::Files(segment.files);
                let piece = ticklake_table::Piece {
                    writer: writer.as_str().into(),
                    last: segment.last,
                    age: Default::default(),
                    data,
                };
                let tail = ticklake_table::Tail { pieces: vec![piece] };
                let rows = table.read_pieces(&Selection::default(), &tail).await.expect("rows");
                let lost = numbers(&rows).into_iter().filter(|n| missing.contains(n)).count();
                if lost > 0 {
                    println!("{lost} missing in {}..={} of {last} of {writer}", segment.first, segment.last);
                }
            }
        }
    }

    /// How often the map changed.
    async fn moves(&self) -> usize {
        let maps = ticklake_control::TableMap::store(Arc::new(self.memory.clone()), TABLE).expect("a name");
        maps.read().await.ok().flatten().map_or(0, |map| map.version as usize)
    }

    /// Every row of `least` once, and none beyond `most`.
    fn compare(&self, what: &str, found: &[i64], least: &BTreeSet<i64>, most: &BTreeSet<i64>) {
        let set: BTreeSet<i64> = found.iter().copied().collect();
        if set.len() != found.len() {
            let mut seen = BTreeSet::new();
            let twice: Vec<_> = found.iter().filter(|n| !seen.insert(**n)).take(5).collect();
            self.wrong(format!("{what} has {} rows twice, such as {twice:?}", found.len() - set.len()));
        }
        let missing: Vec<_> = least.difference(&set).take(5).collect();
        if !missing.is_empty() {
            self.wrong(format!("{what} lacks {} rows, such as {missing:?}", least.difference(&set).count()));
        }
        if let Some(odd) = set.difference(most).next() {
            self.wrong(format!("{what} has {odd}, which nobody wrote"));
        }
    }

    /// The bars of some rows.
    fn sums(&self, rows: &BTreeSet<i64>) -> BTreeMap<(i64, i64), Bar> {
        let facts = self.facts.borrow();
        let mut bars = BTreeMap::new();
        for n in rows {
            // Of two rows the one with the higher number is later.
            let (option, time) = facts[n];
            let bar = bars.entry((option, time.div_euclid(EVERY) * EVERY)).or_insert((*n, *n, 0, 0));
            *bar = (bar.0, *n, bar.2 + n, bar.3 + 1);
        }
        bars
    }

    /// Each bar has the rows of `least`, and none beyond `most`.
    fn compare_bars(&self, what: &str, found: &[((i64, i64), Bar)], least: &BTreeSet<i64>, most: &BTreeSet<i64>) {
        let (least, most) = (self.sums(least), self.sums(most));
        let all: BTreeMap<(i64, i64), Bar> = found.iter().copied().collect();
        if all.len() != found.len() {
            self.wrong(format!("{what} has {} bars twice", found.len() - all.len()));
        }
        for (bar, (first, last, sum, count)) in &least {
            let Some(has) = all.get(bar) else {
                self.wrong(format!("{what} lacks {bar:?}"));
                return;
            };
            if has.0 > *first || has.1 < *last || has.2 < *sum || has.3 < *count {
                self.wrong(format!("{what} has {has:?} for {bar:?}, and not {:?}", (first, last, sum, count)));
                return;
            }
        }
        for (bar, has) in &all {
            let within = most
                .get(bar)
                .is_some_and(|most| has.0 >= most.0 && has.1 <= most.1 && has.2 <= most.2 && has.3 <= most.3);
            if !within {
                self.wrong(format!("{what} has {has:?} for {bar:?}, beyond {:?}", most.get(bar)));
                return;
            }
        }
    }

    /// Make the table of bars at some moment, read it now and then, and follow it. Returns the follower.
    async fn bars(self: Rc<Self>) -> tokio::task::JoinHandle<()> {
        if self.dice.chance(0.5) {
            sleep(self.dice.millis(0..60_000)).await;
        }
        let calm = Client::new(self.machine("client", false));
        let n = || col("n");
        let bars = Bars::new(EVERY).with("first", n().first()).with("last", n().last());
        let bars = bars.with("sum", (n() * 2.0).sum() - n().sum()).with("count", count());
        let source = calm.table(TABLE).await.expect("the table");
        let ids = Ids::seeded(self.dice.below(u64::MAX));
        source.create_bars(&ids, BARS, &bars).await.expect("a table of bars");
        let follower = tokio::task::spawn_local(self.clone().follower());
        let client = Client::new(self.machine("reader", true));
        while !self.ending.get() {
            sleep(self.dice.millis(1_000..8_000)).await;
            let least = self.confirmed.borrow().clone();
            let Ok(found) = client.read(BARS, &Lookup::default()).await else { continue };
            self.reads.set(self.reads.get() + 1);
            let written = self.written.borrow().clone();
            self.compare_bars("a read of bars", &bars_in(&found), &least, &written);
        }
        follower
    }

    async fn follower(self: Rc<Self>) {
        let client = Client::new(self.machine("follower", true));
        loop {
            let start = Start { history: true, durable: false };
            let Ok(mut bars) = client.subscribe(BARS, Selection::default(), start).await else {
                sleep(Duration::from_secs(1)).await;
                continue;
            };
            loop {
                let came = bars.next(Duration::from_secs(2)).await;
                self.tell(|| {
                    format!("the follower has {:?}", came.as_ref().map(|rows| rows.as_ref().map(RecordBatch::num_rows)))
                });
                if let (Ok(Some(rows)), Ok(bar)) = (&came, std::env::var("TICKLAKE_BAR")) {
                    let found = bars_in(std::slice::from_ref(rows));
                    for (of, state) in found.iter().filter(|(of, _)| format!("{},{}", of.0, of.1) == bar) {
                        println!("at {:?}: the follower has {of:?} as {state:?}", self.began.elapsed());
                    }
                }
                match came {
                    Ok(Some(rows)) => {
                        let new = bars_in(&[rows]);
                        self.dice.note(&("followed", &new));
                        self.followed.borrow_mut().extend(new);
                    }
                    Ok(None) => {}
                    Err(Error::Unavailable(_) | Error::Storage(_) | Error::UnknownOutcome(_)) => {
                        sleep(Duration::from_millis(500)).await;
                    }
                    // It was away for longer than anything is kept, and is told so.
                    Err(Error::Outdated(_)) if self.grace < LONG => break,
                    Err(error) => {
                        self.wrong(format!("the follower failed: {error}"));
                        return;
                    }
                }
            }
        }
    }

    /// Now and then rows of any options come past the nodes.
    async fn loader(self: Rc<Self>) {
        let client = Client::new(self.machine("client", false));
        let table = client.table(TABLE).await.expect("the table");
        while !self.ending.get() {
            sleep(self.dice.millis(5_000..60_000)).await;
            let rows = self.batch(self.dice.below(PRODUCERS as u64) as usize, None);
            let new = numbers(std::slice::from_ref(&rows));
            self.loaded.borrow_mut().extend(new.iter().copied());
            match table.write(&rows, Default::default()).await {
                Ok(_) => self.confirmed.borrow_mut().extend(new),
                Err(error) => self.wrong(format!("a bulk write failed: {error}")),
            }
        }
    }

    /// One machine. Its process ends now and then, well or not, and starts again.
    async fn node(self: Rc<Self>, index: usize) {
        let mut endpoint = format!("node-{index}");
        let mut replaced = 0;
        // The last ones come later, to a cluster that works.
        sleep(self.dice.millis(0..if index < 2 { 100 } else { 60_000 })).await;
        loop {
            let mut config = NodeConfig::new(&endpoint, &endpoint);
            // With the small one, a segment often has only a part of what waits.
            let flush_bytes = [500, 20_000][self.dice.below(2) as usize];
            let flush_every = Duration::from_secs([1, 30][self.dice.below(2) as usize]);
            config.limits = Limits { flush_every, flush_bytes, memory_bytes: 200_000, ..Limits::default() };
            config.maintenance = Maintenance {
                promote_every: Duration::from_secs(7),
                maintain_every: Duration::from_secs(40),
                compaction: Compaction { files: 4, ..Compaction::default() },
                quiet: Some(Duration::from_secs(50)),
                keep_snapshots: Duration::from_secs(60),
                grace: self.grace,
            };
            let Ok(node) = Node::new(config, self.machine(&endpoint, !self.ending.get())) else { continue };
            let nodes = || self.wires.nodes.lock().unwrap_or_else(PoisonError::into_inner);
            nodes().insert(endpoint.clone(), node.clone());
            let running = tokio::spawn({
                let node = node.clone();
                async move { node.run().await }
            });
            let life = self.dice.millis(20_000..240_000);
            let until = Instant::now() + life;
            while Instant::now() < until && !self.ending.get() {
                sleep(Duration::from_millis(500)).await;
                if !self.peaceful && self.dice.chance(0.004) {
                    // The cable is out.
                    self.wires.cut.lock().unwrap_or_else(PoisonError::into_inner).insert(endpoint.clone());
                    sleep(self.dice.millis(500..40_000)).await;
                    self.wires.cut.lock().unwrap_or_else(PoisonError::into_inner).remove(&endpoint);
                }
            }
            if self.ending.get() {
                std::future::pending::<()>().await; // the last process stays
            }
            if self.peaceful {
                while node.leave().await.is_err() {
                    sleep(Duration::from_millis(500)).await;
                }
            } else if self.dice.chance(0.3) {
                // Whoever stops it may not have the patience, and then it dies half way.
                let patience = if self.dice.chance(0.3) { 5..2_000 } else { 60_000..60_001 };
                let _ = timeout(self.dice.millis(patience), async {
                    if self.dice.chance(0.5) { node.leave().await } else { node.stop().await }
                })
                .await;
            } else {
                self.crashes.set(self.crashes.get() + 1);
            }
            running.abort();
            nodes().remove(&endpoint);
            drop(node);
            if !self.peaceful && self.dice.chance(0.3) {
                // The machine is gone, and another one with another name comes, often at once.
                replaced += 1;
                endpoint = format!("node-{index}-{replaced}");
                sleep(self.dice.millis(10..3_000)).await;
                continue;
            }
            sleep(self.dice.millis(100..if self.ending.get() { 200 } else { 30_000 })).await;
        }
    }

    /// Rows of the options of one producer, or if it `steals`, of one that belongs to another, and of one of its own that has
    /// a number beyond all others.
    fn batch(&self, producer: usize, steals: Option<i64>) -> RecordBatch {
        let count = 1 + self.dice.below(40);
        let mut rows = Vec::new();
        for _ in 0..count {
            let own = (self.dice.below(SYMBOLS / PRODUCERS as u64) as usize * PRODUCERS + producer) as i64;
            let honest = SYMBOLS as i64 + producer as i64;
            let option = steals.map_or(own, |other| if self.dice.chance(0.5) { other } else { honest });
            let n = self.next.get();
            self.next.set(n + 1);
            if steals != Some(option) {
                self.written.borrow_mut().insert(n);
            }
            // Ticks can be of the day before.
            let late = if self.dice.chance(0.05) { 86_400_000_000 } else { 0 };
            let time = 1_800_000_000_000_000 + n * 1000 - late;
            self.facts.borrow_mut().insert(n, (option, time));
            rows.push((option, n, time));
        }
        let names = ["SPX", "NDX", "VIX", "AAPL", "TSLA"];
        let columns: [(&str, arrow_array::ArrayRef); 4] = [
            ("underlying", Arc::new(StringArray::from_iter_values(rows.iter().map(|row| names[row.0 as usize % 5])))),
            ("option", Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0)))),
            ("time", Arc::new(TimestampMicrosecondArray::from_iter_values(rows.iter().map(|row| row.2)))),
            ("n", Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.1)))),
        ];
        RecordBatch::try_from_iter(columns).expect("columns of one length")
    }

    async fn producer(self: Rc<Self>, index: usize) {
        let client = Client::new(self.machine(&format!("producer-{index}"), true));
        let settings = ProducerSettings { patience: Duration::from_secs(20), ..ProducerSettings::default() };
        let ahead = [0, 1, 5, 40][self.dice.below(4) as usize];
        let mut producer = loop {
            let overflow = if ahead == 40 { Overflow::Drop } else { Overflow::Wait };
            let settings = ProducerSettings { ahead, overflow, ..settings };
            match client.producer(TABLE, &format!("feed-{index}"), settings).await {
                Ok(producer) => break producer,
                Err(_) => sleep(Duration::from_secs(1)).await,
            }
        };
        let mut thief = loop {
            match client.producer(TABLE, &format!("thief-{index}"), settings).await {
                Ok(producer) => break producer,
                Err(_) => sleep(Duration::from_secs(1)).await,
            }
        };
        let mut mine = Vec::new();
        let mut options = BTreeSet::new();
        while !self.ending.get() {
            // Nobody else can write a key, wherever it is and whoever has died.
            let others = self
                .claimed
                .borrow()
                .iter()
                .filter(|key| **key as usize % PRODUCERS != index)
                .copied()
                .collect::<Vec<_>>();
            if !others.is_empty() && self.dice.chance(0.03) {
                let option = others[self.dice.below(others.len() as u64) as usize];
                let rows = self.batch(index, Some(option));
                match thief.write(&rows).await {
                    Err(Error::Claimed(_)) => {}
                    Err(Error::Unavailable(_) | Error::Storage(_) | Error::UnknownOutcome(_)) => {
                        // They wait in it, to be refused later.
                    }
                    Ok(()) if rows.column(1).as_primitive::<Int64Type>().values().iter().all(|key| *key != option) => {}
                    other => self.wrong(format!("a producer wrote {option} of another: {other:?}")),
                }
            }
            let rows = self.batch(index, None);
            mine.extend(numbers(std::slice::from_ref(&rows)));
            options.extend(rows.column(1).as_primitive::<Int64Type>().values().iter().copied());
            match producer.write(&rows).await {
                Ok(()) if self.peaceful && ahead == 0 => self.confirmed.borrow_mut().extend(mine.drain(..)),
                // After an error the rows stay with the producer.
                Ok(()) | Err(Error::Unavailable(_) | Error::Storage(_) | Error::UnknownOutcome(_)) => {}
                Err(error) => self.wrong(format!("a write failed: {error}")),
            }
            if ahead > 0 && self.dice.chance(0.8) {
                // Some at once.
                continue;
            }
            if self.peaceful && self.dice.chance(0.3) && producer.receive().await.is_ok() {
                self.confirmed.borrow_mut().extend(mine.drain(..));
            }
            if self.dice.chance(0.1) && producer.flush().await.is_ok() {
                self.claimed.borrow_mut().extend(options.iter().copied());
                self.confirmed.borrow_mut().extend(mine.drain(..));
            }
            sleep(self.dice.millis(20..1_500)).await;
        }
        // Only the rows of others are refused, and not those that came with them.
        while let Err(error) = thief.flush().await {
            self.tell(|| format!("thief-{index}: {error}"));
            if !matches!(
                error,
                Error::Unavailable(_) | Error::Storage(_) | Error::UnknownOutcome(_) | Error::Claimed(_)
            ) {
                self.wrong(format!("the last flush of a thief failed: {error}"));
                return;
            }
        }
        if producer.lost() + thief.lost() > 0 {
            self.wrong("a producer gave up rows although it had room".into());
        }
        while let Err(error) = producer.flush().await {
            self.tell(|| format!("feed-{index}: {error}"));
            if !matches!(error, Error::Unavailable(_) | Error::Storage(_) | Error::UnknownOutcome(_)) {
                self.wrong(format!("the last flush failed: {error}"));
                return;
            }
        }
    }

    async fn reader(self: Rc<Self>) {
        let client = Client::new(self.machine("reader", true));
        while !self.ending.get() {
            sleep(self.dice.millis(500..5_000)).await;
            let one = self.dice.chance(0.5).then(|| self.dice.below(SYMBOLS) as i64);
            let least = self.confirmed.borrow().clone();
            let lookup = match one {
                None => Lookup::default(),
                Some(option) => Lookup::default().with("option", [Datum::long(option)]),
            };
            let began = Instant::now();
            let found = client.read(TABLE, &lookup).await;
            if std::env::var("TICKLAKE_EXPLAIN").is_ok() {
                let error = found.as_ref().err().map(ToString::to_string);
                println!("read of {one:?} at {:?} took {:?} {error:?}", self.began.elapsed(), began.elapsed());
            }
            let Ok(found) = found else { continue };
            self.reads.set(self.reads.get() + 1);
            let written = self.written.borrow().clone();
            match one {
                None => self.compare("a read", &numbers(&found), &least, &written),
                Some(option) => {
                    let odd = found.iter().any(|batch| {
                        let options = batch.column_by_name("option").expect("option").as_primitive::<Int64Type>();
                        options.values().iter().any(|other| *other != option)
                    });
                    if odd {
                        self.wrong("a read by key has other keys".into());
                    }
                    self.compare("a read by key", &numbers(&found), &BTreeSet::new(), &written);
                }
            }
            if self.dice.chance(0.2) {
                self.iter_matrix(&client).await;
            }
        }
    }

    /// The matrix has the value of the last row of each option and day, as an ordinary read has it.
    async fn iter_matrix(&self, client: &Client) {
        let days = vec![20_832, 20_833];
        let series: Vec<SeriesKey> = (0..SYMBOLS as i64).map(SeriesKey::from).collect();
        let before = self.confirmed.borrow().clone();
        let Ok(rows) = client.read(TABLE, &Lookup::default()).await else { return };
        let scan = ticklake_table::MatrixRead {
            series: Some(series.clone()),
            fields: Some(vec!["n".into()]),
            ..ticklake_table::MatrixRead::whole(ticklake_table::Calendar::Days(days.clone()))
        };
        let Ok(mut batches) = client.iter_matrix(TABLE, scan).await else { return };
        let Ok(Some(batch)) = batches.next().await else { return };
        let mut last = BTreeMap::<(i64, i64), (i64, i64)>::new();
        for batch in &rows {
            let column =
                |name| batch.column_by_name(name).expect("a column").as_primitive::<Int64Type>().values().to_vec();
            let times = batch.column_by_name("time").expect("time").as_primitive::<TimestampMicrosecondType>();
            for ((option, n), time) in column("option").into_iter().zip(column("n")).zip(times.values()) {
                if before.contains(&n) {
                    let cell = last.entry((time.div_euclid(86_400_000_000), option)).or_default();
                    *cell = (*cell).max((*time, n));
                }
            }
        }
        let grid = batch.field("n").expect("n");
        for (row, day) in days.iter().enumerate() {
            for option in 0..SYMBOLS as i64 {
                let found = grid[row * series.len() + option as usize];
                let least = last.get(&(*day, option)).map_or(-1, |cell| cell.1);
                if (found.is_nan() && least >= 0) || found < least as f64 {
                    self.wrong(format!("a scan has {found} for {option} on {day}, and {least} was confirmed"));
                }
            }
        }
    }

    async fn listener(self: Rc<Self>) {
        let client = Client::new(self.machine("listener", true));
        let start = Start { history: true, durable: true };
        loop {
            // The place is kept in the subscription, so errors do not end it.
            let Ok(mut subscription) = client.subscribe(TABLE, Selection::default(), start).await else {
                sleep(Duration::from_secs(1)).await;
                continue;
            };
            loop {
                *self.note.borrow_mut() = format!("{:?} at {:?}", subscription.seen(), self.began.elapsed());
                match subscription.next(Duration::from_secs(2)).await {
                    Ok(Some(rows)) => {
                        let new = numbers(&[rows]);
                        self.dice.note(&("delivered", &new));
                        for n in new {
                            *self.delivered.borrow_mut().entry(n).or_default() += 1;
                        }
                    }
                    Ok(None) => {}
                    Err(Error::Unavailable(_) | Error::Storage(_) | Error::UnknownOutcome(_)) => {
                        sleep(Duration::from_millis(500)).await;
                    }
                    Err(Error::Outdated(_)) if self.grace < LONG => {
                        self.delivered.borrow_mut().clear();
                        break;
                    }
                    Err(error) => {
                        self.wrong(format!("the subscription failed: {error}"));
                        return;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    /// Few and short here, without optimization. `ticklake-sim cluster --twice 1` does the same with as many as you like.
    #[test]
    fn a_seed_passes_and_replays() {
        let outcome = simulate(1, 1).unwrap();
        assert!(outcome.rows > 100, "{outcome:?}");
        assert_eq!(simulate(1, 1), Ok(outcome));
    }
}
