//! Schedulers that compete for the lease and commit a document under its term, while they crash,
//! stall and have wrong clocks.
//!
//! What must hold: no two of them have a valid lease at the same moment; a term has one holder; and
//! the versions of the document form one history, whose terms never go back.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use ticklake_control::{Lease, LeaseTiming, SCHEDULER_LEASE_KEY, TableMap};
use ticklake_core::{IntervalMap, NodeId, Result, Span};
use ticklake_store::MemoryStore;
use tokio::time::{Instant, sleep, timeout};

use crate::{Dice, SimClock, SimStore, Weather};

const SCHEDULERS: usize = 4;
const TABLE: &str = "market.trades";
/// Clocks differ by up to twice this, which stays inside the margin of the lease (3 s).
const CLOCK_ERROR_US: u64 = 1_400_000;
/// How often it looks whether somebody leads, in milliseconds. It only measures the time without a
/// leader: two leaders are found when the second one starts (`World::leads`).
const LOOK_MS: u64 = 500;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Outcome {
    pub terms: usize,
    pub commits: usize,
    pub crashes: u64,
    /// How long nobody led, in milliseconds.
    pub idle_ms: u64,
    /// A digest of all that happened, and when.
    pub history: u64,
}

#[derive(Default)]
struct Ledger {
    /// Per term, the process that held it.
    holders: BTreeMap<u64, String>,
    /// Per version of the document that somebody saw committed, its term.
    commits: BTreeMap<u64, u64>,
    crashes: u64,
    violations: Vec<String>,
}

struct World {
    dice: Dice,
    began: Instant,
    memory: MemoryStore,
    weather: Weather,
    /// The lease of the live process of each machine.
    leases: RefCell<Vec<Option<Arc<Lease>>>>,
    ledger: RefCell<Ledger>,
}

/// Simulate `minutes` of a cluster. Returns what happened, or what went wrong.
pub fn simulate(seed: u64, minutes: u64) -> Result<Outcome, String> {
    simulate_with(seed, minutes, CLOCK_ERROR_US)
}

/// As `simulate`, with a clock error that may be too large, to see the checks fire.
pub fn simulate_with(seed: u64, minutes: u64, clock_error_us: u64) -> Result<Outcome, String> {
    crate::run(async move {
        let dice = Dice::new(seed);
        let rate = |limit: f64| limit * dice.below(101) as f64 / 100.0;
        let weather = Weather { error: rate(0.05), lost: rate(0.03), unanswered: rate(0.05), slow: rate(0.05) };
        let world = Rc::new(World {
            began: Instant::now(),
            memory: MemoryStore::new(),
            weather,
            leases: RefCell::new(vec![None; SCHEDULERS]),
            ledger: RefCell::default(),
            dice,
        });
        let machines = tokio::task::LocalSet::new();
        for index in 0..SCHEDULERS {
            let error = world.dice.below(2 * clock_error_us + 1) as i64 - clock_error_us as i64;
            machines.spawn_local(machine(world.clone(), index, error));
        }
        let idle_ms = machines.run_until(watch(&world, Duration::from_secs(minutes * 60))).await;
        drop(machines);
        world.verdict(idle_ms).await
    })
}

/// Let the machines run, and return how long nobody led.
async fn watch(world: &World, length: Duration) -> u64 {
    let mut idle_ms = 0;
    while world.began.elapsed() < length {
        sleep(Duration::from_millis(LOOK_MS)).await;
        if world.leaders().is_empty() {
            idle_ms += LOOK_MS;
        }
    }
    idle_ms
}

/// One machine: it runs a scheduler process, which dies now and then, and starts another.
async fn machine(world: Rc<World>, index: usize, clock_error_us: i64) {
    let mut process = 0;
    loop {
        process += 1;
        let store = Arc::new(SimStore {
            inner: world.memory.clone(),
            dice: world.dice.clone(),
            weather: world.weather,
            calm: Arc::default(),
        });
        let clock = Arc::new(SimClock::new(world.began, clock_error_us));
        let instance = format!("{index}/{process}");
        let lease = Arc::new(Lease::new(
            store.clone(),
            clock,
            SCHEDULER_LEASE_KEY,
            format!("node-{index}"),
            &instance,
            LeaseTiming::SCHEDULER,
        ));
        world.leases.borrow_mut()[index] = Some(lease.clone());
        // The process stops wherever it is, with its requests on their way.
        let _ = timeout(world.dice.millis(1_000..240_000), scheduler(&world, store, &lease, &instance)).await;
        world.leases.borrow_mut()[index] = None;
        world.ledger.borrow_mut().crashes += 1;
        sleep(world.dice.millis(10..20_000)).await;
    }
}

async fn scheduler(world: &World, store: Arc<SimStore>, lease: &Lease, instance: &str) {
    let maps = TableMap::store(store, TABLE).expect("a valid name");
    let mut held = None;
    let mut led = 0;
    loop {
        sleep(world.dice.millis(50..500)).await;
        if world.dice.chance(0.004) {
            sleep(world.dice.millis(1_000..40_000)).await; // the process stalls
        }
        if world.dice.chance(0.002) {
            let _ = lease.release().await;
        }
        let Ok(Some(term)) = lease.acquire().await else { continue };
        world.leads(term, instance);
        if term != led {
            // A new leader starts from what is stored.
            let Ok(found) = maps.read().await else { continue };
            (held, led) = (found, term);
        }
        if lease.valid() != Some(term) || !world.dice.chance(0.3) {
            continue;
        }
        let node: NodeId = format!("node-{}", world.dice.below(4)).into();
        let mut next = match &held {
            Some(held) => held.body.clone(),
            None => TableMap {
                table: TABLE.into(),
                map: IntervalMap::initial(4, std::slice::from_ref(&node)).expect("a valid map"),
            },
        };
        let first = world.dice.below(16) << 60;
        let span = Span::new(first, first + ((1 << 60) - 1)).expect("a span");
        next.map.assign(span, &node).expect("a node with a name");
        match maps.commit(next, term, held.as_ref()).await {
            Ok(done) => {
                world.committed(done.version, term);
                held = Some(done);
            }
            Err(_) => led = 0, // not known, or somebody was faster: read it again
        }
    }
}

impl World {
    fn violation(&self, what: String) {
        self.ledger.borrow_mut().violations.push(what);
    }

    /// The machines whose lease is valid now, with their terms.
    fn leaders(&self) -> Vec<(usize, u64)> {
        let term = |(index, lease): (usize, &Option<Arc<Lease>>)| Some((index, lease.as_ref()?.valid()?));
        self.leases.borrow().iter().enumerate().filter_map(term).collect()
    }

    /// A process got or renewed its lease just now. A lease becomes valid only by such a write, and
    /// stops by itself, so two that overlap are both valid at the moment the second one starts.
    fn leads(&self, term: u64, instance: &str) {
        let leaders = self.leaders();
        if leaders.len() > 1 {
            self.violation(format!("two leaders at {:?}: {leaders:?}", self.began.elapsed()));
        }
        let known = self.ledger.borrow_mut().holders.entry(term).or_insert_with(|| instance.into()).clone();
        if known != instance {
            self.violation(format!("term {term} belongs to {known} and to {instance}"));
        }
    }

    fn committed(&self, version: u64, term: u64) {
        let other = self.ledger.borrow_mut().commits.insert(version, term);
        if let Some(other) = other {
            self.violation(format!("version {version} was committed in term {other} and again in term {term}"));
        }
    }

    async fn verdict(&self, idle_ms: u64) -> Result<Outcome, String> {
        let maps = TableMap::store(Arc::new(self.memory.clone()), TABLE).expect("a valid name");
        let stored = maps.read().await.map_err(|error| error.to_string())?;
        let ledger = self.ledger.borrow();
        if let Some(first) = ledger.violations.first() {
            return Err(format!("{first} ({} violations)", ledger.violations.len()));
        }
        if !ledger.commits.values().is_sorted() {
            return Err("the terms of the document went back".into());
        }
        let last = ledger.commits.last_key_value().map_or(0, |(version, _)| *version);
        if stored.map_or(0, |stored| stored.version) < last {
            return Err(format!("the confirmed version {last} is gone"));
        }
        Ok(Outcome {
            terms: ledger.holders.len(),
            commits: ledger.commits.len(),
            crashes: ledger.crashes,
            idle_ms,
            history: self.dice.history(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seeds_pass_and_replay() {
        for seed in 0..20 {
            let first = simulate(seed, 20).unwrap_or_else(|error| panic!("seed {seed}: {error}"));
            assert!(first.commits > 50 && first.terms > 1 && first.crashes > 1, "seed {seed}: {first:?}");
            assert_eq!(simulate(seed, 20), Ok(first), "seed {seed} does not replay");
        }
    }

    /// The checks must be able to fail: clocks that differ by more than the margin give two leaders.
    #[test]
    fn clocks_beyond_the_margin_are_caught() {
        let caught = |seed| simulate_with(seed, 20, 9_000_000).is_err_and(|error| error.contains("two leaders"));
        assert!((0..20).any(caught));
    }
}
