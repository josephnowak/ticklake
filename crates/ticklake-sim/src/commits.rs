//! Writers that append to one table, and compactors that replace its partitions, while requests are
//! lost, late and repeated, and processes die at any point.
//!
//! What must hold: every confirmed file is in the table until a confirmed replace takes it out; no
//! file is there twice; nobody's rows vanish; and no two files share the id of a row.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use ticklake_core::{Error, Result};
use ticklake_iceberg::iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, Literal, NestedField, PrimitiveType, Schema, Struct,
    Transform, Type,
};
use ticklake_iceberg::{Catalog, Change, Divide, NewTable, Remove, Retry, watermarks};
use ticklake_store::{Ids, MemoryStore, SharedStore};
use tokio::time::{Instant, sleep, timeout};

use crate::{Dice, SimClock, SimStore, Weather};

const TABLE: &str = "lake.ticks";
const ROOT: &str = "sim://lake";
const WRITERS: usize = 4;
const COMPACTORS: usize = 2;
const DAYS: u64 = 3;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Outcome {
    pub appends: usize,
    pub replaces: usize,
    pub crashes: usize,
    pub versions: u64,
    /// A digest of all that happened, and when.
    pub history: u64,
}

/// The rows of each file: the numbers of the appends that they came from. Every process writes here
/// before it commits, as it would write the file itself.
#[derive(Default)]
struct Ledger {
    rows: BTreeMap<String, BTreeSet<u64>>,
    /// Appends whose commit was confirmed.
    appended: BTreeSet<u64>,
    /// Per writer, the last append that it started.
    started: BTreeMap<usize, u64>,
    replaces: usize,
    crashes: usize,
    violations: Vec<String>,
}

struct World {
    dice: Dice,
    began: Instant,
    memory: MemoryStore,
    weather: Weather,
    ledger: RefCell<Ledger>,
}

pub fn simulate(seed: u64, minutes: u64) -> Result<Outcome, String> {
    crate::run(async move {
        let dice = Dice::new(seed);
        let rate = |limit: f64| limit * dice.below(101) as f64 / 100.0;
        let weather = Weather { error: rate(0.05), lost: rate(0.05), unanswered: rate(0.08), slow: rate(0.03) };
        let ledger = RefCell::default();
        let world = Rc::new(World { began: Instant::now(), memory: MemoryStore::new(), weather, ledger, dice });
        world.create().await.map_err(|error| error.to_string())?;
        let machines = tokio::task::LocalSet::new();
        for index in 0..WRITERS + COMPACTORS {
            machines.spawn_local(machine(world.clone(), index));
        }
        machines.run_until(sleep(Duration::from_secs(minutes * 60))).await;
        drop(machines);
        sleep(Duration::from_secs(60)).await; // for what is still on its way
        world.verdict().await
    })
}

/// A process that dies now and then, and starts again.
async fn machine(world: Rc<World>, index: usize) {
    let error = world.dice.below(2_000_000) as i64 - 1_000_000;
    loop {
        let store = SimStore {
            inner: world.memory.clone(),
            dice: world.dice.clone(),
            weather: world.weather,
            calm: Arc::default(),
        };
        let catalog = world.catalog(Arc::new(store), error);
        let life = world.dice.millis(1_000..200_000);
        let _ = if index < WRITERS {
            timeout(life, writer(&world, &catalog, index)).await
        } else {
            timeout(life, compactor(&world, &catalog)).await
        };
        world.ledger.borrow_mut().crashes += 1;
        sleep(world.dice.millis(10..5_000)).await;
    }
}

/// It numbers its appends, and its watermark tells after a crash which was the last one.
async fn writer(world: &World, catalog: &Catalog, index: usize) {
    let name = format!("w{index}");
    let mut next = None;
    loop {
        sleep(world.dice.millis(100..3_000)).await;
        let at = match next {
            Some(at) => at,
            None => {
                let Ok(table) = catalog.load(TABLE).await else { continue };
                watermarks(&table).expect("our own watermarks").get(&name).map_or(0, |last| last + 1)
            }
        };
        // The number of an append in the whole world. A process that died may have used it already, for
        // the same file, so what it did is not repeated but taken up.
        let append = at * WRITERS as u64 + index as u64;
        let path = format!("{ROOT}/data/{name}/{at}");
        {
            let mut ledger = world.ledger.borrow_mut();
            ledger.rows.insert(path.clone(), [append].into());
            ledger.started.insert(index, at);
        }
        let change = Change {
            add: vec![file(&path, 1, append % DAYS)],
            watermarks: [(name.clone(), at)].into(),
            must_advance: true,
            ..Change::default()
        };
        next = match catalog.commit(TABLE, &change).await {
            Ok(_) => {
                if !world.ledger.borrow_mut().appended.insert(append) {
                    world.violation(format!("append {append} was confirmed twice"));
                }
                Some(at + 1)
            }
            Err(Error::CommitConflict(_)) => None, // the table tells whether it is in
            Err(error) => {
                // A late commit of the process before this one got ahead.
                if !matches!(error, Error::InvalidRequest(_)) && !error.is_storage() {
                    world.violation(format!("append {append}: {error}"));
                }
                None
            }
        };
    }
}

/// It joins the files of one day into one, with the same rows.
async fn compactor(world: &World, catalog: &Catalog) {
    loop {
        sleep(world.dice.millis(1_000..10_000)).await;
        let Ok(table) = catalog.load(TABLE).await else { continue };
        let Some(snapshot) = table.metadata().current_snapshot() else { continue };
        let Ok(files) = catalog.live_files(&table, Some(snapshot)).await else { continue };
        let day = world.dice.below(DAYS);
        let partition = Struct::from_iter([Some(Literal::int(day as i32))]);
        let old: BTreeSet<String> = files
            .iter()
            .filter(|file| *file.entry.data_file().partition() == partition)
            .map(|file| file.entry.file_path().to_owned())
            .collect();
        if old.is_empty() {
            continue;
        }
        let path = format!("{ROOT}/data/compact/{}", world.dice.below(u64::MAX));
        let rows: BTreeSet<u64> = {
            let mut ledger = world.ledger.borrow_mut();
            let rows: BTreeSet<_> = old.iter().flat_map(|path| ledger.rows[path].clone()).collect();
            ledger.rows.insert(path.clone(), rows.clone());
            rows
        };
        // The two ways to name what goes.
        let remove = match world.dice.chance(0.5) {
            true => Remove::Files(old),
            false => Remove::Partitions { since: Some(snapshot.snapshot_id()) },
        };
        let add = vec![file(&path, rows.len() as u64, day)];
        let change = Change { add, remove, same_rows: true, ..Change::default() };
        match catalog.commit(TABLE, &change).await {
            Ok(_) => world.ledger.borrow_mut().replaces += 1,
            Err(Error::Outdated(_) | Error::CommitConflict(_)) => {}
            Err(error) => world.violation(format!("compaction: {error}")),
        }
    }
}

fn file(path: &str, rows: u64, day: u64) -> DataFile {
    let mut file = DataFileBuilder::default();
    file.content(DataContentType::Data).file_format(DataFileFormat::Parquet).file_path(path.into());
    file.partition(Struct::from_iter([Some(Literal::int(day as i32))]));
    file.record_count(rows).file_size_in_bytes(100 * rows).build().expect("a complete data file")
}

impl World {
    fn violation(&self, what: String) {
        self.ledger.borrow_mut().violations.push(format!("{what} at {:?}", self.began.elapsed()));
    }

    fn catalog(&self, store: SharedStore, clock_error_us: i64) -> Catalog {
        let clock = Arc::new(SimClock::new(self.began, clock_error_us));
        let retry = Retry { attempts: 20, ..Retry::default() };
        Catalog::new(store, ROOT, clock, Ids::seeded(self.dice.below(u64::MAX)), retry)
    }

    async fn create(&self) -> Result<()> {
        let catalog = self.catalog(Arc::new(self.memory.clone()), 0);
        let field = |id, name, kind| Arc::new(NestedField::required(id, name, Type::Primitive(kind)));
        let fields = [field(1, "symbol", PrimitiveType::Long), field(2, "time", PrimitiveType::TimestampNs)];
        let schema = Schema::builder().with_fields(fields).build().expect("a schema");
        catalog.create_namespace("lake", BTreeMap::new()).await?;
        let new = NewTable::new(schema).partition_by(&[Divide::new("time", Transform::Day)])?;
        catalog.create_table(TABLE, new).await?;
        Ok(())
    }

    async fn verdict(&self) -> Result<Outcome, String> {
        let catalog = self.catalog(Arc::new(self.memory.clone()), 0);
        let table = catalog.load(TABLE).await.map_err(|e| e.to_string())?;
        let files = catalog.live_files(&table, table.metadata().current_snapshot()).await.map_err(|e| e.to_string())?;
        let ledger = self.ledger.borrow();
        if let Some(first) = ledger.violations.first() {
            return Err(format!("{first} ({} violations)", ledger.violations.len()));
        }
        let mut rows = BTreeMap::new();
        let mut ids = Vec::new();
        for file in &files {
            let path = file.entry.file_path();
            for row in &ledger.rows[path] {
                if let Some(other) = rows.insert(*row, path) {
                    return Err(format!("the rows of append {row} are in {other} and in {path}"));
                }
            }
            let first = file.entry.data_file().first_row_id().ok_or_else(|| format!("{path} has no row ids"))?;
            ids.push((first, first + file.entry.record_count() as i64));
        }
        if let Some(lost) = ledger.appended.iter().find(|append| !rows.contains_key(append)) {
            return Err(format!("the confirmed append {lost} is lost"));
        }
        ids.sort_unstable();
        if !ids.is_sorted_by(|a, b| a.1 <= b.0) {
            return Err("two files share row ids".into());
        }
        if ids.last().is_some_and(|last| last.1 > table.metadata().next_row_id() as i64) {
            return Err("a row id will be given again".into());
        }
        // Appends are in order, so the table has each writer's from the first to its watermark.
        for (writer, last) in watermarks(&table).map_err(|e| e.to_string())? {
            let index: u64 = writer[1..].parse().expect("the name of a writer");
            if let Some(lost) = (0..=last).find(|at| !rows.contains_key(&(at * WRITERS as u64 + index))) {
                return Err(format!("{writer} is at {last}, without its append {lost}"));
            }
        }
        let versions = ticklake_iceberg::version_of(table.metadata_location().unwrap_or("")).unwrap_or(0);
        Ok(Outcome {
            appends: ledger.appended.len(),
            replaces: ledger.replaces,
            crashes: ledger.crashes,
            versions,
            history: self.dice.history(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seeds_pass_and_replay() {
        let check = |seed| {
            let first = simulate(seed, 2).unwrap_or_else(|error| panic!("seed {seed}: {error}"));
            assert!(first.appends > 15 && first.crashes > 1, "seed {seed}: {first:?}");
            assert_eq!(simulate(seed, 2), Ok(first), "seed {seed} does not replay");
        };
        std::thread::scope(|scope| {
            for seed in 0..4 {
                scope.spawn(move || check(seed));
            }
        });
    }
}
