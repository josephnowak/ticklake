//! Bars that a node keeps up to date with every batch that it accepts.
//!
//! Unlike `Fold` it knows its series by the numbers that the node gave them, so a row costs a look at the last bucket of its
//! series and one step for each measure. Each bar has the number of the batch that changed it last: with it whoever has seen
//! everything up to some batch gets what is newer.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use arrow_array::RecordBatch;
use iceberg::spec::Schema;
use ticklake_core::{Result, SeriesKey};
use ticklake_iceberg::iceberg;

use crate::TableSpec;
use crate::bars::{Bars, Columns, Measure, State, add};

/// A series, by its number, and the start of a bucket.
pub type Place = (u32, i64);

#[derive(Debug)]
pub struct LiveFold {
    bars: Bars,
    spec: TableSpec,
    schema: Schema,
    /// Where each bar is.
    slots: HashMap<Place, u32>,
    /// By slot, with gaps that `free` names: what it is, and the batch that changed it last.
    held: Vec<Option<(Place, u64)>>,
    free: Vec<u32>,
    /// By slot, one for each measure.
    states: Vec<Option<State>>,
    /// The bar that each series had last.
    current: Vec<(i64, u32)>,
    /// Batches and the slots that they changed, in their order. Only the last one of a slot says something.
    changes: Vec<(u64, u32)>,
}

const NONE: u32 = u32::MAX;

/// Where the bars of the rows of a batch are.
#[derive(Debug)]
pub struct Found {
    slots: Vec<u32>,
    pub newest: Option<i64>,
}

impl LiveFold {
    /// `None` if a node cannot keep such bars: a function of the user is not there, and in a table with unique rows a new row
    /// can take the place of one that is in a bar already.
    pub fn new(bars: &Bars, spec: &TableSpec, schema: &Schema) -> Result<Option<Self>> {
        bars.check(spec, schema)?;
        if spec.unique || bars.measures.iter().any(|(_, measure)| matches!(measure, Measure::Custom { .. })) {
            return Ok(None);
        }
        Ok(Some(Self {
            bars: bars.clone(),
            spec: spec.clone(),
            schema: schema.clone(),
            slots: HashMap::new(),
            held: Vec::new(),
            free: Vec::new(),
            states: Vec::new(),
            current: Vec::new(),
            changes: Vec::new(),
        }))
    }

    pub fn bars(&self) -> &Bars {
        &self.bars
    }

    /// Find the bars of rows. Those after `horizon` have no other rows, and are opened if they are new. All others that are not
    /// here go into `missing`.
    pub fn find(
        &mut self,
        rows: &RecordBatch,
        ids: &[u32],
        horizon: i64,
        missing: &mut BTreeSet<Place>,
    ) -> Result<Found> {
        if rows.num_rows() == 0 {
            return Ok(Found { slots: Vec::new(), newest: None });
        }
        let times = self.bars.times(&self.spec, rows)?;
        let mut slots = Vec::with_capacity(ids.len());
        for (&id, &time) in ids.iter().zip(&times) {
            let place = (id, self.bars.bucket(time));
            let mut slot = self.slot(place);
            if slot == NONE {
                if place.1 > horizon {
                    slot = self.open(place, 0);
                } else {
                    missing.insert(place);
                }
            }
            slots.push(slot);
        }
        Ok(Found { slots, newest: times.iter().max().copied() })
    }

    fn slot(&mut self, place: Place) -> u32 {
        let id = place.0 as usize;
        if self.current.len() <= id {
            self.current.resize(id + 1, (0, NONE));
        }
        let current = &mut self.current[id];
        if current.0 == place.1 && current.1 != NONE {
            return current.1;
        }
        let Some(&slot) = self.slots.get(&place) else { return NONE };
        *current = (place.1, slot);
        slot
    }

    /// Start a bar without any rows, if it is not here. `seq` is the batch that changed it last. Those that are not 0 must come
    /// in their order.
    pub fn open(&mut self, place: Place, seq: u64) -> u32 {
        if let Some(&slot) = self.slots.get(&place) {
            return slot;
        }
        let slot = self.free.pop().unwrap_or_else(|| {
            self.held.push(None);
            self.states.resize(self.held.len() * self.bars.measures.len(), None);
            self.held.len() as u32 - 1
        });
        self.held[slot as usize] = Some((place, seq));
        self.slots.insert(place, slot);
        if seq > 0 {
            self.changes.push((seq, slot));
        }
        slot
    }

    /// Take in rows of some open bars that do not count as a change: those that were there before.
    pub fn add_earlier(&mut self, rows: &RecordBatch, ids: &[u32], only: &BTreeSet<Place>) -> Result<()> {
        if rows.num_rows() == 0 {
            return Ok(());
        }
        let times = self.bars.times(&self.spec, rows)?;
        let mut slots = Vec::with_capacity(ids.len());
        for (&id, &time) in ids.iter().zip(&times) {
            let place = (id, self.bars.bucket(time));
            slots.push(if only.contains(&place) { self.slot(place) } else { NONE });
        }
        self.fold(rows, &slots)
    }

    /// Take in the rows of the batch `seq`. All of their bars must be open now.
    pub fn add(&mut self, rows: &RecordBatch, ids: &[u32], mut found: Found, seq: u64) -> Result<()> {
        if rows.num_rows() == 0 {
            return Ok(());
        }
        if found.slots.contains(&NONE) {
            let times = self.bars.times(&self.spec, rows)?;
            for (at, slot) in found.slots.iter_mut().enumerate().filter(|(_, slot)| **slot == NONE) {
                *slot = self.slot((ids[at], self.bars.bucket(times[at])));
            }
        }
        for &slot in found.slots.iter().filter(|slot| **slot != NONE) {
            if let Some((_, last)) = &mut self.held[slot as usize]
                && *last != seq
            {
                *last = seq;
                self.changes.push((seq, slot));
            }
        }
        if self.changes.len() > 4 * self.slots.len() + 10_000 {
            let held = &self.held;
            self.changes.retain(|&(seq, slot)| held[slot as usize].is_some_and(|(_, last)| last == seq));
        }
        self.fold(rows, &found.slots)
    }

    fn fold(&mut self, rows: &RecordBatch, slots: &[u32]) -> Result<()> {
        let columns = Columns::of(&self.bars, &self.spec, &self.schema, rows)?;
        let width = self.bars.measures.len();
        // One measure after another, because each looks at one column.
        for (at, ((_, measure), fields)) in self.bars.measures.iter().zip(&columns.fields).enumerate() {
            for (row, &slot) in slots.iter().enumerate().filter(|(_, slot)| **slot != NONE) {
                let when = (columns.times[row], columns.order.as_ref().map_or(0, |order| order[row]));
                let state = &mut self.states[slot as usize * width + at];
                add(state, measure, when, fields[0][row], fields.get(1).map(|by| by[row]));
            }
        }
        Ok(())
    }

    /// The bars that changed after a batch, each with the batch that changed it last, in the order of these.
    pub fn after(&self, seq: u64) -> Vec<(Place, u64)> {
        let first = self.changes.partition_point(|change| change.0 <= seq);
        let last = |&(seq, slot): &(u64, u32)| self.held[slot as usize].filter(|(_, last)| *last == seq);
        self.changes[first..].iter().filter_map(last).collect()
    }

    /// Forget the bars of buckets before `floor` that have not changed after `seq`. Returns the last batch that changed one of
    /// them, and the start of the newest bucket among them.
    pub fn forget(&mut self, floor: i64, seq: u64) -> Option<(u64, i64)> {
        let old = |bar: &&(Place, u64)| bar.0.1 < floor && bar.1 <= seq;
        let old: Vec<(Place, u64)> = self.held.iter().flatten().filter(old).copied().collect();
        let width = self.bars.measures.len();
        for (place, _) in &old {
            let Some(slot) = self.slots.remove(place) else { continue };
            self.held[slot as usize] = None;
            self.states[slot as usize * width..][..width].fill(None);
            self.free.push(slot);
            if let Some(current) = self.current.get_mut(place.0 as usize).filter(|current| current.1 == slot) {
                current.1 = NONE;
            }
        }
        let last = old.iter().map(|(_, seq)| *seq).max()?;
        Some((last, old.iter().map(|(place, _)| place.1).max()?))
    }

    /// Some bars as rows, sorted, with the start of the bucket as their time.
    pub fn rows(
        &self,
        places: impl IntoIterator<Item = Place>,
        series: impl Fn(u32) -> SeriesKey,
    ) -> Result<RecordBatch> {
        let width = self.bars.measures.len();
        let mut found = BTreeMap::new();
        for place in places {
            let Some(&slot) = self.slots.get(&place) else { continue };
            found.insert((series(place.0), place.1), self.states[slot as usize * width..][..width].to_vec());
        }
        self.bars.rows(&self.spec, &self.schema, &found)
    }
}
