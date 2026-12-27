//! The bars of the keys that a node owns.
//!
//! A board has the bars of one table of bars. A task folds each batch into it, in the order in which the node accepted them, next
//! to the writes and not in them. Three things make the bars exact:
//!
//! * **Bars are published with their rows.** Where a segment ends, the task notes every bar that its rows changed, as it is right
//!   then. The files of these bars are named in the segment itself, so one write makes both durable. Nothing has to be repaired
//!   after a crash.
//! * **A bar that is new here may have rows elsewhere**: from before the node had the key, from a bulk write, or from a time that
//!   it has forgotten. All of them are in the store or in its own memory, and it reads them once. Buckets that begin after
//!   the newest time of the store need no look.
//! * **Whatever could change that starts the board again**: another version of the map, and a commit to the source that is not of
//!   a node. Each segment says which of those commits its bars knew, and the scheduler computes again what did not know them all.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use arrow_array::RecordBatch;
use futures_util::future::try_join_all;
use iceberg::table::Table;
use ticklake_core::{Error, Result, SeriesKey};
use ticklake_iceberg::{foreign_commits, iceberg};
use ticklake_table::{
    Age, Data, FileRef, LiveFold, Piece, Place, Selection, SeriesTable, TableSpec, Tail, newest_time, series_of,
    times_of,
};
use tokio::sync::Notify;
use tokio::time::{Instant, sleep, timeout};

use super::{Arrived, Chunk, FORGET, Shard, ShardTail};
use tracing::warn;

use crate::manifest::Manifest;

/// Buckets that stay in memory behind the newest one.
const KEEP: i64 = 10;
/// A subscriber gets the changes at most so often. Each time it gets the newest state of each bar.
const EVERY: Duration = Duration::from_millis(20);
/// A read waits so long for the last batches. Without them it makes the bars from the rows.
const PATIENCE: Duration = Duration::from_secs(1);
/// Batches that wait to be folded. Beyond this, writes wait.
pub(super) const MOST_WAITING: usize = 256 << 20;
/// Bytes that are folded without a pause.
const AT_ONCE: usize = 16 << 20;
/// With more buckets than this in one look at the store, all between the first and the last are read.
const APART: usize = 8;

/// What the task does, in this order.
#[derive(Clone, Debug)]
pub(super) enum Step {
    /// A batch.
    Rows(Chunk),
    /// A segment ends with this batch.
    Cut(u64),
    /// The source has rows that did not come through a node.
    Again,
}

/// What a segment gets of a board.
type Cut = (RecordBatch, i64);

#[derive(Debug)]
pub struct Board {
    pub name: String,
    pub table: SeriesTable,
    opened: Table,
    spec: TableSpec,
    /// It has the batches after this one.
    from: u64,
    state: Mutex<State>,
    changed: Notify,
}

#[derive(Debug)]
struct State {
    fold: LiveFold,
    /// The last batch that is in it, and the version of the map under which that was accepted.
    done: u64,
    label: u64,
    /// The version of the map since which it knows what is elsewhere, and nothing before the first batch.
    map: Option<u64>,
    /// The source has rows that the bars here may lack.
    again: bool,
    /// No row that is not in the bars here has a time after it.
    horizon: i64,
    newest: i64,
    /// The last commit to the source that did not come through a node, of those that all bars here know.
    seen: i64,
    /// Segments up to this batch are published.
    safe: u64,
    cuts: BTreeMap<u64, Cut>,
    /// The end of the last segment whose bars were noted, and those whose series may not be listed yet.
    noted: u64,
    notes: VecDeque<(u64, Cut)>,
    /// Bars that were changed by this batch or an earlier one may be missing here.
    lost: u64,
    watches: HashMap<u64, Watch>,
    /// It will never work.
    broken: bool,
}

#[derive(Debug)]
struct Watch {
    selection: Selection,
    polled: Instant,
    gave: Option<Instant>,
}

impl Board {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The bars at the end of a segment. Nothing if this board has not seen all of it, or is broken.
    pub(super) async fn cut(&self, first: u64, last: u64) -> Option<Cut> {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let state = self.state();
                if state.broken || self.from >= last {
                    return None;
                }
                // Also of a segment that it has not seen whole: its rows must not be in the store before they are here, or a look
                // there would count them twice.
                if let Some(cut) = state.cuts.get(&last) {
                    return (self.from < first).then(|| cut.clone());
                }
            }
            changed.await;
        }
    }

    /// A segment is published.
    pub(super) fn published(&self, last: u64) {
        let mut state = self.state();
        state.cuts.retain(|cut, _| *cut > last);
        state.safe = state.safe.max(last);
    }

    /// Wait until it has everything up to a batch, but not for long.
    async fn reach(&self, last: u64) {
        let reached = async {
            loop {
                let changed = self.changed.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                {
                    let state = self.state();
                    if state.broken || state.done >= last {
                        return;
                    }
                }
                changed.await;
            }
        };
        let _ = timeout(PATIENCE, reached).await;
    }
}

impl Shard {
    /// Keep the bars of this table from now on. Nothing happens if it does already, or cannot.
    pub async fn add_board(&self, table: SeriesTable) -> Result<()> {
        if self.boards().iter().any(|board| board.name == table.name()) {
            return Ok(());
        }
        let opened = table.catalog().load(table.name()).await?;
        let Some((bars, _)) = table.bars().await? else { return Ok(()) };
        let Some(fold) = LiveFold::new(&bars, &self.spec, self.opened.metadata().current_schema())? else {
            return Ok(());
        };
        let mut shard = self.state();
        if shard.boards.iter().any(|board| board.name == table.name()) {
            return Ok(());
        }
        let from = shard.next - 1;
        // The store does not know of these rows, and they do not come through here.
        let mut newest = i64::MIN;
        for chunk in shard.going.iter().chain(&shard.pending) {
            let times = times_of(&chunk.rows, self.spec.time.as_deref().unwrap_or_default())?;
            newest = newest.max(times.into_iter().max().unwrap_or(i64::MIN));
        }
        let state = State {
            fold,
            done: from,
            label: 0,
            map: None,
            again: false,
            horizon: i64::MAX,
            newest,
            seen: 0,
            safe: from,
            cuts: BTreeMap::new(),
            noted: from,
            notes: VecDeque::new(),
            lost: from,
            watches: HashMap::new(),
            broken: false,
        };
        shard.boards.push(Arc::new(Board {
            name: table.name().into(),
            spec: TableSpec::of(opened.metadata())?,
            table,
            opened,
            from,
            state: Mutex::new(state),
            changed: Notify::new(),
        }));
        Ok(())
    }

    pub(super) fn boards(&self) -> Vec<Arc<Board>> {
        self.state().boards.clone()
    }

    fn board(&self, name: &str) -> Option<Arc<Board>> {
        self.state().boards.iter().find(|board| board.name == name).filter(|board| !board.state().broken).cloned()
    }

    /// Wait if folding is far behind.
    pub(super) async fn wait_for_boards(&self) {
        loop {
            let folded = self.folded.notified();
            tokio::pin!(folded);
            folded.as_mut().enable();
            if self.state().steps_bytes <= MOST_WAITING {
                return;
            }
            folded.await;
        }
    }

    /// Fold what comes in, until this life ends.
    pub async fn keep_boards(&self) {
        loop {
            let changed = self.steps.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let (mut steps, mut bytes) = (Vec::new(), 0);
            let boards = {
                let mut state = self.state();
                while let Some(step) = state.steps.pop_front() {
                    bytes += if let Step::Rows(chunk) = &step { chunk.bytes } else { 0 };
                    let again = matches!(step, Step::Again);
                    steps.push(step);
                    // Not for long, because readers and other tasks wait meanwhile.
                    if again || bytes >= AT_ONCE {
                        break;
                    }
                }
                state.boards.clone()
            };
            if steps.is_empty() {
                if self.has_ended() {
                    return;
                }
                let _ = timeout(Duration::from_secs(1), changed).await;
                continue;
            }
            for board in boards {
                let mut wait = Duration::from_millis(20);
                while !board.state().broken {
                    match self.advance(&board, &steps).await {
                        Ok(()) => break,
                        Err(error) if error.is_storage() || matches!(error, Error::Unavailable(_)) => {
                            sleep(wait).await;
                            wait = (wait * 2).min(Duration::from_secs(1));
                        }
                        // The table is gone, or something that no retry mends. The scheduler makes these bars then.
                        Err(error) => {
                            warn!(node = &*self.node, table = board.name, %error, "the node stops keeping these bars");
                            board.state().broken = true;
                        }
                    }
                }
                board.changed.notify_waiters();
            }
            self.state().steps_bytes -= bytes;
            self.folded.notify_waiters();
            tokio::task::yield_now().await;
        }
    }

    /// All that waits, up to the first `Again`: one look at the store serves many batches and segments. If it fails it can be
    /// called again.
    async fn advance(&self, board: &Board, steps: &[Step]) -> Result<()> {
        let rows = || steps.iter().filter_map(|step| if let Step::Rows(chunk) = step { Some(chunk) } else { None });
        let done = board.state().done;
        let new: Vec<&Chunk> = rows().filter(|chunk| chunk.seq > done).collect();
        if let Some(&last_new) = new.last() {
            let map = Some(last_new.map);
            let same = |state: &State| state.map == map && !state.again;
            if !same(&board.state()) {
                self.start_again(board).await?;
                let mut state = board.state();
                (state.map, state.again) = (map, false);
            }
            let (mut places, mut found, mut newest) = (BTreeSet::new(), VecDeque::new(), i64::MIN);
            {
                let mut state = board.state();
                let horizon = state.horizon;
                for chunk in &new {
                    let bars = state.fold.find(&chunk.rows, &chunk.ids, horizon, &mut places)?;
                    newest = newest.max(bars.newest.unwrap_or(i64::MIN));
                    found.push_back(bars);
                }
            }
            let base = self.earlier(board, &places, done).await?;
            {
                let mut state = board.state();
                let state = &mut *state;
                for &place in &places {
                    state.fold.open(place, 0);
                }
                for (rows, ids) in &base {
                    state.fold.add_earlier(rows, ids, &places)?;
                }
                for step in steps {
                    match step {
                        Step::Rows(chunk) if chunk.seq > done => {
                            let Some(bars) = found.pop_front() else { continue };
                            state.fold.add(&chunk.rows, &chunk.ids, bars, chunk.seq)?;
                        }
                        Step::Cut(last) if *last <= last_new.seq => self.note(state, *last)?,
                        _ => {}
                    }
                }
                (state.done, state.label) = (last_new.seq, last_new.map);
                state.newest = state.newest.max(newest);
                self.forget_old(state);
            }
            board.changed.notify_waiters();
        }
        {
            let mut state = board.state();
            for step in steps {
                if let Step::Cut(last) = step {
                    self.note(&mut state, *last)?;
                }
            }
        }
        loop {
            let Some((last, cut)) = board.state().notes.front().cloned() else { break };
            if cut.0.num_rows() > 0 {
                let series = series_of(&cut.0, &board.spec.identity())?;
                board.table.enlist_series(&board.opened, series, None).await?;
            }
            let mut state = board.state();
            state.notes.pop_front();
            state.cuts.insert(last, cut);
            drop(state);
            board.changed.notify_waiters();
        }
        if let Some(Step::Again) = steps.last() {
            board.state().again = true;
        }
        Ok(())
    }

    /// Bars of long ago leave memory. What comes for them later makes them be read again.
    fn forget_old(&self, state: &mut State) {
        let every = state.fold.bars().every;
        // A row from the future is no reason to forget the present.
        let now = self.in_units(self.clock.now_us());
        let floor = state.newest.min(now).saturating_sub(every.saturating_mul(KEEP));
        if let Some((seq, bucket)) = state.fold.forget(floor, state.safe) {
            state.lost = state.lost.max(seq);
            state.horizon = state.horizon.max(bucket.saturating_add(every - 1));
        }
    }

    /// A time in the unit of the time column.
    fn in_units(&self, time_us: i64) -> i64 {
        match self.spec.units_per_day(self.opened.metadata().current_schema()) {
            Some(per_day) => (i128::from(time_us) * i128::from(per_day) / 86_400_000_000) as i64,
            None => i64::MAX,
        }
    }

    /// Note the bars that a segment changed, as they are now.
    fn note(&self, state: &mut State, last: u64) -> Result<()> {
        if last > state.noted {
            let places = state.fold.after(state.noted).into_iter().map(|(place, _)| place);
            let rows = self.bar_rows(&state.fold, places)?;
            state.notes.push_back((last, (rows, state.seen)));
            state.noted = last;
        }
        Ok(())
    }

    fn bar_rows(&self, fold: &LiveFold, places: impl IntoIterator<Item = Place>) -> Result<RecordBatch> {
        let ledger = self.ledger();
        let series = |id: u32| -> SeriesKey { ledger.keys.series(id).clone() };
        fold.rows(places, series)
    }

    /// Begin with nothing, except the bars that are not published. They are read again, with what the store has now.
    async fn start_again(&self, board: &Board) -> Result<()> {
        // The manifests before the table, as every read does.
        let manifests = Manifest::all(&self.store, self.table.name()).await?;
        let at = self.table.catalog().load(self.table.name()).await?;
        let seen = at.metadata().current_snapshot().map_or(0, |snapshot| snapshot.sequence_number());
        let mut files = Vec::new();
        for file in manifests.iter().flat_map(|found| &found.body.segments).flat_map(|segment| &segment.files) {
            files.push(file.open(&at)?);
        }
        let stored = newest_time(self.table.catalog(), &at, &files).await?;
        let (open, done) = {
            let state = board.state();
            (state.fold.after(state.safe), state.done)
        };
        let places: BTreeSet<Place> = open.iter().map(|(place, _)| *place).collect();
        let base = self.earlier(board, &places, done).await?;
        let mut state = board.state();
        let Some(mut fold) = LiveFold::new(state.fold.bars(), &self.spec, self.opened.metadata().current_schema())?
        else {
            return Err(Error::invalid("these bars cannot be kept"));
        };
        for (place, seq) in open {
            fold.open(place, seq);
        }
        for (rows, ids) in &base {
            fold.add_earlier(rows, ids, &places)?;
        }
        state.fold = fold;
        state.lost = state.lost.max(state.safe);
        state.seen = seen;
        // `newest` has those that are only in the memory of this node.
        state.horizon = stored.unwrap_or(i64::MIN).max(state.newest);
        Ok(())
    }

    /// All rows of some bars that the store has, and those in the memory of this node up to a batch.
    async fn earlier(
        &self,
        board: &Board,
        places: &BTreeSet<Place>,
        done: u64,
    ) -> Result<Vec<(RecordBatch, Vec<u32>)>> {
        if places.is_empty() {
            return Ok(Vec::new());
        }
        let (every, columns) = {
            let state = board.state();
            (state.fold.bars().every, state.fold.bars().columns(&self.spec))
        };
        // The memory first, then what others have published, and the table last: so nothing falls in between.
        let mut tail = Tail { pieces: self.tail(&[], &Selection::default(), None)?.pieces };
        tail.pieces.retain(|piece| matches!(piece.data, Data::Files(_)) || piece.last <= done);
        for found in Manifest::all(&self.store, self.table.name()).await? {
            let manifest = found.body;
            let writer: Arc<str> = manifest.writer().into();
            if writer == self.writer {
                continue;
            }
            let life = manifest.instance;
            tail.pieces.extend(manifest.segments.into_iter().map(|segment| Piece {
                writer: writer.clone(),
                last: segment.last,
                age: Age { map: segment.map, life },
                data: Data::Files(segment.files),
            }));
        }
        let mut wanted = Selection::default();
        let ids: BTreeSet<u32> = places.iter().map(|place| place.0).collect();
        if ids.len() <= 200 {
            let ledger = self.ledger();
            for id in ids {
                for (name, part) in self.spec.identity().into_iter().zip(ledger.keys.series(id).components()) {
                    wanted.values.entry(name.to_owned()).or_default().insert(part.clone());
                }
            }
        }
        let buckets: BTreeSet<i64> = places.iter().map(|place| place.1).collect();
        let spans: Vec<(i64, i64)> = match (buckets.first(), buckets.last()) {
            (Some(&first), Some(&last)) if buckets.len() > APART => vec![(first, last + every)],
            _ => buckets.iter().map(|&bucket| (bucket, bucket + every)).collect(),
        };
        let at = self.table.catalog().load(self.table.name()).await?;
        let mut found = Vec::new();
        for (from, until) in spans {
            let own = Selection { from: Some(from), until: Some(until), ..wanted.clone() };
            let names: Vec<&str> = columns.iter().map(String::as_str).collect();
            let lookup = own.lookup(&self.spec, at.metadata().current_schema())?.select(&names);
            for rows in self.table.read_table(&at, &lookup, &tail).await? {
                let ids = self.ledger().number(&rows)?.ids;
                found.push((rows, ids));
            }
        }
        Ok(found)
    }

    // Bars out.

    /// What this node has of a table of bars that Iceberg may not have. The numbers are those of the batches of the source.
    pub async fn bars_tail(
        &self,
        name: &str,
        spans: &[ticklake_core::Span],
        selection: &Selection,
        watch: Option<(u64, bool)>,
    ) -> Result<ShardTail> {
        let board = self.board(name);
        if watch.is_some_and(|(_, durable)| durable) {
            return Err(Error::invalid("a subscription to bars gives their newest state, and cannot be durable"));
        }
        // A life that has ended keeps nothing, but the next one does.
        if self.has_ended() {
            return Err(self.ended());
        }
        if watch.is_some() && board.is_none() {
            if self.boards().iter().any(|board| board.name == name) {
                return Err(Error::Unavailable(format!("{} has stopped keeping {name}", self.node)));
            }
            return Err(Error::invalid(format!(
                "no node keeps {name}: its bars need a function, or its source is unique"
            )));
        }
        let last = {
            let shard = self.state();
            self.check_owned(&shard, spans)?;
            shard.next - 1
        };
        // A subscriber gets the rest when it comes.
        if let Some(board) = board.as_ref().filter(|_| watch.is_none()) {
            board.reach(last).await;
        }
        let shard = self.state();
        if shard.ended {
            return Err(self.ended());
        }
        self.check_owned(&shard, spans)?;
        let map = shard.map.as_ref().map_or(0, |map| map.version);
        let mut answer = ShardTail {
            writer: self.writer.clone(),
            node: self.node.clone(),
            instance: self.instance,
            pieces: Vec::new(),
            durable: shard.durable_last,
            last,
            gone: shard.gone,
            cover: Vec::new(),
        };
        for segment in &shard.segments {
            let files = segment.bars.get(name);
            answer.cover.push((segment.last, files.map(|_| segment.seen), segment.map));
            answer.pieces.extend(files.map(|files| Piece {
                writer: self.writer.clone(),
                last: segment.last,
                age: Age { map: segment.map, life: self.instance },
                data: Data::Files(files.clone()),
            }));
        }
        let Some(board) = board else {
            answer.cover.push((last, None, map));
            return Ok(answer);
        };
        let mut state = board.state();
        if watch.is_none() && state.done < last {
            answer.cover.push((last, None, map));
        }
        // More may have come while this waited.
        answer.last = if watch.is_some() { state.done } else { last.max(state.done) };
        if state.done > shard.durable_last {
            let whole = board.from <= shard.durable_last && !state.broken;
            answer.cover.push((state.done, whole.then_some(state.seen), map));
            let places = state.fold.after(shard.durable_last).into_iter().map(|(place, _)| place);
            let rows = self.bar_rows(&state.fold, places)?;
            answer.pieces.extend(selection.filter(&rows, &board.spec)?.map(|rows| Piece {
                writer: self.writer.clone(),
                last: state.done,
                // Not that of the shard, which can be newer than what was folded.
                age: Age { map: state.label, life: self.instance },
                data: Data::Rows(rows),
            }));
        }
        if let Some((token, _)) = watch {
            let watch = Watch { selection: selection.clone(), polled: Instant::now(), gave: None };
            state.watches.retain(|_, watch| watch.polled.elapsed() < FORGET);
            state.watches.entry(token).or_insert(watch);
        }
        Ok(answer)
    }

    /// The bars that changed after the batch `after`, each as it is now.
    pub async fn poll_bars(&self, name: &str, token: u64, after: u64, patience: Duration) -> Result<Arrived> {
        let until = Instant::now() + patience;
        let lost = || Ok(Arrived { lost: true, ..Arrived::default() });
        let Some(board) = self.board(name) else { return lost() };
        loop {
            let changed = board.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.has_ended() {
                return Err(self.ended());
            }
            let rest = {
                let mut state = board.state();
                let state = &mut *state;
                let Some(watch) = state.watches.get_mut(&token) else { return lost() };
                watch.polled = Instant::now();
                if state.broken || after < state.lost {
                    return lost();
                }
                let rest = watch.gave.map_or(Duration::ZERO, |gave| EVERY.saturating_sub(gave.elapsed()));
                let upto = state.done;
                if rest.is_zero() && upto > after {
                    let places = state.fold.after(after).into_iter().map(|(place, _)| place);
                    let rows = watch.selection.filter(&self.bar_rows(&state.fold, places)?, &board.spec)?;
                    if rows.is_some() || Instant::now() >= until {
                        watch.gave = Some(Instant::now());
                        let map = state.label;
                        return Ok(Arrived {
                            rows: rows.into_iter().map(Into::into).collect(),
                            upto,
                            lost: false,
                            map,
                        });
                    }
                }
                if Instant::now() >= until {
                    return Ok(Arrived { upto: after, ..Arrived::default() });
                }
                rest
            };
            if rest.is_zero() {
                let _ = timeout(until - Instant::now(), changed).await;
            } else {
                sleep(rest.min(until - Instant::now())).await;
            }
        }
    }

    pub fn unwatch_bars(&self, name: &str, token: u64) {
        if let Some(board) = self.board(name) {
            board.state().watches.remove(&token);
        }
    }

    /// The bars in memory, or the newest one of each series.
    pub fn recent_bars(&self, name: &str, selection: &Selection, last: bool) -> Result<Vec<RecordBatch>> {
        let board = self.board(name).ok_or_else(|| Error::invalid(format!("no node keeps {name}")))?;
        let state = board.state();
        let mut places: Vec<Place> = state.fold.after(0).into_iter().map(|(place, _)| place).collect();
        if last {
            let inside = |place: &Place| {
                selection.from.is_none_or(|from| place.1 >= from) && selection.until.is_none_or(|until| place.1 < until)
            };
            let mut newest = BTreeMap::<u32, i64>::new();
            for (id, bucket) in places.into_iter().filter(inside) {
                let held = newest.entry(id).or_insert(bucket);
                *held = bucket.max(*held);
            }
            places = newest.into_iter().collect();
        }
        let rows = self.bar_rows(&state.fold, places)?;
        Ok(selection.filter(&rows, &board.spec)?.into_iter().collect())
    }

    /// Whether the source has commits that did not come through a node and that the boards do not know.
    pub(super) fn look_again(&self, table: &Table) -> Result<()> {
        let now = table.metadata().current_snapshot().map_or(0, |snapshot| snapshot.sequence_number());
        let newest = foreign_commits(table)?.last().copied().unwrap_or(0);
        let mut again = false;
        for board in self.boards() {
            let mut own = board.state();
            if own.seen >= newest {
                own.seen = own.seen.max(now);
            } else {
                again |= own.map.is_some() && !own.again;
            }
        }
        if again {
            self.state().steps.push_back(Step::Again);
            self.steps.notify_one();
        }
        Ok(())
    }
}

/// The bars of a segment, as files of their tables.
pub(super) async fn bars_of_segment(
    boards: &[Arc<Board>],
    first: u64,
    last: u64,
) -> Result<(BTreeMap<String, Vec<FileRef>>, i64)> {
    let write = async |board: &Arc<Board>| {
        let Some((rows, seen)) = board.cut(first, last).await else { return Ok(None) };
        let files = if rows.num_rows() == 0 { Vec::new() } else { board.table.prepare(&rows, true).await? };
        Ok::<_, Error>(Some((board.name.clone(), files, seen)))
    };
    let (mut files, mut seen) = (BTreeMap::new(), i64::MAX);
    for (name, written, own) in try_join_all(boards.iter().map(write)).await?.into_iter().flatten() {
        files.insert(name, written);
        seen = seen.min(own);
    }
    if files.is_empty() {
        seen = 0;
    }
    Ok((files, seen))
}

pub(super) type Steps = VecDeque<Step>;
