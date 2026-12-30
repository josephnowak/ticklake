//! What an application uses: tables, producers, reads and subscriptions. It needs the store and a way to
//! reach the nodes, and it finds out the rest by itself.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use arrow_array::{BooleanArray, RecordBatch};
use arrow_select::filter::filter_record_batch;
use iceberg::spec::Schema;
use iceberg::table::Table;
use ticklake_control::{Lease, Member, Members, SCHEDULER_LEASE_KEY, TableMap};
use ticklake_core::{Error, NodeId, Result, SeriesKey, Span};
use ticklake_iceberg::iceberg;
use ticklake_table::{
    Age, Bars, Batch, Batches, Chunk, Cover, Data, Lookup, MatrixRead, Part, Piece, Selection, SeriesTable, TableSpec,
    Tail, Together, last_of, positions,
};
use tokio::time::{Instant, sleep};

use crate::manifest::Manifest;
use crate::node::Shared;
use crate::producer::{Producer, ProducerSettings};
use crate::protocol::{NodeState, Reply, Request, View, ask, odd};
use crate::shard::ShardTail;
use crate::subscription::{Start, Subscription};

/// How long a client waits for a cluster that is changing: longer than a failover takes.
const PATIENCE: Duration = Duration::from_secs(40);
/// For one answer.
pub(crate) const ANSWER: Duration = Duration::from_secs(5);

/// By table, who was there, and when.
pub(crate) type Views = HashMap<String, (Instant, Arc<View>)>;

#[derive(Clone, Debug)]
pub struct Client {
    pub(crate) shared: Shared,
    pub(crate) tables: Arc<Mutex<HashMap<String, Arc<SeriesTable>>>>,
    pub(crate) views: Arc<Mutex<Views>>,
    leader: Arc<Mutex<Leader>>,
    /// All subscribers of this client share one look at who is there.
    members: Arc<tokio::sync::Mutex<Seen>>,
}

pub(crate) type Nodes = BTreeMap<NodeId, Member>;
/// Who was there, and when.
type Seen = Option<(Instant, Arc<Nodes>)>;

/// Where the scheduler is, as far as this client knows.
#[derive(Debug, Default)]
struct Leader {
    endpoint: Option<String>,
    /// One that did not answer, and when. For a while nobody waits for it again.
    silent: Option<(String, Instant)>,
}

/// The scheduler answers from its memory. After this the store is asked instead.
const QUICK: Duration = Duration::from_secs(1);
/// A scheduler that did not answer is left alone for so long. Then another one leads, or it works again.
const AVOID: Duration = Duration::from_secs(3);
/// Who is there may be so old for a subscriber.
const FRESH: Duration = Duration::from_secs(1);

/// A tail, and how far it goes for each life of a node.
#[derive(Clone, Debug, Default)]
pub(crate) struct Capture {
    pub(crate) tail: Tail,
    /// The last batch of each writer that is in it, or that the table has.
    pub(crate) upto: BTreeMap<Arc<str>, u64>,
    /// The last batch of each writer that nobody can give to a subscriber any more.
    pub(crate) gone: BTreeMap<Arc<str>, u64>,
    /// Of a table of bars: what the bars of the tail know.
    pub(crate) cover: Cover,
    /// The lives that were asked, and where.
    pub(crate) lives: BTreeMap<NodeId, (u64, String)>,
}

/// Whether to try again: the cluster is changing, or does not answer.
pub(crate) fn passes(error: &Error) -> bool {
    matches!(error, Error::Moved { .. } | Error::Unavailable(_) | Error::Fenced(_)) || error.is_storage()
}

/// What some nodes gave, first the rows of series that they have no more, and then the others.
fn owners_last(
    found: Vec<(NodeId, Vec<RecordBatch>)>,
    map: Option<&TableMap>,
    spec: &TableSpec,
) -> Result<Vec<RecordBatch>> {
    let Some(map) = map else { return Ok(found.into_iter().flat_map(|(_, rows)| rows).collect()) };
    let (identity, placement) = (spec.identity(), spec.placement()?);
    let (mut before, mut now) = (Vec::new(), Vec::new());
    for (node, batches) in found {
        for rows in batches {
            let places = positions(&rows, &identity, &placement)?;
            let some = |own: bool| {
                let mask = places.iter().map(|&place| Some((*map.map.lookup(place).node == node) == own));
                let mask: BooleanArray = mask.collect();
                filter_record_batch(&rows, &mask).map_err(|error| Error::invalid(error.to_string()))
            };
            before.push(some(false)?);
            now.push(some(true)?);
        }
    }
    before.append(&mut now);
    Ok(before)
}

impl Client {
    pub fn new(shared: Shared) -> Self {
        Self { shared, tables: Arc::default(), views: Arc::default(), leader: Arc::default(), members: Arc::default() }
    }

    pub async fn create_table(&self, name: &str, spec: &TableSpec, schema: Schema) -> Result<Arc<SeriesTable>> {
        let namespace = name.split_once('.').map_or("", |(namespace, _)| namespace);
        match self.shared.catalog.create_namespace(namespace, BTreeMap::new()).await {
            Ok(()) | Err(Error::AlreadyExists(_)) => {}
            Err(error) => return Err(error),
        }
        SeriesTable::create(&self.shared.catalog, &self.shared.ids, name, spec, schema).await?;
        self.table(name).await
    }

    /// A table for writes and reads of its history. `read` and the others here add live rows.
    pub async fn table(&self, name: &str) -> Result<Arc<SeriesTable>> {
        if let Some(table) = self.tables.lock().unwrap_or_else(PoisonError::into_inner).get(name) {
            return Ok(table.clone());
        }
        let table = Arc::new(SeriesTable::open(&self.shared.catalog, &self.shared.ids, name).await?);
        let mut tables = self.tables.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(tables.entry(name.into()).or_insert(table).clone())
    }

    fn leader(&self) -> MutexGuard<'_, Leader> {
        self.leader.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Where the scheduler is. The store is only asked if nobody knows it, or if the last one did not answer.
    async fn find_leader(&self) -> Result<Option<String>> {
        if let Some(known) = self.leader().endpoint.clone() {
            return Ok(Some(known));
        }
        let found = Lease::look(&self.shared.store, SCHEDULER_LEASE_KEY).await?.and_then(|lease| lease.endpoint);
        self.leader().endpoint = found.clone();
        Ok(found)
    }

    fn lose_leader(&self, endpoint: &str) {
        let mut leader = self.leader();
        if leader.endpoint.as_deref() == Some(endpoint) {
            leader.endpoint = None;
        }
        leader.silent = Some((endpoint.into(), Instant::now()));
    }

    /// What the scheduler says of who is there. `None` if it cannot be found, or cannot say it now.
    async fn ask_view(&self, table: Option<&str>) -> Option<View> {
        // The one that is known may lead no more, and then the store names another.
        for _ in 0..2 {
            let endpoint = self.find_leader().await.ok()??;
            let avoid = |(silent, at): &(String, Instant)| *silent == endpoint && at.elapsed() < AVOID;
            if self.leader().silent.as_ref().is_some_and(avoid) {
                self.leader().endpoint = None;
                return None;
            }
            let request = Request::View { table: table.map(str::to_owned) };
            match ask(&*self.shared.network, &endpoint, request, QUICK).await {
                Ok(Reply::View(view)) => return view,
                _ => self.lose_leader(&endpoint),
            }
        }
        None
    }

    /// Who is there, and who has which keys of a table, as it is now: from the scheduler, or else from the store.
    pub(crate) async fn view(&self, table: &str) -> Result<View> {
        if let Some(view) = self.ask_view(Some(table)).await {
            return Ok(view);
        }
        let members = Members::store(self.shared.store.clone());
        let maps = TableMap::store(self.shared.store.clone(), table)?;
        let (members, map) = futures_util::future::try_join(members.read(), maps.read()).await?;
        Ok(View {
            members: members.map(|found| found.body.nodes).unwrap_or_default(),
            map: map.map(|found| found.body),
        })
    }

    /// Who is there now or a moment ago.
    pub(crate) async fn members(&self) -> Result<Arc<Nodes>> {
        let mut held = self.members.lock().await;
        if let Some((_, members)) = held.as_ref().filter(|(at, _)| at.elapsed() < FRESH) {
            return Ok(members.clone());
        }
        let found = match self.ask_view(None).await {
            Some(view) => view.members,
            None => {
                let found = Members::store(self.shared.store.clone()).read().await?;
                found.map(|found| found.body.nodes).unwrap_or_default()
            }
        };
        let members = Arc::new(found);
        *held = Some((Instant::now(), members.clone()));
        Ok(members)
    }

    pub(crate) async fn ask_scheduler(&self, request: Request, patience: Duration) -> Result<Reply> {
        let until = Instant::now() + PATIENCE.max(patience * 5);
        loop {
            let endpoint = self.find_leader().await;
            let done = match &endpoint {
                Ok(Some(endpoint)) => ask(&*self.shared.network, endpoint, request.clone(), patience).await,
                Ok(None) => Err(Error::Unavailable("nobody leads".into())),
                Err(error) => Err(error.clone()),
            };
            match done {
                Err(error) if passes(&error) => {
                    if let Ok(Some(endpoint)) = &endpoint {
                        self.lose_leader(endpoint);
                    }
                    if Instant::now() >= until {
                        return Err(error);
                    }
                    sleep(Duration::from_millis(300)).await;
                }
                done => return done,
            }
        }
    }

    /// Wait until a table has nodes for its live rows.
    pub(crate) async fn ensure(&self, table: &str) -> Result<()> {
        self.ask_scheduler(Request::Ensure { table: table.into() }, ANSWER).await.map(|_| ())
    }

    /// How many segments of the nodes Iceberg does not have yet.
    pub async fn unpromoted(&self, table: &str) -> Result<usize> {
        let manifests = Manifest::all(&self.shared.store, table).await?;
        let held = ticklake_iceberg::watermarks(&self.shared.catalog.load(table).await?)?;
        let count = manifests.iter().map(|found| {
            let from = held.get(&found.body.writer()).copied().unwrap_or(0);
            found.body.segments.iter().filter(|segment| segment.last > from).count()
        });
        Ok(count.sum())
    }

    /// The names of all tables.
    pub async fn tables(&self) -> Result<Vec<String>> {
        self.shared.catalog.live_tables().await
    }

    /// The nodes, and what each says of itself. One that does not answer has no state.
    pub async fn nodes(&self) -> Result<BTreeMap<NodeId, (Member, Option<NodeState>)>> {
        let members = Members::store(self.shared.store.clone()).read().await?;
        let members = members.map(|found| found.body.nodes).unwrap_or_default();
        let asked = members.into_iter().map(|(name, member)| async move {
            let reply = ask(&*self.shared.network, &member.endpoint, Request::Ping { take_load: false }, ANSWER).await;
            let state = if let Ok(Reply::Node(state)) = reply { Some(state) } else { None };
            (name, (member, state))
        });
        Ok(futures_util::future::join_all(asked).await.into_iter().collect())
    }

    /// Publish what the nodes have of a table to Iceberg now, and of a table of bars also its source.
    pub async fn promote(&self, table: &str) -> Result<()> {
        if let Some((_, source)) = self.table(table).await?.bars().await? {
            Box::pin(self.promote(&source)).await?;
        }
        let view = self.view(table).await?;
        let until = Instant::now() + PATIENCE * 3;
        for member in view.members.values() {
            loop {
                let request = Request::Flush { table: table.into() };
                match ask(&*self.shared.network, &member.endpoint, request, ANSWER * 2).await {
                    Err(error) if passes(&error) && Instant::now() < until => {
                        // One that has left was sealed, and all of it is published.
                        let now = self.view(table).await?;
                        if !now.members.values().any(|other| other == member) {
                            break;
                        }
                        sleep(Duration::from_millis(300)).await;
                    }
                    done => {
                        done?;
                        break;
                    }
                }
            }
        }
        // If it takes longer, the same question finds the rest of the work.
        self.ask_scheduler(Request::Promote { table: table.into() }, Duration::from_secs(20)).await.map(|_| ())
    }

    /// Compact and clean a table now.
    pub async fn maintain(&self, table: &str) -> Result<()> {
        self.ask_scheduler(Request::Maintain { table: table.into() }, Duration::from_secs(3600)).await.map(|_| ())
    }

    // Producers.

    /// A producer has a name. If its process starts again under the same name, the one before is refused.
    pub async fn producer(&self, table: &str, name: &str, settings: ProducerSettings) -> Result<Producer> {
        Producer::new(self.clone(), self.table(table).await?, name, settings).await
    }

    /// Take series from their producers, given by their key or their whole identity: for options that have expired, or a feed
    /// that is gone. Their rows stay, and the next producer that writes one has it. Returns how many had a producer.
    pub async fn retire(&self, table: &str, series: &[SeriesKey]) -> Result<usize> {
        let count = self.table(table).await?.retire(series).await?;
        let members = self.members().await?;
        let told = members.values().map(|member| {
            ask(&*self.shared.network, &member.endpoint, Request::Unclaim { table: table.into() }, ANSWER)
        });
        // One that does not hear it goes on to take rows of the old producer.
        for reply in futures_util::future::join_all(told).await {
            match reply {
                Err(error) if !passes(&error) => return Err(error),
                _ => {}
            }
        }
        Ok(count)
    }

    // Reads.

    /// Take what the table may not have yet. Load the table after it, and never before.
    pub(crate) async fn capture(
        &self,
        table: &SeriesTable,
        spans: &[Span],
        selection: &Selection,
        watch: Option<(u64, bool)>,
    ) -> Result<Capture> {
        let until = Instant::now() + PATIENCE;
        // Bars are where the rows are that they are made from.
        let source = table.bars().await?.map(|(_, source)| source);
        loop {
            match self.try_capture(table, source.as_deref(), spans, selection, watch).await {
                Err(error) if passes(&error) && Instant::now() < until => sleep(Duration::from_millis(150)).await,
                Err(error @ (Error::Moved { .. } | Error::Fenced(_))) => {
                    return Err(Error::Unavailable(format!("the nodes are still changing: {error}")));
                }
                done => return done,
            }
        }
    }

    async fn try_capture(
        &self,
        table: &SeriesTable,
        source: Option<&str>,
        spans: &[Span],
        selection: &Selection,
        watch: Option<(u64, bool)>,
    ) -> Result<Capture> {
        let keeper = source.unwrap_or(table.name());
        let view = self.view(keeper).await?;
        let mut parts = BTreeMap::<NodeId, Vec<Span>>::new();
        for interval in view.map.iter().flat_map(|map| map.map.intervals()) {
            let own = spans.iter().filter_map(|span| {
                let (first, last) = (span.first().max(interval.span.first()), span.last().min(interval.span.last()));
                Span::new(first, last).ok()
            });
            let own: Vec<_> = own.collect();
            if !own.is_empty() {
                parts.entry(interval.node.clone()).or_default().extend(own);
            }
        }
        if watch.is_some() {
            // Keys can move, so a subscriber listens everywhere.
            for name in view.members.keys() {
                parts.entry(name.clone()).or_default();
            }
        }
        let asked = parts.into_iter().map(|(name, spans)| {
            let member = view.members.get(&name).cloned();
            async move {
                let member = member.ok_or_else(|| Error::Unavailable(format!("{name} has left")))?;
                let request = Request::Tail { table: table.name().into(), spans, selection: selection.clone(), watch };
                match ask(&*self.shared.network, &member.endpoint, request, ANSWER).await {
                    Ok(Reply::Tail(tail)) if tail.instance == member.instance => Ok(Some((tail, member.endpoint))),
                    Ok(_) => Err(odd()),
                    Err(error) if passes(&error) => {
                        // A life that was sealed has published all it ever had, and keeps its keys for the next one.
                        let own = Manifest::store(self.shared.store.clone(), keeper, &name, member.instance);
                        let sealed = own.read().await?.is_some_and(|found| found.body.sealed);
                        if sealed { Ok(None) } else { Err(error) }
                    }
                    Err(error) => Err(error),
                }
            }
        });
        let answers: Vec<Option<(ShardTail, String)>> = futures_util::future::try_join_all(asked).await?;
        let answers: Vec<(ShardTail, String)> = answers.into_iter().flatten().collect();

        // Everybody else has published all they have of these rows. The manifests are read after the answers: a
        // key that moved meanwhile was published before it did.
        let mut capture = Capture::default();
        for found in Manifest::all(&self.shared.store, keeper).await? {
            let manifest = found.body;
            let writer: Arc<str> = manifest.writer().into();
            if answers.iter().any(|(answer, _)| answer.writer == writer) {
                continue;
            }
            capture.upto.insert(writer.clone(), manifest.last);
            capture.gone.insert(writer.clone(), manifest.gone);
            let life = manifest.instance;
            for mut segment in manifest.segments {
                let files = match source {
                    None => Some(segment.files),
                    Some(_) => segment.bars.remove(table.name()),
                };
                capture.cover.parts.push(Part {
                    writer: writer.clone(),
                    last: segment.last,
                    seen: files.as_ref().map(|_| segment.seen),
                    map: segment.map,
                });
                capture.tail.pieces.extend(files.map(|files| Piece {
                    writer: writer.clone(),
                    last: segment.last,
                    age: Age { map: segment.map, life },
                    data: Data::Files(files),
                }));
            }
        }
        for (answer, endpoint) in answers {
            let upto = if watch.is_some_and(|(_, durable)| durable) { answer.durable } else { answer.last };
            capture.upto.insert(answer.writer.clone(), upto);
            capture.gone.insert(answer.writer.clone(), answer.gone);
            let part =
                |&(last, seen, map): &(u64, Option<i64>, u64)| Part { writer: answer.writer.clone(), last, seen, map };
            let parts: Vec<Part> = answer.cover.iter().map(part).collect();
            capture.cover.parts.extend(parts);
            capture.lives.insert(answer.node, (answer.instance, endpoint));
            capture.tail.pieces.extend(answer.pieces.into_iter().filter(|piece| piece.last <= upto));
        }
        capture.cover.gone = capture.gone.clone();
        Ok(capture)
    }

    /// Rows, live ones included. Of a table of bars, the bars with the live rows of their source.
    pub async fn read(&self, table: &str, lookup: &Lookup) -> Result<Vec<RecordBatch>> {
        let table = self.table(table).await?;
        if table.bars().await?.is_some() {
            let (own, tail) = self.bars_tail(&table, lookup).await?;
            return table.read_table(&own, lookup, &tail).await;
        }
        let spec = table.spec().await?;
        let spans = table.spans(lookup).await?;
        let capture = self.capture(&table, &spans, &Selection::of(lookup, &spec), None).await?;
        table.read_with(lookup, &capture.tail).await
    }

    /// A version of a table of bars, and what it lacks. The nodes have most of it. Bars of rows that no node has seen, and that
    /// the scheduler has not made yet, are computed here.
    pub(crate) async fn bars_tail(&self, series: &SeriesTable, lookup: &Lookup) -> Result<(Table, Tail)> {
        let (_, source) =
            series.bars().await?.ok_or_else(|| Error::invalid(format!("{} has no bars", series.name())))?;
        let spans = series.spans(lookup).await?;
        let selection = Selection::of(lookup, &series.spec().await?);
        let capture = self.capture(series, &spans, &selection, None).await?;
        let own = self.shared.catalog.load(series.name()).await?;
        let at = self.shared.catalog.load(&source).await?;
        if series.is_covered(&own, &at, &capture.cover)? {
            return Ok((own, capture.tail));
        }
        let source = self.table(&source).await?;
        let around = series.source_lookup(lookup).await?;
        let selection = Selection::of(&around, &source.spec().await?);
        let spans = source.spans(&around).await?;
        let rows = self.capture(&source, &spans, &selection, None).await?.tail;
        let own = self.shared.catalog.load(series.name()).await?;
        let recent = series.recent_bars(&own, lookup, &rows).await?;
        let piece =
            Piece { writer: "recent bars".into(), last: u64::MAX, age: Age::default(), data: Data::Rows(recent) };
        Ok((own, Tail { pieces: vec![piece] }))
    }

    /// Bars of any rows, computed now, live rows included.
    pub async fn aggregate(&self, table: &str, lookup: &Lookup, bars: &Bars) -> Result<RecordBatch> {
        let table = self.table(table).await?;
        let spec = table.spec().await?;
        let spans = table.spans(lookup).await?;
        let capture = self.capture(&table, &spans, &Selection::of(lookup, &spec), None).await?;
        table.aggregate(lookup, bars, &capture.tail).await
    }

    /// Make a table that keeps the bars of another one, with those of the rows that it has now. The nodes keep it up to date.
    pub async fn create_bars(&self, table: &str, name: &str, bars: &Bars) -> Result<()> {
        let made = self.table(table).await?.create_bars(&self.shared.ids, name, bars).await?;
        made.update_bars(None).await.map(|_| ())
    }

    /// Hold a table as it is now, live rows included, so that several reads see the same.
    pub async fn pin(&self, table: &str) -> Result<Pinned> {
        let series = self.table(table).await?;
        let tail = self.whole_tail(&series).await?;
        let at = self.shared.catalog.load(table).await?;
        Ok(Pinned { series, at, tail })
    }

    /// Hold a table as it was at a time in microseconds, for as long as its snapshots are kept: 7 days, unless the
    /// cluster says otherwise. It has the rows that Iceberg had then.
    pub async fn pin_as_of(&self, table: &str, time_us: i64) -> Result<Pinned> {
        let series = self.table(table).await?;
        let at = self.shared.catalog.load_as_of(table, time_us).await?;
        Ok(Pinned { series, at, tail: Tail::default() })
    }

    /// What was known at a time, live rows included: see `SeriesTable::read_known`.
    pub async fn read_known(&self, table: &str, lookup: &Lookup, as_of: i64, all: bool) -> Result<RecordBatch> {
        let table = self.table(table).await?;
        let tail = self.whole_tail(&table).await?;
        table.read_known(lookup, as_of, all, &tail).await
    }

    /// Read a part of a read that was divided with `Pinned::split`, maybe by another process.
    pub async fn read_chunk(&self, chunk: &Chunk) -> Result<Vec<RecordBatch>> {
        self.table(&chunk.table).await?.read_chunk(chunk).await
    }

    /// The newest row of each series, live rows included.
    pub async fn last(&self, table: &str, lookup: &Lookup) -> Result<RecordBatch> {
        let table = self.table(table).await?;
        if table.bars().await?.is_some() {
            return table.last(lookup, &self.bars_tail(&table, lookup).await?.1).await;
        }
        let spec = table.spec().await?;
        let spans = table.spans(lookup).await?;
        let capture = self.capture(&table, &spans, &Selection::of(lookup, &spec), None).await?;
        table.last(lookup, &capture.tail).await
    }

    /// The rows that the nodes have in memory, and nothing from the store: the last seconds or minutes, by how much memory
    /// they have. With `last` only the newest one of each series.
    pub async fn recent(&self, table: &str, selection: &Selection, last: bool) -> Result<Vec<RecordBatch>> {
        let until = Instant::now() + PATIENCE;
        loop {
            let done = async {
                let view = self.recent_view(table).await?;
                let asked = view.members.iter().map(|(node, member)| {
                    let request = Request::Recent { table: table.into(), selection: selection.clone(), last };
                    async move {
                        match ask(&*self.shared.network, &member.endpoint, request, ANSWER).await? {
                            Reply::Arrived(found) => {
                                let rows =
                                    found.rows.into_iter().map(|rows| rows.batch).filter(|rows| rows.num_rows() > 0);
                                Ok((node.clone(), rows.collect::<Vec<_>>()))
                            }
                            _ => Err(odd()),
                        }
                    }
                });
                let found = futures_util::future::try_join_all(asked).await?;
                Ok((view.clone(), found))
            };
            match done.await {
                Ok((view, found)) => {
                    let several = found.iter().filter(|(_, rows)| !rows.is_empty()).count() > 1;
                    let spec = if several { Some(self.table(table).await?.spec().await?) } else { None };
                    let Some(spec) = spec.filter(|spec| last || spec.unique) else {
                        return Ok(found.into_iter().flat_map(|(_, rows)| rows).collect());
                    };
                    // A series that has moved is at two nodes. The one that has it now got the later rows.
                    let rows = owners_last(found, view.map.as_ref(), &spec)?;
                    let all = arrow_select::concat::concat_batches(&rows[0].schema(), &rows);
                    let all = all.map_err(|error| Error::invalid(error.to_string()))?;
                    let (identity, time) = (spec.identity(), spec.time.as_deref());
                    if last {
                        return Ok(vec![last_of(&all, &identity, time)?]);
                    }
                    return Ok(vec![last_of(&all, &identity.into_iter().chain(time).collect::<Vec<_>>(), None)?]);
                }
                Err(error) if passes(&error) && Instant::now() < until => {
                    self.views.lock().unwrap_or_else(PoisonError::into_inner).remove(table);
                    sleep(Duration::from_millis(100)).await;
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// Who is there. It may be 2 seconds old, so that a question to the memory of the nodes needs nothing from the store.
    async fn recent_view(&self, table: &str) -> Result<Arc<View>> {
        let known = self.views.lock().unwrap_or_else(PoisonError::into_inner).get(table).cloned();
        if let Some((_, view)) = known.filter(|(at, _)| at.elapsed() < Duration::from_secs(2)) {
            return Ok(view);
        }
        let view = Arc::new(self.view(table).await?);
        let mut views = self.views.lock().unwrap_or_else(PoisonError::into_inner);
        views.insert(table.into(), (Instant::now(), view.clone()));
        Ok(view)
    }

    pub(crate) async fn whole_tail(&self, table: &SeriesTable) -> Result<Tail> {
        if table.bars().await?.is_some() {
            return Ok(self.bars_tail(table, &Lookup::default()).await?.1);
        }
        Ok(self.capture(table, &[Span::ALL], &Selection::default(), None).await?.tail)
    }

    /// Dense grids over a calendar, live rows included. The whole scan sees the table as it was at this moment.
    pub async fn iter_matrix(&self, table: &str, scan: MatrixRead) -> Result<Batches> {
        let table = self.table(table).await?;
        let tail = self.whole_tail(&table).await?;
        table.iter_matrix_with(scan, &tail).await
    }

    /// The same as one grid for each field, whatever memory that takes.
    pub async fn read_matrix(&self, table: &str, read: MatrixRead) -> Result<Batch> {
        self.iter_matrix(table, read.at_once()).await?.whole().await
    }

    /// Rows as they come in. See `Start`.
    pub async fn subscribe(&self, table: &str, selection: Selection, start: Start) -> Result<Subscription> {
        Ok(Subscription::new(self.clone(), self.table(table).await?, selection, start))
    }
}

/// One moment of a table. Its files stay for as long as snapshots are kept.
#[derive(Clone, Debug)]
pub struct Pinned {
    series: Arc<SeriesTable>,
    at: Table,
    tail: Tail,
}

impl Pinned {
    pub fn table(&self) -> &Arc<SeriesTable> {
        &self.series
    }

    /// Together a read into parts of about `rows` rows for many processes. Any of them can read a part with
    /// `Client::read_chunk`.
    pub async fn split(&self, lookup: &Lookup, rows: u64) -> Result<Vec<Chunk>> {
        self.series.split(&self.at, lookup, &self.tail, rows, Together::Cells).await
    }

    pub async fn read(&self, lookup: &Lookup) -> Result<Vec<RecordBatch>> {
        self.series.read_table(&self.at, lookup, &self.tail).await
    }

    pub async fn iter_matrix(&self, scan: MatrixRead) -> Result<Batches> {
        self.series.iter_matrix_table(self.at.clone(), scan, &self.tail).await
    }

    pub async fn read_matrix(&self, read: MatrixRead) -> Result<Batch> {
        self.iter_matrix(read.at_once()).await?.whole().await
    }
}
