//! Rows as they come in, from wherever their keys are.
//!
//! A subscriber listens at every node, so a key that moves needs nothing. When a node starts again, dies or
//! loses the subscriber's place, the subscriber takes from the store what it has not seen of the old life:
//! segments have numbers, and so it knows where it was.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_select::filter::filter_record_batch;
use futures_util::StreamExt;
use futures_util::future::BoxFuture;
use futures_util::stream::FuturesUnordered;
use ticklake_core::{Error, NodeId, Result};
use ticklake_table::{Age, Cover, Data, KeyIndex, Piece, Selection, SeriesTable, Tail, time_values};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, timeout};

use crate::client::{Client, Nodes, passes};
use crate::manifest::{Manifest, Segment};
use crate::protocol::{Reply, Request, ask, odd};

/// Where a subscription starts, and which rows it gives.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Start {
    /// First the rows that the table has now, all that the selection asks for. Without it, only new ones.
    pub history: bool,
    /// Rows once they are in the store: later by the time to publish them, and each exactly once. Otherwise
    /// they come at once, and some may come twice when a node dies, because their producer sends them again.
    pub durable: bool,
}

const POLL: Duration = Duration::from_secs(5);

/// A place at a node. Each has a token of its own, so a late answer to an old one is known.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Place {
    instance: u64,
    endpoint: String,
    token: u64,
}

#[derive(Debug)]
pub struct Subscription {
    client: Client,
    table: Arc<SeriesTable>,
    selection: Selection,
    start: Start,
    begun: bool,
    /// A new place is needed, also if the last try to get one failed.
    lost: bool,
    places: BTreeMap<NodeId, Place>,
    /// One question to each node is on its way all the time, so a quiet node never delays the others.
    asked: FuturesUnordered<BoxFuture<'static, (NodeId, u64, Result<Reply>)>>,
    /// The last batch of each writer that was given.
    seen: BTreeMap<Arc<str>, u64>,
    ready: VecDeque<RecordBatch>,
    checked: Option<Instant>,
    looking: JoinSet<Result<Arc<Nodes>>>,
    found: Option<Result<Arc<Nodes>>>,
    /// If it follows bars.
    bars: Option<Followed>,
}

/// Of two states of one bar the one of the newer map counts, in whatever order they come: the last answer of the old owner of
/// a key can be later than the first of the new one.
#[derive(Debug)]
struct Followed {
    source: String,
    time: String,
    keys: KeyIndex,
    maps: HashMap<(u32, i64), u64>,
}

/// Bars whose map is remembered. With more, the older half is forgotten.
const MOST_MAPS: usize = 1 << 20;

impl Followed {
    /// The rows that no newer ones have replaced yet. Without a map they were computed here from all rows, and count.
    fn take(&mut self, rows: RecordBatch, map: Option<u64>) -> Result<RecordBatch> {
        let Some(map) = map else { return Ok(rows) };
        let ids = self.keys.number(&rows)?.ids;
        let times = time_values(&rows, &self.time)?.into_owned();
        let mut kept = Vec::with_capacity(ids.len());
        for bar in ids.into_iter().zip(times) {
            let known = self.maps.entry(bar).or_insert(map);
            kept.push(*known <= map);
            *known = map.max(*known);
        }
        if self.maps.len() > MOST_MAPS {
            let mut times: Vec<i64> = self.maps.keys().map(|bar| bar.1).collect();
            let (_, middle, _) = times.select_nth_unstable(MOST_MAPS / 2);
            let middle = *middle;
            self.maps.retain(|bar, _| bar.1 > middle);
        }
        if kept.iter().all(|kept| *kept) {
            return Ok(rows);
        }
        filter_record_batch(&rows, &kept.into()).map_err(|error| Error::invalid(error.to_string()))
    }
}

impl Subscription {
    pub(crate) fn new(client: Client, table: Arc<SeriesTable>, selection: Selection, start: Start) -> Self {
        Self {
            client,
            table,
            selection,
            start,
            begun: false,
            lost: false,
            places: BTreeMap::new(),
            asked: FuturesUnordered::new(),
            seen: BTreeMap::new(),
            ready: VecDeque::new(),
            checked: None,
            looking: JoinSet::new(),
            found: None,
            bars: None,
        }
    }

    /// How far it is: the last batch of each writer that it gave.
    pub fn seen(&self) -> &BTreeMap<Arc<str>, u64> {
        &self.seen
    }

    /// The next rows, or `None` if none came within `patience`.
    pub async fn next(&mut self, patience: Duration) -> Result<Option<RecordBatch>> {
        let until = Instant::now() + patience;
        loop {
            if let Some(rows) = self.ready.pop_front() {
                return Ok(Some(rows));
            }
            if !self.begun || self.lost {
                self.listen().await?;
                continue;
            }
            let now = Instant::now();
            if now >= until {
                return Ok(None);
            }
            // Nodes that came, and those that started again. The answer takes its time, and rows must not wait for it.
            if self.looking.is_empty()
                && self.found.is_none()
                && self.checked.is_none_or(|at| at.elapsed() >= Duration::from_secs(2))
            {
                let client = self.client.clone();
                self.looking.spawn(async move { client.members().await });
            }
            match self.found.take() {
                Some(Ok(members)) => {
                    self.checked = Some(Instant::now());
                    let lives = members.iter().map(|(name, member)| (name, member.instance));
                    if !lives.eq(self.places.iter().map(|(name, place)| (name, place.instance))) {
                        self.lost = true;
                        continue;
                    }
                }
                Some(Err(error)) if !passes(&error) => return Err(error),
                Some(Err(_)) => self.checked = Some(Instant::now()),
                _ => {}
            }
            self.poll(until - now).await?;
        }
    }

    /// Ask a node for what comes after what was seen.
    fn ask(&self, name: &NodeId, place: &Place, wait: Duration) {
        let writer = crate::manifest::writer_name(name, place.instance);
        let after = self.seen.get(&*writer).copied().unwrap_or(0);
        let (token, table) = (place.token, self.table.name().to_owned());
        let (network, endpoint, name) = (self.client.shared.network.clone(), place.endpoint.clone(), name.clone());
        self.asked.push(Box::pin(async move {
            // A timer has a grain of a millisecond, also for no time at all.
            if !wait.is_zero() {
                sleep(wait).await;
            }
            let request = Request::Poll { table, token, after, patience: POLL };
            let reply = ask(&*network, &endpoint, request, POLL + Duration::from_secs(5)).await;
            (name, token, reply)
        }));
    }

    /// Take the next answer of any node.
    async fn poll(&mut self, patience: Duration) -> Result<()> {
        let patience = patience.min(Duration::from_secs(1));
        if self.places.is_empty() {
            sleep(patience.min(Duration::from_millis(200))).await;
            self.lost = true;
            return Ok(());
        }
        let answer = async {
            tokio::select! {
                biased;
                answer = self.asked.next() => answer,
                Some(found) = self.looking.join_next() => {
                    self.found = found.ok();
                    None
                }
            }
        };
        let Ok(Some((name, token, reply))) = timeout(patience, answer).await else { return Ok(()) };
        let Some(place) = self.places.get(&name).filter(|place| place.token == token).cloned() else {
            return Ok(()); // of an earlier place
        };
        let mut wait = Duration::ZERO;
        match reply {
            Ok(Reply::Arrived(found)) if found.lost => {
                self.lost = true;
                return Ok(());
            }
            Ok(Reply::Arrived(found)) => {
                let writer: Arc<str> = crate::manifest::writer_name(&name, place.instance).into();
                let seen = self.seen.entry(writer).or_default();
                *seen = found.upto.max(*seen);
                for rows in found.rows {
                    self.give(rows.batch, Some(found.map))?;
                }
            }
            Ok(_) => {
                self.lost = true;
                return Err(odd());
            }
            Err(error) if passes(&error) => {
                self.checked = None; // look who is there
                wait = Duration::from_millis(200);
            }
            Err(error) => {
                self.lost = true;
                return Err(error);
            }
        }
        self.ask(&name, &place, wait);
        Ok(())
    }

    fn give(&mut self, rows: RecordBatch, map: Option<u64>) -> Result<()> {
        let rows = match &mut self.bars {
            Some(bars) => bars.take(rows, map)?,
            None => rows,
        };
        if rows.num_rows() > 0 {
            self.ready.push_back(rows);
        }
        Ok(())
    }

    /// The bars of segments that have none, such as those that a node brought back from its log. They are computed here.
    async fn bars_without_node(&mut self, source: &str, cover: &Cover) -> Result<Option<RecordBatch>> {
        let seen = |writer: &str| self.seen.get(writer).copied().unwrap_or(0);
        if !cover.parts.iter().any(|part| part.seen.is_none() && part.last > seen(&part.writer)) {
            return Ok(None);
        }
        let mut new = Tail::default();
        for found in Manifest::all(&self.client.shared.store, source).await? {
            let writer: Arc<str> = found.body.writer().into();
            let life = found.body.instance;
            let lacks =
                |segment: &Segment| segment.last > seen(&writer) && !segment.bars.contains_key(self.table.name());
            for segment in found.body.segments.into_iter().filter(lacks) {
                new.pieces.push(Piece {
                    writer: writer.clone(),
                    last: segment.last,
                    age: Age { map: segment.map, life },
                    data: Data::Files(segment.files),
                });
            }
        }
        let of = self.client.table(source).await?;
        let spans = [ticklake_core::Span::ALL];
        let all = self.client.capture(&of, &spans, &Selection::default(), None).await?.tail;
        self.table.bars_changed(&self.selection, &new, &all).await.map(Some)
    }

    /// Take a new place at every node, and all that came in since what was seen last.
    async fn listen(&mut self) -> Result<()> {
        let token = self.client.shared.ids.next()? as u64;
        let watch = Some((token, self.start.durable));
        let spans = [ticklake_core::Span::ALL];
        if self.bars.is_none()
            && let Some((_, source)) = self.table.bars().await?
        {
            let spec = self.table.spec().await?;
            let keys = KeyIndex::new(&spec.identity(), spec.placement()?);
            let time = spec.time.clone().unwrap_or_default();
            self.bars = Some(Followed { source, time, keys, maps: HashMap::new() });
        }
        let source = self.bars.as_ref().map(|bars| bars.source.clone());
        let capture = self.client.capture(&self.table, &spans, &self.selection, watch).await?;
        // Lives whose manifests are gone. Ask after the capture, so that none falls in between.
        let forgotten =
            Manifest::forgotten(&self.client.shared.store, source.as_deref().unwrap_or(self.table.name())).await?;
        // An error below leaves everything as it was, and the next try starts from there.
        let (mut found, mut missed) = (Vec::new(), Vec::new());
        let mut upto = capture.upto;
        let (mut bars, mut computed) = (Vec::new(), None);
        if !self.begun {
            // The table has them, and whoever starts without history does not want them.
            upto.extend(forgotten.into_iter().map(|(writer, last)| (writer.into(), last)));
            if self.start.history {
                let spec = self.table.spec().await?;
                let lookup = self.selection.lookup(&spec, &*self.table.schema().await?)?;
                let (rows, marks) = if source.is_some() {
                    // It may have newer states than the nodes had when they answered. Those come again, which does no harm.
                    (self.client.read(self.table.name(), &lookup).await?, BTreeMap::new())
                } else {
                    self.table.read_marked(&lookup, &capture.tail).await?
                };
                found = rows;
                // The table may have more than the nodes had when they answered. It must not come again.
                for (writer, last) in marks {
                    let known = upto.entry(writer.into()).or_default();
                    *known = last.max(*known);
                }
            }
        } else {
            // Manifests name their segments for a while after Iceberg has them. Whoever was away for longer must know it.
            let seen = |writer: &str| self.seen.get(writer).copied().unwrap_or(0);
            // What the capture has of a life that was forgotten just now is no loss.
            let mut forgotten = forgotten.iter().filter(|(writer, _)| !upto.contains_key(writer.as_str()));
            if capture.gone.iter().any(|(writer, gone)| *gone > seen(writer))
                || forgotten.any(|(writer, last)| *last > seen(writer))
            {
                return Err(Error::Outdated(
                    "the subscriber was away for too long, and has missed rows: subscribe again with a start".into(),
                ));
            }
            if let Some(source) = &source {
                computed = self.bars_without_node(source, &capture.cover).await?;
            }
            for piece in capture.tail.pieces {
                if piece.last > self.seen.get(&piece.writer).copied().unwrap_or(0) {
                    missed.push(piece);
                }
            }
        }
        if source.is_some() {
            // Each by itself, because it has its own age.
            missed.sort_by_key(|piece| piece.age);
            let pieces = std::mem::take(&mut missed);
            for (piece, rows) in pieces.iter().zip(self.table.read_each(&self.selection, &pieces).await?) {
                bars.extend(rows.into_iter().map(|rows| (rows, Some(piece.age.map))));
            }
            // It has all rows, also those of the others.
            bars.extend(computed.map(|rows| (rows, None)));
        }
        if !missed.is_empty() {
            found = self.table.read_pieces(&self.selection, &Tail { pieces: missed }).await?;
        }
        (self.begun, self.lost) = (true, false);
        for rows in found {
            self.give(rows, None)?;
        }
        for (rows, map) in bars {
            self.give(rows, map)?;
        }
        let place = |(name, (instance, endpoint)): (NodeId, (u64, String))| (name, Place { instance, endpoint, token });
        self.places = capture.lives.into_iter().map(place).collect();
        for (writer, upto) in upto {
            let seen = self.seen.entry(writer).or_default();
            *seen = upto.max(*seen);
        }
        self.ask_all();
        Ok(())
    }

    fn ask_all(&mut self) {
        self.asked.clear();
        for (name, place) in &self.places {
            self.ask(name, place, Duration::ZERO);
        }
    }

    /// Give up the places at the nodes. They forget them by themselves after a while too.
    pub async fn close(self) -> Result<()> {
        for place in self.places.values() {
            let request = Request::Unwatch { table: self.table.name().into(), token: place.token };
            match ask(&*self.client.shared.network, &place.endpoint, request, Duration::from_secs(2)).await {
                Err(error) if !passes(&error) => return Err(error),
                _ => {}
            }
        }
        Ok(())
    }
}
