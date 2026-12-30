//! The scheduler: who is in the cluster, and which node owns which keys.
//!
//! It is a role of one node, the one that holds the lease. All it knows is in the store: the list of
//! members and one map for each table. Data never waits for it. While nobody leads, rows are accepted,
//! published and read, and only changes of the cluster wait.
//!
//! * **A move.** The old owner stops to accept the span and publishes what it has. Then the map gives the
//!   span to the new one. A commit of the map by a later scheduler cancels a move that was left half way.
//! * **A dead node.** Its manifests are sealed first, so that it can publish nothing more, and then its
//!   spans go to the others. That is safe also if the node lives and only seems dead.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, MutexGuard, PoisonError};
use std::time::Duration;

use ticklake_control::{Lease, Member, Members, Snapshot, TableMap, node_lease_key};
use ticklake_core::{Error, IntervalMap, NodeId, Result, Span};
use ticklake_table::bars_of;
use tokio::sync::Mutex;
use tokio::time::Instant;

use tracing::{debug, warn};

use crate::manifest::Manifest;
use crate::node::Shared;
use crate::protocol::{Reply, Request, View, ask};
use crate::remove::take_name;

/// Intervals of a new table: 2 to this power.
const BITS: u32 = 6;
/// A node that does not answer for so long is dead, if others do answer.
const DEAD: Duration = Duration::from_secs(5);
/// And it must have missed so many questions in a row: a busy scheduler asks seldom, and one message can get lost.
const MISSED: u32 = 3;
/// A node that has not reached the store for so long cannot publish, and others take over.
const CUT_OFF: Duration = Duration::from_secs(10);
const PING_EVERY: Duration = Duration::from_secs(1);
/// A busy node gives keys away when it has so much more than the least busy one, for so many looks.
const BALANCE_EVERY: Duration = Duration::from_secs(10);
const UNEVEN: f64 = 1.5;
const SUSTAINED: usize = 3;
/// Less than this per look is no load to speak of.
const LOAD_BYTES: u64 = 10 << 20;

#[derive(Debug)]
struct Lead {
    term: u64,
    members: Snapshot<Members>,
    maps: BTreeMap<String, Snapshot<TableMap>>,
    /// Tables of bars. They go with their source, and have no map.
    bars: BTreeSet<String>,
    /// Bytes of each interval since the last look, by table and start.
    load: BTreeMap<(String, u64), u64>,
    looked: Instant,
    uneven: usize,
}

/// What it tells whoever asks who is there, so that not everybody reads that from the store. It must never be older than
/// the store: with an old map, a reader could miss rows that another node has accepted since. So what is about to change
/// is not in it until the change is known to be stored.
#[derive(Debug, Default)]
struct Known {
    term: u64,
    members: Option<BTreeMap<NodeId, Member>>,
    maps: BTreeMap<String, TableMap>,
}

/// Who answers. It is apart from `Lead`, so that an error does not start the count again: else something that fails each second
/// would keep a dead node in the cluster for ever.
#[derive(Debug, Default)]
struct Pulse {
    term: u64,
    pinged: Option<Instant>,
    /// The lives that did not answer the last time: since when, and how often.
    silent: HashMap<(NodeId, u64), (Instant, u32)>,
}

#[derive(Debug)]
pub(crate) struct Scheduler {
    name: NodeId,
    shared: Shared,
    lease: Arc<Lease>,
    /// Nothing while this node does not lead, and after an error: then it reads the store again.
    lead: Mutex<Option<Lead>>,
    /// Apart, because a move can hold `lead` for long.
    known: std::sync::Mutex<Known>,
    pulse: std::sync::Mutex<Pulse>,
}

impl Scheduler {
    pub(crate) fn new(name: NodeId, shared: Shared, lease: Arc<Lease>) -> Self {
        Self { name, shared, lease, lead: Mutex::default(), known: Default::default(), pulse: Default::default() }
    }

    fn pulse(&self) -> MutexGuard<'_, Pulse> {
        self.pulse.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether a node did not answer the last time. Nobody waits for one: it answers soon, or it is dead soon.
    fn is_silent(&self, lead: &Lead, node: &NodeId) -> bool {
        let instance = lead.members.body.nodes.get(node).map(|member| member.instance);
        instance.is_some_and(|instance| self.pulse().silent.contains_key(&(node.clone(), instance)))
    }

    fn known(&self) -> MutexGuard<'_, Known> {
        self.known.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Who is there, and who has which keys. `None` if only the store can say it now.
    pub(crate) fn view(&self, table: Option<&str>) -> Result<Option<View>> {
        let known = self.known();
        if self.term()? != known.term {
            return Ok(None);
        }
        let map = table.and_then(|table| known.maps.get(table)).cloned();
        let Some(members) = known.members.as_ref().filter(|_| map.is_some() || table.is_none()) else {
            return Ok(None);
        };
        Ok(Some(View { members: members.clone(), map }))
    }

    pub(crate) fn term(&self) -> Result<u64> {
        self.lease.valid().ok_or_else(|| Error::Unavailable(format!("{} does not lead", self.name)))
    }

    /// Do something as the scheduler. After an error, what is in memory may not be what is stored, and it is read again. The
    /// inner result is for what was refused or did not work although both are the same: that costs nothing.
    async fn with<T>(&self, work: impl AsyncFnOnce(&Self, &mut Lead) -> Result<Result<T>>) -> Result<T> {
        let mut held = self.lead.lock().await;
        let term = self.term()?;
        if held.as_ref().is_none_or(|lead| lead.term != term) {
            let is_new = held.is_none();
            *self.known() = Known::default();
            let lead = self.take_over(term).await?;
            *self.known() = Known {
                term,
                members: Some(lead.members.body.nodes.clone()),
                maps: lead.maps.iter().map(|(table, map)| (table.clone(), map.body.clone())).collect(),
            };
            *held = Some(lead);
            debug!(node = &*self.name, term, is_new, "has read what the scheduler knows");
        }
        let Some(lead) = held.as_mut() else { return Err(Error::Unavailable("nobody leads".into())) };
        let done = work(self, lead).await;
        if done.is_err() {
            *held = None;
            *self.known() = Known::default();
        }
        done?
    }

    /// Read what the last scheduler left, and write it again in this term. So nothing that the old one still
    /// sends can apply, and the nodes take back what a move had released.
    async fn take_over(&self, term: u64) -> Result<Lead> {
        let documents = Members::store(self.shared.store.clone());
        let found = documents.read().await?;
        let body = found.as_ref().map(|found| found.body.clone()).unwrap_or_default();
        let members = match found {
            Some(found) if found.term == term => found,
            found => documents.commit(body, term, found.as_ref()).await?,
        };
        let mut maps = BTreeMap::new();
        for table in self.shared.catalog.live_tables().await? {
            let documents = TableMap::store(self.shared.store.clone(), &table)?;
            if let Some(found) = documents.read().await? {
                // Also in the same term: after an error a move may have been left half way.
                maps.insert(table, documents.commit(found.body.clone(), term, Some(&found)).await?);
            }
        }
        Ok(Lead {
            term,
            members,
            maps,
            bars: BTreeSet::new(),
            load: BTreeMap::new(),
            looked: Instant::now(),
            uneven: 0,
        })
    }

    /// One round. After an error the next one tries again.
    pub(crate) async fn tick(&self) -> Result<()> {
        if self.lease.valid().is_none() {
            return Ok(());
        }
        self.with(async |this, lead| {
            this.watch(lead).await?;
            for table in this.shared.catalog.live_tables().await? {
                this.ensure_map(lead, &table).await?;
            }
            let settled = this.settle(lead).await?;
            let balanced = this.balance(lead).await?;
            Ok(settled.and(balanced))
        })
        .await
    }

    async fn commit_members(&self, lead: &mut Lead, change: impl FnOnce(&mut Members)) -> Result<()> {
        let mut body = lead.members.body.clone();
        change(&mut body);
        if body != lead.members.body {
            self.still_leads(lead)?;
            let documents = Members::store(self.shared.store.clone());
            self.known().members = None;
            lead.members = documents.commit(body, lead.term, Some(&lead.members)).await?;
            self.known().members = Some(lead.members.body.nodes.clone());
        }
        Ok(())
    }

    fn still_leads(&self, lead: &Lead) -> Result<()> {
        if self.lease.valid() == Some(lead.term) {
            return Ok(());
        }
        Err(Error::StaleTerm(format!("{} led in term {}", self.name, lead.term)))
    }

    async fn commit_map(&self, lead: &mut Lead, table: &str, map: IntervalMap) -> Result<()> {
        self.still_leads(lead)?;
        let documents = TableMap::store(self.shared.store.clone(), table)?;
        let body = TableMap { table: table.into(), map };
        self.known().maps.remove(table);
        let done = documents.commit(body, lead.term, lead.maps.get(table)).await?;
        self.known().maps.insert(table.into(), done.body.clone());
        lead.maps.insert(table.into(), done);
        Ok(())
    }

    // Members.

    pub(crate) async fn join(&self, node: NodeId, member: Member) -> Result<()> {
        if node.is_empty() || member.instance == 0 {
            return Err(Error::invalid("a node needs a name and a number"));
        }
        self.with(async |this, lead| {
            let known = lead.members.body.nodes.get(&node).cloned();
            if let Some(known) = known {
                if known.instance >= member.instance {
                    if known.instance == member.instance {
                        return Ok(Ok(())); // asked twice
                    }
                    return Ok(Err(Error::Fenced(format!("a newer {node} is in the cluster"))));
                }
                if known.endpoint != member.endpoint && this.answers(&known).await {
                    return Ok(Err(Error::AlreadyExists(format!("node {node} at another address"))));
                }
                // The new life keeps the keys of the old one.
                this.end_life(lead, &node, known.instance).await?;
            }
            let owns = lead.maps.values().any(|map| map.body.map.owns(&node));
            let member = Member { arriving: !owns, ..member };
            // It gets its part by the next tick, when it works.
            this.commit_members(lead, |members| drop(members.nodes.insert(node.clone(), member))).await.map(Ok)
        })
        .await
    }

    async fn answers(&self, member: &Member) -> bool {
        let reply =
            ask(&*self.shared.network, &member.endpoint, Request::Ping { take_load: false }, Duration::from_secs(2))
                .await;
        matches!(reply, Ok(Reply::Node(state)) if state.instance == member.instance)
    }

    pub(crate) async fn leave(&self, node: &NodeId) -> Result<()> {
        self.with(async |this, lead| {
            if !lead.members.body.nodes.contains_key(node) {
                return Ok(Ok(()));
            }
            let mark = |members: &mut Members| {
                if let Some(member) = members.nodes.get_mut(node) {
                    member.leaving = true;
                }
            };
            this.commit_members(lead, mark).await?;
            this.empty(lead, node).await
        })
        .await
    }

    /// Move all that a leaving node has to the others, and take it off the list.
    async fn empty(&self, lead: &mut Lead, node: &NodeId) -> Result<Result<()>> {
        for table in lead.maps.keys().cloned().collect::<Vec<_>>() {
            for (to, spans) in self.divide(lead, &table, node) {
                if let Err(error) = self.move_spans(lead, &table, node, spans, &to).await? {
                    return Ok(Err(error));
                }
            }
        }
        if lead.maps.values().any(|map| map.body.map.owns(node)) {
            return Ok(Err(Error::Unavailable(format!("no node can take the keys of {node}"))));
        }
        if let Some(member) = lead.members.body.nodes.get(node).cloned() {
            self.end_life(lead, node, member.instance).await?;
        }
        self.commit_members(lead, |members| drop(members.nodes.remove(node))).await.map(Ok)
    }

    /// Seal every manifest that a life of a node has or could make.
    async fn end_life(&self, lead: &Lead, node: &NodeId, instance: u64) -> Result<()> {
        for table in lead.maps.keys() {
            self.still_leads(lead)?;
            Manifest::seal(&self.shared.store, table, node, instance, self.shared.clock.now_us()).await?;
        }
        Ok(())
    }

    /// The nodes that can have keys.
    fn takers(lead: &Lead, but: Option<&NodeId>) -> Vec<NodeId> {
        let able = lead.members.body.nodes.iter().filter(|(name, member)| !member.leaving && Some(*name) != but);
        able.map(|(name, _)| name.clone()).collect()
    }

    /// Who gets the intervals that `node` has in a table: whoever has the fewest.
    fn divide(&self, lead: &Lead, table: &str, node: &NodeId) -> BTreeMap<NodeId, Vec<Span>> {
        let Some(map) = lead.maps.get(table).map(|map| &map.body.map) else { return BTreeMap::new() };
        let mut counts: BTreeMap<NodeId, usize> =
            Self::takers(lead, Some(node)).into_iter().map(|name| (name, 0)).collect();
        for interval in map.intervals() {
            if let Some(count) = counts.get_mut(interval.node) {
                *count += 1;
            }
        }
        let mut parts = BTreeMap::<NodeId, Vec<Span>>::new();
        for interval in map.intervals().filter(|interval| interval.node == node) {
            let Some((name, count)) = counts.iter_mut().min_by_key(|(_, count)| **count) else { break };
            *count += 1;
            parts.entry(name.clone()).or_default().push(interval.span);
        }
        parts
    }

    /// Look who is there, and take over from the dead.
    async fn watch(&self, lead: &mut Lead) -> Result<()> {
        {
            let mut pulse = self.pulse();
            if pulse.term != lead.term {
                *pulse = Pulse { term: lead.term, ..Pulse::default() };
            }
            if pulse.pinged.is_some_and(|at| at.elapsed() < PING_EVERY) {
                return Ok(());
            }
            pulse.pinged = Some(Instant::now());
        }
        let members = lead.members.body.nodes.clone();
        let asked = members.iter().map(|(name, member)| async move {
            let reply =
                ask(&*self.shared.network, &member.endpoint, Request::Ping { take_load: true }, Duration::from_secs(2))
                    .await;
            let state = match reply {
                Ok(Reply::Node(state)) if state.instance == member.instance => Some(state),
                _ => None,
            };
            (name, member, state)
        });
        let mut others = 0;
        let mut dead = Vec::new();
        for (name, member, state) in futures_util::future::join_all(asked).await {
            let life = (name.clone(), member.instance);
            let works = state.as_ref().is_some_and(|state| state.cut_off_ms < CUT_OFF.as_millis() as u64);
            if works {
                self.pulse().silent.remove(&life);
                others += usize::from(*name != self.name);
            } else {
                let mut pulse = self.pulse();
                let (since, missed) = pulse.silent.entry(life).or_insert_with(|| (Instant::now(), 0));
                *missed += 1;
                if *missed >= MISSED && since.elapsed() >= DEAD {
                    dead.push((name.clone(), member.instance));
                }
            }
            for (table, start, bytes) in state.map_or_else(Vec::new, |state| state.load) {
                *lead.load.entry((table, start)).or_default() += bytes;
            }
        }
        self.pulse()
            .silent
            .retain(|(name, instance), _| members.get(name).is_some_and(|member| member.instance == *instance));
        for (name, instance) in dead {
            // If no other node answers, it may be this one that nobody reaches. Then a node is only
            // dead if it no longer shows itself in the store either.
            let sign = Lease::look(&self.shared.store, &node_lease_key(&name)).await?;
            let shows = sign.is_some_and(|sign| self.shared.clock.now_us() < sign.expires_us);
            if (others > 0 || !shows) && !Self::takers(lead, Some(&name)).is_empty() {
                self.fail_over(lead, &name, instance).await?;
            }
        }
        Ok(())
    }

    async fn fail_over(&self, lead: &mut Lead, node: &NodeId, instance: u64) -> Result<()> {
        warn!(scheduler = &*self.name, node = &**node, "does not answer, and its keys go to others");
        self.end_life(lead, node, instance).await?;
        for table in lead.maps.keys().cloned().collect::<Vec<_>>() {
            let parts = self.divide(lead, &table, node);
            if parts.is_empty() {
                continue;
            }
            let mut map = lead.maps[&table].body.map.clone();
            for (to, spans) in parts {
                for span in spans {
                    map.assign(span, &to)?;
                }
            }
            self.commit_map(lead, &table, map).await?;
            self.tell(lead, &table).await;
        }
        // Last, so that a scheduler that follows goes on with it.
        self.commit_members(lead, |members| drop(members.nodes.remove(node))).await
    }

    /// Tell the nodes that a map has changed. Who does not hear it finds out by itself.
    async fn tell(&self, lead: &Lead, table: &str) {
        let each = lead.members.body.nodes.values().map(|member| {
            let request = Request::Refresh { table: table.into() };
            ask(&*self.shared.network, &member.endpoint, request, Duration::from_millis(500))
        });
        futures_util::future::join_all(each).await;
    }

    // Keys.

    pub(crate) async fn ensure(&self, table: &str) -> Result<()> {
        self.with(async |this, lead| {
            if !this.shared.catalog.live_tables().await?.iter().any(|known| known == table) {
                return Ok(Err(Error::NotFound(format!("table {table}"))));
            }
            this.ensure_map(lead, table).await?;
            if lead.bars.contains(table) {
                return Ok(Err(Error::invalid(format!("{table} has bars, which are made from its source"))));
            }
            Ok(if lead.maps.contains_key(table) { Ok(()) } else { Err(Error::Unavailable("no nodes yet".into())) })
        })
        .await
    }

    /// Take the name of a table away, and wait until no node has anything of it. Then its files can be deleted. It can be
    /// done again.
    pub(crate) async fn drop_table(&self, table: &str) -> Result<()> {
        self.with(async |this, lead| {
            this.still_leads(lead)?;
            take_name(&this.shared.catalog, table).await?;
            this.known().maps.remove(table);
            lead.maps.remove(table);
            lead.bars.remove(table);
            lead.load.retain(|(of, _), _| of != table);
            let told = lead.members.body.nodes.iter().map(|(node, member)| async move {
                let request = Request::Forget { table: table.into() };
                (node, ask(&*this.shared.network, &member.endpoint, request, Duration::from_secs(10)).await)
            });
            for (node, reply) in futures_util::future::join_all(told).await {
                // If it is dead, it will be off the list soon.
                if let Err(error) = reply {
                    return Ok(Err(Error::Unavailable(format!("{node} still has {table}: {error}"))));
                }
            }
            Ok(Ok(()))
        })
        .await
    }

    async fn ensure_map(&self, lead: &mut Lead, table: &str) -> Result<()> {
        if lead.maps.contains_key(table) || lead.bars.contains(table) {
            return Ok(());
        }
        if bars_of(&self.shared.catalog.load(table).await?)?.is_some() {
            lead.bars.insert(table.into());
            return Ok(());
        }
        let nodes = Self::takers(lead, None);
        if nodes.is_empty() {
            return Ok(());
        }
        self.commit_map(lead, table, IntervalMap::initial(BITS, &nodes)?).await
    }

    /// Move spans from a node that works to another. The inner error is that of the node: then it keeps them.
    async fn move_spans(
        &self,
        lead: &mut Lead,
        table: &str,
        from: &NodeId,
        spans: Vec<Span>,
        to: &NodeId,
    ) -> Result<Result<()>> {
        let source = lead.members.body.nodes.get(from).map(|member| member.endpoint.clone());
        let source = source.ok_or_else(|| Error::invalid(format!("no node {from}")))?;
        let version = lead.maps[table].version;
        let request = Request::Release { table: table.into(), version, spans: spans.clone() };
        let released = ask(&*self.shared.network, &source, request, Duration::from_secs(20)).await;
        let mut map = lead.maps[table].body.map.clone();
        if released.is_ok() {
            for span in spans {
                map.assign(span, to)?;
            }
        }
        // Without a release the same map goes out again, which takes it back if it did happen.
        self.commit_map(lead, table, map).await?;
        self.tell(lead, table).await;
        Ok(released.map(|_| ()))
    }

    /// Give those that arrived their part, and empty those that leave. What does not work for one node is tried again in the
    /// next round, and the others do not wait for it.
    async fn settle(&self, lead: &mut Lead) -> Result<Result<()>> {
        let mut first = Ok(());
        let members = lead.members.body.nodes.clone();
        for (node, _) in members.iter().filter(|(_, member)| member.leaving) {
            if !self.is_silent(lead, node) && !Self::takers(lead, Some(node)).is_empty() {
                first = first.and(self.empty(lead, node).await?);
            }
        }
        for (node, _) in members.iter().filter(|(_, member)| member.arriving && !member.leaving) {
            if self.is_silent(lead, node) {
                continue;
            }
            let mut has_all = true;
            for table in lead.maps.keys().cloned().collect::<Vec<_>>() {
                for (from, spans) in Self::share(lead, &table, node) {
                    if self.is_silent(lead, &from) {
                        has_all = false;
                        continue;
                    }
                    let moved = self.move_spans(lead, &table, &from, spans, node).await?;
                    has_all &= moved.is_ok();
                    first = first.and(moved);
                }
            }
            if !has_all {
                continue;
            }
            let mark = |members: &mut Members| {
                if let Some(member) = members.nodes.get_mut(node) {
                    member.arriving = false;
                }
            };
            self.commit_members(lead, mark).await?;
        }
        Ok(first)
    }

    /// The intervals that a new node takes, and from whom, until all have as many.
    fn share(lead: &Lead, table: &str, node: &NodeId) -> BTreeMap<NodeId, Vec<Span>> {
        let map = &lead.maps[table].body.map;
        let nodes = Self::takers(lead, None);
        let fair = map.intervals().len() / nodes.len().max(1);
        let mut owned: BTreeMap<&NodeId, Vec<Span>> = nodes.iter().map(|name| (name, Vec::new())).collect();
        for interval in map.intervals() {
            if let Some(spans) = owned.get_mut(interval.node) {
                spans.push(interval.span);
            }
        }
        let mut missing = fair.saturating_sub(owned.get(node).map_or(0, Vec::len));
        let mut parts = BTreeMap::<NodeId, Vec<Span>>::new();
        while missing > 0 {
            let richest = owned.iter_mut().filter(|(name, _)| **name != node).max_by_key(|(_, spans)| spans.len());
            let Some((name, spans)) = richest.filter(|(_, spans)| spans.len() > fair) else { break };
            if let Some(span) = spans.pop() {
                parts.entry((*name).clone()).or_default().push(span);
            }
            missing -= 1;
        }
        parts
    }

    /// Move the interval that evens the load best from the busiest node to the least busy one, or split it
    /// if it alone is the load.
    async fn balance(&self, lead: &mut Lead) -> Result<Result<()>> {
        if lead.looked.elapsed() < BALANCE_EVERY {
            return Ok(Ok(()));
        }
        lead.looked = Instant::now();
        let load = std::mem::take(&mut lead.load);
        let mut totals: BTreeMap<NodeId, u64> = Self::takers(lead, None).into_iter().map(|name| (name, 0)).collect();
        // Intervals may have been split or moved since the bytes came in.
        let mut intervals = BTreeMap::<(String, u64), (NodeId, Span, u64)>::new();
        for ((table, start), bytes) in load {
            let Some(map) = lead.maps.get(&table) else { continue };
            let interval = map.body.map.lookup(start);
            let entry = intervals.entry((table, interval.span.first()));
            entry.or_insert_with(|| (interval.node.clone(), interval.span, 0)).2 += bytes;
            if let Some(total) = totals.get_mut(interval.node) {
                *total += bytes;
            }
        }
        let most = totals.iter().max_by_key(|(_, bytes)| **bytes).map(|(name, bytes)| (name.clone(), *bytes));
        let least = totals.iter().min_by_key(|(_, bytes)| **bytes).map(|(name, bytes)| (name.clone(), *bytes));
        let (Some((busy, high)), Some((idle, low))) = (most, least) else { return Ok(Ok(())) };
        if high < LOAD_BYTES || (high as f64) < low as f64 * UNEVEN {
            lead.uneven = 0;
            return Ok(Ok(()));
        }
        lead.uneven += 1;
        if lead.uneven < SUSTAINED {
            return Ok(Ok(()));
        }
        if self.is_silent(lead, &busy) || self.is_silent(lead, &idle) {
            return Ok(Ok(()));
        }
        lead.uneven = 0;
        let gap = high - low;
        let own = intervals.into_iter().filter(|(_, (node, ..))| *node == busy);
        let mut own: Vec<_> = own.map(|((table, _), (_, span, bytes))| (table, span, bytes)).collect();
        own.sort_by_key(|(_, _, bytes)| bytes.abs_diff(gap / 2));
        match own.iter().find(|(_, _, bytes)| *bytes < gap) {
            Some((table, span, _)) => {
                let (table, span) = (table.clone(), *span);
                self.move_spans(lead, &table, &busy, vec![span], &idle).await
            }
            None => {
                let Some((table, span, _)) = own.first().cloned() else { return Ok(Ok(())) };
                let middle = span.first() + (span.last() - span.first()) / 2 + 1;
                if span.first() < span.last() {
                    let mut map = lead.maps[&table].body.map.clone();
                    map.split(middle);
                    self.commit_map(lead, &table, map).await?;
                    self.tell(lead, &table).await;
                }
                Ok(Ok(()))
            }
        }
    }
}
