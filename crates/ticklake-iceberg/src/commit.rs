//! Commits that add and remove data files.
//!
//! One loop does every kind: load the newest version, build a snapshot on it, and create `v(N+1)`.
//! When another commit wins it starts again. Data files are never copied, and the manifests of a lost
//! attempt are left for the cleanup of orphans.
//!
//! * **Exactly once.** Each change has an id, which its snapshot records. A change whose answer was
//!   lost is found by it instead of being applied twice. Files that are already in the table are not
//!   added again either, which covers a retry after its snapshot expired.
//! * **Watermarks.** A snapshot records how far each writer's data is in the table, and carries the
//!   others forward. A watermark never goes back: that would add data again. It can go once its writer
//!   has ended and nothing of it can come again. Other engines do not carry them, so those of the newest
//!   snapshot of ours count, and it stays as long as it is needed.
//! * **Terms.** A snapshot records the highest term it descends from. A scheduler that was deposed and
//!   wakes up has a lower one, and is refused.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use futures_util::{StreamExt, TryStreamExt, stream};
use iceberg::spec::{
    DataFile, Datum, FormatVersion, MAIN_BRANCH, ManifestContentType, ManifestEntryRef, ManifestFile,
    ManifestListWriter, ManifestWriterBuilder, Operation, PartitionSpec, PrimitiveLiteral, Snapshot, SnapshotRef,
    SnapshotSummaryCollector, Struct, Summary, TableMetadata, Transform, Type,
};
use iceberg::table::Table;
use ticklake_core::{Error, Result, require};

use crate::Catalog;
use crate::catalog::{gave_up, version_of_table};
use crate::convert::ours;
use crate::layout::overlap;
use crate::manifests::{Entries, PARALLEL};

const COMMIT_ID: &str = "ticklake.commit-id";
const WATERMARK: &str = "ticklake.watermark.";
const TERM: &str = "ticklake.term";
/// The property of a table that has had live rows: the sequence number of the last commit of ours, whose watermarks count.
const LIVE: &str = "ticklake.live";
const RESERVED: &str = "ticklake.";

/// Each append leaves a small manifest. When there are this many, a commit joins them.
const MERGE_AT: usize = 100;
const MERGED_BYTES: i64 = 8 << 20;
/// Older versions of the metadata are orphans.
const KEEP_VERSIONS: u64 = 100;

/// What a commit takes out of the table.
#[derive(Clone, Debug, Default)]
pub enum Remove {
    #[default]
    Nothing,
    /// These files, which must all be there.
    Files(BTreeSet<String>),
    /// All files in the partitions of the files that it adds. They are those of the snapshot `since`,
    /// or of the first one that the commit sees. If they change before it commits, it is `Outdated`,
    /// so a file that arrives meanwhile is never dropped.
    Partitions { since: Option<i64> },
}

#[derive(Clone, Debug, Default)]
pub struct Change {
    /// Files of one partition spec: `spec_id`, or the default one of the table.
    pub add: Vec<DataFile>,
    pub spec_id: Option<i32>,
    pub remove: Remove,
    /// The added files hold the same rows as the removed ones, as after a compaction.
    pub same_rows: bool,
    /// How old the added rows are, if not as new as this commit: the sequence number of the newest file that
    /// they come from.
    pub sequence: Option<i64>,
    /// Per writer, how far its data is in the table with this change.
    pub watermarks: BTreeMap<String, u64>,
    /// Writers that have ended, and of which nothing can come again: their watermarks go.
    pub forget: BTreeSet<String>,
    /// Refuse a watermark that does not advance: its files are in the table already.
    pub must_advance: bool,
    pub properties: BTreeMap<String, String>,
    /// Chosen by a caller that may repeat the change from another process.
    pub id: Option<String>,
    /// Of the scheduler that commits.
    pub term: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Committed {
    /// The metadata version that has the change.
    pub version: u64,
    pub snapshot_id: i64,
    /// 1 if the first attempt won.
    pub attempts: usize,
}

/// A data file in a snapshot.
#[derive(Clone, Debug)]
pub struct LiveFile {
    pub spec_id: i32,
    pub entry: ManifestEntryRef,
}

/// What a manifest says of one partition field of its files.
#[derive(Clone, Debug)]
pub struct Held {
    pub source_id: i32,
    pub by: Transform,
    /// The lowest and the highest value.
    pub range: (PrimitiveLiteral, PrimitiveLiteral),
}

/// The partition fields of a manifest whose values it tells. The others can have any.
fn held_in(table: &Table, manifest: &ManifestFile) -> Vec<Held> {
    let Some(spec) = table.metadata().partition_spec_by_id(manifest.partition_spec_id) else { return Vec::new() };
    let (Some(own), Ok(types)) = (&manifest.partitions, spec.partition_type(table.metadata().current_schema())) else {
        return Vec::new();
    };
    if own.len() != spec.fields().len() || types.fields().len() != own.len() {
        return Vec::new();
    }
    let all = own.iter().zip(types.fields()).zip(spec.fields());
    let known = all.filter(|((own, _), _)| !own.contains_null).filter_map(|((own, column), field)| {
        let read = |bound: &Option<iceberg::spec::ByteBuf>| {
            let kind = column.field_type.as_primitive_type()?.clone();
            Some(Datum::try_from_bytes(bound.as_ref()?, kind).ok()?.literal().clone())
        };
        let range = (read(&own.lower_bound)?, read(&own.upper_bound)?);
        Some(Held { source_id: field.source_id, by: field.transform, range })
    });
    known.collect()
}

fn property<'a>(snapshot: Option<&'a SnapshotRef>, name: &str) -> Option<&'a String> {
    snapshot?.summary().additional_properties.get(name)
}

fn number(name: &str, text: &str) -> Result<u64> {
    text.parse().map_err(|_| Error::invalid(format!("the snapshot has {name}={text:?}")))
}

/// The newest snapshot up to this one that a commit of ours made. Only those say how far each writer is, and in which term
/// they were made: what another engine commits after them changes neither. `None` if there is none.
fn last_own<'a>(metadata: &'a TableMetadata, from: Option<&'a SnapshotRef>) -> Result<Option<&'a SnapshotRef>> {
    let mut at = from;
    while let Some(snapshot) = at {
        if property(at, COMMIT_ID).is_some() {
            return Ok(at);
        }
        let Some(parent) = snapshot.parent_snapshot_id() else { return Ok(None) };
        at = metadata.snapshot_by_id(parent);
        // Those between have expired. The table itself says which one it was.
        if at.is_none()
            && let Some(last) = metadata.properties().get(LIVE)
        {
            let last = number(LIVE, last)? as i64;
            let own =
                metadata.snapshots().find(|own| own.sequence_number() == last && last < snapshot.sequence_number());
            return own.map(Some).ok_or_else(|| {
                Error::invalid(
                    "another engine has removed the snapshot that says which live rows are in the table: rows could come twice",
                )
            });
        }
    }
    Ok(None)
}

/// Per writer, how far its data is in the table.
pub fn watermarks(table: &Table) -> Result<BTreeMap<String, u64>> {
    let metadata = table.metadata();
    last_own(metadata, metadata.current_snapshot())?.map_or(Ok(BTreeMap::new()), watermarks_of)
}

fn watermarks_of(snapshot: &SnapshotRef) -> Result<BTreeMap<String, u64>> {
    let all = snapshot.summary().additional_properties.iter();
    let own = all.filter_map(|(name, value)| Some((name.strip_prefix(WATERMARK)?, value)));
    own.map(|(writer, value)| Ok((writer.to_owned(), number(writer, value)?))).collect()
}

/// The sequence numbers of the commits that brought rows of no writer: bulk writes, and those of other engines. In their
/// order. Nobody knows what came before the oldest snapshot that is kept, so that one counts, too.
pub fn foreign_commits(table: &Table) -> Result<Vec<i64>> {
    let metadata = table.metadata();
    let mut found = Vec::new();
    for snapshot in metadata.snapshots() {
        let parent = snapshot.parent_snapshot_id().map(|id| metadata.snapshot_by_id(id));
        let brings = matches!(snapshot.summary().operation, Operation::Append | Operation::Overwrite);
        if !brings && !matches!(parent, Some(None)) {
            continue;
        }
        if property(Some(snapshot), COMMIT_ID).is_none() {
            found.push(snapshot.sequence_number());
            continue;
        }
        let own = watermarks_of(snapshot)?;
        let before = match parent {
            None => Some(BTreeMap::new()),
            Some(None) => None,
            // If nobody knows, it counts.
            Some(parent) => match last_own(metadata, parent) {
                Ok(before) => Some(before.map_or(Ok(BTreeMap::new()), watermarks_of)?),
                Err(_) => None,
            },
        };
        if before.is_none_or(|before| before == own) {
            found.push(snapshot.sequence_number());
        }
    }
    found.sort_unstable();
    Ok(found)
}

/// The highest term that committed to the table, or 0.
pub fn term_of(table: &Table) -> Result<u64> {
    let metadata = table.metadata();
    property(last_own(metadata, metadata.current_snapshot())?, TERM).map_or(Ok(0), |value| number(TERM, value))
}

/// A manifest to write in place of others.
struct Rewrite {
    spec_id: i32,
    keep: Vec<ManifestEntryRef>,
    gone: Vec<ManifestEntryRef>,
}

/// What a change does to the manifests of the snapshot it follows.
struct Plan {
    /// They stay as they are.
    carried: Vec<ManifestFile>,
    rewritten: Vec<Rewrite>,
}

impl Change {
    fn check(&self) -> Result<()> {
        let paths: BTreeSet<&str> = self.add.iter().map(DataFile::file_path).collect();
        if paths.len() != self.add.len() {
            return Err(Error::invalid("a commit names the same file twice"));
        }
        if self.properties.keys().any(|name| name.starts_with(RESERVED)) {
            return Err(Error::invalid(format!("properties that start with {RESERVED} are reserved")));
        }
        let fits = |c: char| c.is_ascii_alphanumeric() || "_.-".contains(c);
        if let Some(name) = self.watermarks.keys().find(|name| name.is_empty() || !name.chars().all(fits)) {
            return Err(Error::invalid(format!("{name:?} is no name for a writer")));
        }
        if self.add.is_empty() && matches!(self.remove, Remove::Partitions { .. }) {
            return Err(Error::invalid("a replace of partitions needs files"));
        }
        Ok(())
    }

    fn operation(&self, removed: usize) -> Operation {
        match (self.add.is_empty(), removed) {
            (_, 0) => Operation::Append,
            _ if self.same_rows => Operation::Replace,
            (true, _) => Operation::Delete,
            (false, _) => Operation::Overwrite,
        }
    }
}

/// The snapshots that must stay: the newest one, and the one that says how far the writers are.
fn needed(metadata: &TableMetadata) -> BTreeSet<i64> {
    let current = metadata.current_snapshot();
    let own = last_own(metadata, current).ok().flatten();
    current.into_iter().chain(own).map(|snapshot| snapshot.snapshot_id()).collect()
}

impl Catalog {
    /// The data files of a snapshot. Deletes of rows, which only other engines write, are not in it.
    pub async fn live_files(&self, table: &Table, snapshot: Option<&SnapshotRef>) -> Result<Vec<LiveFile>> {
        let Some(snapshot) = snapshot else { return Ok(Vec::new()) };
        let manifests = self.manifests_of(table, snapshot).await?;
        let data = manifests.into_iter().filter(|manifest| manifest.content == ManifestContentType::Data);
        let read = self.read_manifests(table, data.collect()).await?;
        Ok(live_of(&read).map(|(spec_id, entry)| LiveFile { spec_id, entry: entry.clone() }).collect())
    }

    /// The data files in the manifests that `wanted` keeps, by what they say of their partitions, and whether another engine has
    /// deleted single rows of the snapshot.
    pub async fn live_files_in(
        &self,
        table: &Table,
        snapshot: Option<&SnapshotRef>,
        wanted: impl Fn(&[Held]) -> bool,
    ) -> Result<(Vec<LiveFile>, bool)> {
        let Some(snapshot) = snapshot else { return Ok((Vec::new(), false)) };
        let mut data = Vec::new();
        let mut row_deletes = false;
        for manifest in self.manifests_of(table, snapshot).await? {
            if manifest.content == ManifestContentType::Deletes {
                row_deletes = true;
            } else if wanted(&held_in(table, &manifest)) {
                data.push(manifest);
            }
        }
        let read = self.read_manifests(table, data).await?;
        let files = live_of(&read).map(|(spec_id, entry)| LiveFile { spec_id, entry: entry.clone() }).collect();
        Ok((files, row_deletes))
    }

    /// Whether another engine has deleted single rows of the newest snapshot.
    pub async fn has_row_deletes(&self, table: &Table) -> Result<bool> {
        let Some(snapshot) = table.metadata().current_snapshot() else { return Ok(false) };
        let manifests = self.manifests_of(table, snapshot).await?;
        Ok(manifests.iter().any(|manifest| manifest.content == ManifestContentType::Deletes))
    }

    /// The files that the snapshots of a table name, and its metadata that may still be needed, as keys of
    /// the store.
    pub async fn named_files(&self, name: &str) -> Result<BTreeSet<String>> {
        let table = self.load(name).await?;
        let metadata = table.metadata();
        let mut named = BTreeSet::new();
        let mut manifests = BTreeMap::new();
        // They come in any order, and a simulation must do the same each time.
        let mut snapshots: Vec<_> = metadata.snapshots().collect();
        snapshots.sort_by_key(|snapshot| snapshot.sequence_number());
        for snapshot in snapshots {
            named.insert(self.key_of(snapshot.manifest_list())?);
            for manifest in self.manifests_of(&table, snapshot).await? {
                manifests.insert(manifest.manifest_path.clone(), manifest);
            }
        }
        for path in manifests.keys() {
            named.insert(self.key_of(path)?);
        }
        for (_, entries) in self.read_manifests(&table, manifests.into_values().collect()).await? {
            for entry in entries.iter().filter(|entry| entry.is_alive()) {
                named.insert(self.key_of(entry.file_path())?);
            }
        }
        let version = version_of_table(&table)?;
        for version in version.saturating_sub(KEEP_VERSIONS).max(1)..=version {
            named.insert(self.key_of(&format!("{}/metadata/v{version}.metadata.json", metadata.location()))?);
        }
        named.insert(self.key_of(&format!("{}/metadata/version-hint.text", metadata.location()))?);
        Ok(named)
    }

    /// Forget the snapshots that are older than `keep`, except the newest, and the newest one of ours. Their files become
    /// orphans.
    pub async fn expire_snapshots(&self, name: &str, keep: std::time::Duration) -> Result<usize> {
        let before = self.now_ms() - keep.as_millis() as i64;
        let old = |metadata: &TableMetadata| -> Vec<i64> {
            let needed = needed(metadata);
            let old = metadata.snapshots().filter(|snapshot| snapshot.timestamp_ms() < before);
            old.map(|snapshot| snapshot.snapshot_id()).filter(|id| !needed.contains(id)).collect()
        };
        let count = old(self.load(name).await?.metadata()).len();
        if count > 0 {
            self.alter(name, |metadata, builder| {
                let old = old(metadata);
                Ok((!old.is_empty()).then(|| builder.remove_snapshots(&old)))
            })
            .await?;
        }
        Ok(count)
    }

    /// Forget the oldest snapshots while the files that only old ones name have more than `most` bytes. Those that are younger
    /// than `spare` stay, and the newest one.
    pub async fn shrink_snapshots(&self, name: &str, most: u64, spare: std::time::Duration) -> Result<usize> {
        let table = self.load(name).await?;
        let metadata = table.metadata();
        let Some(current) = metadata.current_snapshot() else { return Ok(0) };
        let mut old: Vec<_> =
            metadata.snapshots().filter(|snapshot| snapshot.snapshot_id() != current.snapshot_id()).collect();
        old.sort_by_key(|snapshot| snapshot.sequence_number());
        // Each manifest once, with the last snapshot that names it.
        let mut manifests = BTreeMap::new();
        for (at, snapshot) in old.iter().copied().chain([current]).enumerate() {
            for manifest in self.manifests_of(&table, snapshot).await? {
                manifests.insert(manifest.manifest_path.clone(), (at, manifest));
            }
        }
        let (last, manifests): (Vec<usize>, Vec<ManifestFile>) = manifests.into_values().unzip();
        let read = self.read_manifests(&table, manifests).await?;
        let mut files = HashMap::<&str, (usize, u64)>::new();
        for (at, (_, entries)) in last.into_iter().zip(&read) {
            for entry in entries.iter().filter(|entry| entry.is_alive()) {
                let file = files.entry(entry.file_path()).or_insert((at, entry.file_size_in_bytes()));
                file.0 = file.0.max(at);
            }
        }
        // What is free once a snapshot and all before it are gone.
        let mut free = vec![0; old.len() + 1];
        files.into_values().for_each(|(at, bytes)| free[at] += bytes);
        let mut held: u64 = free[..old.len()].iter().sum();
        let before = self.now_ms() - spare.as_millis() as i64;
        let mut gone = Vec::new();
        let needed = needed(metadata);
        for (snapshot, free) in old.iter().zip(&free) {
            if held <= most || snapshot.timestamp_ms() > before || needed.contains(&snapshot.snapshot_id()) {
                break;
            }
            held -= free;
            gone.push(snapshot.snapshot_id());
        }
        if !gone.is_empty() {
            self.alter(name, |metadata, builder| {
                let there =
                    |id: &i64| metadata.snapshot_by_id(*id).is_some() && metadata.current_snapshot_id() != Some(*id);
                let gone: Vec<i64> = gone.iter().copied().filter(there).collect();
                Ok((!gone.is_empty()).then(|| builder.remove_snapshots(&gone)))
            })
            .await?;
        }
        Ok(gone.len())
    }

    /// Apply a change exactly once, however often it has to try.
    pub async fn commit(&self, name: &str, change: &Change) -> Result<Committed> {
        change.check()?;
        let id = match &change.id {
            Some(id) => id.clone(),
            None => format!("{:032x}", self.ids.next()?),
        };
        // The files that a replace takes out, once the first attempt has seen them.
        let mut pinned = None;
        let mut last = None;
        for attempt in 1..=self.retry.attempts {
            match self.attempt(name, change, &id, &mut pinned).await {
                Ok((version, snapshot_id)) => return Ok(Committed { version, snapshot_id, attempts: attempt }),
                Err(error) if error.is_storage() || error.is_ambiguous_write() => last = Some(error),
                Err(error) => return Err(error),
            }
            self.retry.wait(&self.ids, attempt).await?;
        }
        Err(gave_up(name, last))
    }

    async fn attempt(
        &self,
        name: &str,
        change: &Change,
        id: &str,
        pinned: &mut Option<BTreeSet<String>>,
    ) -> Result<(u64, i64)> {
        let table = self.load(name).await?;
        let metadata = table.metadata();
        let version = version_of_table(&table)?;
        let done = |snapshot: &&SnapshotRef| property(Some(*snapshot), COMMIT_ID).is_some_and(|found| found == id);
        if let Some(done) = metadata.snapshots().find(done) {
            return Ok((version, done.snapshot_id()));
        }
        let term = term_of(&table)?;
        if change.term.is_some_and(|own| own < term) {
            return Err(Error::StaleTerm(format!("{name} was committed in term {term}, after {:?}", change.term)));
        }
        let known = watermarks(&table)?;
        let mut merged = known.clone();
        merged.retain(|writer, _| !change.forget.contains(writer));
        for (writer, &to) in &change.watermarks {
            if known.get(writer).is_some_and(|&from| to < from) {
                return Err(Error::invalid(format!("the watermark of {writer} would go back to {to}")));
            }
            merged.insert(writer.clone(), to);
        }
        let spec_id = change.spec_id.unwrap_or(metadata.default_partition_spec_id());
        let spec = spec_of(&table, spec_id)?;
        for file in &change.add {
            check_partition(&table, spec, file)?;
        }

        let parent = metadata.current_snapshot();
        let manifests = match parent {
            Some(parent) => self.manifests_of(&table, parent).await?,
            None => Vec::new(),
        };
        let Some(plan) = self.plan(&table, change, spec, manifests, pinned).await? else {
            // Its snapshot has expired, and its files are here.
            let Some(parent) = parent else { return Err(Error::invalid("a table without data has these files")) };
            return Ok((version, parent.snapshot_id()));
        };
        // After the plan: a change that is applied already is no error.
        let stuck = |(writer, to): &(&String, &u64)| known.get(*writer).is_some_and(|from| from >= *to);
        if change.must_advance
            && let Some((writer, to)) = change.watermarks.iter().find(stuck)
        {
            return Err(Error::invalid(format!("the watermark of {writer} is at {to} already: nothing is new")));
        }

        let mut own: BTreeMap<String, String> = change.properties.clone();
        own.insert(COMMIT_ID.into(), id.into());
        own.extend(merged.iter().map(|(writer, at)| (format!("{WATERMARK}{writer}"), at.to_string())));
        let term = term.max(change.term.unwrap_or(0));
        if term > 0 {
            own.insert(TERM.into(), term.to_string());
        }
        let summary = summarize(&table, change, spec, &plan, own)?;
        let snapshot = self.write_snapshot(&table, change, spec, plan, summary).await?;
        let snapshot_id = snapshot.snapshot_id();
        let mut builder = metadata.clone().into_builder(table.metadata_location().map(str::to_owned));
        if !change.watermarks.is_empty() || metadata.properties().contains_key(LIVE) {
            let last = HashMap::from([(LIVE.into(), snapshot.sequence_number().to_string())]);
            builder = builder.set_properties(last).map_err(ours)?;
        }
        let next = builder.set_branch_snapshot(snapshot, MAIN_BRANCH).and_then(|builder| builder.build());
        self.put_version(name, next.map_err(ours)?.metadata, version + 1).await?;
        Ok((version + 1, snapshot_id))
    }

    /// Decide what happens to each manifest. `None` if the table has the change already.
    async fn plan(
        &self,
        table: &Table,
        change: &Change,
        spec: &PartitionSpec,
        manifests: Vec<ManifestFile>,
        pinned: &mut Option<BTreeSet<String>>,
    ) -> Result<Option<Plan>> {
        let name = table.identifier();
        let partitions: HashSet<&Struct> = change.add.iter().map(DataFile::partition).collect();
        let added: HashSet<&str> = change.add.iter().map(DataFile::file_path).collect();
        // Which files to look for tells which manifests to read.
        let everywhere = matches!(change.remove, Remove::Files(_));
        let wanted = |manifest: &ManifestFile| {
            manifest.content == ManifestContentType::Data
                && (everywhere || may_hold(table, manifest, spec, &partitions))
        };
        let (read, mut carried): (Vec<_>, Vec<_>) = manifests.into_iter().partition(wanted);
        let read = self.read_manifests(table, read).await?;

        let live = || live_of(&read).map(|(_, entry)| entry);
        let here = live().filter(|entry| added.contains(entry.file_path())).count();
        if here > 0 {
            if here == change.add.len() && matches!(change.remove, Remove::Nothing) {
                return Ok(None);
            }
            return Err(Error::invalid(format!("{here} of the files to add are in {name} already")));
        }

        let gone: BTreeSet<String> = match &change.remove {
            Remove::Nothing => BTreeSet::new(),
            Remove::Files(paths) => {
                let found: BTreeSet<&str> = live().map(|entry| entry.file_path()).collect();
                if let Some(lost) = paths.iter().find(|path| !found.contains(path.as_str())) {
                    return Err(Error::Outdated(format!("{lost} is no longer in {name}")));
                }
                paths.clone()
            }
            Remove::Partitions { since } => {
                let held = held_by(table, spec, &partitions, live_of(&read))?;
                if pinned.is_none() {
                    *pinned = Some(match since {
                        None => held.clone(),
                        Some(since) => {
                            let gone = || Error::Outdated(format!("the snapshot {since} is no longer in {name}"));
                            let snapshot = table.metadata().snapshot_by_id(*since).ok_or_else(gone)?;
                            let files = self.live_files(table, Some(snapshot)).await?;
                            held_by(table, spec, &partitions, files.iter().map(|file| (file.spec_id, &file.entry)))?
                        }
                    });
                }
                if *pinned != Some(held.clone()) {
                    return Err(Error::Outdated(format!("the partitions to replace in {name} have changed")));
                }
                held
            }
        };
        let row_deletes = carried.iter().any(|manifest| manifest.content == ManifestContentType::Deletes);
        if !gone.is_empty() && row_deletes {
            // They would have to go with their files, and `iceberg-rust` cannot write what is left.
            return Err(Error::invalid(format!(
                "{name} has deletes of single rows: compact it with their engine first"
            )));
        }

        let mut rewritten = Vec::new();
        for (manifest, entries) in read {
            let live = entries.iter().filter(|entry| entry.is_alive()).cloned();
            let (out, keep): (Vec<_>, Vec<_>) = live.partition(|entry| gone.contains(entry.file_path()));
            if out.is_empty() {
                carried.push(manifest);
            } else {
                rewritten.push(Rewrite { spec_id: manifest.partition_spec_id, keep, gone: out });
            }
        }
        // A manifest that only tells what its own snapshot removed says nothing to later ones.
        carried.retain(|manifest| manifest.has_added_files() || manifest.has_existing_files());
        if let Some(merged) = self.merge(table, spec.spec_id(), &mut carried).await? {
            rewritten.push(merged);
        }
        Ok(Some(Plan { carried, rewritten }))
    }

    /// Take the small manifests of a spec out of `carried` when there are many, to join them.
    async fn merge(&self, table: &Table, spec_id: i32, carried: &mut Vec<ManifestFile>) -> Result<Option<Rewrite>> {
        let small = |manifest: &ManifestFile| {
            manifest.content == ManifestContentType::Data
                && manifest.partition_spec_id == spec_id
                && manifest.manifest_length < MERGED_BYTES
        };
        if carried.iter().filter(|manifest| small(manifest)).count() < MERGE_AT {
            return Ok(None);
        }
        let mut bytes = 0;
        let (join, rest): (Vec<_>, Vec<_>) = std::mem::take(carried).into_iter().partition(|manifest| {
            let fits = small(manifest) && bytes < MERGED_BYTES;
            bytes += if fits { manifest.manifest_length } else { 0 };
            fits
        });
        *carried = rest;
        let entries = self.read_manifests(table, join).await?;
        let entries = entries.iter().flat_map(|(_, entries)| entries.iter());
        Ok(Some(Rewrite {
            spec_id,
            keep: entries.filter(|entry| entry.is_alive()).cloned().collect(),
            gone: Vec::new(),
        }))
    }

    /// Write the manifests of a snapshot and their list.
    async fn write_snapshot(
        &self,
        table: &Table,
        change: &Change,
        spec: &Arc<PartitionSpec>,
        plan: Plan,
        summary: Summary,
    ) -> Result<Snapshot> {
        let metadata = table.metadata();
        let snapshot_id = loop {
            let id = (self.ids.next()? as i64) & i64::MAX;
            if id > 0 && metadata.snapshot_by_id(id).is_none() {
                break id;
            }
        };
        let prefix = metadata.metadata_location().map_err(ours)?;
        let unique = format!("{:032x}", self.ids.next()?);
        let output = |index: usize| self.io.new_output(format!("{prefix}/{unique}-m{index}.avro")).map_err(ours);
        let writer = |index: usize, spec: &Arc<PartitionSpec>| {
            let schema = metadata.current_schema().clone();
            let builder = ManifestWriterBuilder::new(output(index)?, Some(snapshot_id), schema, (**spec).clone());
            Ok::<_, Error>(match metadata.format_version() {
                FormatVersion::V3 => builder.build_v3_data(),
                _ => builder.build_v2_data(),
            })
        };

        let mut writers = Vec::new();
        if !change.add.is_empty() {
            let mut manifest = writer(0, spec)?;
            for file in &change.add {
                // Without a number it gets the one of this snapshot.
                manifest.add_file(file.clone(), change.sequence.unwrap_or(-1)).map_err(ours)?;
            }
            writers.push(manifest);
        }
        for rewrite in &plan.rewritten {
            let mut manifest = writer(writers.len(), spec_of(table, rewrite.spec_id)?)?;
            for entry in &rewrite.keep {
                let (added, sequence, file_sequence) = origin(entry)?;
                manifest.add_existing_file(entry.data_file().clone(), added, sequence, file_sequence).map_err(ours)?;
            }
            for entry in &rewrite.gone {
                let (_, sequence, file_sequence) = origin(entry)?;
                manifest.add_delete_file(entry.data_file().clone(), sequence, file_sequence).map_err(ours)?;
            }
            writers.push(manifest);
        }
        let written = writers.into_iter().map(|manifest| async { manifest.write_manifest_file().await.map_err(ours) });
        let written: Vec<_> = stream::iter(written).buffered(PARALLEL).try_collect().await?;

        let location = format!("{prefix}/snap-{snapshot_id}-{unique}.avro");
        let file = self.io.new_output(&location).map_err(ours)?.writer().await.map_err(ours)?;
        let (parent, sequence) = (metadata.current_snapshot_id(), metadata.next_sequence_number());
        let first_row = metadata.next_row_id();
        let mut list = match metadata.format_version() {
            FormatVersion::V3 => ManifestListWriter::v3(file, snapshot_id, parent, sequence, Some(first_row)),
            _ => ManifestListWriter::v2(file, snapshot_id, parent, sequence),
        };
        list.add_manifests(written.into_iter().chain(plan.carried)).map_err(ours)?;
        let next_row = list.next_row_id();
        list.close().await.map_err(ours)?;

        let snapshot = Snapshot::builder()
            .with_snapshot_id(snapshot_id)
            .with_parent_snapshot_id(parent)
            .with_sequence_number(sequence)
            // Clocks differ, and the history of a table does not go back.
            .with_timestamp_ms(self.now_ms().max(metadata.last_updated_ms()))
            .with_manifest_list(location)
            .with_summary(summary)
            .with_schema_id(metadata.current_schema_id());
        Ok(match next_row {
            Some(next_row) => snapshot.with_row_range(first_row, next_row - first_row).build(),
            None => snapshot.build(),
        })
    }
}

fn spec_of(table: &Table, spec_id: i32) -> Result<&Arc<PartitionSpec>> {
    let found = table.metadata().partition_spec_by_id(spec_id);
    found.ok_or_else(|| Error::invalid(format!("{} has no partition spec {spec_id}", table.identifier())))
}

/// Where an entry comes from: what a new manifest must repeat.
fn origin(entry: &ManifestEntryRef) -> Result<(i64, i64, Option<i64>)> {
    let missing = || Error::invalid(format!("{} has no sequence number", entry.file_path()));
    let sequence = entry.sequence_number().ok_or_else(missing)?;
    Ok((entry.snapshot_id().ok_or_else(missing)?, sequence, entry.file_sequence_number))
}

fn check_partition(table: &Table, spec: &PartitionSpec, file: &DataFile) -> Result<()> {
    let types = spec.partition_type(table.metadata().current_schema()).map_err(ours)?;
    let fits = |(value, field): (Option<&iceberg::spec::Literal>, &iceberg::spec::NestedFieldRef)| match value {
        None => true,
        Some(value) => match (&*field.field_type, value.as_primitive_literal()) {
            (Type::Primitive(kind), Some(value)) => kind.compatible(&value),
            _ => false,
        },
    };
    let partition = file.partition();
    if partition.fields().len() != types.fields().len() || !partition.iter().zip(types.fields()).all(fits) {
        return Err(Error::invalid(format!("{} has no partition of the spec {}", file.file_path(), spec.spec_id())));
    }
    Ok(())
}

/// Whether a manifest may have files of one of these partitions, by its summary.
fn may_hold(table: &Table, manifest: &ManifestFile, spec: &PartitionSpec, partitions: &HashSet<&Struct>) -> bool {
    let types = spec.partition_type(table.metadata().current_schema());
    let (Some(fields), Ok(types)) = (&manifest.partitions, types) else { return true };
    if manifest.partition_spec_id != spec.spec_id() || fields.len() != types.fields().len() {
        return true;
    }
    let bounds = fields.iter().zip(types.fields()).map(|(field, column)| {
        let read = |bound: &Option<iceberg::spec::ByteBuf>| -> Option<PrimitiveLiteral> {
            let kind = column.field_type.as_primitive_type()?.clone();
            Some(Datum::try_from_bytes(bound.as_ref()?, kind).ok()?.literal().clone())
        };
        (field.contains_null, read(&field.lower_bound).zip(read(&field.upper_bound)))
    });
    let bounds: Vec<_> = bounds.collect();
    let inside = |value: Option<&iceberg::spec::Literal>, (nulls, range): &(bool, Option<_>)| match (value, range) {
        (None, _) => *nulls,
        (Some(value), Some((low, high))) => {
            value.as_primitive_literal().is_none_or(|value| !(value < *low || value > *high))
        }
        (Some(_), None) => true, // no bounds: all null, or not known
    };
    partitions.iter().any(|partition| partition.iter().zip(&bounds).all(|(value, bounds)| inside(value, bounds)))
}

fn live_of(read: &[(ManifestFile, Entries)]) -> impl Iterator<Item = (i32, &ManifestEntryRef)> {
    read.iter().flat_map(|(manifest, entries)| {
        entries.iter().filter(|entry| entry.is_alive()).map(|entry| (manifest.partition_spec_id, entry))
    })
}

/// The files in `partitions` of `spec`. Files of another spec that may have rows of them cannot be
/// replaced: nobody knows which of their rows are new.
fn held_by<'a>(
    table: &Table,
    spec: &PartitionSpec,
    partitions: &HashSet<&Struct>,
    files: impl Iterator<Item = (i32, &'a ManifestEntryRef)>,
) -> Result<BTreeSet<String>> {
    let mut held = BTreeSet::new();
    for (spec_id, entry) in files {
        let partition = entry.data_file().partition();
        if spec_id == spec.spec_id() {
            if partitions.contains(partition) {
                held.insert(entry.file_path().to_owned());
            }
            continue;
        }
        let other = spec_of(table, spec_id)?;
        if partitions.iter().any(|own| overlap((spec, own), (other, partition))) {
            let path = entry.file_path();
            return Err(Error::invalid(format!("{path} has rows of these partitions under an older spec: rewrite it")));
        }
    }
    Ok(held)
}

/// The summary of the new snapshot: what changed, the totals, and our own properties.
fn summarize(
    table: &Table,
    change: &Change,
    spec: &Arc<PartitionSpec>,
    plan: &Plan,
    own: BTreeMap<String, String>,
) -> Result<Summary> {
    let schema = table.metadata().current_schema();
    let mut changed = SnapshotSummaryCollector::default();
    for file in &change.add {
        changed.add_file(file, schema.clone(), spec.clone());
    }
    let mut removed = 0;
    for rewrite in &plan.rewritten {
        for entry in &rewrite.gone {
            changed.remove_file(entry.data_file(), schema.clone(), spec_of(table, rewrite.spec_id)?.clone());
            removed += 1;
        }
    }
    let mut properties: HashMap<String, String> = own.into_iter().collect();
    properties.extend(changed.build());
    let before = table.metadata().current_snapshot();
    for (total, added, removed) in [
        ("total-data-files", "added-data-files", "deleted-data-files"),
        ("total-records", "added-records", "deleted-records"),
        ("total-files-size", "added-files-size", "removed-files-size"),
        ("total-delete-files", "added-delete-files", "removed-delete-files"),
        ("total-position-deletes", "added-position-deletes", "removed-position-deletes"),
        ("total-equality-deletes", "added-equality-deletes", "removed-equality-deletes"),
    ] {
        let of = |name: &str| properties.get(name).map_or(Ok(0), |value| number(name, value));
        let was = match before {
            None => 0,
            Some(_) => match property(before, total) {
                Some(value) => number(total, value)?,
                None => continue, // another engine left it out, so nobody knows it now
            },
        };
        let (more, less) = (of(added)?, of(removed)?);
        require!(was + more >= less, "{total} of {} would be negative", table.identifier());
        properties.insert(total.into(), (was + more - less).to_string());
    }
    Ok(Summary { operation: change.operation(removed), additional_properties: properties })
}
