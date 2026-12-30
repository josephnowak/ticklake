//! What the scheduler does for each table: publish the segments of all nodes to Iceberg in one commit, and
//! keep the table small. One process commits to a table, so commits seldom meet.

use std::collections::BTreeMap;
use std::time::Duration;

use arrow_select::concat::concat_batches;
use ticklake_control::{Document, DocumentStore, Snapshot, hashed};
use ticklake_core::{Error, Result};
use ticklake_iceberg::{Change, foreign_commits, watermarks};
use ticklake_table::{
    Age, BARS_MAP, BARS_UPTO, Compaction, Data, FileRef, Orphans, Piece, Selection, SeriesTable, TableSpec, Tail,
    bars_of, bars_upto, is_late, last_of,
};

use crate::books::spec_of;
use crate::client::Client;
use crate::manifest::{Manifest, Segment, is_writer_name};
use crate::node::Shared;

/// A commit stays for so long, whatever the limits of its table are.
const LEAST_KEPT: Duration = Duration::from_secs(3600);

#[derive(Clone, Copy, Debug)]
pub struct Maintenance {
    pub promote_every: Duration,
    pub maintain_every: Duration,
    pub compaction: Compaction,
    /// Small files wait until they make a large one, or until their partition has got nothing for so long. `None`: they do not
    /// wait. This sets `Compaction::quiet_since_us`.
    pub quiet: Option<Duration>,
    /// Snapshots can be read for so long.
    pub keep_snapshots: Duration,
    /// Files that nothing names are deleted after this.
    pub grace: Duration,
}

impl Default for Maintenance {
    fn default() -> Self {
        Self {
            promote_every: Duration::from_secs(600),
            maintain_every: Duration::from_secs(3600),
            compaction: Compaction::default(),
            quiet: Some(Duration::from_secs(2 * 3600)),
            keep_snapshots: Duration::from_secs(7 * 86_400),
            grace: Duration::from_secs(86_400),
        }
    }
}

/// Add every segment to the table that it does not have. Returns how many.
pub async fn promote(shared: &Shared, name: &str, term: u64) -> Result<usize> {
    let mut count = 0;
    let mut before = None;
    loop {
        // The manifests first: what they name cannot be missing from a table that is loaded after them.
        let unique = TableSpec::of(shared.catalog.load(name).await?.metadata())?.unique;
        let manifests = if unique { settled(shared, name).await? } else { Manifest::all(&shared.store, name).await? };
        let table = shared.catalog.load(name).await?;
        let held = watermarks(&table)?;
        let mut waiting: Vec<_> = manifests
            .iter()
            .map(|found| {
                let writer = found.body.writer();
                let from = held.get(&writer).copied().unwrap_or(0);
                let segments: Vec<_> = found.body.segments.iter().filter(|segment| segment.last > from).collect();
                (writer, segments)
            })
            .filter(|(_, segments)| !segments.is_empty())
            .collect();
        waiting.sort_by(|a, b| a.0.cmp(&b.0));
        if unique {
            // Of two rows of one series and time the one of the newer commit counts. So the segments go one after another, and
            // only those together that cannot have the same series.
            waiting = one_round(waiting, &manifests);
        }
        // A commit takes files of one partition spec: of each writer, as many segments as have it.
        let spec = |segment: &Segment| segment.files.first().map(|file| file.spec_id);
        let Some(spec_id) = waiting.first().and_then(|(_, segments)| spec(segments[0])) else { break };
        if before.as_ref() == Some(&held) {
            return Err(Error::CommitConflict(format!("a commit to {name} did not say how far its writers are")));
        }
        let mut change = Change { spec_id: Some(spec_id), term: Some(term), ..Change::default() };
        for (writer, segments) in &waiting {
            for segment in segments.iter().take_while(|segment| spec(segment) == Some(spec_id)) {
                for file in &segment.files {
                    change.add.push(file.open(&table)?);
                }
                change.watermarks.insert(writer.clone(), segment.last);
                count += 1;
            }
        }
        match shared.catalog.commit(name, &change).await {
            Ok(_) => {}
            // Somebody else has published some of it meanwhile: look what is left.
            Err(error) if watermarks(&shared.catalog.load(name).await?)? == held => return Err(error),
            Err(_) => {}
        }
        before = Some(held);
    }
    Ok(count)
}

/// The manifests of a table, as far as they belong together. They are not read at one moment: the first owner of a series may be
/// read without the last that it had, and the next owner with its first. So they are read twice, and what belongs to a newer map
/// than the first time is left out.
async fn settled(shared: &Shared, name: &str) -> Result<Vec<Snapshot<Manifest>>> {
    let first = Manifest::all(&shared.store, name).await?;
    let map = first.iter().flat_map(|found| &found.body.segments).map(|segment| segment.map).max();
    let mut manifests = Manifest::all(&shared.store, name).await?;
    for found in &mut manifests {
        found.body.segments.retain(|segment| Some(segment.map) <= map);
    }
    Ok(manifests)
}

/// Add the bars that the nodes have made to their table. What they have not made, or without knowing all rows, is computed here.
pub async fn promote_bars(shared: &Shared, series: &SeriesTable, source: &str, term: u64) -> Result<()> {
    let name = series.name();
    loop {
        let manifests = settled(shared, source).await?;
        let own = shared.catalog.load(name).await?;
        let at = shared.catalog.load(source).await?;
        let Some(now) = at.metadata().current_snapshot().map(|snapshot| snapshot.sequence_number()) else { break };
        let (held, there) = (watermarks(&own)?, watermarks(&at)?);
        let from = |writer: &str| held.get(writer).copied().unwrap_or(0);
        let foreign = foreign_commits(&at)?.last().copied().unwrap_or(0);

        let (mut waiting, mut whole): (Vec<Waiting<'_>>, bool) = (Vec::new(), foreign <= bars_upto(&own)?);
        for (writer, &to) in there.iter().filter(|(writer, to)| from(writer) < **to) {
            let own = manifests.iter().find(|found| found.body.writer() == *writer).map(|found| &found.body);
            let Some(own) = own.filter(|own| own.gone <= from(writer)) else {
                whole = false;
                continue;
            };
            // Never bars of rows that the source does not have.
            let new = |segment: &&Segment| segment.last > from(writer) && segment.last <= to;
            let segments: Vec<&Segment> = own.segments.iter().filter(new).collect();
            let good = |segment: &&Segment| {
                segment.bars.contains_key(name) && segment.seen >= foreign && !is_late(&held, writer, segment.map)
            };
            whole &= segments.iter().all(good);
            if !segments.is_empty() {
                waiting.push((writer.clone(), segments));
            }
        }
        if !whole {
            // From all rows that came since the last time.
            let inside = |found: &&Snapshot<Manifest>| there.contains_key(&found.body.writer());
            let maps =
                manifests.iter().filter(inside).flat_map(|found| &found.body.segments).map(|segment| segment.map);
            match series.update_bars_of(Some(term), maps.max().unwrap_or(0)).await {
                Ok(None) => break,
                Ok(Some(_)) => {}
                // Somebody else did the same meanwhile: look what is left.
                Err(error) if watermarks(&shared.catalog.load(name).await?)? == held => return Err(error),
                Err(_) => {}
            }
            continue;
        }
        // In the order of their age, so that of each bar the last state counts, and as many as fit into memory.
        let mut round = Vec::new();
        for (writer, segments) in &waiting {
            let life = manifests.iter().find(|found| found.body.writer() == *writer).map(|found| found.body.instance);
            for segment in segments {
                let files = &segment.bars[name];
                let rows = files.iter().map(|file| Ok(file.open(&own)?.record_count())).sum::<Result<u64>>()?;
                round.push(Made { map: segment.map, life, writer, last: segment.last, files, rows });
            }
        }
        round.sort_by_key(|part| (part.map, part.life, part.writer, part.last));
        let mut rows = 0;
        let mut fits = |part: &&Made<'_>| {
            rows += part.rows;
            rows <= MOST_BARS || rows == part.rows
        };
        let count = round.iter().take_while(|part| fits(part)).count();
        round.truncate(count);
        if round.is_empty() {
            break;
        }
        let mut change = Change { term: Some(term), must_advance: true, ..Change::default() };
        for part in &round {
            change.watermarks.insert(part.writer.into(), part.last);
            if held.get(BARS_MAP).is_none_or(|held| *held < part.map) {
                change.watermarks.insert(BARS_MAP.into(), part.map);
            }
        }
        let files = if let [part] = &round[..] { part.files.to_vec() } else { joined(series, &round).await? };
        for file in &files {
            change.spec_id = Some(file.spec_id);
            change.add.push(file.open(&own)?);
        }
        let all = |(writer, to): (&String, &u64)| from(writer) >= *to || change.watermarks.get(writer) == Some(to);
        if there.iter().all(all) {
            // These bars are those of this version of the source.
            change.watermarks.insert(BARS_UPTO.into(), now as u64);
        }
        match shared.catalog.commit(name, &change).await {
            Ok(_) => {}
            Err(error) if watermarks(&shared.catalog.load(name).await?)? == held => return Err(error),
            Err(_) => {}
        }
    }
    Ok(())
}

/// The bars of a segment.
#[derive(Debug)]
struct Made<'a> {
    map: u64,
    life: Option<u64>,
    writer: &'a str,
    last: u64,
    files: &'a [FileRef],
    rows: u64,
}

/// Bars that are joined at once.
const MOST_BARS: u64 = 5_000_000;

/// The last state of each bar of some segments, as new files: a bar that is not finished is in many segments.
async fn joined(series: &SeriesTable, round: &[Made<'_>]) -> Result<Vec<FileRef>> {
    let mut all = Vec::new();
    for part in round {
        let data = Data::Files(part.files.to_vec());
        let piece = Piece { writer: part.writer.into(), last: part.last, age: Age::default(), data };
        all.extend(series.read_pieces(&Selection::default(), &Tail { pieces: vec![piece] }).await?);
    }
    let Some(first) = all.first() else { return Ok(Vec::new()) };
    let all = concat_batches(&first.schema(), &all).map_err(|error| Error::invalid(error.to_string()))?;
    let spec = series.spec().await?;
    let names: Vec<&str> = spec.identity().into_iter().chain(spec.time.as_deref()).collect();
    series.prepare(&last_of(&all, &names, None)?, true).await
}

type Waiting<'a> = (String, Vec<&'a Segment>);

/// The oldest segment of each node, of those that are as old as the oldest of all.
fn one_round<'a>(waiting: Vec<Waiting<'a>>, manifests: &'a [Snapshot<Manifest>]) -> Vec<Waiting<'a>> {
    let map = waiting.iter().map(|(_, segments)| segments[0].map).min();
    // The first life of each node that still has something.
    let mut first = BTreeMap::<&str, (u64, Waiting<'a>)>::new();
    for (writer, segments) in waiting.into_iter().filter(|(_, segments)| Some(segments[0].map) == map) {
        let Some(own) = manifests.iter().find(|found| found.body.writer() == writer) else { continue };
        let (node, life) = (&*own.body.node, own.body.instance);
        if first.get(node).is_none_or(|(other, _)| life < *other) {
            first.insert(node, (life, (writer, vec![segments[0]])));
        }
    }
    first.into_values().map(|(_, waiting)| waiting).collect()
}

/// If a table is made from another one, bring it up to date: bars, and the snapshots of a book.
pub async fn update_derived(shared: &Shared, name: &str, term: u64) -> Result<()> {
    let table = SeriesTable::open(&shared.catalog, &shared.ids, name).await?;
    if let Some((_, source)) = table.bars().await? {
        promote(shared, &source, term).await?;
        promote_bars(shared, &table, &source, term).await?;
    }
    if let Some(book) = spec_of(&shared.catalog.load(name).await?)? {
        Client::new(shared.clone()).advance_book(&book.name).await?;
    }
    Ok(())
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Maintained {
    pub joined: usize,
    pub expired: usize,
    pub deleted: usize,
}

/// Compact, forget and clean one table, and its list of series.
pub async fn maintain(shared: &Shared, name: &str, term: u64, settings: &Maintenance) -> Result<Maintained> {
    let table = SeriesTable::open(&shared.catalog, &shared.ids, name).await?;
    let mut done = Maintained { expired: table.retain(&*shared.clock, Some(term)).await?, ..Maintained::default() };
    let quiet_since_us = settings.quiet.map(|quiet| shared.clock.now_us() - quiet.as_micros() as i64);
    let compaction = Compaction { quiet_since_us, ..settings.compaction };
    while let Some(files) = table.compact(&shared.ids, compaction, Some(term)).await? {
        done.joined += files;
    }
    // Now the files are as small as they get.
    done.expired += table.shrink(&*shared.clock, Some(term)).await?;
    let spec = table.spec().await?;
    let days = |days| Duration::from_secs(u64::from(days) * 86_400).max(LEAST_KEPT);
    let keep = spec.keep_commits_days.map_or(settings.keep_snapshots, days);
    if let Some(most) = spec.keep_commits_bytes {
        shared.catalog.shrink_snapshots(name, most, LEAST_KEPT).await?;
    }
    for name in [name, table.list_name()] {
        shared.catalog.expire_snapshots(name, keep).await?;
        done.deleted += sweep(shared, name, term, settings.grace).await?;
    }
    forget_lives(shared, name, settings.grace).await?;
    forget_writers(shared, name, term, settings.grace).await?;
    Ok(done)
}

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct Marks {
    #[serde(flatten)]
    orphans: Orphans,
    /// Lives that have a watermark in the table and no manifest any more.
    #[serde(default)]
    writers: Orphans,
}

impl Document for Marks {
    const FORMAT: u64 = 1;
}

pub(crate) fn orphans_key(table: &str) -> String {
    format!("scheduler/orphans/{}.json", hashed(table))
}

/// Delete the files under a table that no snapshot and no manifest of a node has named for `grace`.
async fn sweep(shared: &Shared, name: &str, term: u64, grace: Duration) -> Result<usize> {
    let documents = DocumentStore::<Marks>::new(shared.store.clone(), orphans_key(name));
    // What is there comes first, and then who names it: a file that is published in between is named.
    let (there, _) = shared.catalog.files_of(name).await?;
    let found = documents.read().await?;
    let mut named = std::collections::BTreeSet::new();
    let manifests = Manifest::all(&shared.store, name).await?;
    let table = shared.catalog.load(name).await?;
    if let Some((_, source)) = bars_of(&table)? {
        let sources = Manifest::all(&shared.store, &source).await?;
        for file in sources.iter().flat_map(|found| &found.body.segments).filter_map(|segment| segment.bars.get(name)) {
            for file in file {
                named.insert(shared.catalog.key_of(file.open(&table)?.file_path())?);
            }
        }
    }
    for file in manifests.iter().flat_map(|found| &found.body.segments).flat_map(|segment| &segment.files) {
        named.insert(shared.catalog.key_of(file.open(&table)?.file_path())?);
    }
    named.extend(shared.catalog.named_files(name).await?);
    let mut marks = found.as_ref().map(|found| found.body.clone()).unwrap_or_default();
    let old = marks.orphans.sweep(&there, &named, shared.clock.now_us(), grace);
    for key in &old {
        shared.store.delete(key).await?;
        marks.orphans.since_us.remove(key);
    }
    if found.as_ref().is_none_or(|found| found.body != marks) {
        match documents.commit(marks, term, found.as_ref()).await {
            Ok(_) | Err(Error::PreconditionFailed(_)) => {}
            Err(error) => return Err(error),
        }
    }
    Ok(old.len())
}

/// Take the watermarks of lives out of a table whose manifests have been gone for `grace`. Every snapshot has all of them, so
/// they would grow with each start of a node. A reader that took a segment from such a manifest has loaded the table long ago,
/// and an old process or its log finds the note that `Manifest::forget` has left.
async fn forget_writers(shared: &Shared, name: &str, term: u64, grace: Duration) -> Result<()> {
    let table = shared.catalog.load(name).await?;
    let lives: Vec<String> = watermarks(&table)?.into_keys().filter(|writer| is_writer_name(writer)).collect();
    // After the table: who has a watermark there had a manifest before.
    let source = bars_of(&table)?.map(|(_, source)| source);
    let manifests = Manifest::all(&shared.store, source.as_deref().unwrap_or(name)).await?;
    let mut named: std::collections::BTreeSet<String> = manifests.iter().map(|found| found.body.writer()).collect();
    if let Some(source) = source {
        // Bars are compared with their source, so it goes first.
        match shared.catalog.load(&source).await {
            Ok(source) => named.extend(watermarks(&source)?.into_keys()),
            Err(Error::NotFound(_)) => {}
            Err(error) => return Err(error),
        }
    }
    // Bars of an older life must find that a newer one has come after it.
    let of = |writer: &str| writer.split_once('-').map(|(node, life)| (node.to_owned(), life.parse::<u64>().ok()));
    let mut first = BTreeMap::<String, Option<u64>>::new();
    for (node, life) in named.iter().filter_map(|writer| of(writer)) {
        let known = first.entry(node).or_insert(life);
        *known = life.min(*known);
    }
    let later =
        |writer: &&String| of(writer).is_some_and(|(node, life)| first.get(&node).is_some_and(|first| *first < life));
    let later: Vec<String> = lives.iter().filter(later).cloned().collect();
    named.extend(later);

    let documents = DocumentStore::<Marks>::new(shared.store.clone(), orphans_key(name));
    let found = documents.read().await?;
    let mut marks = found.as_ref().map(|found| found.body.clone()).unwrap_or_default();
    let old = marks.writers.sweep(&lives, &named, shared.clock.now_us(), grace);
    if !old.is_empty() {
        marks.writers.since_us.retain(|writer, _| !old.contains(writer));
        let change = Change { forget: old.into_iter().collect(), term: Some(term), ..Change::default() };
        shared.catalog.commit(name, &change).await?;
    }
    if found.as_ref().map_or_else(|| marks != Marks::default(), |found| found.body != marks) {
        match documents.commit(marks, term, found.as_ref()).await {
            Ok(_) | Err(Error::PreconditionFailed(_)) => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

/// Delete the manifests of lives that ended long ago, once Iceberg has all of them. Until then a producer can
/// ask what became of its rows.
async fn forget_lives(shared: &Shared, name: &str, grace: Duration) -> Result<()> {
    let manifests = Manifest::all(&shared.store, name).await?;
    let held: BTreeMap<String, u64> = watermarks(&shared.catalog.load(name).await?)?;
    let before = shared.clock.now_us() - grace.as_micros() as i64;
    for found in manifests.into_iter().map(|found| found.body).filter(|found| found.sealed && found.at_us < before) {
        let last = found.segments.last().map_or(0, |segment| segment.last);
        if held.get(&found.writer()).copied().unwrap_or(0) >= last {
            Manifest::forget(&shared.store, &found, shared.clock.now_us()).await?;
        }
    }
    Ok(())
}
