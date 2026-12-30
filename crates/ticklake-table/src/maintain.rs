//! What keeps a table small and fast: join small files, forget old snapshots and old data, and delete
//! what nothing names any more. Each step can stop anywhere and be done again.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::Duration;

use arrow_select::concat::concat_batches;
use futures_util::TryStreamExt;
use iceberg::spec::{Datum, TableMetadata, TableMetadataBuilder};
use serde::{Deserialize, Serialize};
use ticklake_core::{Clock, Error, Result};
use ticklake_iceberg::{Change, LiveFile, Remove, iceberg, ours};
use ticklake_store::Ids;

use crate::encode::batch;
use crate::grid::time_of;
use crate::series::read_tasks;
use crate::spec::missing;
use crate::write::arrow;
use crate::{Lookup, SeriesTable, TableSpec, write};

/// What one compaction may take.
#[derive(Clone, Copy, Debug)]
pub struct Compaction {
    /// A partition is joined when it has so many small files. Small is less than half of the target size.
    pub files: usize,
    /// At most so many bytes at once. They are in memory, decoded.
    pub bytes: u64,
    /// Small files that together do not make one of the target size (or `bytes`, if that is less) wait for more, so that rows
    /// are not written again and again. But a partition that has got nothing since this moment, in microseconds, is joined,
    /// because no more may come. Without a moment nothing waits.
    pub quiet_since_us: Option<i64>,
    /// So many small files do not wait either, because a read may open all of them.
    pub most: usize,
}

impl Default for Compaction {
    fn default() -> Self {
        Self { files: 8, bytes: 256 << 20, quiet_since_us: None, most: 240 }
    }
}

impl SeriesTable {
    /// Join the small files of the partition that has the most of them, and write files of an older partition
    /// spec again under the one of today. Returns how many files went, or nothing if no partition needs it.
    pub async fn compact(&self, ids: &Ids, limits: Compaction, term: Option<u64>) -> Result<Option<usize>> {
        let table = self.catalog().load(self.name()).await?;
        let metadata = table.metadata();
        if self.catalog().has_row_deletes(&table).await? {
            return Ok(None);
        }
        let spec = TableSpec::of(metadata)?;
        let today = metadata.default_partition_spec_id();
        let files = self.catalog().live_files(&table, metadata.current_snapshot()).await?;
        let small = |file: &LiveFile| file.entry.file_size_in_bytes() < spec.split.bytes / 2;
        let sequence = |file: &LiveFile| file.entry.sequence_number().unwrap_or(0);
        let is_quiet = |group: &[LiveFile]| {
            let Some(since) = limits.quiet_since_us else { return true };
            let newest = group.iter().map(&sequence).max().unwrap_or(0);
            let commit = metadata.snapshots().find(|snapshot| snapshot.sequence_number() == newest);
            // One that is forgotten is old.
            commit.is_none_or(|commit| commit.timestamp_ms() * 1000 < since)
        };
        let mut groups = HashMap::<_, Vec<LiveFile>>::new();
        for file in files {
            let partition = (file.spec_id, file.entry.data_file().partition().clone());
            groups.entry(partition).or_default().push(file);
        }
        let mut best: Option<Vec<LiveFile>> = None;
        // Always in the same order, so that a simulation can be repeated.
        let mut groups: Vec<_> = groups.into_iter().collect();
        groups.sort_by_cached_key(|(_, group)| group.first().map(|file| file.entry.file_path().to_owned()));
        for ((spec_id, _), mut group) in groups {
            group.sort_by_key(|file| (std::cmp::Reverse(sequence(file)), file.entry.file_path().to_owned()));
            let old = spec_id != today;
            let commits = group.iter().map(&sequence).collect::<BTreeSet<_>>().len();
            if !old && !spec.unique {
                group.retain(&small);
            }
            let sizes = group.iter().filter(|file| small(file)).map(|file| file.entry.file_size_in_bytes());
            let (count, held) = sizes.fold((0, 0), |(count, held), size| (count + 1, held + size));
            let is_enough = held >= spec.split.bytes.min(limits.bytes) || count >= limits.most || is_quiet(&group);
            let needed = old || (count >= limits.files && is_enough);
            // Without a second commit nothing can be written twice. And files of one commit are as large as they were meant to
            // be, unless it was a load in no order of time: then they must become half as many at least, so that this ends.
            let split = spec.split;
            let bytes: u64 = group.iter().map(|file| file.entry.file_size_in_bytes()).sum();
            let fewer = split.rows.is_none()
                && split.keys.is_none()
                && 2 * (bytes / split.bytes.max(1) + 1) <= group.len() as u64;
            if !needed || (!old && commits < 2 && !fewer) {
                continue;
            }
            // The newest ones, as many as fit. In a table with unique rows what stays must be older than what is
            // joined, or an old row would hide a newer one.
            let mut bytes = 0;
            let fits = group.iter().position(|file| {
                bytes += file.entry.file_size_in_bytes();
                bytes > limits.bytes
            });
            let mut end = fits.unwrap_or(group.len()).max(1);
            while end < group.len() && sequence(&group[end]) == sequence(&group[end - 1]) {
                end += 1; // files of one commit stay together
            }
            group.truncate(end);
            if (group.len() > 1 || old) && best.as_ref().is_none_or(|best| best.len() < group.len()) {
                best = Some(group);
            }
        }
        let Some(group) = best else { return Ok(None) };
        let paths: BTreeSet<String> = group.iter().map(|file| file.entry.file_path().to_owned()).collect();
        let newest = group.iter().map(&sequence).max();

        let tasks: Vec<_> =
            Lookup::default().scan(&table)?.plan_files().await.map_err(ours)?.try_collect().await.map_err(ours)?;
        let mut by_commit = BTreeMap::<Option<i64>, Vec<_>>::new();
        for task in tasks.into_iter().filter(|task: &iceberg::scan::FileScanTask| paths.contains(task.data_file_path()))
        {
            by_commit.entry(task.data_sequence_number()).or_default().push(task);
        }
        let mut rows = Vec::new();
        for tasks in by_commit.into_values() {
            rows.extend(read_tasks(&table, tasks).await?);
        }
        let add = match rows.first().map(|rows| rows.schema()) {
            None => Vec::new(),
            Some(schema) => {
                let same =
                    rows.iter().map(|rows| batch(&schema, rows.columns().to_vec())).collect::<Result<Vec<_>>>()?;
                write(&table, ids, &concat_batches(&schema, &same).map_err(arrow)?).await?
            }
        };
        let count = paths.len();
        let change = Change {
            add,
            spec_id: Some(today),
            remove: Remove::Files(paths),
            same_rows: true,
            // Rows keep their age: what is written meanwhile is newer.
            sequence: newest,
            term,
            ..Change::default()
        };
        match self.catalog().commit(self.name(), &change).await {
            Ok(_) => Ok(Some(count)),
            Err(Error::Outdated(_)) => Ok(None), // somebody has replaced these files
            Err(error) => Err(error),
        }
    }

    /// Change how much is kept: `keep_days`, `keep_bytes`, `keep_commits_days` and `keep_commits_bytes`. Nothing else of the
    /// specification can be changed here. The next maintenance goes by it.
    pub async fn set_retention(&self, change: impl FnOnce(&mut TableSpec)) -> Result<()> {
        let mut spec = self.spec().await?;
        let before = spec.retention();
        change(&mut spec);
        spec.check_retention()?;
        let after = spec.retention();
        // Only what changes, so that somebody else can change another limit at the same time.
        let mut set = after.clone();
        set.retain(|name, limit| before.get(name) != Some(limit));
        let gone: Vec<String> = before.into_keys().filter(|name| !after.contains_key(name)).collect();
        if set.is_empty() && gone.is_empty() {
            return Ok(());
        }
        let alter = |_: &TableMetadata, builder: TableMetadataBuilder| {
            builder.remove_properties(&gone)?.set_properties(set.clone()).map(Some)
        };
        self.catalog().alter(self.name(), alter).await.map(|_| ())
    }

    /// Take out the files whose rows are all older than the table keeps. Returns how many.
    pub async fn retain(&self, clock: &dyn Clock, term: Option<u64>) -> Result<usize> {
        let Some((spec, day, files)) = self.dated(|spec| spec.keep_days.is_some()).await? else { return Ok(0) };
        let first = today(clock) - i64::from(spec.keep_days.unwrap_or(u32::MAX));
        self.take_out(older(&files, first.saturating_mul(day), spec.unique), term).await
    }

    /// If the files of the table have more bytes than it keeps, take out those of the oldest days, as few days as are
    /// enough. The newest day always stays. Returns how many files went.
    pub async fn shrink(&self, clock: &dyn Clock, term: Option<u64>) -> Result<usize> {
        let Some((spec, day, files)) = self.dated(|spec| spec.keep_bytes.is_some()).await? else { return Ok(0) };
        let most = spec.keep_bytes.unwrap_or(u64::MAX);
        let all = files.iter().map(|file| file.bytes).sum::<u64>();
        let days: BTreeSet<i64> =
            files.iter().filter_map(|file| file.time).map(|(_, last)| last.div_euclid(day)).collect();
        // A row with a time far ahead must not make all others old.
        let newest = days.last().map_or(0, |last| (*last).min(today(clock)));
        let cuts = days.iter().map(|old| old + 1).filter(|cut| *cut <= newest);
        let cuts: Vec<i64> = cuts.map(|cut| cut.saturating_mul(day)).collect();
        if all <= most || cuts.is_empty() {
            return Ok(0);
        }
        let without = |cut: i64| all - older(&files, cut, spec.unique).iter().map(|file| file.bytes).sum::<u64>();
        let enough = cuts.partition_point(|&cut| without(cut) > most);
        let cut = cuts[enough.min(cuts.len() - 1)];
        self.take_out(older(&files, cut, spec.unique), term).await
    }

    /// The files of the table, the oldest commit first, and a day in the unit of its time. Nothing if `wanted` says no.
    async fn dated(&self, wanted: impl Fn(&TableSpec) -> bool) -> Result<Option<(TableSpec, i64, Vec<Dated>)>> {
        let table = self.catalog().load(self.name()).await?;
        let metadata = table.metadata();
        let spec = TableSpec::of(metadata)?;
        let Some(time) = spec.time.clone().filter(|_| wanted(&spec)) else { return Ok(None) };
        let schema = metadata.current_schema();
        let id = schema.field_id_by_name(&time).ok_or_else(|| missing(&time))?;
        let day = crate::spec::day_of(crate::spec::column(schema, &time)?);
        let files = self.catalog().live_files(&table, metadata.current_snapshot()).await?;
        let dated = |file: &LiveFile| {
            let data = file.entry.data_file();
            let bound = |bounds: &HashMap<i32, Datum>| bounds.get(&id).and_then(time_of);
            Dated {
                path: file.entry.file_path().to_owned(),
                bytes: file.entry.file_size_in_bytes(),
                sequence: file.entry.sequence_number().unwrap_or(0),
                time: bound(data.lower_bounds()).zip(bound(data.upper_bounds())),
            }
        };
        let mut files: Vec<Dated> = files.iter().map(dated).collect();
        files.sort_by_key(|file| file.sequence);
        Ok(Some((spec, day, files)))
    }

    async fn take_out(&self, files: Vec<&Dated>, term: Option<u64>) -> Result<usize> {
        let old: BTreeSet<String> = files.into_iter().map(|file| file.path.clone()).collect();
        let count = old.len();
        if count > 0 {
            let change = Change { remove: Remove::Files(old), term, ..Change::default() };
            self.catalog().commit(self.name(), &change).await?;
        }
        Ok(count)
    }
}

/// A file, and the first and the last time in it.
#[derive(Debug)]
struct Dated {
    path: String,
    bytes: u64,
    sequence: i64,
    time: Option<(i64, i64)>,
}

/// Days since 1970.
fn today(clock: &dyn Clock) -> i64 {
    clock.now_us().div_euclid(86_400_000_000)
}

/// Those whose rows are all from before `cut`. They must come in the order of their commits: with unique rows one stays while an
/// older one stays that may have older copies of its rows, or those would be seen again.
fn older(files: &[Dated], cut: i64, unique: bool) -> Vec<&Dated> {
    let mut old = Vec::new();
    let mut stays_from = i64::MAX;
    for file in files {
        if file.time.is_some_and(|(_, last)| last < cut && (!unique || last < stays_from)) {
            old.push(file);
        } else {
            stays_from = stays_from.min(file.time.map_or(i64::MIN, |(first, _)| first));
        }
    }
    old
}

/// Files that nothing names, and when that was seen first.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Orphans {
    pub since_us: BTreeMap<String, i64>,
}

impl Orphans {
    /// Given the files that are there and those that something names now: which to delete, because nothing has
    /// named them for `grace`. A write that is not published yet has that long.
    pub fn sweep(&mut self, there: &[String], named: &BTreeSet<String>, now_us: i64, grace: Duration) -> Vec<String> {
        let mut since = BTreeMap::new();
        let mut old = Vec::new();
        for key in there.iter().filter(|key| !named.contains(*key)) {
            let first = self.since_us.get(key).copied().unwrap_or(now_us);
            if now_us - first >= grace.as_micros() as i64 {
                old.push(key.clone());
            }
            since.insert(key.clone(), first);
        }
        self.since_us = since;
        old
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_newer_copy_stays_as_long_as_an_older_one() {
        let file = |path: &str, sequence, time| Dated { path: path.into(), bytes: 1, sequence, time: Some(time) };
        // A month, a correction of its first day, and a day of before.
        let files = [file("month", 1, (10, 40)), file("fix", 2, (10, 10)), file("before", 3, (5, 9))];
        let gone = |cut, unique| older(&files, cut, unique).iter().map(|file| &*file.path).collect::<Vec<_>>();
        assert_eq!(gone(20, false), ["fix", "before"]);
        assert_eq!(gone(20, true), ["before"]);
        assert_eq!(gone(41, true), ["month", "fix", "before"]);
    }

    #[test]
    fn only_what_was_an_orphan_for_long_goes() {
        let mut orphans = Orphans::default();
        let grace = Duration::from_micros(10);
        let there = |names: &[&str]| names.iter().map(|&name| name.to_owned()).collect::<Vec<_>>();
        let named = |names: &[&str]| there(names).into_iter().collect::<BTreeSet<_>>();
        assert!(orphans.sweep(&there(&["a", "b", "c"]), &named(&["a"]), 100, grace).is_empty());
        // `b` was published, and then replaced: it starts again.
        assert!(orphans.sweep(&there(&["a", "b", "c"]), &named(&["b"]), 105, grace).is_empty());
        assert_eq!(orphans.sweep(&there(&["a", "b", "c"]), &named(&[]), 111, grace), ["c"]);
        assert_eq!(orphans.sweep(&there(&["a", "b"]), &named(&[]), 115, grace), ["a"]);
        assert_eq!(orphans.since_us.keys().collect::<Vec<_>>(), ["a", "b"]);
    }
}
