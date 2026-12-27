//! Reading manifests. They never change, and every attempt of a commit needs those of the partitions
//! it touches, so the last ones stay in memory.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

use futures_util::{StreamExt, TryStreamExt, stream};
use iceberg::spec::{ManifestEntryRef, ManifestFile, SnapshotRef};
use iceberg::table::Table;
use ticklake_core::Result;

use crate::Catalog;
use crate::convert::ours;

pub(crate) const PARALLEL: usize = 16;
/// Entries that are kept, one for each data file.
const KEPT_ENTRIES: usize = 200_000;

pub(crate) type Entries = Arc<[ManifestEntryRef]>;
/// Its entries inherit the row ids of the list, which gives them when a table becomes version 3.
type Key = (String, Option<u64>);

/// The oldest go first, because commits read the newest again.
#[derive(Clone, Default)]
pub(crate) struct Cache(Arc<Mutex<Kept>>);

#[derive(Default)]
struct Kept {
    by_key: HashMap<Key, Entries>,
    order: VecDeque<Key>,
    entries: usize,
}

impl fmt::Debug for Cache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Cache")
    }
}

impl Cache {
    fn get(&self, key: &Key) -> Option<Entries> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).by_key.get(key).cloned()
    }

    fn keep(&self, key: Key, entries: &Entries, limit: usize) {
        let mut kept = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if entries.len() > limit || kept.by_key.insert(key.clone(), entries.clone()).is_some() {
            return;
        }
        kept.order.push_back(key);
        kept.entries += entries.len();
        while kept.entries > limit
            && let Some(oldest) = kept.order.pop_front()
        {
            kept.entries -= kept.by_key.remove(&oldest).map_or(0, |entries| entries.len());
        }
    }
}

impl Catalog {
    pub(crate) async fn manifests_of(&self, table: &Table, snapshot: &SnapshotRef) -> Result<Vec<ManifestFile>> {
        let list = table.manifest_list_reader(snapshot).load().await.map_err(ours)?;
        Ok(list.consume_entries().into_iter().collect())
    }

    /// Read manifests, several at once and in order.
    pub(crate) async fn read_manifests(
        &self,
        table: &Table,
        manifests: Vec<ManifestFile>,
    ) -> Result<Vec<(ManifestFile, Entries)>> {
        let read = manifests.into_iter().map(|manifest| async move {
            let key = (manifest.manifest_path.clone(), manifest.first_row_id);
            if let Some(entries) = self.cache.get(&key) {
                return Ok((manifest, entries));
            }
            let read = table.manifest_reader().read(&manifest).await.map_err(ours)?;
            let entries: Entries = read.into_parts().0.into();
            self.cache.keep(key, &entries, KEPT_ENTRIES);
            Ok((manifest, entries))
        });
        stream::iter(read).buffered(PARALLEL).try_collect().await
    }
}

#[cfg(test)]
mod tests {
    use iceberg::spec::{DataContentType, DataFileBuilder, DataFileFormat, ManifestEntry, ManifestStatus};

    use super::*;

    #[test]
    fn the_cache_is_bounded() {
        let mut file = DataFileBuilder::default();
        file.content(DataContentType::Data).file_format(DataFileFormat::Parquet).file_path("f".into());
        let file = file.record_count(1).file_size_in_bytes(1).build().unwrap();
        let entry = Arc::new(ManifestEntry::builder().status(ManifestStatus::Added).data_file(file).build());
        let of = |count| -> Entries { vec![entry.clone(); count].into() };
        let key = |name: &str| (name.to_owned(), None);
        let cache = Cache::default();
        for name in ["a", "b", "b", "c"] {
            cache.keep(key(name), &of(4), 10);
        }
        assert!(cache.get(&key("a")).is_none() && cache.get(&key("b")).is_some() && cache.get(&key("c")).is_some());
        cache.keep(key("huge"), &of(11), 10);
        assert!(cache.get(&key("huge")).is_none() && cache.get(&key("c")).is_some());
        assert!(cache.get(&("c".to_owned(), Some(0))).is_none());
    }
}
