//! A cache of what never changes, in memory and optionally on a disk: data files and the manifests of Iceberg.
//!
//! Objects are kept in blocks, by their key. A file on disk has a checksum, and a damaged one is a miss. Several processes
//! of a machine can share the directory. Other objects, such as leases and manifests of nodes, always come from the store.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use sha2::{Digest, Sha256};
use ticklake_core::Result;

use crate::{Condition, Object, ObjectMeta, ObjectStore, SharedStore, Uploads, hex};

const BLOCK: u64 = 1 << 20;

#[derive(Clone, Debug)]
pub struct CacheLimits {
    pub memory_bytes: u64,
    /// Where to keep more, and how much.
    pub disk: Option<(PathBuf, u64)>,
}

type BlockId = (Arc<str>, u64);

#[derive(Debug, Default)]
struct Memory {
    blocks: HashMap<BlockId, (Bytes, u64)>,
    /// The blocks by when they were used last.
    order: BTreeMap<u64, BlockId>,
    next: u64,
    bytes: u64,
}

impl Memory {
    fn get(&mut self, id: &BlockId) -> Option<Bytes> {
        let (data, used) = self.blocks.get_mut(id)?;
        self.order.remove(used);
        *used = self.next;
        self.order.insert(self.next, id.clone());
        self.next += 1;
        Some(data.clone())
    }

    fn put(&mut self, id: BlockId, data: Bytes, limit: u64) {
        if data.len() as u64 > limit || self.blocks.contains_key(&id) {
            return;
        }
        self.bytes += data.len() as u64;
        self.order.insert(self.next, id.clone());
        // A copy: a slice would keep the whole answer that it is of.
        self.blocks.insert(id, (Bytes::copy_from_slice(&data), self.next));
        self.next += 1;
        while self.bytes > limit {
            let Some((_, oldest)) = self.order.pop_first() else { return };
            if let Some((data, _)) = self.blocks.remove(&oldest) {
                self.bytes -= data.len() as u64;
            }
        }
    }
}

/// How often a block was there.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CacheStats {
    pub memory: u64,
    pub disk: u64,
    pub missed: u64,
}

#[derive(Debug)]
pub struct CachedStore {
    inner: SharedStore,
    limits: CacheLimits,
    memory: Mutex<Memory>,
    written: AtomicU64,
    hits: [AtomicU64; 3],
}

/// Whether an object of this name never changes. These have random names. `v1.metadata.json` does not: a table that is
/// dropped and created again has another one.
fn is_constant(key: &str) -> bool {
    let name = key.rsplit('/').next().unwrap_or(key);
    (key.contains("/data/") && name.ends_with(".parquet")) || (key.contains("/metadata/") && name.ends_with(".avro"))
}

impl CachedStore {
    pub fn new(inner: SharedStore, limits: CacheLimits) -> Self {
        Self { inner, limits, memory: Mutex::default(), written: AtomicU64::new(0), hits: Default::default() }
    }

    pub fn stats(&self) -> CacheStats {
        let [memory, disk, missed] = [0, 1, 2].map(|at: usize| self.hits[at].load(Relaxed));
        CacheStats { memory, disk, missed }
    }

    fn path(&self, id: &BlockId) -> Option<PathBuf> {
        let (root, _) = self.limits.disk.as_ref()?;
        let name = hex(&Sha256::digest(format!("{}\n{}", id.0, id.1).as_bytes()));
        Some(root.join(&name[..2]).join(name))
    }

    async fn read_disk(&self, id: &BlockId) -> Option<Bytes> {
        let path = self.path(id)?;
        let read = tokio::task::spawn_blocking(move || {
            let data = fs::read(&path).ok()?;
            let (sum, data) = data.split_at_checked(32)?;
            if Sha256::digest(data).as_slice() != sum {
                let _ = fs::remove_file(&path);
                return None;
            }
            // When it was used last decides who goes first.
            let _ = fs::File::open(&path).and_then(|file| file.set_modified(std::time::SystemTime::now()));
            Some(Bytes::copy_from_slice(data))
        });
        read.await.ok().flatten()
    }

    async fn write_disk(&self, id: &BlockId, data: Bytes) {
        let (Some(path), Some((root, limit))) = (self.path(id), self.limits.disk.clone()) else { return };
        // Now and then somebody has to look how much there is.
        let written = self.written.fetch_add(data.len() as u64, Relaxed) + data.len() as u64;
        let clean = written >= limit / 10;
        if clean {
            self.written.store(0, Relaxed);
        }
        let kept = tokio::task::spawn_blocking(move || {
            let directory = path.parent()?;
            fs::create_dir_all(directory).ok()?;
            // Aside and then renamed, so that nobody reads a part.
            let aside = path.with_extension(crate::random_id().ok()?);
            let mut whole = Sha256::digest(&data).to_vec();
            whole.extend_from_slice(&data);
            fs::write(&aside, whole).ok()?;
            fs::rename(&aside, &path).ok()?;
            if clean { evict(&root, limit) } else { Some(()) }
        });
        let _ = kept.await; // a full disk only makes it slower
    }

    async fn block(&self, id: &BlockId) -> Option<Bytes> {
        if let Some(data) = self.memory.lock().unwrap_or_else(PoisonError::into_inner).get(id) {
            self.hits[0].fetch_add(1, Relaxed);
            return Some(data);
        }
        let data = self.read_disk(id).await?;
        self.hits[1].fetch_add(1, Relaxed);
        self.remember(id.clone(), &data);
        Some(data)
    }

    fn remember(&self, id: BlockId, data: &Bytes) {
        self.memory.lock().unwrap_or_else(PoisonError::into_inner).put(id, data.clone(), self.limits.memory_bytes);
    }

    /// Take blocks from the store, neighbours in one request, and keep them.
    async fn fetch(&self, key: &Arc<str>, first: u64, last: u64) -> Result<Vec<Bytes>> {
        let data = self.inner.get_range(key, first * BLOCK..(last + 1) * BLOCK).await?;
        let mut blocks = Vec::new();
        for number in first..=last {
            let start = data.len().min(((number - first) * BLOCK) as usize);
            let block = data.slice(start..data.len().min(start + BLOCK as usize));
            self.hits[2].fetch_add(1, Relaxed);
            let id = (key.clone(), number);
            self.remember(id.clone(), &block);
            self.write_disk(&id, block.clone()).await;
            blocks.push(block);
        }
        Ok(blocks)
    }
}

/// Delete what was used the longest ago, until there is some room.
fn evict(root: &std::path::Path, limit: u64) -> Option<()> {
    let mut files = Vec::new();
    for directory in fs::read_dir(root).ok()?.flatten() {
        for file in fs::read_dir(directory.path()).into_iter().flatten().flatten() {
            if let Ok(meta) = file.metadata() {
                files.push((meta.modified().ok()?, meta.len(), file.path()));
            }
        }
    }
    let mut total: u64 = files.iter().map(|file| file.1).sum();
    files.sort();
    for (_, size, path) in files {
        if total <= limit / 10 * 9 {
            break;
        }
        if fs::remove_file(path).is_ok() {
            total -= size;
        }
    }
    Some(())
}

#[async_trait]
impl ObjectStore for CachedStore {
    async fn get(&self, key: &str) -> Result<Object> {
        // Its size is not known, so a whole object is one block of its own.
        if !is_constant(key) {
            return self.inner.get(key).await;
        }
        let id = (Arc::from(key), u64::MAX);
        if let Some(data) = self.block(&id).await {
            let etag = crate::ETag::of(&data);
            return Ok(Object { meta: ObjectMeta { key: key.into(), size: data.len() as u64, etag }, data });
        }
        let found = self.inner.get(key).await?;
        self.hits[2].fetch_add(1, Relaxed);
        self.remember(id.clone(), &found.data);
        self.write_disk(&id, found.data.clone()).await;
        Ok(found)
    }

    async fn get_range(&self, key: &str, range: Range<u64>) -> Result<Bytes> {
        if !is_constant(key) || range.is_empty() {
            return self.inner.get_range(key, range).await;
        }
        let key: Arc<str> = key.into();
        let (first, last) = (range.start / BLOCK, (range.end - 1) / BLOCK);
        let mut parts: Vec<Option<Bytes>> = Vec::new();
        for number in first..=last {
            parts.push(self.block(&(key.clone(), number)).await);
        }
        let mut at = 0;
        while at < parts.len() {
            if parts[at].is_some() {
                at += 1;
                continue;
            }
            let end = (at..parts.len()).find(|&other| parts[other].is_some()).unwrap_or(parts.len());
            let fetched = self.fetch(&key, first + at as u64, first + end as u64 - 1).await?;
            for (part, block) in parts[at..end].iter_mut().zip(fetched) {
                *part = Some(block);
            }
            at = end;
        }
        let blocks = parts.into_iter().flatten().enumerate().map(|(at, block)| {
            let start = (first + at as u64) * BLOCK;
            let from = range.start.saturating_sub(start).min(block.len() as u64);
            let to = (range.end - start).min(block.len() as u64);
            block.slice(from as usize..to.max(from) as usize)
        });
        let blocks: Vec<Bytes> = blocks.collect();
        if let [one] = blocks.as_slice() {
            return Ok(one.clone());
        }
        let mut whole = BytesMut::with_capacity(blocks.iter().map(Bytes::len).sum());
        blocks.iter().for_each(|block| whole.extend_from_slice(block));
        Ok(whole.freeze())
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta> {
        self.inner.head(key).await
    }

    async fn put(&self, key: &str, data: Bytes, condition: Condition) -> Result<ObjectMeta> {
        self.inner.put(key, data, condition).await
    }

    async fn put_parts(&self, key: &str, parts: Vec<Bytes>) -> Result<ObjectMeta> {
        self.inner.put_parts(key, parts).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }

    async fn delete(&self, key: &str) -> Result<()> {
        self.inner.delete(key).await
    }

    fn uploads(&self) -> Option<&dyn Uploads> {
        self.inner.uploads()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{FaultKind, FaultRule, MemoryStore, Op};

    #[tokio::test]
    async fn blocks_come_from_the_cache_and_are_right() {
        let memory = MemoryStore::new();
        let data: Bytes = (0..5 * BLOCK as u32 / 2).map(|at| (at % 251) as u8).collect::<Vec<_>>().into();
        memory.put("t/data/a.parquet", data.clone(), Condition::Always).await.unwrap();
        let root = std::env::temp_dir().join(crate::random_id().unwrap());
        let open = |memory_bytes| {
            let disk = Some((root.clone(), 100 * BLOCK));
            CachedStore::new(Arc::new(memory.clone()), CacheLimits { memory_bytes, disk })
        };
        let store = open(10 * BLOCK);
        let mut rng = ticklake_core::Rng::new(1);
        for _ in 0..200 {
            let (a, b) = (rng.below(data.len() as u64 + 10), rng.below(data.len() as u64 + 10));
            let found = store.get_range("t/data/a.parquet", a.min(b)..a.max(b)).await.unwrap();
            let (from, to) = ((a.min(b) as usize).min(data.len()), (a.max(b) as usize).min(data.len()));
            assert_eq!(found, data.slice(from..to));
        }
        assert_eq!(store.stats().missed, 3, "each block once");
        assert_eq!(store.get("t/data/a.parquet").await.unwrap().data, data);

        // Another process finds them on the disk, also when the store does not answer.
        memory.inject(FaultRule { times: None, ..FaultRule::new(FaultKind::Error, Op::GetRange) }).unwrap();
        let other = open(0);
        assert_eq!(other.get_range("t/data/a.parquet", 5..BLOCK + 5).await.unwrap(), data.slice(5..BLOCK as usize + 5));
        assert_eq!(other.stats(), CacheStats { memory: 0, disk: 2, missed: 0 });
        // A damaged block is none.
        for directory in fs::read_dir(&root).unwrap().flatten() {
            for file in fs::read_dir(directory.path()).unwrap().flatten() {
                let mut damaged = fs::read(file.path()).unwrap();
                *damaged.last_mut().unwrap() ^= 1;
                fs::write(file.path(), damaged).unwrap();
            }
        }
        assert!(other.get_range("t/data/a.parquet", 0..5).await.is_err());
        fs::remove_dir_all(root).unwrap();
    }

    /// The directory may be one that somebody uses for other things, too.
    #[tokio::test]
    async fn only_its_own_files_are_deleted() {
        let memory = MemoryStore::new();
        let root = std::env::temp_dir().join(crate::random_id().unwrap());
        fs::create_dir_all(root.join("photos")).unwrap();
        fs::create_dir_all(root.join("ab")).unwrap();
        let others = [root.join("photos/cat.jpg"), root.join("ab/notes.txt")];
        others.iter().for_each(|path| fs::write(path, vec![1; 3 * BLOCK as usize]).unwrap());
        let disk = Some((root.clone(), 2 * BLOCK));
        let store = CachedStore::new(Arc::new(memory.clone()), CacheLimits { memory_bytes: 0, disk });
        for name in 0..6 {
            let key = format!("t/data/{name}.parquet");
            memory.put(&key, vec![name; BLOCK as usize].into(), Condition::Always).await.unwrap();
            store.get_range(&key, 0..BLOCK).await.unwrap();
        }
        assert!(others.iter().all(|path| path.exists()), "files of somebody else are gone");
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn what_changes_is_never_kept() {
        let memory = MemoryStore::new();
        let store = CachedStore::new(Arc::new(memory), CacheLimits { memory_bytes: 1 << 20, disk: None });
        for key in ["scheduler/lease.json", "t/metadata/v1.metadata.json", "nodes/manifests/a/b.json"] {
            for text in ["one", "two"] {
                store.put(key, text.into(), Condition::Always).await.unwrap();
                assert_eq!(store.get(key).await.unwrap().data, text);
                assert_eq!(store.get_range(key, 0..3).await.unwrap(), text);
            }
        }
        assert_eq!(store.stats(), CacheStats::default());
    }

    #[test]
    fn memory_keeps_what_was_used_last() {
        let mut memory = Memory::default();
        let id = |number| -> BlockId { ("a".into(), number) };
        for number in 0..3 {
            memory.put(id(number), Bytes::from(vec![0; 10]), 30);
        }
        assert!(memory.get(&id(0)).is_some());
        memory.put(id(3), Bytes::from(vec![0; 10]), 30);
        assert!(memory.get(&id(1)).is_none() && memory.get(&id(0)).is_some() && memory.bytes == 30);
        memory.put(id(4), Bytes::from(vec![0; 99]), 30);
        assert!(memory.get(&id(4)).is_none());
    }
}
