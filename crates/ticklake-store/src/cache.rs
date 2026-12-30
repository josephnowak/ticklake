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
use futures_util::stream::BoxStream;
use sha2::{Digest, Sha256};
use ticklake_core::Result;

use crate::{Condition, ETag, Object, ObjectMeta, ObjectStore, SharedStore, Uploads, hex};

const BLOCK: u64 = 1 << 20;
/// Blocks that are asked for in one request.
const TOGETHER: u64 = 64;
/// The number of the block that is a whole object.
const WHOLE: u64 = u64::MAX;
/// All files are in this directory, below the one that the user names. It changes with the format of the files.
const OWN: &str = "ticklake-cache-1";

#[derive(Clone, Debug)]
pub struct CacheLimits {
    pub memory_bytes: u64,
    /// Where to keep more, and how much.
    pub disk: Option<(PathBuf, u64)>,
}

type BlockId = (Arc<str>, u64);

/// Bytes of an object, and what the store calls their version if they are all of it.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Block {
    data: Bytes,
    etag: Option<ETag>,
}

impl Block {
    fn part(data: Bytes) -> Self {
        Self { data, etag: None }
    }

    /// As a file: a checksum, the length of the tag, the tag, and the data.
    fn to_file(&self) -> Vec<u8> {
        let tag = self.etag.as_ref().map_or("", |tag| &tag.0);
        let mut whole = vec![0; 32];
        whole.extend((tag.len() as u32).to_le_bytes());
        whole.extend(tag.as_bytes());
        whole.extend_from_slice(&self.data);
        let sum = Sha256::digest(&whole[32..]);
        whole[..32].copy_from_slice(&sum);
        whole
    }

    fn of_file(file: Vec<u8>) -> Option<Self> {
        let file = Bytes::from(file);
        let (sum, rest) = file.split_at_checked(32)?;
        if Sha256::digest(rest).as_slice() != sum {
            return None;
        }
        let (length, rest) = rest.split_first_chunk::<4>()?;
        let (tag, data) = rest.split_at_checked(u32::from_le_bytes(*length) as usize)?;
        let etag = if tag.is_empty() { None } else { Some(ETag(std::str::from_utf8(tag).ok()?.into())) };
        Some(Self { data: file.slice_ref(data), etag })
    }
}

#[derive(Debug, Default)]
struct Memory {
    blocks: HashMap<BlockId, (Block, u64)>,
    /// The blocks by when they were used last.
    order: BTreeMap<u64, BlockId>,
    next: u64,
    bytes: u64,
}

impl Memory {
    fn get(&mut self, id: &BlockId) -> Option<Block> {
        let (data, used) = self.blocks.get_mut(id)?;
        self.order.remove(used);
        *used = self.next;
        self.order.insert(self.next, id.clone());
        self.next += 1;
        Some(data.clone())
    }

    fn put(&mut self, id: BlockId, block: &Block, limit: u64) {
        let size = block.data.len() as u64;
        if size > limit || self.blocks.contains_key(&id) {
            return;
        }
        self.bytes += size;
        self.order.insert(self.next, id.clone());
        // A copy: a slice would keep the whole answer that it is of.
        let own = Block { data: Bytes::copy_from_slice(&block.data), etag: block.etag.clone() };
        self.blocks.insert(id, (own, self.next));
        self.next += 1;
        while self.bytes > limit {
            let Some((_, oldest)) = self.order.pop_first() else { return };
            if let Some((block, _)) = self.blocks.remove(&oldest) {
                self.bytes -= block.data.len() as u64;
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
    /// Which store it is. Processes with other stores can share the directory.
    name: String,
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
    /// `name` is the URL of the store.
    pub fn new(inner: SharedStore, name: &str, limits: CacheLimits) -> Self {
        Self {
            inner,
            name: name.trim_end_matches('/').into(),
            limits,
            memory: Mutex::default(),
            written: AtomicU64::new(0),
            hits: Default::default(),
        }
    }

    pub fn stats(&self) -> CacheStats {
        let [memory, disk, missed] = [0, 1, 2].map(|at: usize| self.hits[at].load(Relaxed));
        CacheStats { memory, disk, missed }
    }

    fn path(&self, id: &BlockId) -> Option<PathBuf> {
        let (root, _) = self.limits.disk.as_ref()?;
        let name = hex(&Sha256::digest(format!("{}\n{}\n{}", self.name, id.0, id.1).as_bytes()));
        Some(root.join(OWN).join(&name[..2]).join(name))
    }

    async fn read_disk(&self, id: &BlockId) -> Option<Block> {
        let path = self.path(id)?;
        let read = tokio::task::spawn_blocking(move || {
            let Some(block) = Block::of_file(fs::read(&path).ok()?) else {
                let _ = fs::remove_file(&path);
                return None;
            };
            // When it was used last decides who goes first.
            let _ = fs::File::open(&path).and_then(|file| file.set_modified(std::time::SystemTime::now()));
            Some(block)
        });
        read.await.ok().flatten()
    }

    async fn write_disk(&self, id: &BlockId, block: &Block) {
        let (Some(path), Some((root, limit))) = (self.path(id), self.limits.disk.clone()) else { return };
        let whole = block.to_file();
        let size = whole.len() as u64;
        if size > limit {
            return;
        }
        // Now and then somebody has to look how much there is.
        let written = self.written.fetch_add(size, Relaxed) + size;
        let clean = written >= limit / 10;
        if clean {
            self.written.store(0, Relaxed);
        }
        let kept = tokio::task::spawn_blocking(move || {
            let directory = path.parent()?;
            fs::create_dir_all(directory).ok()?;
            // Aside and then renamed, so that nobody reads a part.
            let aside = path.with_extension(crate::random_id().ok()?);
            if fs::write(&aside, whole).and_then(|()| fs::rename(&aside, &path)).is_err() {
                let _ = fs::remove_file(&aside);
            }
            if clean { evict(&root.join(OWN), limit) } else { Some(()) }
        });
        let _ = kept.await; // a full disk only makes it slower
    }

    async fn block(&self, id: &BlockId) -> Option<Block> {
        if let Some(data) = self.memory.lock().unwrap_or_else(PoisonError::into_inner).get(id) {
            self.hits[0].fetch_add(1, Relaxed);
            return Some(data);
        }
        let data = self.read_disk(id).await?;
        self.hits[1].fetch_add(1, Relaxed);
        self.remember(id.clone(), &data);
        Some(data)
    }

    fn remember(&self, id: BlockId, block: &Block) {
        self.memory.lock().unwrap_or_else(PoisonError::into_inner).put(id, block, self.limits.memory_bytes);
    }

    /// Something that the store had to give.
    async fn keep(&self, id: BlockId, block: &Block) {
        self.hits[2].fetch_add(1, Relaxed);
        self.remember(id.clone(), block);
        self.write_disk(&id, block).await;
    }

    /// Take blocks from the store, neighbours in one request, and keep them. There are fewer if the object ends before.
    async fn fetch(&self, key: &Arc<str>, first: u64, last: u64) -> Result<Vec<Bytes>> {
        let data = self.inner.get_range(key, first * BLOCK..(last + 1).saturating_mul(BLOCK)).await?;
        let mut blocks = Vec::new();
        for start in (0..data.len()).step_by(BLOCK as usize) {
            let block = Block::part(data.slice(start..data.len().min(start + BLOCK as usize)));
            self.keep((key.clone(), first + blocks.len() as u64), &block).await;
            blocks.push(block.data);
        }
        Ok(blocks)
    }
}

/// Whether a file is a block, or a part of one that a process left behind when it died.
fn is_own(name: &str) -> bool {
    let is_hex = |text: &str| text.bytes().all(|byte| byte.is_ascii_hexdigit());
    let (name, aside) = name.split_once('.').unwrap_or((name, "0"));
    name.len() == 64 && is_hex(name) && !aside.is_empty() && is_hex(aside)
}

/// Delete what was used the longest ago, until there is some room.
fn evict(root: &std::path::Path, limit: u64) -> Option<()> {
    let mut files = Vec::new();
    for directory in fs::read_dir(root).ok()?.flatten() {
        for file in fs::read_dir(directory.path()).into_iter().flatten().flatten() {
            if file.file_name().to_str().is_some_and(is_own)
                && let Ok(meta) = file.metadata()
                && meta.is_file()
                && let Ok(used) = meta.modified()
            {
                files.push((used, meta.len(), file.path()));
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
        let id = (Arc::from(key), WHOLE);
        if let Some(Block { data, etag: Some(etag) }) = self.block(&id).await {
            return Ok(Object { meta: ObjectMeta { key: key.into(), size: data.len() as u64, etag }, data });
        }
        let found = self.inner.get(key).await?;
        self.keep(id, &Block { data: found.data.clone(), etag: Some(found.meta.etag.clone()) }).await;
        Ok(found)
    }

    async fn get_range(&self, key: &str, range: Range<u64>) -> Result<Bytes> {
        if !is_constant(key) || range.is_empty() {
            return self.inner.get_range(key, range).await;
        }
        let key: Arc<str> = key.into();
        let (first, last) = (range.start / BLOCK, (range.end - 1) / BLOCK);
        let mut blocks: Vec<Bytes> = Vec::new();
        let mut number = first;
        // The range may go far beyond the end, which is where a block is not full.
        let is_over = |blocks: &[Bytes]| blocks.last().is_some_and(|block| (block.len() as u64) < BLOCK);
        while number <= last && !is_over(&blocks) {
            if let Some(block) = self.block(&(key.clone(), number)).await {
                blocks.push(block.data);
                number += 1;
                continue;
            }
            // This one and those after it that are missing too.
            let (mut end, mut next) = (number, None);
            while end < last && end - number + 1 < TOGETHER && next.is_none() {
                next = self.block(&(key.clone(), end + 1)).await;
                end += u64::from(next.is_none());
            }
            let fetched = self.fetch(&key, number, end).await?;
            let is_all = fetched.len() as u64 == end - number + 1;
            blocks.extend(fetched);
            if !is_all {
                break;
            }
            number = end + 1;
            if let Some(next) = next {
                blocks.push(next.data);
                number += 1;
            }
        }
        let blocks = blocks.into_iter().enumerate().map(|(at, block)| {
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

    async fn put_stream(&self, key: &str, parts: BoxStream<'static, Result<Bytes>>) -> Result<ObjectMeta> {
        self.inner.put_stream(key, parts).await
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
            CachedStore::new(Arc::new(memory.clone()), "s3://lake/", CacheLimits { memory_bytes, disk })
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
        for range in [0..u64::MAX, 5..u64::MAX, 2 * BLOCK..u64::MAX, 100 * BLOCK..u64::MAX, u64::MAX - 1..u64::MAX] {
            let from = data.len().min(range.start as usize);
            assert_eq!(store.get_range("t/data/a.parquet", range).await.unwrap(), data.slice(from..));
        }
        // The version is what the store said.
        let first = store.get("t/data/a.parquet").await.unwrap();
        assert_eq!(first.data, data);
        assert_eq!(store.get("t/data/a.parquet").await.unwrap(), first);
        assert_eq!(open(0).get("t/data/a.parquet").await.unwrap(), first);

        // Another process finds them on the disk, also when the store does not answer.
        memory.inject(FaultRule { times: None, ..FaultRule::new(FaultKind::Error, Op::GetRange) }).unwrap();
        let other = open(0);
        assert_eq!(other.get_range("t/data/a.parquet", 5..BLOCK + 5).await.unwrap(), data.slice(5..BLOCK as usize + 5));
        assert_eq!(other.stats(), CacheStats { memory: 0, disk: 2, missed: 0 });
        // A damaged block is none.
        for directory in fs::read_dir(root.join(OWN)).unwrap().flatten() {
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
        let store = CachedStore::new(Arc::new(memory.clone()), "s3://lake/", CacheLimits { memory_bytes: 0, disk });
        for name in 0..6 {
            let key = format!("t/data/{name}.parquet");
            memory.put(&key, vec![name; BLOCK as usize].into(), Condition::Always).await.unwrap();
            store.get_range(&key, 0..BLOCK).await.unwrap();
        }
        assert!(others.iter().all(|path| path.exists()), "files of somebody else are gone");
        let directories = fs::read_dir(root.join(OWN)).unwrap().flatten();
        let count: usize = directories.map(|directory| fs::read_dir(directory.path()).unwrap().count()).sum();
        assert!((1..=2).contains(&count), "{count}");
        // Another store with the same names has other blocks.
        let other = MemoryStore::new();
        other.put("t/data/5.parquet", "other".into(), Condition::Always).await.unwrap();
        let limits = CacheLimits { memory_bytes: 0, disk: Some((root.clone(), 2 * BLOCK)) };
        let other = CachedStore::new(Arc::new(other), "s3://other", limits);
        assert_eq!(other.get_range("t/data/5.parquet", 0..BLOCK).await.unwrap(), "other");
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn what_changes_is_never_kept() {
        let memory = MemoryStore::new();
        let store = CachedStore::new(Arc::new(memory), "s3://lake", CacheLimits { memory_bytes: 1 << 20, disk: None });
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
            memory.put(id(number), &Block::part(vec![0; 10].into()), 30);
        }
        assert!(memory.get(&id(0)).is_some());
        memory.put(id(3), &Block::part(vec![0; 10].into()), 30);
        assert!(memory.get(&id(1)).is_none() && memory.get(&id(0)).is_some() && memory.bytes == 30);
        memory.put(id(4), &Block::part(vec![0; 99].into()), 30);
        assert!(memory.get(&id(4)).is_none());
    }
}
