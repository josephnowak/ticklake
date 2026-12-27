//! A directory as an object store, for one machine: development, tests, a single embedded node.
//!
//! Writers hold a file lock, so the check of a condition and the write are one step among threads
//! and processes. A new version is written aside, synced and renamed over the old one, so readers
//! need no lock and a crash leaves either version whole.

use std::fs::{self, File};
use std::io::{self, ErrorKind, Read, Seek, SeekFrom, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use ticklake_core::{Error, Result};

use crate::{
    Condition, ETag, MIN_PART_BYTES, Object, ObjectMeta, ObjectStore, Upload, Uploads, check_key, check_parts,
    check_prefix, check_range, random_id,
};

/// Not a valid first segment of a key: it holds the lock, the new versions and the uploads.
const RESERVED: &str = ".ticklake-tmp";

#[derive(Debug)]
struct Root {
    path: PathBuf,
    min_part: usize,
}

/// Clones share the directory.
#[derive(Clone, Debug)]
pub struct LocalStore(Arc<Root>);

impl LocalStore {
    pub fn open(root: impl AsRef<Path>) -> Result<Self> {
        Self::with_min_part(root.as_ref(), MIN_PART_BYTES)
    }

    /// As `open`, with multipart parts of any size, so that tests stay small.
    pub fn open_with_small_parts(root: impl AsRef<Path>) -> Result<Self> {
        Self::with_min_part(root.as_ref(), 1)
    }

    fn with_min_part(root: &Path, min_part: usize) -> Result<Self> {
        fs::create_dir_all(root.join(RESERVED).join("uploads")).map_err(failed)?;
        // On Windows this is the extended form, which has no limit of 260 characters.
        Ok(Self(Arc::new(Root { path: root.canonicalize().map_err(failed)?, min_part })))
    }

    pub fn root(&self) -> &Path {
        &self.0.path
    }

    async fn run<T: Send + 'static>(&self, work: impl FnOnce(&Root) -> Result<T> + Send + 'static) -> Result<T> {
        let root = self.0.clone();
        let done = tokio::task::spawn_blocking(move || work(&root)).await;
        done.map_err(|error| Error::UnknownOutcome(format!("a local store call stopped: {error}")))?
    }
}

fn failed(error: io::Error) -> Error {
    Error::Storage(format!("local store: {error}"))
}

impl Root {
    fn path_of(&self, key: &str) -> Result<PathBuf> {
        check_key(key)?;
        if key.split('/').next() == Some(RESERVED) {
            return Err(Error::invalid(format!("{RESERVED} is reserved by the local store")));
        }
        let mut path = self.path.clone();
        path.extend(key.split('/'));
        Ok(path)
    }

    fn open(&self, key: &str) -> Result<(File, u64)> {
        let path = self.path_of(key)?;
        let missing = || Error::NotFound(key.into());
        // Another key may have this one as a directory: that is no object.
        let file = match File::open(&path) {
            Ok(file) => file,
            Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) || path.is_dir() => {
                return Err(missing());
            }
            Err(error) => return Err(failed(error)),
        };
        let about = file.metadata().map_err(failed)?;
        if about.is_file() { Ok((file, about.len())) } else { Err(missing()) }
    }

    fn read(&self, key: &str) -> Result<Object> {
        let (mut file, size) = self.open(key)?;
        let mut data = Vec::with_capacity(usize::try_from(size).unwrap_or(0));
        file.read_to_end(&mut data).map_err(failed)?;
        let meta = ObjectMeta { key: key.into(), size: data.len() as u64, etag: ETag::of(&data) };
        Ok(Object { data: data.into(), meta })
    }

    fn read_range(&self, key: &str, range: &Range<u64>) -> Result<Bytes> {
        let (mut file, size) = self.open(key)?;
        let (start, end) = (range.start.min(size), range.end.min(size));
        file.seek(SeekFrom::Start(start)).map_err(failed)?;
        let mut data = Vec::new();
        file.take(end - start).read_to_end(&mut data).map_err(failed)?;
        Ok(data.into())
    }

    /// The lock ends when the file is dropped, also when the process dies.
    fn lock(&self) -> Result<File> {
        let path = self.path.join(RESERVED).join("lock");
        let file = File::options().create(true).truncate(false).write(true).open(path).map_err(failed)?;
        file.lock().map_err(failed)?;
        Ok(file)
    }

    fn write(&self, key: &str, parts: &[Bytes], condition: &Condition) -> Result<ObjectMeta> {
        let path = self.path_of(key)?;
        let _lock = self.lock()?;
        let holds = match condition {
            Condition::Always => true,
            Condition::Absent => match self.open(key) {
                Ok(_) => false,
                Err(Error::NotFound(_)) => true,
                Err(error) => return Err(error),
            },
            Condition::Match(etag) => match self.read(key) {
                Ok(found) => found.meta.etag == *etag,
                Err(Error::NotFound(_)) => false,
                Err(error) => return Err(error),
            },
        };
        if !holds {
            return Err(Error::PreconditionFailed(key.into()));
        }
        let aside = self.path.join(RESERVED).join(random_id()?);
        if let Err(error) = install(&aside, &path, parts) {
            let _ = fs::remove_file(&aside);
            return Err(Error::UnknownOutcome(format!("local write of {key:?}: {error}")));
        }
        let etag = match parts {
            [one] => ETag::of(one),
            many => ETag::of(&many.concat()), // ETags of local objects follow their bytes
        };
        Ok(ObjectMeta { key: key.into(), size: parts.iter().map(|part| part.len() as u64).sum(), etag })
    }

    fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        let mut keys = Vec::new();
        let mut directories = vec![(self.path.clone(), String::new())];
        while let Some((directory, base)) = directories.pop() {
            let entries = match fs::read_dir(&directory) {
                Ok(entries) => entries,
                Err(error) if error.kind() == ErrorKind::NotFound => continue, // removed meanwhile
                Err(error) => return Err(failed(error)),
            };
            for entry in entries {
                let entry = entry.map_err(failed)?;
                let Ok(name) = entry.file_name().into_string() else { continue }; // not one of ours
                if base.is_empty() && name == RESERVED {
                    continue;
                }
                let key = format!("{base}{name}");
                if !entry.file_type().map_err(failed)?.is_dir() {
                    if key.starts_with(prefix) {
                        keys.push(key);
                    }
                    continue;
                }
                let inside = format!("{key}/");
                if prefix.starts_with(&inside) || inside.starts_with(prefix) {
                    directories.push((entry.path(), inside));
                }
            }
        }
        keys.sort_unstable();
        let found = keys.iter().map(|key| self.read(key).map(|object| object.meta));
        found.filter(|meta| !matches!(meta, Err(Error::NotFound(_)))).collect() // deleted meanwhile
    }

    fn delete(&self, key: &str) -> Result<()> {
        let path = self.path_of(key)?;
        let _lock = self.lock()?;
        match fs::remove_file(&path) {
            Ok(()) => {}
            Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) || path.is_dir() => {
                return Ok(());
            }
            Err(error) => return Err(Error::UnknownOutcome(format!("local delete of {key:?}: {error}"))),
        }
        for parent in path.ancestors().skip(1).take_while(|parent| *parent != self.path) {
            if fs::remove_dir(parent).is_err() {
                break; // not empty
            }
        }
        Ok(())
    }

    fn uploads(&self) -> PathBuf {
        self.path.join(RESERVED).join("uploads")
    }

    /// An upload is a file that names its key. Its bytes go straight to the new version, aside.
    fn put_parts(&self, key: &str, parts: &[Bytes]) -> Result<ObjectMeta> {
        self.path_of(key)?;
        check_parts(parts, self.min_part)?;
        let mark = self.uploads().join(random_id()?);
        fs::write(&mark, key).map_err(failed)?;
        let done = self.write(key, parts, &Condition::Always);
        let _ = fs::remove_file(&mark);
        done
    }

    fn list_uploads(&self, prefix: &str) -> Result<Vec<Upload>> {
        let mut found = Vec::new();
        for entry in fs::read_dir(self.uploads()).map_err(failed)? {
            let entry = entry.map_err(failed)?;
            let (Ok(key), Ok(id)) = (fs::read_to_string(entry.path()), entry.file_name().into_string()) else {
                continue; // it ended meanwhile
            };
            if key.starts_with(prefix) {
                found.push(Upload { key, id });
            }
        }
        found.sort_unstable();
        Ok(found)
    }
}

fn install(aside: &Path, path: &Path, parts: &[Bytes]) -> io::Result<()> {
    let mut file = File::create(aside)?;
    for part in parts {
        file.write_all(part)?;
    }
    file.sync_all()?;
    drop(file);
    let parent = path.parent().unwrap_or(path);
    fs::create_dir_all(parent)?;
    fs::rename(aside, path)?;
    // The rename itself is durable once the directory is. Windows has no such call.
    #[cfg(unix)]
    File::open(parent)?.sync_all()?;
    Ok(())
}

#[async_trait]
impl ObjectStore for LocalStore {
    async fn get(&self, key: &str) -> Result<Object> {
        let key = key.to_owned();
        self.run(move |root| root.read(&key)).await
    }

    async fn get_range(&self, key: &str, range: Range<u64>) -> Result<Bytes> {
        check_range(&range)?;
        let key = key.to_owned();
        self.run(move |root| root.read_range(&key, &range)).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta> {
        Ok(self.get(key).await?.meta)
    }

    async fn put(&self, key: &str, data: Bytes, condition: Condition) -> Result<ObjectMeta> {
        let key = key.to_owned();
        self.run(move |root| root.write(&key, &[data], &condition)).await
    }

    async fn put_parts(&self, key: &str, parts: Vec<Bytes>) -> Result<ObjectMeta> {
        let key = key.to_owned();
        self.run(move |root| root.put_parts(&key, &parts)).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        check_prefix(prefix)?;
        let prefix = prefix.to_owned();
        self.run(move |root| root.list(&prefix)).await
    }

    async fn delete(&self, key: &str) -> Result<()> {
        let key = key.to_owned();
        self.run(move |root| root.delete(&key)).await
    }

    fn uploads(&self) -> Option<&dyn Uploads> {
        Some(self)
    }
}

#[async_trait]
impl Uploads for LocalStore {
    async fn list_uploads(&self, prefix: &str) -> Result<Vec<Upload>> {
        check_prefix(prefix)?;
        let prefix = prefix.to_owned();
        self.run(move |root| root.list_uploads(&prefix)).await
    }

    async fn abort_upload(&self, upload: &Upload) -> Result<()> {
        if upload.id.contains('/') {
            return Err(Error::invalid("invalid upload"));
        }
        check_key(&upload.id)?;
        let id = upload.id.clone();
        self.run(move |root| {
            let _ = fs::remove_file(root.uploads().join(id));
            Ok(())
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Scratch(PathBuf);

    impl Scratch {
        fn new() -> Self {
            Self(std::env::temp_dir().join(format!("ticklake-store-{}", random_id().unwrap())))
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    /// Stores opened apart share nothing but the directory, as two processes do.
    #[tokio::test]
    async fn one_of_many_writers_wins_each_version() {
        let scratch = Scratch::new();
        let mut previous = None;
        for round in 0..20 {
            let mut writers = tokio::task::JoinSet::new();
            for writer in 0..8 {
                let store = LocalStore::open(&scratch.0).unwrap();
                let condition = Condition::from(previous.as_ref());
                let data = Bytes::from(format!("{round}/{writer}"));
                writers.spawn(async move { store.put("a/doc", data, condition).await });
            }
            let won: Vec<_> = writers.join_all().await.into_iter().filter_map(Result::ok).collect();
            assert_eq!(won.len(), 1, "round {round}");
            previous = Some(won[0].etag.clone());
        }
    }

    #[tokio::test]
    async fn directories_are_no_objects() {
        let scratch = Scratch::new();
        let store = LocalStore::open(&scratch.0).unwrap();
        let inside = store.put(".ticklake-tmp/lock", Bytes::new(), Condition::Always).await;
        assert!(matches!(inside, Err(Error::InvalidRequest(_))));
        store.put("a/b", Bytes::new(), Condition::Always).await.unwrap();
        assert!(matches!(store.get("a").await, Err(Error::NotFound(_))));
        assert!(matches!(store.get("a/b/c").await, Err(Error::NotFound(_))));
        assert_eq!(store.list("").await.unwrap().len(), 1);
        store.delete("a").await.unwrap();
        assert_eq!(store.list("").await.unwrap().len(), 1);
        store.delete("a/b").await.unwrap();
        assert_eq!(fs::read_dir(store.root()).unwrap().count(), 1, "empty directories go too");
    }
}
