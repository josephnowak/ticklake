//! Our object store as the storage of `iceberg-rust`.

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use futures_util::stream::BoxStream;
use futures_util::{StreamExt, stream};
use iceberg::io::{
    FileIO, FileIOBuilder, FileMetadata, FileRead, FileWrite, InputFile, OutputFile, Storage, StorageConfig,
    StorageFactory,
};
use iceberg::{Error as IcebergError, ErrorKind, Result as IcebergResult};
use serde::{Deserialize, Serialize};
use ticklake_core::{Error, Result};
use ticklake_store::{Condition, ObjectMeta, SharedStore, publish};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::convert::theirs;

/// Parts of a multipart upload.
const PART_BYTES: usize = 8 << 20;
/// A file up to this size is one request, once it is complete. In parts it would be one for each, and two more. A larger one
/// is on the store sooner in parts, and does not have to be in memory.
const WHOLE_BYTES: usize = 32 << 20;

/// The store of one catalog. Iceberg wants storage that serializes, to send plans between machines; a
/// store does not, so one that was deserialized refuses every call.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct StoreStorage {
    root: Arc<str>,
    #[serde(skip)]
    store: Option<SharedStore>,
}

impl StoreStorage {
    pub(crate) fn file_io(store: SharedStore, root: Arc<str>) -> FileIO {
        FileIOBuilder::new(Arc::new(Self { root, store: Some(store) })).build()
    }

    fn at(&self, path: &str) -> IcebergResult<(&SharedStore, String)> {
        let store = self.store.as_ref().ok_or_else(|| {
            IcebergError::new(ErrorKind::FeatureUnsupported, "open the catalog here: its storage does not travel")
        })?;
        Ok((store, key_of(&self.root, path).map_err(theirs)?))
    }
}

/// The key of a location under the root of the catalog.
pub(crate) fn key_of(root: &str, location: &str) -> Result<String> {
    let key = location.strip_prefix(root).and_then(|rest| rest.strip_prefix('/'));
    key.map(str::to_owned).ok_or_else(|| Error::invalid(format!("{location:?} is not under {root:?}")))
}

#[typetag::serde(name = "ticklake")]
impl StorageFactory for StoreStorage {
    fn build(&self, _: &StorageConfig) -> IcebergResult<Arc<dyn Storage>> {
        Ok(Arc::new(self.clone()))
    }
}

#[async_trait]
#[typetag::serde(name = "ticklake")]
impl Storage for StoreStorage {
    async fn exists(&self, path: &str) -> IcebergResult<bool> {
        let (store, key) = self.at(path)?;
        match store.head(&key).await {
            Ok(_) => Ok(true),
            Err(Error::NotFound(_)) => Ok(false),
            Err(error) => Err(theirs(error)),
        }
    }

    async fn metadata(&self, path: &str) -> IcebergResult<FileMetadata> {
        let (store, key) = self.at(path)?;
        let meta = store.head(&key).await.map_err(theirs)?;
        Ok(FileMetadata { size: meta.size })
    }

    async fn read(&self, path: &str) -> IcebergResult<Bytes> {
        let (store, key) = self.at(path)?;
        Ok(store.get(&key).await.map_err(theirs)?.data)
    }

    async fn reader(&self, path: &str) -> IcebergResult<Box<dyn FileRead>> {
        let (store, key) = self.at(path)?;
        Ok(Box::new(Reader { store: store.clone(), key }))
    }

    async fn write(&self, path: &str, data: Bytes) -> IcebergResult<()> {
        let (store, key) = self.at(path)?;
        // Every file has a name of its own, so nobody's is written over.
        if data.len() <= WHOLE_BYTES {
            publish(&**store, &key, data, None).await.map_err(theirs)?;
        } else {
            store.put_parts(&key, parts_of(data)).await.map_err(theirs)?;
        }
        Ok(())
    }

    async fn writer(&self, path: &str) -> IcebergResult<Box<dyn FileWrite>> {
        let (store, key) = self.at(path)?;
        Ok(Box::new(Writer {
            store: store.clone(),
            key,
            data: BytesMut::new(),
            ready: VecDeque::new(),
            size: 0,
            upload: None,
            closed: false,
        }))
    }

    async fn delete(&self, path: &str) -> IcebergResult<()> {
        let (store, key) = self.at(path)?;
        store.delete(&key).await.map_err(theirs)
    }

    async fn delete_prefix(&self, path: &str) -> IcebergResult<()> {
        // A directory, so that `a/b` does not take `a/bc` with it.
        let (store, key) = self.at(path.trim_end_matches('/'))?;
        for found in store.list(&format!("{key}/")).await.map_err(theirs)? {
            store.delete(&found.key).await.map_err(theirs)?;
        }
        Ok(())
    }

    async fn delete_stream(&self, mut paths: BoxStream<'static, String>) -> IcebergResult<()> {
        while let Some(path) = paths.next().await {
            self.delete(&path).await?;
        }
        Ok(())
    }

    fn new_input(&self, path: &str) -> IcebergResult<InputFile> {
        Ok(InputFile::new(Arc::new(self.clone()), path.into()))
    }

    fn new_output(&self, path: &str) -> IcebergResult<OutputFile> {
        Ok(OutputFile::new(Arc::new(self.clone()), path.into()))
    }
}

fn parts_of(mut data: Bytes) -> Vec<Bytes> {
    let mut parts = Vec::with_capacity(data.len().div_ceil(PART_BYTES));
    while !data.is_empty() {
        parts.push(data.split_to(data.len().min(PART_BYTES)));
    }
    parts
}

/// Some pieces as one, without a copy if it is only one.
fn joined(mut pieces: VecDeque<Bytes>) -> Bytes {
    if pieces.len() < 2 {
        return pieces.pop_front().unwrap_or_default();
    }
    let mut whole = BytesMut::with_capacity(pieces.iter().map(Bytes::len).sum());
    // Each is gone once it is copied, so there are never two of the whole.
    while let Some(piece) = pieces.pop_front() {
        whole.extend_from_slice(&piece);
    }
    whole.freeze()
}

struct Reader {
    store: SharedStore,
    key: String,
}

#[async_trait]
impl FileRead for Reader {
    async fn read(&self, range: Range<u64>) -> IcebergResult<Bytes> {
        self.store.get_range(&self.key, range).await.map_err(theirs)
    }
}

/// How many parts of a file wait to be sent. Whoever makes more waits, too.
const PARTS_WAITING: usize = 2;

/// Sends a large file in parts while it is written. The object appears whole, or not at all.
struct Writer {
    store: SharedStore,
    key: String,
    /// What is too small for a part.
    data: BytesMut,
    /// Parts that are not on their way: all of a file that may be small, and later the last one, which takes the end with it.
    ready: VecDeque<Bytes>,
    size: u64,
    upload: Option<Sending>,
    closed: bool,
}

/// An upload that takes more parts. Without `None`, its end, it is given up.
struct Sending {
    parts: mpsc::Sender<Option<Bytes>>,
    done: JoinHandle<Result<ObjectMeta>>,
}

impl Sending {
    fn start(store: SharedStore, key: String) -> Self {
        let (parts, from) = mpsc::channel(PARTS_WAITING);
        let parts_of = stream::unfold(Some(from), |from| async {
            let mut from: mpsc::Receiver<Option<Bytes>> = from?;
            match from.recv().await {
                Some(Some(part)) => Some((Ok(part), Some(from))),
                Some(None) => None,
                None => Some((Err(Error::Storage("the file was given up".into())), None)),
            }
        });
        let done = tokio::spawn(async move { store.put_stream(&key, parts_of.boxed()).await });
        Self { parts, done }
    }

    async fn finish(self) -> Result<ObjectMeta> {
        // If it cannot take the end, it has failed, and says why.
        let _ = self.parts.send(None).await;
        self.done.await.map_err(|error| Error::Storage(format!("an upload stopped: {error}")))?
    }
}

#[async_trait]
impl FileWrite for Writer {
    async fn write(&mut self, data: Bytes) -> IcebergResult<()> {
        self.size += data.len() as u64;
        // A piece that is large enough goes as it is, without a copy.
        let part = if self.data.is_empty() && data.len() >= PART_BYTES {
            data
        } else {
            self.data.extend_from_slice(&data);
            if self.data.len() < PART_BYTES {
                return Ok(());
            }
            std::mem::take(&mut self.data).freeze()
        };
        self.ready.push_back(part);
        if self.upload.is_none() && self.size <= WHOLE_BYTES as u64 {
            return Ok(());
        }
        while self.ready.len() > 1
            && let Some(part) = self.ready.pop_front()
        {
            let upload = self.upload.get_or_insert_with(|| Sending::start(self.store.clone(), self.key.clone()));
            if upload.parts.send(Some(part)).await.is_err()
                && let Some(upload) = self.upload.take()
            {
                self.closed = true;
                upload.finish().await.map_err(theirs)?;
                return Err(theirs(Error::Storage(format!("the upload of {} ended early", self.key))));
            }
        }
        Ok(())
    }

    async fn close(&mut self) -> IcebergResult<FileMetadata> {
        if std::mem::replace(&mut self.closed, true) {
            return Err(theirs(Error::invalid(format!("{} is closed", self.key))));
        }
        self.ready.extend(Some(std::mem::take(&mut self.data).freeze()).filter(|data| !data.is_empty()));
        let data = joined(std::mem::take(&mut self.ready));
        let done = match self.upload.take() {
            None => self.store.put(&self.key, data, Condition::Always).await,
            Some(upload) => {
                if !data.is_empty() {
                    let _ = upload.parts.send(Some(data)).await; // the end says why it failed
                }
                upload.finish().await
            }
        };
        done.map_err(theirs)?;
        Ok(FileMetadata { size: self.size })
    }
}

#[cfg(test)]
mod tests {
    use ticklake_store::MemoryStore;

    use super::*;

    /// Pieces of any size are one object, and a file that nobody closes leaves nothing.
    #[tokio::test]
    async fn a_file_is_sent_while_it_is_written() {
        let store: SharedStore = Arc::new(MemoryStore::default());
        let io = StoreStorage::file_io(store.clone(), "memory://lake".into());
        let piece = |size: usize, fill: usize| Bytes::from_iter((0..size).map(|at| (at * 7 + fill) as u8));
        let files = [
            vec![],
            vec![10],
            vec![PART_BYTES],
            vec![3 << 20; 9],
            vec![WHOLE_BYTES],
            vec![WHOLE_BYTES + 1],
            vec![WHOLE_BYTES, 1],
            vec![3 << 20; 15],
            vec![20 << 20, 5, 9 << 20, 100],
            vec![20 << 20, 20 << 20, 5, 9 << 20, 100],
        ];
        for (number, sizes) in files.into_iter().enumerate() {
            let mut file = io.new_output(format!("memory://lake/{number}")).unwrap().writer().await.unwrap();
            let mut whole = Vec::new();
            for (fill, size) in sizes.into_iter().enumerate() {
                let piece = piece(size, fill);
                whole.extend_from_slice(&piece);
                file.write(piece).await.unwrap();
            }
            assert_eq!(file.close().await.unwrap().size, whole.len() as u64);
            assert!(file.close().await.is_err(), "it is closed");
            assert!(store.get(&number.to_string()).await.unwrap().data == whole, "file {number}");
        }
        let mut file = io.new_output("memory://lake/lost").unwrap().writer().await.unwrap();
        for fill in 0..3 {
            file.write(piece(20 << 20, fill)).await.unwrap();
        }
        drop(file);
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(matches!(store.head("lost").await, Err(Error::NotFound(_))));
        assert!(store.uploads().unwrap().list_uploads("").await.unwrap().is_empty());
    }
}
