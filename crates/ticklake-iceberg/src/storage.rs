//! Our object store as the storage of `iceberg-rust`.

use std::ops::Range;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use futures_util::stream::BoxStream;
use iceberg::io::{
    FileIO, FileIOBuilder, FileMetadata, FileRead, FileWrite, InputFile, OutputFile, Storage, StorageConfig,
    StorageFactory,
};
use iceberg::{Error as IcebergError, ErrorKind, Result as IcebergResult};
use serde::{Deserialize, Serialize};
use ticklake_core::{Error, Result};
use ticklake_store::{Condition, SharedStore, publish};

use crate::convert::theirs;

/// Parts of a multipart upload. A smaller file is one request.
const PART_BYTES: usize = 8 << 20;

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
        if data.len() <= PART_BYTES {
            publish(&**store, &key, data, None).await.map_err(theirs)?;
        } else {
            store.put_parts(&key, parts_of(data)).await.map_err(theirs)?;
        }
        Ok(())
    }

    async fn writer(&self, path: &str) -> IcebergResult<Box<dyn FileWrite>> {
        let (store, key) = self.at(path)?;
        Ok(Box::new(Writer { store: store.clone(), key, data: BytesMut::new(), closed: false }))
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

/// Holds a file until it is complete, because an object appears whole.
struct Writer {
    store: SharedStore,
    key: String,
    data: BytesMut,
    closed: bool,
}

#[async_trait]
impl FileWrite for Writer {
    async fn write(&mut self, data: Bytes) -> IcebergResult<()> {
        self.data.extend_from_slice(&data);
        Ok(())
    }

    async fn close(&mut self) -> IcebergResult<FileMetadata> {
        if std::mem::replace(&mut self.closed, true) {
            return Err(theirs(Error::invalid(format!("{} is closed", self.key))));
        }
        let data = std::mem::take(&mut self.data).freeze();
        let size = data.len() as u64;
        let done = if data.len() <= PART_BYTES {
            self.store.put(&self.key, data, Condition::Always).await
        } else {
            self.store.put_parts(&self.key, parts_of(data)).await
        };
        done.map_err(theirs)?;
        Ok(FileMetadata { size })
    }
}
