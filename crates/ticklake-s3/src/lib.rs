//! S3 and S3 Express behind the contract of `ticklake-store`.

use std::ops::Range;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::stream::{BoxStream, FuturesUnordered};
use futures_util::{StreamExt, stream};
use object_store::aws::{AmazonS3, AmazonS3Builder};
use object_store::path::Path;
use object_store::{
    BackoffConfig, ClientOptions, Error as S3Error, ObjectStore as _, ObjectStoreExt, PutMode, RetryConfig,
    UpdateVersion, UploadPart,
};
use ticklake_core::{Error, Result};
use ticklake_store::{
    Condition, ETag, MIN_PART_BYTES, Object, ObjectMeta, ObjectStore, check_key, check_parts, check_prefix, check_range,
};

const PARALLEL_PARTS: usize = 8;

/// Tuning only: nothing here changes what is stored. Credentials, region and endpoint come from the
/// usual `AWS_*` variables.
#[derive(Clone, Debug)]
pub struct S3Settings {
    pub request_timeout: Duration,
    pub connect_timeout: Duration,
    pub max_retries: usize,
    pub retry_timeout: Duration,
    /// For S3-compatible stores on the same machine.
    pub allow_http: bool,
}

impl Default for S3Settings {
    fn default() -> Self {
        Self {
            request_timeout: Duration::from_secs(30),
            connect_timeout: Duration::from_secs(5),
            max_retries: 3,
            retry_timeout: Duration::from_secs(60),
            allow_http: false,
        }
    }
}

/// One bucket and key prefix.
#[derive(Debug)]
pub struct S3Store {
    inner: AmazonS3,
    /// Empty, or ends with `/`.
    prefix: String,
}

impl S3Store {
    /// Open `s3://bucket/prefix`. A bucket whose name ends with `--x-s3` speaks S3 Express.
    pub fn open(url: &str, settings: &S3Settings) -> Result<Self> {
        let path = url.strip_prefix("s3://").ok_or_else(|| Error::invalid(format!("not an S3 URL: {url:?}")))?;
        let (bucket, prefix) = path.split_once('/').unwrap_or((path, ""));
        let prefix = prefix.trim_matches('/');
        check_prefix(prefix)?;
        let options = ClientOptions::new()
            .with_timeout(settings.request_timeout)
            .with_connect_timeout(settings.connect_timeout)
            .with_allow_http(settings.allow_http);
        let backoff =
            BackoffConfig { init_backoff: Duration::from_millis(100), max_backoff: Duration::from_secs(15), base: 2.0 };
        let inner = AmazonS3Builder::from_env()
            .with_bucket_name(bucket)
            .with_s3_express(bucket.ends_with("--x-s3"))
            .with_client_options(options)
            .with_retry(RetryConfig {
                max_retries: settings.max_retries,
                retry_timeout: settings.retry_timeout,
                backoff,
            })
            .build()
            .map_err(|error| Error::invalid(format!("S3 configuration of {bucket:?}: {error}")))?;
        let prefix = if prefix.is_empty() { String::new() } else { format!("{prefix}/") };
        Ok(Self { inner, prefix })
    }

    fn path(&self, key: &str) -> Result<Path> {
        check_key(key)?;
        // `parse` takes the key as it is; `from` would percent-encode some characters.
        Path::parse(format!("{}{key}", self.prefix)).map_err(|error| Error::invalid(format!("{key:?}: {error}")))
    }
}

fn read_error(key: &str, error: S3Error) -> Error {
    match error {
        S3Error::NotFound { .. } => Error::NotFound(key.into()),
        other => Error::Storage(format!("S3 read of {key:?}: {other}")),
    }
}

/// What S3 did not refuse may have applied.
fn write_error(key: &str, error: S3Error) -> Error {
    Error::UnknownOutcome(format!("S3 write of {key:?}: {error}"))
}

fn meta(key: &str, size: u64, etag: Option<String>) -> Result<ObjectMeta> {
    let etag = etag.ok_or_else(|| Error::Storage(format!("S3 gave no ETag for {key:?}")))?;
    Ok(ObjectMeta { key: key.into(), size, etag: ETag(etag.into()) })
}

impl S3Store {
    /// Send parts as they come, some at a time.
    async fn send(&self, key: &str, path: &Path, mut parts: BoxStream<'static, Result<Bytes>>) -> Result<ObjectMeta> {
        let mut upload = self.inner.put_multipart(path).await.map_err(|e| write_error(key, e))?;
        let sent = async {
            let (mut size, mut under_way) = (0, FuturesUnordered::<UploadPart>::new());
            loop {
                tokio::select! {
                    Some(done) = under_way.next(), if !under_way.is_empty() => {
                        done.map_err(|e| write_error(key, e))?;
                    }
                    part = parts.next(), if under_way.len() < PARALLEL_PARTS => {
                        let Some(part) = part else { break };
                        let part = part?;
                        size += part.len() as u64;
                        under_way.push(upload.put_part(part.into()));
                    }
                }
            }
            while let Some(done) = under_way.next().await {
                done.map_err(|e| write_error(key, e))?;
            }
            Ok(size)
        };
        let done = match sent.await {
            Ok(size) => upload.complete().await.map(|done| (size, done)).map_err(|e| write_error(key, e)),
            Err(error) => Err(error),
        };
        match done {
            Ok((size, done)) => meta(key, size, done.e_tag),
            Err(error) => {
                let _ = upload.abort().await; // else the lifecycle rule of the bucket removes it
                Err(error)
            }
        }
    }
}

#[async_trait]
impl ObjectStore for S3Store {
    async fn get(&self, key: &str) -> Result<Object> {
        let path = self.path(key)?;
        let found = self.inner.get(&path).await.map_err(|e| read_error(key, e))?;
        let etag = found.meta.e_tag.clone();
        let data = found.bytes().await.map_err(|e| read_error(key, e))?;
        let meta = meta(key, data.len() as u64, etag)?;
        Ok(Object { data, meta })
    }

    async fn get_range(&self, key: &str, range: Range<u64>) -> Result<Bytes> {
        let path = self.path(key)?;
        check_range(&range)?;
        if range.is_empty() {
            self.head(key).await?; // a missing object is missing for every range
            return Ok(Bytes::new());
        }
        match self.inner.get_range(&path, range.clone()).await {
            Ok(data) => Ok(data),
            Err(error @ S3Error::NotFound { .. }) => Err(read_error(key, error)),
            // S3 refuses a range that starts past the end (416).
            Err(_) if range.start >= self.head(key).await?.size => Ok(Bytes::new()),
            Err(error) => Err(read_error(key, error)),
        }
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta> {
        let found = self.inner.head(&self.path(key)?).await.map_err(|e| read_error(key, e))?;
        meta(key, found.size, found.e_tag)
    }

    async fn put(&self, key: &str, data: Bytes, condition: Condition) -> Result<ObjectMeta> {
        let path = self.path(key)?;
        let size = data.len() as u64;
        let conditional = condition != Condition::Always;
        let mode = match condition {
            Condition::Always => PutMode::Overwrite,
            Condition::Absent => PutMode::Create,
            Condition::Match(etag) => PutMode::Update(UpdateVersion { e_tag: Some(etag.0.to_string()), version: None }),
        };
        match self.inner.put_opts(&path, data.into(), mode.into()).await {
            Ok(done) => meta(key, size, done.e_tag),
            // Some stores answer If-Match on a missing key with 404 instead of 412.
            Err(S3Error::AlreadyExists { .. } | S3Error::Precondition { .. } | S3Error::NotFound { .. })
                if conditional =>
            {
                Err(Error::PreconditionFailed(key.into()))
            }
            Err(error) => Err(write_error(key, error)),
        }
    }

    async fn put_parts(&self, key: &str, parts: Vec<Bytes>) -> Result<ObjectMeta> {
        let path = self.path(key)?;
        check_parts(&parts, MIN_PART_BYTES)?;
        self.send(key, &path, stream::iter(parts.into_iter().map(Ok)).boxed()).await
    }

    async fn put_stream(&self, key: &str, parts: BoxStream<'static, Result<Bytes>>) -> Result<ObjectMeta> {
        let path = self.path(key)?;
        self.send(key, &path, parts).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        check_prefix(prefix)?;
        // `object_store` takes a prefix as whole segments, so list the directory and filter. S3
        // Express does not return keys in order.
        let full = format!("{}{prefix}", self.prefix);
        let directory = full.rsplit_once('/').map(|(directory, _)| Path::parse(directory)).transpose();
        let directory = directory.map_err(|error| Error::invalid(format!("{prefix:?}: {error}")))?;
        let mut listing = self.inner.list(directory.as_ref());
        let mut found = Vec::new();
        while let Some(item) = listing.next().await {
            let item = item.map_err(|e| Error::Storage(format!("S3 list of {prefix:?}: {e}")))?;
            let key = item.location.as_ref().strip_prefix(&self.prefix);
            if let Some(key) = key.filter(|key| key.starts_with(prefix)) {
                found.push(meta(key, item.size, item.e_tag)?);
            }
        }
        found.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        Ok(found)
    }

    async fn delete(&self, key: &str) -> Result<()> {
        match self.inner.delete(&self.path(key)?).await {
            Ok(()) | Err(S3Error::NotFound { .. }) => Ok(()),
            Err(error) => Err(write_error(key, error)),
        }
    }
}
