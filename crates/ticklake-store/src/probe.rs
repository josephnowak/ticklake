use bytes::Bytes;
use ticklake_core::{Error, Result};

use crate::{Condition, ETag, ObjectStore, random_id};

/// Refuse a store that ignores conditions: some S3-compatible ones accept `If-None-Match` and
/// `If-Match` and do nothing with them, and every commit would then lose concurrent updates.
/// It writes one object under `prefix` and deletes it.
pub async fn probe_conditional_writes(store: &dyn ObjectStore, prefix: &str) -> Result<()> {
    let key = format!("{}/{}", prefix.trim_matches('/'), random_id()?);
    let first = store.put(&key, Bytes::from_static(b"ticklake probe 1"), Condition::Absent).await?;
    let result = conditions_hold(store, &key, first.etag).await;
    let _ = store.delete(&key).await; // one left behind is harmless: orphan cleanup removes it
    result
}

async fn conditions_hold(store: &dyn ObjectStore, key: &str, current: ETag) -> Result<()> {
    let wrong = ETag("\"00000000000000000000000000000000\"".into());
    for (condition, name) in [(Condition::Absent, "If-None-Match"), (Condition::Match(wrong), "If-Match")] {
        match store.put(key, Bytes::from_static(b"ticklake probe 2"), condition).await {
            Err(Error::PreconditionFailed(_)) => {}
            Err(error) => return Err(error),
            Ok(_) => return Err(Error::ConditionalWritesUnsupported(format!("the store ignores {name}"))),
        }
    }
    match store.put(key, Bytes::from_static(b"ticklake probe 3"), Condition::Match(current)).await {
        Err(Error::PreconditionFailed(_)) => {
            Err(Error::ConditionalWritesUnsupported("the store refuses If-Match with the ETag it returned".into()))
        }
        other => other.map(drop),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MemoryStore;

    #[tokio::test]
    async fn only_a_store_that_honours_conditions_passes() {
        let good = MemoryStore::new();
        probe_conditional_writes(&good, "_ticklake/probe").await.unwrap();
        assert!(good.keys().is_empty());
        let bad = MemoryStore::new().ignoring_conditions();
        let error = probe_conditional_writes(&bad, "_ticklake/probe").await.unwrap_err();
        assert!(matches!(error, Error::ConditionalWritesUnsupported(_)));
        assert!(bad.keys().is_empty());
    }
}
