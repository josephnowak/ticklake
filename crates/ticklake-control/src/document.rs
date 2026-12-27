//! One versioned JSON object with one writer at a time.
//!
//! The store object holds the fields of the document and three more: `format_version`, `version`,
//! which goes up by one per commit, and `term`, the scheduler term that wrote it. A commit replaces
//! exactly the version it follows, so it never overwrites what it has not seen.

use std::fmt::Debug;
use std::marker::PhantomData;

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};
use ticklake_core::{Error, Result, canonical_json, require};
use ticklake_store::{ETag, SharedStore, publish};

/// What a document holds, besides its version and term.
pub trait Document: Serialize + DeserializeOwned + Clone + Debug {
    const FORMAT: u64;
}

/// A committed version. The ETag is the one of the stored object.
#[derive(Clone, Debug, PartialEq)]
pub struct Snapshot<T> {
    pub version: u64,
    pub term: u64,
    pub body: T,
    etag: ETag,
}

#[derive(Clone, Debug)]
pub struct DocumentStore<T> {
    store: SharedStore,
    key: String,
    body: PhantomData<fn() -> T>,
}

impl<T: Document> DocumentStore<T> {
    pub fn new(store: SharedStore, key: impl Into<String>) -> Self {
        Self { store, key: key.into(), body: PhantomData }
    }

    /// The committed version, or `None` before the first one.
    pub async fn read(&self) -> Result<Option<Snapshot<T>>> {
        let found = match self.store.get(&self.key).await {
            Ok(found) => found,
            Err(Error::NotFound(_)) => return Ok(None),
            Err(error) => return Err(error),
        };
        let (version, term, body) = decode::<T>(&found.data)
            .map_err(|error| Error::Storage(format!("unreadable document {}: {error}", self.key)))?;
        Ok(Some(Snapshot { version, term, body, etag: found.meta.etag }))
    }

    /// Publish the version after `previous`. It is `StaleTerm` below the term of `previous`, and
    /// `PreconditionFailed` when another commit came first.
    pub async fn commit(&self, body: T, term: u64, previous: Option<&Snapshot<T>>) -> Result<Snapshot<T>> {
        if term == 0 {
            return Err(Error::invalid("terms start at 1"));
        }
        if let Some(previous) = previous.filter(|previous| term < previous.term) {
            let message = format!("term {term} cannot follow term {} of {}", previous.term, self.key);
            return Err(Error::StaleTerm(message));
        }
        let version = previous.map_or(1, |previous| previous.version + 1);
        let data = encode(&body, version, term)?;
        let etag = publish(&*self.store, &self.key, data.into(), previous.map(|p| &p.etag)).await?;
        Ok(Snapshot { version, term, body, etag })
    }
}

fn encode<T: Document>(body: &T, version: u64, term: u64) -> Result<Vec<u8>> {
    let body = serde_json::to_value(body).map_err(|e| Error::invalid(format!("document: {e}")))?;
    let Value::Object(mut fields) = body else {
        return Err(Error::invalid("a document is an object"));
    };
    for (name, value) in [("format_version", T::FORMAT), ("version", version), ("term", term)] {
        require!(fields.insert(name.into(), value.into()).is_none(), "a document has its own field {name}");
    }
    Ok(canonical_json(&Value::Object(fields)))
}

fn decode<T: Document>(data: &[u8]) -> Result<(u64, u64, T), String> {
    let mut fields: Map<String, Value> = serde_json::from_slice(data).map_err(|e| e.to_string())?;
    let mut number = |name: &str| {
        let value = fields.remove(name).as_ref().and_then(Value::as_u64).filter(|value| *value > 0);
        value.ok_or_else(|| format!("no valid {name}"))
    };
    let (format, version, term) = (number("format_version")?, number("version")?, number("term")?);
    if format != T::FORMAT {
        return Err(format!("format {format}, not {}", T::FORMAT));
    }
    let body = serde_json::from_value(Value::Object(fields)).map_err(|e| e.to_string())?;
    Ok((version, term, body))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use serde::Deserialize;
    use ticklake_store::{Condition, FaultKind, FaultRule, MemoryStore, ObjectStore, Op};

    use super::*;

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Note {
        text: String,
    }

    impl Document for Note {
        const FORMAT: u64 = 1;
    }

    fn note(text: &str) -> Note {
        Note { text: text.into() }
    }

    #[tokio::test]
    async fn versions_follow_one_another() {
        let store = Arc::new(MemoryStore::new());
        let notes = DocumentStore::<Note>::new(store.clone(), "note");
        assert_eq!(notes.read().await.unwrap(), None);
        let first = notes.commit(note("a"), 3, None).await.unwrap();
        let stored = store.get("note").await.unwrap().data;
        assert_eq!(stored, r#"{"format_version":1,"term":3,"text":"a","version":1}"#);
        // The answer to the second commit is lost, and it is settled by reading the object.
        store.inject(FaultRule::new(FaultKind::TimeoutAfterSuccess, Op::PutIfMatch)).unwrap();
        let second = notes.commit(note("b"), 3, Some(&first)).await.unwrap();
        assert_eq!((second.version, notes.read().await.unwrap()), (2, Some(second.clone())));
        // Neither an old term nor an old version can write.
        assert!(matches!(notes.commit(note("c"), 2, Some(&second)).await, Err(Error::StaleTerm(_))));
        for previous in [None, Some(&first)] {
            let late = notes.commit(note("c"), 4, previous).await;
            assert!(matches!(late, Err(Error::PreconditionFailed(_))));
        }
        assert!(matches!(notes.commit(note("c"), 0, None).await, Err(Error::InvalidRequest(_))));
        assert_eq!(notes.read().await.unwrap(), Some(second));
    }

    #[tokio::test]
    async fn what_it_does_not_understand_is_an_error() {
        let store = Arc::new(MemoryStore::new());
        let notes = DocumentStore::<Note>::new(store.clone(), "note");
        for bad in [
            "",
            "[]",
            r#"{"format_version":2,"term":1,"text":"a","version":1}"#,
            r#"{"format_version":1,"term":0,"text":"a","version":1}"#,
            r#"{"format_version":1,"term":1,"text":"a"}"#,
            r#"{"format_version":1,"term":1,"text":"a","version":1,"other":1}"#,
        ] {
            store.put("note", Bytes::from_static(bad.as_bytes()), Condition::Always).await.unwrap();
            assert!(matches!(notes.read().await, Err(Error::Storage(_))), "{bad}");
        }
    }
}
