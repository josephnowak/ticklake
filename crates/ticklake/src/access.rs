//! Who may do what, if a cluster says so.
//!
//! Without the object `access/rights.json`, whoever reads the store may do everything. With it, each name has
//! a key, tables that it may read and write, or all rights. The nodes check each request. They cannot check
//! what somebody reads from the store itself: that needs the policy of the bucket.

use std::collections::BTreeMap;
use std::sync::{Mutex, PoisonError};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use ticklake_core::{Error, Result};
use ticklake_node::Request;
use ticklake_store::{SharedStore, hex, publish};

const KEY: &str = "access/rights.json";

/// A name and its key.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Identity {
    pub name: String,
    pub key: String,
}

impl std::fmt::Debug for Identity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Identity({})", self.name)
    }
}

impl std::str::FromStr for Identity {
    type Err = Error;

    /// From `name:key`.
    fn from_str(text: &str) -> Result<Self> {
        match text.trim().split_once(':') {
            Some((name, key)) if !name.is_empty() && !key.is_empty() => Ok(Self { name: name.into(), key: key.into() }),
            _ => Err(Error::invalid("an identity is name:key")),
        }
    }
}

/// The rights of one name. A pattern is the name of a table, or a beginning and `*`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Grant {
    /// The SHA-256 of its key.
    pub key_hash: String,
    #[serde(default)]
    pub read: Vec<String>,
    #[serde(default)]
    pub write: Vec<String>,
    #[serde(default)]
    pub admin: bool,
}

/// What the nodes of a cluster go by.
#[derive(Debug, Default)]
pub struct Rights(Mutex<Option<BTreeMap<String, Grant>>>);

fn hash(key: &str) -> String {
    hex(&Sha256::digest(key.as_bytes()))
}

fn parse(data: &[u8]) -> Result<BTreeMap<String, Grant>> {
    serde_json::from_slice(data).map_err(|error| Error::invalid(format!("{KEY} is not readable: {error}")))
}

fn matches(patterns: &[String], table: &str) -> bool {
    patterns.iter().any(|pattern| match pattern.strip_suffix('*') {
        Some(start) => table.starts_with(start),
        None => pattern == table,
    })
}

impl Rights {
    pub async fn stored(store: &SharedStore) -> Result<Option<BTreeMap<String, Grant>>> {
        match store.get(KEY).await {
            Ok(found) => parse(&found.data).map(Some),
            Err(Error::NotFound(_)) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Read them again. If they cannot be read, those of before stay.
    pub async fn refresh(&self, store: &SharedStore) -> Result<()> {
        let found = Self::stored(store).await?;
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = found;
        Ok(())
    }

    /// Give a name rights, and return its new key. The first name must be an admin, because from then on every
    /// request is checked.
    pub async fn grant(store: &SharedStore, name: &str, grant: Grant) -> Result<Identity> {
        let key = ticklake_store::random_id()?;
        let grant = Grant { key_hash: hash(&key), ..grant };
        for _ in 0..100 {
            let found = match store.get(KEY).await {
                Ok(found) => Some(found),
                Err(Error::NotFound(_)) => None,
                Err(error) => return Err(error),
            };
            let mut all = found.as_ref().map(|found| parse(&found.data)).transpose()?.unwrap_or_default();
            all.insert(name.into(), grant.clone());
            if !all.values().any(|grant| grant.admin) {
                return Err(Error::invalid("somebody must be an admin: the nodes are, above all"));
            }
            let data = serde_json::to_vec_pretty(&all).map_err(|error| Error::invalid(error.to_string()))?;
            match publish(&**store, KEY, data.into(), found.as_ref().map(|found| &found.meta.etag)).await {
                // Somebody else gave rights meanwhile, and they must stay.
                Err(Error::PreconditionFailed(_)) => {}
                done => return done.map(|_| Identity { name: name.into(), key }),
            }
        }
        Err(Error::CommitConflict(format!("{KEY} kept changing")))
    }

    pub(crate) fn check(&self, identity: Option<&Identity>, request: &Request) -> Result<()> {
        let rights = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(rights) = &*rights else { return Ok(()) };
        let known = identity
            .and_then(|identity| rights.get(&identity.name).filter(|grant| grant.key_hash == hash(&identity.key)));
        let Some(grant) = known else { return Err(Error::Forbidden("the cluster does not know you".into())) };
        let allowed = grant.admin
            || match request {
                Request::Ping { take_load } => !take_load,
                Request::Tail { table, .. }
                | Request::Recent { table, .. }
                | Request::Poll { table, .. }
                | Request::Unwatch { table, .. } => matches(&grant.read, table),
                Request::Open { table, .. }
                | Request::Append { table, .. }
                | Request::Progress { table, .. }
                | Request::Unclaim { table }
                | Request::Flush { table } => matches(&grant.write, table),
                // Whoever is known: without it nobody finds the nodes.
                Request::View { table: None } => true,
                Request::Ensure { table } | Request::View { table: Some(table) } => {
                    matches(&grant.write, table) || matches(&grant.read, table)
                }
                // The rest is for admins, also what is added later.
                _ => false,
            };
        if allowed {
            Ok(())
        } else {
            Err(Error::Forbidden(format!("{} may not do this", identity.map_or("", |own| &own.name))))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use ticklake_store::{Condition, FaultKind, FaultRule, MemoryStore, Op};

    use super::*;

    #[tokio::test]
    async fn requests_are_checked_once_there_are_rights() {
        let store: SharedStore = Arc::new(MemoryStore::new());
        let rights = Rights::default();
        rights.refresh(&store).await.unwrap();
        let flush = |table: &str| Request::Flush { table: table.into() };
        let unwatch = |table: &str| Request::Unwatch { table: table.into(), token: 1 };
        assert!(rights.check(None, &flush("a.b")).is_ok());

        let feed = Grant { write: vec!["market.*".into()], read: vec!["market.trades".into()], ..Grant::default() };
        assert!(Rights::grant(&store, "feed", feed.clone()).await.is_err(), "nobody would be an admin");
        let node = Rights::grant(&store, "nodes", Grant { admin: true, ..Grant::default() }).await.unwrap();
        let feed = Rights::grant(&store, "feed", feed).await.unwrap();
        rights.refresh(&store).await.unwrap();
        let leave = Request::Leave { node: "n".into() };
        assert!(rights.check(Some(&node), &leave).is_ok() && rights.check(Some(&feed), &leave).is_err());
        assert!(rights.check(Some(&feed), &flush("market.quotes")).is_ok());
        assert!(rights.check(Some(&feed), &flush("other.quotes")).is_err());
        assert!(rights.check(Some(&feed), &unwatch("market.trades")).is_ok());
        assert!(rights.check(Some(&feed), &unwatch("market.trades2")).is_err());
        let wrong = Identity { key: "x".into(), ..feed };
        assert!(rights.check(None, &unwatch("market.trades")).is_err());
        assert!(matches!(rights.check(Some(&wrong), &unwatch("market.trades")), Err(Error::Forbidden(_))));
    }
    /// Two grants at the same time: whoever comes second must not take the rights of the first away.
    #[tokio::test]
    async fn no_grant_is_lost() {
        let memory = MemoryStore::new();
        let store: SharedStore = Arc::new(memory.clone());
        Rights::grant(&store, "nodes", Grant { admin: true, ..Grant::default() }).await.unwrap();
        let before = store.get(KEY).await.unwrap().data;
        Rights::grant(&store, "alice", Grant::default()).await.unwrap();
        let race_data = store.get(KEY).await.unwrap().data;
        store.put(KEY, before, Condition::Always).await.unwrap();
        // Alice comes just before the write of Bob.
        memory.inject(FaultRule { race_data, ..FaultRule::new(FaultKind::Race, Op::PutIfMatch) }).unwrap();
        Rights::grant(&store, "bob", Grant::default()).await.unwrap();
        let all = Rights::stored(&store).await.unwrap().unwrap();
        assert_eq!(all.into_keys().collect::<Vec<_>>(), ["alice", "bob", "nodes"]);
    }
}
