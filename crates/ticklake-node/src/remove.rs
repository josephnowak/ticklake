//! Dropping a table, with its files or without them.

use std::sync::PoisonError;
use std::time::Duration;

use ticklake_control::{Lease, SCHEDULER_LEASE_KEY, TableMap};
use ticklake_core::{Error, Result};
use ticklake_iceberg::{Catalog, LIST_SUFFIX};
use ticklake_table::bars_of;
use tokio::time::{Instant, sleep};

use crate::books::spec_of;
use crate::client::{Client, passes};
use crate::manifest::Manifest;
use crate::protocol::{Request, ask};
use crate::upkeep::orphans_key;

/// A node that died is off the list after a while, and then nobody waits for it.
const PATIENCE: Duration = Duration::from_secs(90);

fn unless_gone(done: Result<()>) -> Result<()> {
    match done {
        Err(Error::NotFound(_)) => Ok(()),
        done => done,
    }
}

/// Take the names of a table and of the list of its series away, if they are there.
pub(crate) async fn take_name(catalog: &Catalog, table: &str) -> Result<()> {
    unless_gone(catalog.drop_table(table).await)?;
    unless_gone(catalog.drop_table(&format!("{table}{LIST_SUFFIX}")).await)
}

impl Client {
    /// Forget a table. The nodes let go of it, with the rows that are not in Iceberg yet: `promote` it first to keep them. Its
    /// files stay, or with `delete_files` they are deleted at once.
    /// This cannot be undone. If it stops half way, calling it again deletes the rest, and it also deletes the files of a
    /// table that was dropped without them.
    pub async fn drop_table(&self, table: &str, delete_files: bool) -> Result<()> {
        if table.ends_with(LIST_SUFFIX) {
            return Err(Error::invalid(format!("{table} is the list of a table: drop that one")));
        }
        let catalog = &self.shared.catalog;
        let list = format!("{table}{LIST_SUFFIX}");
        if delete_files {
            self.delete(table, &list).await?;
        } else {
            let is_there = catalog.live_tables().await?.iter().any(|name| name == table);
            // Also if it is gone: an earlier call may not have reached all nodes.
            self.take_away(table).await?;
            if !is_there {
                return Err(Error::NotFound(format!("table {table}")));
            }
        }
        self.tables.lock().unwrap_or_else(PoisonError::into_inner).remove(table);
        self.views.lock().unwrap_or_else(PoisonError::into_inner).remove(table);
        Ok(())
    }

    /// Take the name away, and wait until no node has anything of the table.
    async fn take_away(&self, table: &str) -> Result<()> {
        let until = Instant::now() + PATIENCE;
        loop {
            let lease = Lease::look(&self.shared.store, SCHEDULER_LEASE_KEY).await?;
            let leader = lease.filter(|lease| lease.expires_us > self.shared.clock.now_us());
            let Some(endpoint) = leader.and_then(|lease| lease.endpoint) else {
                // No node runs.
                return take_name(&self.shared.catalog, table).await;
            };
            let request = Request::Drop { table: table.into() };
            match ask(&*self.shared.network, &endpoint, request, Duration::from_secs(30)).await {
                Err(error) if passes(&error) && Instant::now() < until => sleep(Duration::from_millis(300)).await,
                done => return done.map(|_| ()),
            }
        }
    }

    async fn delete(&self, table: &str, list: &str) -> Result<()> {
        let (catalog, store) = (&self.shared.catalog, &self.shared.store);
        let places = [catalog.place_of(table).await?, catalog.place_of(list).await?];
        let tables = catalog.live_tables().await?;
        if !tables.iter().any(|name| name == table) {
            let mut is_empty = true;
            for place in &places {
                is_empty &= store.list(&format!("{}/", catalog.key_of(place)?)).await?.is_empty();
            }
            if is_empty {
                return Err(Error::NotFound(format!("table {table}")));
            }
        }
        for name in tables.iter().filter(|name| *name != table) {
            let other = catalog.load(name).await?;
            let has_bars = bars_of(&other)?.is_some_and(|(_, source)| source == table);
            if has_bars || spec_of(&other)?.is_some_and(|book| book.deltas() == table) {
                return Err(Error::invalid(format!("{name} is made from {table}: drop {name} first")));
            }
        }
        self.take_away(table).await?;
        // Before the files, because these make it impossible to use the name again until they are gone.
        Manifest::forget_all(store, table).await?;
        for key in [orphans_key(table), orphans_key(list), TableMap::key(table)] {
            unless_gone(store.delete(&key).await)?;
        }
        for place in &places {
            catalog.delete_files(place).await?;
        }
        Ok(())
    }
}
