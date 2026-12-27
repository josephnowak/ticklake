//! Bars as their rows come in.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use iceberg::spec::Schema;
use ticklake_core::{Error, Result, SeriesKey};
use ticklake_iceberg::iceberg;
use ticklake_table::{Bars, Fold, Selection, TableSpec};

use crate::client::Client;
use crate::subscription::{Start, Subscription};

/// The bars of some series, computed here from the rows of a subscription. Each answer has the new state of every bar
/// that changed. With `durable` they are exact, up to half a minute later. Without it, rows that come twice after a node
/// died count twice, until the bars are read again.
#[derive(Debug)]
pub struct LiveBars {
    client: Client,
    table: String,
    rows: Subscription,
    bars: Bars,
    fold: Fold,
    spec: TableSpec,
    schema: Arc<Schema>,
    /// How many buckets stay in memory behind the newest one. Later rows of older ones are read from the table.
    keep: i64,
}

impl Client {
    /// Follow the bars of a table, from the bucket that has the time `selection.from`. Without it, from the rows that come
    /// now on, and then the first bar of each series lacks what came before.
    pub async fn follow_bars(
        &self,
        table: &str,
        mut selection: Selection,
        bars: Bars,
        durable: bool,
        keep: usize,
    ) -> Result<LiveBars> {
        let series = self.table(table).await?;
        let (spec, schema) = (series.spec().await?, series.schema().await?);
        let fold = Fold::new(&bars, &spec, &schema)?;
        selection.from = selection.from.map(|from| from.div_euclid(bars.every) * bars.every);
        let start = Start { history: selection.from.is_some(), durable };
        Ok(LiveBars {
            client: self.clone(),
            table: table.into(),
            rows: self.subscribe(table, selection, start).await?,
            bars,
            fold,
            spec,
            schema,
            keep: i64::try_from(keep.max(1)).unwrap_or(i64::MAX),
        })
    }
}

impl LiveBars {
    /// The bars that changed, or `None` if none did within `patience`.
    pub async fn next(&mut self, patience: Duration) -> Result<Option<RecordBatch>> {
        let Some(rows) = self.rows.next(patience).await? else { return Ok(None) };
        let floor = self.fold.newest().map(|newest| newest.saturating_sub(self.keep.saturating_mul(self.bars.every)));
        let changed = self.fold.add(&rows, None)?;
        let late: BTreeSet<(SeriesKey, i64)> =
            changed.iter().filter(|(_, bucket)| floor.is_some_and(|floor| *bucket < floor)).cloned().collect();
        let own: BTreeSet<_> = changed.difference(&late).cloned().collect();
        let mut parts = vec![self.fold.rows(Some(&own))?];
        if !late.is_empty() {
            // Their earlier rows are gone from here, and the table has them all.
            self.fold.remove(&late);
            let selection = Selection {
                from: late.iter().map(|key| key.1).min(),
                until: late.iter().map(|key| key.1 + self.bars.every).max(),
                ..Selection::default()
            };
            let lookup = selection.lookup(&self.spec, &self.schema)?;
            let rows = self.client.read(&self.table, &lookup).await?;
            let mut again = Fold::new(&self.bars, &self.spec, &self.schema)?;
            for rows in &rows {
                again.add(rows, Some(&late))?;
            }
            parts.push(again.rows(None)?);
        }
        if let Some(newest) = self.fold.newest() {
            self.fold.forget_before(newest.saturating_sub(self.keep.saturating_mul(self.bars.every)));
        }
        let all = arrow_select::concat::concat_batches(&parts[0].schema(), &parts);
        all.map(Some).map_err(|error| Error::invalid(error.to_string()))
    }

    pub async fn close(self) -> Result<()> {
        self.rows.close().await
    }
}
