//! All rows of a table, live ones included, in the order of their time: as fast as possible or at a pace.

use std::collections::VecDeque;
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use futures_util::TryStreamExt;
use ticklake_core::{Error, Result};
use ticklake_table::{Chunk, Lookup, Together, last_of, per_second, sort_rows, times_of};
use tokio::time::{Instant, sleep};

use crate::client::Client;
use crate::plan::Plan;

#[derive(Clone, Debug)]
pub struct ReplaySettings {
    /// A column that orders the rows of one time, such as the feed's number. A row of the same series, time and number
    /// comes once.
    pub order: Option<String>,
    pub batch_rows: usize,
    /// How many seconds of the data pass in one second. Without it nothing waits.
    pub speed: Option<f64>,
}

impl Default for ReplaySettings {
    fn default() -> Self {
        Self { order: None, batch_rows: 10_000, speed: None }
    }
}

/// It has the files in memory that share times: one partition, if the table is partitioned by time.
#[derive(Debug)]
pub struct Replay {
    plan: Plan,
    waiting: VecDeque<Chunk>,
    schema: SchemaRef,
    identity: Vec<String>,
    time: String,
    order: Option<String>,
    rows: RecordBatch,
    times: Vec<i64>,
    at: usize,
    batch_rows: usize,
    /// Units of time that pass in a second.
    pace: Option<f64>,
    /// When the first row came, and its time.
    begun: Option<(Instant, i64)>,
}

impl Client {
    /// Play the rows back that the table has now, live ones included.
    pub async fn replay(&self, table: &str, lookup: &Lookup, how: &ReplaySettings) -> Result<Replay> {
        if how.batch_rows == 0 || how.speed.is_some_and(|speed| !speed.is_finite() || speed <= 0.0) {
            return Err(Error::invalid("a replay needs a positive size of batches and a positive speed"));
        }
        let series = self.table(table).await?;
        let spec = series.spec().await?;
        let time = spec.time.clone().ok_or_else(|| Error::invalid("the table has no time"))?;
        let schema = ticklake_table::arrow_schema(&*series.schema().await?)?;
        let field = |name: &str| schema.field_with_name(name).map_err(|error| Error::invalid(error.to_string()));
        let unit = per_second(field(&time)?.data_type())?;
        how.order.as_deref().map(field).transpose()?;
        let mut plan = self.plan(table, lookup, Together::Times).await?;
        Ok(Replay {
            waiting: std::mem::take(&mut plan.chunks).into(),
            plan,
            identity: spec.identity().into_iter().map(str::to_owned).collect(),
            time,
            order: how.order.clone(),
            rows: RecordBatch::new_empty(schema.clone()),
            schema,
            times: Vec::new(),
            at: 0,
            batch_rows: how.batch_rows,
            pace: how.speed.map(|speed| speed * unit),
            begun: None,
        })
    }
}

impl Replay {
    /// Read the files that come next.
    async fn load(&mut self, chunk: &Chunk) -> Result<()> {
        // The old rows go first.
        self.rows = RecordBatch::new_empty(self.schema.clone());
        let found: Vec<RecordBatch> = self.plan.stream(chunk, 16).try_collect().await?;
        let found = found.iter().map(|rows| ticklake_table::named(&self.schema, rows)).collect::<Result<Vec<_>>>()?;
        let rows = arrow_select::concat::concat_batches(&self.schema, &found);
        let mut rows = rows.map_err(|error| Error::invalid(error.to_string()))?;
        drop(found);
        let mut by = vec![self.time.as_str()];
        if let Some(order) = &self.order {
            let one = self.identity.iter().map(String::as_str).chain([self.time.as_str(), order]);
            rows = last_of(&rows, &one.collect::<Vec<_>>(), None)?;
            by.push(order);
        }
        self.rows = sort_rows(&rows, &by)?;
        self.times = times_of(&self.rows, &self.time)?;
        self.at = 0;
        Ok(())
    }

    /// The next rows once they are due, or `None` at the end.
    pub async fn next(&mut self) -> Result<Option<RecordBatch>> {
        while self.at >= self.times.len() {
            let Some(chunk) = self.waiting.front().cloned() else { return Ok(None) };
            self.load(&chunk).await?;
            // Only now: after an error the next call tries the same files again.
            self.waiting.pop_front();
        }
        let next = self.times[self.at];
        let mut end = self.times.len().min(self.at + self.batch_rows);
        if let Some(pace) = self.pace {
            let (begun, first) = *self.begun.get_or_insert_with(|| (Instant::now(), next));
            let since = |time: i64| time.saturating_sub(first) as f64;
            let wait = since(next) / pace - begun.elapsed().as_secs_f64();
            if wait > 0.0 {
                sleep(Duration::try_from_secs_f64(wait).unwrap_or(Duration::MAX)).await;
            }
            let passed = begun.elapsed().as_secs_f64() * pace;
            let due = self.times.partition_point(|time| since(*time) <= passed);
            end = end.min(due.max(self.at + 1));
        }
        let rows = self.rows.slice(self.at, end - self.at);
        self.at = end;
        Ok(Some(rows))
    }
}
