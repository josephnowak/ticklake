//! What most programs need: a lake, its tables, and reads of them.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arrow_array::RecordBatch;
use futures_util::Stream;
use ticklake_core::{Component, Error, Result, SeriesKey};
use ticklake_iceberg::{Change, Committed};
use ticklake_node::{Client, Producer, ProducerSettings, Shared, Start, Subscription};
use ticklake_store::CacheLimits;
use ticklake_table::{Bars, Batch, Batches, FileRef, Load, Lookup, MatrixRead, Selection, SeriesTable, TableSpec};

use crate::{Grant, Identity, Rights, Running, Serve, cached, open_store, own_identity, serve, share};

/// How long a node may take to join its cluster.
const JOIN: Duration = Duration::from_secs(60);

/// How to open a lake.
#[derive(Clone, Debug, Default)]
pub struct Options {
    /// Who this process is, if the cluster checks it. Without one, the variable `TICKLAKE_IDENTITY` (`name:key`) says it.
    pub identity: Option<Identity>,
    /// Keep files that were read, in memory or also on a disk.
    pub cache: Option<CacheLimits>,
}

/// A lake. It is cheap to clone, and all clones are the same one.
#[derive(Clone, Debug)]
pub struct Lake {
    client: Client,
    shared: Shared,
}

impl Lake {
    /// Open the lake at `s3://bucket/prefix`, `file:///directory`, or `memory://name` for tests in one process. S3 takes its
    /// credentials and region from the usual `AWS_…` variables.
    pub async fn open(url: &str) -> Result<Self> {
        Self::open_with(url, Options::default()).await
    }

    pub async fn open_with(url: &str, options: Options) -> Result<Self> {
        let identity = match options.identity {
            Some(identity) => Some(identity),
            None => own_identity()?,
        };
        let mut store = open_store(url).await?;
        if let Some(limits) = options.cache {
            store = cached(store, url, limits);
        }
        let shared = share(store, url, identity);
        Ok(Self { client: Client::new(shared.clone()), shared })
    }

    /// Make a table, `namespace.name`. A column that a key or the time needs should not be nullable.
    pub async fn create_table(&self, name: &str, spec: &TableSpec, columns: &arrow_schema::Schema) -> Result<Table> {
        let series = self.client.create_table(name, spec, crate::schema(columns)?).await?;
        Ok(Table { client: self.client.clone(), series })
    }

    /// A table that is there.
    pub async fn table(&self, name: &str) -> Result<Table> {
        Ok(Table { client: self.client.clone(), series: self.client.table(name).await? })
    }

    /// Forget a table. Its files stay, or with `delete_files` they are deleted at once, which cannot be undone.
    pub async fn drop_table(&self, name: &str, delete_files: bool) -> Result<()> {
        self.client.drop_table(name, delete_files).await
    }

    /// The names of all tables.
    pub async fn tables(&self) -> Result<Vec<String>> {
        self.client.tables().await
    }

    /// Run a node in this process, and wait until it is in the cluster. `Serve` has all settings, and a name alone takes the
    /// usual ones: then only programs on this machine reach it.
    pub async fn serve(&self, settings: impl Into<Serve>) -> Result<Running> {
        let running = serve(self.shared.clone(), settings.into()).await?;
        running.ready(JOIN).await?;
        Ok(running)
    }

    /// Give a name rights, and return its new key. The first one turns the check on for everybody, and must be an admin.
    pub async fn grant(&self, name: &str, grant: Grant) -> Result<Identity> {
        Rights::grant(&self.shared.store, name, grant).await
    }

    /// Everything else: bars, books, versions of a table, and what the nodes do.
    pub fn client(&self) -> &Client {
        &self.client
    }
}

impl From<Lake> for Client {
    fn from(lake: Lake) -> Self {
        lake.client
    }
}

impl From<&str> for Serve {
    fn from(name: &str) -> Self {
        Self::new(name)
    }
}

/// A table of a lake.
#[derive(Clone, Debug)]
pub struct Table {
    client: Client,
    series: Arc<SeriesTable>,
}

impl Table {
    pub fn name(&self) -> &str {
        self.series.name()
    }

    /// Write rows of history, straight into Iceberg. Each call is a commit, so give it many rows. For rows that come one after
    /// the other there is `producer`.
    pub async fn write(&self, rows: &RecordBatch) -> Result<Committed> {
        self.series.write(rows, Change::default()).await
    }

    /// Write a stream of any size, in one commit. Returns nothing if there were no rows.
    pub async fn load(
        &self,
        rows: impl Stream<Item = Result<RecordBatch>> + Send,
        load: &Load,
    ) -> Result<Option<Committed>> {
        self.series.load(rows, load).await
    }

    /// Write rows as files that nobody sees until `publish`: so many machines can load a table together.
    pub async fn stage(
        &self,
        rows: impl Stream<Item = Result<RecordBatch>> + Send,
        memory_bytes: usize,
    ) -> Result<Vec<FileRef>> {
        self.series.stage(rows, memory_bytes).await
    }

    /// Add the files of any number of `stage` to the table, all at once. With an `id` it is done once, however often it is
    /// tried. With `replace` the partitions that they fall in are emptied first.
    pub async fn publish(&self, files: &[FileRef], replace: bool, id: Option<String>) -> Result<Committed> {
        self.series.publish(files, replace, id).await
    }

    /// Write live rows through the nodes. The keys that it writes belong to this name, and no other producer can write them.
    pub async fn producer(&self, name: &str) -> Result<Producer> {
        self.producer_with(name, ProducerSettings::default()).await
    }

    pub async fn producer_with(&self, name: &str, settings: ProducerSettings) -> Result<Producer> {
        self.client.producer(self.name(), name, settings).await
    }

    /// Prepare a read, of everything unless it is narrowed. Nothing is read before `collect`, `last`, `aggregate` or `subscribe`.
    pub fn scan(&self) -> TableScan {
        TableScan { table: self.clone(), values: Vec::new(), from: None, until: None, columns: None }
    }

    /// Read dense grids over a calendar, a row for each time and a column for each series, batch after batch. Live rows are in
    /// them, and the whole scan sees one moment of the table.
    pub async fn iter_matrix(&self, scan: MatrixRead) -> Result<Batches> {
        self.client.iter_matrix(self.name(), scan).await
    }

    /// The same as one grid for each field, whatever memory that takes: 8 bytes for each cell.
    pub async fn read_matrix(&self, read: MatrixRead) -> Result<Batch> {
        self.client.read_matrix(self.name(), read).await
    }

    /// Make a table `name` that keeps bars of this one, with those of the rows that it has now. The nodes keep it up to date.
    pub async fn create_bars(&self, name: &str, bars: &Bars) -> Result<Self> {
        self.client.create_bars(self.name(), name, bars).await?;
        Ok(Self { client: self.client.clone(), series: self.client.table(name).await? })
    }

    /// Let other producers write these keys from now on. Returns how many there were.
    pub async fn retire(&self, keys: &[SeriesKey]) -> Result<usize> {
        self.client.retire(self.name(), keys).await
    }

    /// Change how much is kept, such as `|keep| keep.keep_bytes = Some(500 << 30)`: `keep_days`, `keep_bytes`,
    /// `keep_commits_days` and `keep_commits_bytes`. The next maintenance of a node goes by it.
    pub async fn set_retention(&self, change: impl FnOnce(&mut TableSpec)) -> Result<()> {
        self.series.set_retention(change).await
    }

    /// The table as Iceberg has it, without live rows.
    pub fn stored(&self) -> &Arc<SeriesTable> {
        &self.series
    }
}

/// A time: `"2026-01-05"`, `"2026-01-05T14:30:00.5Z"` (UTC if it does not say), a `SystemTime`, or a number in the unit of the
/// table's time column.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Time {
    /// Days since 1970 for a date, and else micro- or nanoseconds, as the column has them.
    Units(i64),
    At(SystemTime),
    Text(String),
}

impl From<i64> for Time {
    fn from(units: i64) -> Self {
        Self::Units(units)
    }
}

impl From<SystemTime> for Time {
    fn from(at: SystemTime) -> Self {
        Self::At(at)
    }
}

impl From<&str> for Time {
    fn from(text: &str) -> Self {
        Self::Text(text.into())
    }
}

impl From<String> for Time {
    fn from(text: String) -> Self {
        Self::Text(text)
    }
}

const DAY_NS: i128 = 86_400_000_000_000;

impl Time {
    /// The first number of the column that is not before it. That is right for both ends, as the last one is not included.
    fn units(&self, per_day: i64) -> Result<i64> {
        let ns = match self {
            Self::Units(units) => return Ok(*units),
            Self::At(at) => match at.duration_since(UNIX_EPOCH) {
                Ok(after) => after.as_nanos() as i128,
                Err(before) => -(before.duration().as_nanos() as i128),
            },
            Self::Text(text) => arrow_cast::parse::string_to_timestamp_nanos(text)
                .map_err(|error| Error::invalid(format!("{text:?} is no time: {error}")))?
                .into(),
        };
        let units = -(-ns * i128::from(per_day)).div_euclid(DAY_NS);
        i64::try_from(units).map_err(|_| Error::invalid(format!("{self:?} is too far away")))
    }
}

/// A read that is prepared. `Table::scan` makes one.
#[derive(Clone, Debug)]
#[must_use = "nothing is read before `collect`, `last`, `aggregate` or `subscribe`"]
pub struct TableScan {
    table: Table,
    values: Vec<(String, Vec<Component>)>,
    from: Option<Time>,
    until: Option<Time>,
    columns: Option<Vec<String>>,
}

impl TableScan {
    /// Only rows whose `column`, one of the key or of `cluster_by`, has one of these values.
    pub fn with<V: Into<Component>>(mut self, column: &str, values: impl IntoIterator<Item = V>) -> Self {
        self.values.push((column.into(), values.into_iter().map(Into::into).collect()));
        self
    }

    /// Only rows from this time on.
    pub fn from(mut self, time: impl Into<Time>) -> Self {
        self.from = Some(time.into());
        self
    }

    /// Only rows before this time.
    pub fn until(mut self, time: impl Into<Time>) -> Self {
        self.until = Some(time.into());
        self
    }

    /// Only rows from the first time up to the second one, without it.
    pub fn between(self, from: impl Into<Time>, until: impl Into<Time>) -> Self {
        self.from(from).until(until)
    }

    /// Only these columns, which reads less.
    pub fn columns<N: Into<String>>(mut self, names: impl IntoIterator<Item = N>) -> Self {
        self.columns = Some(names.into_iter().map(Into::into).collect());
        self
    }

    /// Read the rows, live ones included. They are in no order.
    pub async fn collect(self) -> Result<Vec<RecordBatch>> {
        let lookup = self.lookup().await?;
        self.table.client.read(self.table.name(), &lookup).await
    }

    /// Read the newest row of each key, live ones included.
    pub async fn last(self) -> Result<RecordBatch> {
        let lookup = self.lookup().await?;
        self.table.client.last(self.table.name(), &lookup).await
    }

    /// Compute bars of these rows now, live ones included.
    pub async fn aggregate(self, bars: &Bars) -> Result<RecordBatch> {
        if self.columns.is_some() {
            return Err(Error::invalid("bars say which columns they need: leave `columns` out"));
        }
        let lookup = self.lookup().await?;
        self.table.client.aggregate(self.table.name(), &lookup, bars).await
    }

    /// Get these rows as they come in. `Start` says whether those of now come first.
    pub async fn subscribe(self, start: Start) -> Result<Subscription> {
        if self.columns.is_some() {
            return Err(Error::invalid("a subscription gives whole rows: leave `columns` out"));
        }
        let (selection, ..) = self.selection().await?;
        self.table.client.subscribe(self.table.name(), selection, start).await
    }

    async fn selection(&self) -> Result<(Selection, TableSpec, Arc<ticklake_iceberg::iceberg::spec::Schema>)> {
        let (spec, schema) = (self.table.series.spec().await?, self.table.series.schema().await?);
        let mut selection = Selection::default();
        for (name, values) in &self.values {
            if !spec.identity().contains(&name.as_str()) {
                let known = spec.identity().join(", ");
                return Err(Error::invalid(format!("rows are found by {known} and by time, and not by {name}")));
            }
            let values = values.iter().cloned().collect();
            // Twice the same column: a row must be in both.
            match selection.values.get_mut(name) {
                Some(known) => known.retain(|value| std::collections::BTreeSet::contains(&values, value)),
                None => _ = selection.values.insert(name.clone(), values),
            }
        }
        if self.from.is_some() || self.until.is_some() {
            let per_day = spec.units_per_day(&schema).ok_or_else(|| Error::invalid("the table has no time"))?;
            selection.from = self.from.as_ref().map(|time| time.units(per_day)).transpose()?;
            selection.until = self.until.as_ref().map(|time| time.units(per_day)).transpose()?;
        }
        Ok((selection, spec, schema))
    }

    async fn lookup(&self) -> Result<Lookup> {
        let (selection, spec, schema) = self.selection().await?;
        let lookup = selection.lookup(&spec, &schema)?;
        Ok(match &self.columns {
            Some(names) => lookup.select(&names.iter().map(String::as_str).collect::<Vec<_>>()),
            None => lookup,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn times_become_numbers_of_the_column() {
        let (day, us, ns) = (1, 86_400_000_000, 86_400_000_000_000);
        let of = |time: Time, per_day| time.units(per_day).ok();
        assert_eq!(of("2026-01-05".into(), day), Some(20_458));
        assert_eq!(of("2026-01-05T00:00:00.000001Z".into(), us), Some(20_458 * us + 1));
        assert_eq!(of("2026-01-05T02:00:00+02:00".into(), ns), Some(20_458 * ns));
        // The next one that the column can have, or the row before would be in.
        assert_eq!(of("2026-01-05T00:00:00.000000001".into(), us), Some(20_458 * us + 1));
        assert_eq!(of("2026-01-05T00:00:01".into(), day), Some(20_459));
        assert_eq!(of("1969-12-31T23:59:59.9999999".into(), us), Some(0));
        assert_eq!(of((UNIX_EPOCH + Duration::from_micros(5)).into(), us), Some(5));
        assert_eq!(of((UNIX_EPOCH - Duration::from_micros(5)).into(), us), Some(-5));
        assert_eq!(of(7.into(), us), Some(7));
        assert_eq!(of("yesterday".into(), us), None);
    }
}
