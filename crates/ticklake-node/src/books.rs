//! Order books in the lake: see `ticklake_finance::OrderBook` for what their tables hold.
//!
//! A snapshot has the books that changed since the one before, and the first one of each UTC day has all that are not
//! empty. So a read looks back one day at most, and a book that does not change costs nothing.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, TimestampMicrosecondArray};
use iceberg::spec::{Datum, PrimitiveType};
use ticklake_core::{Error, Result, SeriesKey};
use ticklake_finance::{
    BOOK, BookSpec, Change as BookChange, OrderBook, book_tables, changes, month_of, snapshot_rows,
};
use ticklake_iceberg::{Change, Remove, iceberg, watermarks};
use ticklake_table::{Lookup, SeriesTable, rows_by_series};

use crate::client::Client;

const DAY_US: i64 = 86_400_000_000;
/// The watermark of a table of snapshots: the time of the last one.
const UPTO: &str = "book";
/// With fewer rows than this in a commit, the next one covers more days.
const SMALL: usize = 100_000;

fn at(time: i64) -> Datum {
    Datum::timestamp_micros(time)
}

type Books = HashMap<SeriesKey, OrderBook>;

impl Client {
    /// Create the tables of a book. `key` has the key columns with their types, and those of `cluster_by`.
    pub async fn create_book(
        &self,
        spec: &BookSpec,
        key: &[(String, PrimitiveType)],
        cluster_by: &[String],
    ) -> Result<()> {
        spec.check()?;
        if DAY_US % spec.every != 0 {
            return Err(Error::invalid("the time between snapshots must divide a day"));
        }
        let [(deltas, first), (snapshots, second)] = book_tables(key, cluster_by)?;
        self.create_table(&spec.deltas(), &deltas, first).await?;
        self.create_table(&spec.snapshots(), &snapshots, second).await?;
        let text = serde_json::to_string(spec).map_err(|error| Error::invalid(error.to_string()))?;
        let set = HashMap::from([(BOOK.to_owned(), text)]);
        let catalog = &self.shared.catalog;
        catalog.alter(&spec.snapshots(), |_, builder| builder.set_properties(set.clone()).map(Some)).await?;
        Ok(())
    }

    /// What a book is, by its name.
    pub async fn book_spec(&self, name: &str) -> Result<BookSpec> {
        let table = self.shared.catalog.load(&format!("{name}_snapshots")).await?;
        spec_of(&table)?.ok_or_else(|| Error::NotFound(format!("book {name}")))
    }

    /// The books of some series as the snapshots up to a time have them, and that time, if there is one.
    async fn stored_books(&self, spec: &BookSpec, lookup: &Lookup, until: i64) -> Result<(Books, Option<i64>)> {
        let table = self.table(&spec.snapshots()).await?;
        let loaded = self.shared.catalog.load(&spec.snapshots()).await?;
        let Some(&last) = watermarks(&loaded)?.get(UPTO) else { return Ok((Books::new(), None)) };
        let last = (last as i64).min(until.div_euclid(spec.every) * spec.every);
        let day = last.div_euclid(DAY_US) * DAY_US;
        let lookup = lookup.clone().from(at(day)).until(at(last + 1));
        let rows = table.read(&lookup).await?;
        let table_spec = table.spec().await?;
        let mut books = Books::new();
        for (series, rows) in rows_by_series(&rows, &table_spec.identity())? {
            // The newest snapshot of the series.
            let times: Vec<i64> = ticklake_table::times_of(&rows, ticklake_finance::TIME)?;
            let newest = times.iter().max().copied().unwrap_or(0);
            let keep: Vec<bool> = times.iter().map(|&time| time == newest).collect();
            let rows = arrow_select::filter::filter_record_batch(&rows, &keep.into());
            let rows = rows.map_err(|error| Error::invalid(error.to_string()))?;
            books.insert(series, OrderBook::restore(spec.level, &rows)?);
        }
        Ok((books, Some(last)))
    }

    /// The changes of each series after a time and up to another, that one included.
    async fn book_changes(
        &self,
        spec: &BookSpec,
        lookup: &Lookup,
        after: Option<i64>,
        until: i64,
    ) -> Result<BTreeMap<SeriesKey, (RecordBatch, Vec<BookChange>)>> {
        let mut lookup = lookup.clone().until(at(until + 1));
        if let Some(after) = after {
            lookup = lookup.from(at(after + 1));
        }
        let identity = self.table(&spec.deltas()).await?.spec().await?;
        let rows = self.read(&spec.deltas(), &lookup).await?;
        let mut found = BTreeMap::new();
        for (series, rows) in rows_by_series(&rows, &identity.identity())? {
            let changes = changes(std::slice::from_ref(&rows))?;
            found.insert(series, (rows, changes));
        }
        Ok(found)
    }

    /// The book of one series at some times, in order, with every change up to each, live ones included. `lookup` gives
    /// the key. A key that has no changes at all is `NotFound`: an empty book would hide a wrong name.
    pub async fn books_at(&self, name: &str, lookup: &Lookup, times: &[i64]) -> Result<Vec<OrderBook>> {
        let spec = self.book_spec(name).await?;
        let (Some(&first), Some(&last)) = (times.first(), times.last()) else { return Ok(Vec::new()) };
        if !times.is_sorted() {
            return Err(Error::invalid("times must be in order"));
        }
        let (stored, after) = self.stored_books(&spec, lookup, first).await?;
        let changes = self.book_changes(&spec, lookup, after, last).await?;
        if stored.len() > 1 || changes.len() > 1 {
            return Err(Error::invalid("a book is of one series: give its whole key"));
        }
        if stored.is_empty() && changes.is_empty() && self.last(&spec.deltas(), lookup).await?.num_rows() == 0 {
            return Err(Error::NotFound(format!("{name} has no changes of this key")));
        }
        let mut book = stored.into_values().next().unwrap_or_else(|| OrderBook::new(spec.level));
        let mut waiting =
            changes.into_values().next().map_or_else(Vec::new, |(_, changes)| changes).into_iter().peekable();
        let mut found = Vec::with_capacity(times.len());
        for &time in times {
            while let Some(change) = waiting.next_if(|change| change.time <= time) {
                book.take(&change);
            }
            found.push(book.clone());
        }
        Ok(found)
    }

    /// Make the snapshots of a book that are due. Returns the time of the last one, if there was anything to do.
    pub async fn advance_book(&self, name: &str) -> Result<Option<i64>> {
        let spec = self.book_spec(name).await?;
        let due = spec.due(self.shared.clock.now_us());
        let (mut done, mut days) = (None, 1);
        while let Some((time, rows)) = self.next_snapshots(&spec, due, days).await? {
            done = Some(time);
            // Quiet days go together, and a busy one alone.
            days = if rows < SMALL { (days * 2).min(64) } else { 1 };
        }
        Ok(done)
    }

    /// The snapshots of so many days, in one commit. Returns the time of the last one, and how many rows it took.
    async fn next_snapshots(&self, spec: &BookSpec, due: i64, days: i64) -> Result<Option<(i64, usize)>> {
        let everything = Lookup::default();
        let (books, last) = self.stored_books(spec, &everything, due).await?;
        let last = match last {
            Some(last) => last,
            None => match self.first_time(&spec.deltas()).await? {
                Some(first) => (first - 1).div_euclid(spec.every) * spec.every,
                None => return Ok(None),
            },
        };
        let until = due.min((last.div_euclid(DAY_US) + days) * DAY_US);
        if until <= last {
            return Ok(None);
        }
        let (rows, work) = self.make_snapshots(spec, books, last, until).await?;
        let watermarks = BTreeMap::from([(UPTO.to_owned(), until as u64)]);
        let change = Change { watermarks, must_advance: true, ..Change::default() };
        self.table(&spec.snapshots()).await?.write(&rows, change).await?;
        Ok(Some((until, work)))
    }

    /// Make the snapshots of a book again from the month that has a time, because changes came later than `lateness`, or
    /// were corrected.
    pub async fn rebuild_book(&self, name: &str, from: i64) -> Result<()> {
        let spec = self.book_spec(name).await?;
        let mut month = month_of(from)?;
        let mut tries = 0;
        loop {
            let loaded = self.shared.catalog.load(&spec.snapshots()).await?;
            let Some(&done) = watermarks(&loaded)?.get(UPTO) else { return Ok(()) };
            let done = done as i64;
            if month.start > done {
                return Ok(());
            }
            // What was there before the month, and then all of the month.
            let (books, _) = self.stored_books(&spec, &Lookup::default(), month.start - spec.every).await?;
            let until = done.min(month.end - spec.every);
            let (rows, _) = self.make_snapshots(&spec, books, month.start - spec.every, until).await?;
            let since = loaded.metadata().current_snapshot().map(|snapshot| snapshot.snapshot_id());
            let change = Change { remove: Remove::Partitions { since }, ..Change::default() };
            match self.table(&spec.snapshots()).await?.write(&rows, change).await {
                // Newer snapshots came in meanwhile.
                Err(Error::Outdated(_)) if tries < 10 => tries += 1,
                Err(error) => return Err(error),
                Ok(_) => (month, tries) = (month_of(month.end)?, 0),
            }
        }
    }

    /// The snapshots after a time, when the books were these, and up to another. Also how many rows that took.
    async fn make_snapshots(
        &self,
        spec: &BookSpec,
        mut books: Books,
        last: i64,
        until: i64,
    ) -> Result<(RecordBatch, usize)> {
        let mut changes = self.book_changes(spec, &Lookup::default(), Some(last), until).await?;
        let mut work: usize = changes.values().map(|(_, changes)| changes.len()).sum();
        let snapshots = self.table(&spec.snapshots()).await?;
        let table_spec = snapshots.spec().await?;
        let key: Vec<String> = table_spec.identity().into_iter().map(str::to_owned).collect();
        let schema = snapshots.schema().await?;
        let target = ticklake_table::arrow_schema(&schema)?;
        // At the start of a day come all that are not empty, also those that did not change.
        let first_day = (last.div_euclid(DAY_US) + 1) * DAY_US;
        let all: BTreeSet<SeriesKey> = books.keys().chain(changes.keys()).cloned().collect();
        let mut parts = Vec::new();
        for series in all {
            let mut book = books.remove(&series).unwrap_or_else(|| OrderBook::new(spec.level));
            let own = changes.remove(&series).map_or_else(Vec::new, |(_, changes)| changes);
            let mut own = own.into_iter().peekable();
            let row = ticklake_table::series_row(&series, &table_spec.identity(), &schema)?;
            let mut day = first_day;
            loop {
                // The first snapshot that has the next change, or the next day if that comes first.
                let next = own.peek().map(|change| (change.time + spec.every - 1).div_euclid(spec.every) * spec.every);
                let time = next.map_or(day, |next| next.min(day));
                if time > until {
                    break;
                }
                while let Some(change) = own.next_if(|change| change.time <= time) {
                    book.take(&change);
                }
                if time < day || !book.is_empty() || book.unknown > 0 {
                    let at: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![time]));
                    let rows = snapshot_rows(&[(&row, 0, &book)], &key, at)?;
                    work += rows.num_rows();
                    parts.push(ticklake_table::named(&target, &rows)?);
                }
                if time == day {
                    day += DAY_US;
                }
            }
        }
        let rows = arrow_select::concat::concat_batches(&target, &parts);
        let rows = rows.map_err(|error| Error::invalid(error.to_string()))?;
        Ok((rows, work))
    }

    /// The first time of any row of a table, by the bounds of its files.
    async fn first_time(&self, name: &str) -> Result<Option<i64>> {
        let table: Arc<SeriesTable> = self.table(name).await?;
        table.first_time(&self.whole_tail(&table).await?).await
    }
}

/// The book that a table of snapshots is of.
pub(crate) fn spec_of(table: &iceberg::table::Table) -> Result<Option<BookSpec>> {
    let text = table.metadata().properties().get(BOOK);
    let spec = text.map(|text| serde_json::from_str(text)).transpose();
    spec.map_err(|error| Error::invalid(format!("{BOOK}: {error}")))
}
