use std::collections::BTreeMap;

use arrow_array::RecordBatch;
use futures_util::TryStreamExt;
use iceberg::expr::{Predicate, Reference};
use iceberg::scan::TableScan;
use iceberg::spec::{Datum, PrimitiveLiteral};
use iceberg::table::Table;
use ticklake_core::{Component, Error, Result, Span};
use ticklake_iceberg::{iceberg, ours};

use crate::TableSpec;
use crate::encode::cores;

/// Rows by any part of their identity, and by time: one option, every option of an underlying, or
/// an option without knowing its underlying.
#[derive(Clone, Debug, Default)]
pub struct Lookup {
    /// Per column, the values that it may have.
    values: BTreeMap<String, Vec<Datum>>,
    pub(crate) from: Option<Datum>,
    pub(crate) until: Option<Datum>,
    pub(crate) columns: Option<Vec<String>>,
    pub(crate) snapshot: Option<i64>,
}

impl Lookup {
    /// Only rows whose `column` has one of these values.
    pub fn with(mut self, column: &str, values: impl IntoIterator<Item = Datum>) -> Self {
        self.values.insert(column.into(), values.into_iter().collect());
        self
    }

    pub fn from(mut self, time: Datum) -> Self {
        self.from = Some(time);
        self
    }

    /// Up to this time, without it.
    pub fn until(mut self, time: Datum) -> Self {
        self.until = Some(time);
        self
    }

    pub fn select(mut self, columns: &[&str]) -> Self {
        self.columns = Some(columns.iter().map(|&name| name.to_owned()).collect());
        self
    }

    pub fn at(mut self, snapshot: i64) -> Self {
        self.snapshot = Some(snapshot);
        self
    }

    /// The values that it gives for a column.
    pub(crate) fn values(&self, column: &str) -> Option<&Vec<Datum>> {
        self.values.get(column)
    }

    /// Where the series that it asks for are placed, to ask only their nodes. A lookup that does not
    /// say the first cluster column asks everywhere: `SeriesTable::spans` finds it out from the key.
    pub fn spans(&self, spec: &TableSpec) -> Result<Vec<Span>> {
        let placement = spec.placement()?;
        // Every combination of the values that it gives.
        let mut known: Vec<Vec<Option<Component>>> = vec![Vec::new()];
        for name in spec.identity() {
            let values = match self.values.get(name) {
                None => vec![None],
                Some(values) => values.iter().map(|value| component(name, value).map(Some)).collect::<Result<_>>()?,
            };
            let longer = |start: &Vec<_>| {
                let start = start.clone();
                values.iter().map(move |value| start.iter().chain([value]).cloned().collect()).collect::<Vec<_>>()
            };
            known = known.iter().flat_map(longer).collect();
        }
        let mut spans = known.iter().map(|known| placement.span(known)).collect::<Result<Vec<_>>>()?;
        spans.sort_by_key(|span| (span.first(), span.last()));
        spans.dedup();
        Ok(spans)
    }

    pub(crate) fn predicate(&self, spec: &TableSpec) -> Result<Predicate> {
        let mut filter = Predicate::AlwaysTrue;
        for (column, values) in &self.values {
            let column = Reference::new(column);
            filter = filter.and(match values.as_slice() {
                [one] => column.equal_to(one.clone()),
                many => column.is_in(many.iter().cloned()),
            });
        }
        if self.from.is_some() || self.until.is_some() {
            let time = spec.time.as_deref().ok_or_else(|| Error::invalid("the table has no time"))?;
            let time = || Reference::new(time);
            let from = self.from.iter().map(|from| time().greater_than_or_equal_to(from.clone()));
            let until = self.until.iter().map(|until| time().less_than(until.clone()));
            filter = from.chain(until).fold(filter, Predicate::and);
        }
        Ok(filter)
    }

    /// The scan of the table's files. Partitions, the bounds of files and those of row groups prune it.
    pub fn scan(&self, table: &Table) -> Result<TableScan> {
        let bounded = self.from.is_some() || self.until.is_some();
        let spec = if bounded { TableSpec::of(table.metadata())? } else { TableSpec::new(&[], &[], None) };
        let filter = self.predicate(&spec)?;
        let mut scan = table.scan().with_filter(filter).with_row_group_filtering_enabled(true);
        scan = scan.with_row_selection_enabled(true).with_concurrency_limit(cores());
        if let Some(columns) = &self.columns {
            scan = scan.select(columns);
        }
        if let Some(snapshot) = self.snapshot {
            scan = scan.snapshot_id(snapshot);
        }
        scan.build().map_err(ours)
    }

    /// The rows, in no order between files.
    pub async fn read(&self, table: &Table) -> Result<Vec<RecordBatch>> {
        let stream = self.scan(table)?.to_arrow().await.map_err(ours)?;
        stream.try_collect().await.map_err(ours)
    }

    /// The files that a read opens.
    pub async fn files(&self, table: &Table) -> Result<Vec<String>> {
        let tasks = self.scan(table)?.plan_files().await.map_err(ours)?;
        let paths = tasks.map_ok(|task| task.data_file_path().to_owned());
        paths.try_collect().await.map_err(ours)
    }
}

fn component(column: &str, value: &Datum) -> Result<Component> {
    match value.literal() {
        PrimitiveLiteral::Int(value) => Ok(i64::from(*value).into()),
        PrimitiveLiteral::Long(value) => Ok((*value).into()),
        PrimitiveLiteral::String(value) => Ok(value.as_str().into()),
        _ => Err(Error::invalid(format!("{column} cannot be {value}: keys are integers or text"))),
    }
}
