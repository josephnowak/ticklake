//! Rows that Iceberg does not have yet: files that no snapshot names, and rows in the memory of a node.
//!
//! Each piece comes from a writer that numbers what it accepts, and each snapshot of the table says up to
//! which number it holds the data of each writer. So a read takes the tail first and loads the table
//! after it, and leaves out what the snapshot already has. Nothing is missed and nothing counts twice,
//! whatever is published in between.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_array::{Array, BooleanArray, RecordBatch};
use arrow_ord::partition::partition;
use arrow_select::filter::filter_record_batch;
use iceberg::expr::Bind;
use iceberg::scan::FileScanTask;
use iceberg::spec::{
    DataFile, DataFileFormat, Datum, PrimitiveLiteral, Schema, deserialize_data_file_from_json,
    serialize_data_file_to_json,
};
use iceberg::table::Table;
use serde::{Deserialize, Serialize};
use ticklake_core::{Component, Error, Result, SeriesKey};
use ticklake_iceberg::{iceberg, ours, watermarks};

use crate::grid::time_at;
use crate::matrix::time_datum;
use crate::series::{datum, read_tasks, value};
use crate::spec::{column, missing};
use crate::write::arrow;
use crate::{Lookup, TableSpec};

/// A data file as JSON, with the partition spec that it was written under.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileRef {
    pub spec_id: i32,
    pub file: String,
    /// It is not of the table, but of its list of series: `SeriesTable::stage` gives both.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub is_list: bool,
}

impl FileRef {
    pub fn new(table: &Table, spec_id: i32, file: DataFile) -> Result<Self> {
        let metadata = table.metadata();
        let spec = metadata.partition_spec_by_id(spec_id).ok_or_else(|| missing("partition"))?;
        let kind = spec.partition_type(metadata.current_schema()).map_err(ours)?;
        let file = serialize_data_file_to_json(file, &kind, metadata.format_version()).map_err(ours)?;
        Ok(Self { spec_id, file, is_list: false })
    }

    pub fn open(&self, table: &Table) -> Result<DataFile> {
        let metadata = table.metadata();
        let spec = metadata.partition_spec_by_id(self.spec_id);
        let spec = spec.ok_or_else(|| Error::invalid(format!("no partition spec {}", self.spec_id)))?;
        let schema = metadata.current_schema();
        let kind = spec.partition_type(schema).map_err(ours)?;
        deserialize_data_file_from_json(&self.file, self.spec_id, &kind, schema).map_err(ours)
    }
}

/// Which of two pieces with rows of the same series is the older one: the version of the map under which its node had the
/// series, and then the life of that node. A node publishes what it has of a series before the map gives it to another one,
/// and a life is over before the next one of its node begins.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Age {
    pub map: u64,
    pub life: u64,
}

/// What one writer accepted up to `last`, as files or as rows.
#[derive(Clone, Debug)]
pub struct Piece {
    pub writer: Arc<str>,
    pub last: u64,
    pub age: Age,
    pub data: Data,
}

#[derive(Clone, Debug)]
pub enum Data {
    Files(Vec<FileRef>),
    Rows(RecordBatch),
}

/// Pieces in the order in which they were accepted, for each writer.
#[derive(Clone, Debug, Default)]
pub struct Tail {
    pub pieces: Vec<Piece>,
}

/// What a snapshot of the table does not have of a tail.
#[derive(Debug, Default)]
pub(crate) struct Fresh {
    pub(crate) files: Vec<DataFile>,
    pub(crate) rows: Vec<RecordBatch>,
}

impl Tail {
    /// The pieces that a snapshot of the table does not have.
    pub(crate) fn missing(&self, table: &Table) -> Result<Vec<&Piece>> {
        let held = watermarks(table)?;
        let missing = |piece: &&Piece| held.get(&*piece.writer).is_none_or(|to| piece.last > *to);
        let mut found: Vec<&Piece> = self.pieces.iter().filter(missing).collect();
        // In a table with unique rows the last one counts. Those of one writer are in their order.
        found.sort_by_key(|piece| piece.age);
        Ok(found)
    }

    pub(crate) fn fresh(&self, table: &Table) -> Result<Fresh> {
        let mut fresh = Fresh::default();
        for piece in self.missing(table)? {
            match &piece.data {
                Data::Files(files) => {
                    for file in files {
                        fresh.files.push(file.open(table)?);
                    }
                }
                Data::Rows(rows) => fresh.rows.push(rows.clone()),
            }
        }
        Ok(fresh)
    }
}

/// Rows by the values of some columns and by time: a `Lookup` in a form that travels and that rows in
/// memory can be compared with.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Selection {
    /// Per column of the identity, the values that it may have.
    pub values: BTreeMap<String, BTreeSet<Component>>,
    /// In the unit of the time column: from this one, and up to that one without it.
    pub from: Option<i64>,
    pub until: Option<i64>,
}

impl Selection {
    /// The same rows as a lookup, or more if it also asks for values outside the identity.
    pub fn of(lookup: &Lookup, spec: &TableSpec) -> Self {
        let component = |value: &Datum| match value.literal() {
            PrimitiveLiteral::Int(value) => Some(i64::from(*value).into()),
            PrimitiveLiteral::Long(value) => Some((*value).into()),
            PrimitiveLiteral::String(value) => Some(value.as_str().into()),
            _ => None,
        };
        let values = spec.identity().into_iter().filter_map(|name| {
            let values = lookup.values(name)?.iter().map(component).collect::<Option<_>>()?;
            Some((name.to_owned(), values))
        });
        let time = |bound: &Option<Datum>| bound.as_ref().and_then(crate::grid::time_of);
        Self { values: values.collect(), from: time(&lookup.from), until: time(&lookup.until) }
    }

    /// Whether it asks for a series, whatever the time.
    pub fn wants(&self, identity: &[&str], series: &SeriesKey) -> bool {
        let known = identity.iter().zip(series.components());
        known
            .filter_map(|(name, part)| Some((self.values.get(*name)?, part)))
            .all(|(wanted, part)| wanted.contains(part))
    }

    pub fn lookup(&self, spec: &TableSpec, schema: &Schema) -> Result<Lookup> {
        let mut lookup = Lookup::default();
        for (name, values) in &self.values {
            let kind = column(schema, name)?;
            let values = values.iter().map(|value| datum(kind, value)).collect::<Result<Vec<_>>>()?;
            lookup = lookup.with(name, values);
        }
        let time = |bound: i64| {
            let name = spec.time.as_deref().ok_or_else(|| Error::invalid("the table has no time"))?;
            time_datum(column(schema, name)?, bound)
        };
        lookup.from = self.from.map(time).transpose()?;
        lookup.until = self.until.map(time).transpose()?;
        Ok(lookup)
    }

    /// The rows of a batch that it asks for, or `None` if there are none.
    pub fn filter(&self, rows: &RecordBatch, spec: &TableSpec) -> Result<Option<RecordBatch>> {
        if rows.num_rows() == 0 {
            return Ok(None);
        }
        if self.values.is_empty() && self.from.is_none() && self.until.is_none() {
            return Ok(Some(rows.clone()));
        }
        let mut keep = vec![true; rows.num_rows()];
        for (name, wanted) in &self.values {
            let column = rows.column_by_name(name).ok_or_else(|| missing(name))?;
            for run in partition(std::slice::from_ref(column)).map_err(arrow)?.ranges() {
                if !wanted.contains(&value(column, run.start, name)?) {
                    keep[run].fill(false);
                }
            }
        }
        if self.from.is_some() || self.until.is_some() {
            let name = spec.time.as_deref().ok_or_else(|| Error::invalid("the table has no time"))?;
            let times = rows.column_by_name(name).ok_or_else(|| missing(name))?;
            for (row, keep) in keep.iter_mut().enumerate() {
                let time = if times.is_null(row) { None } else { time_at(times, row) };
                let inside =
                    |time| self.from.is_none_or(|from| from <= time) && self.until.is_none_or(|end| time < end);
                *keep &= time.is_some_and(inside);
            }
        }
        if !keep.contains(&true) {
            return Ok(None);
        }
        filter_record_batch(rows, &BooleanArray::from(keep)).map(Some).map_err(arrow)
    }
}

/// Read files that no snapshot names, as a scan of the table reads its own.
pub(crate) async fn read_files(table: &Table, files: Vec<DataFile>, lookup: &Lookup) -> Result<Vec<RecordBatch>> {
    if files.is_empty() {
        return Ok(Vec::new());
    }
    read_tasks(table, tasks_of(table, files, lookup)?).await
}

pub(crate) fn tasks_of(table: &Table, files: Vec<DataFile>, lookup: &Lookup) -> Result<Vec<FileScanTask>> {
    let schema = table.metadata().current_schema();
    let spec = TableSpec::of(table.metadata())?;
    let predicate = lookup.predicate(&spec)?.bind(schema.clone(), true).map_err(ours)?;
    let ids = match &lookup.columns {
        None => schema.as_struct().fields().iter().map(|field| field.id).collect(),
        Some(names) => {
            let id = |name: &String| schema.field_id_by_name(name).ok_or_else(|| missing(name));
            names.iter().map(id).collect::<Result<Vec<_>>>()?
        }
    };
    let task = |file: DataFile| {
        FileScanTask::builder()
            .with_file_size_in_bytes(file.file_size_in_bytes())
            .with_start(0)
            .with_length(file.file_size_in_bytes())
            .with_record_count(Some(file.record_count()))
            .with_data_file_path(file.file_path().to_owned())
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(schema.clone())
            .with_case_sensitive(true)
            .with_project_field_ids(ids.clone())
            .with_predicate(Some(predicate.clone()))
            .build()
    };
    files.into_iter().map(task).collect::<iceberg::Result<_>>().map_err(ours)
}
