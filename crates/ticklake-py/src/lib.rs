//! `ticklake._core`: the Rust side of the Python package. It moves Arrow data and numbers, and
//! `python/ticklake/__init__.py` gives them a comfortable form.

// Python passes them by name.
#![allow(clippy::too_many_arguments)]
// Python has its own way to show them.
#![allow(missing_debug_implementations)]

mod finance;
mod live;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use arrow::array::{Array, ArrayData, Float64Array, RecordBatch, make_array};
use arrow::datatypes::Schema as ArrowSchema;
use arrow::ffi_stream::ArrowArrayStreamReader;
use arrow::pyarrow::PyArrowType;
use futures_util::{Stream, stream};
use pyo3::create_exception;
use pyo3::exceptions::PyException;
use pyo3::prelude::*;
use pyo3::types::PyTuple;
use serde::Deserialize;
use ticklake::core::{Component, Error, SeriesKey};
use ticklake::finance::{BookSpec, Side};
use ticklake::iceberg::iceberg::arrow::{arrow_schema_to_schema_auto_assign_ids, schema_to_arrow_schema};
use ticklake::iceberg::iceberg::spec::{PrimitiveType, Transform};
use ticklake::iceberg::{Change, Divide, Goal, Remove, Split, ours};
use ticklake::node::{
    Client, Keep, NodeState, Overflow, ProducerSettings, ReplaySettings, Shared, Start, decode_chunk,
};
use ticklake::table::{
    Bars, BatchSize, Calendar, FileRef, Life, Load, Lookup, Matrix, MatrixRead, Order, Selection, SeriesTable,
    TableSpec, Together,
};
use ticklake::{CacheLimits, Serve, cached, open_store, own_identity, serve, share};
use ticklake_control::Member;
use ticklake_sql::Sql;
use tokio::runtime::Runtime;
use tokio::sync::Mutex;

use live::{
    Batches, DenseBatches, LiveBars, Mirror, Node, Pinned, Plan, Producer, Replay, Server, Serving, Subscription,
};

create_exception!(_core, TicklakeError, PyException, "What every error of Ticklake is.");
create_exception!(_core, InvalidRequest, TicklakeError, "A request that cannot be right.");
create_exception!(_core, NotFound, TicklakeError);
create_exception!(_core, AlreadyExists, TicklakeError);
create_exception!(_core, Unavailable, TicklakeError, "The cluster is changing or does not answer: try again.");
create_exception!(_core, Forbidden, TicklakeError);
create_exception!(_core, Claimed, TicklakeError, "Another producer writes this key.");

fn raise(error: Error) -> PyErr {
    let text = error.to_string();
    match error {
        Error::InvalidRequest(message) => InvalidRequest::new_err(message),
        Error::NotFound(message) => NotFound::new_err(message),
        Error::AlreadyExists(message) => AlreadyExists::new_err(message),
        Error::Unavailable(message) => Unavailable::new_err(message),
        Error::Forbidden(message) => Forbidden::new_err(message),
        Error::Claimed(message) => Claimed::new_err(message),
        _ => TicklakeError::new_err(text),
    }
}

fn wrong(error: impl std::fmt::Display) -> PyErr {
    InvalidRequest::new_err(error.to_string())
}

fn runtime() -> &'static Runtime {
    static RUNTIME: OnceLock<Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        let built = tokio::runtime::Builder::new_multi_thread().enable_all().thread_name("ticklake").build();
        built.expect("a runtime")
    })
}

/// Wait without holding the interpreter, and stop when Python is interrupted.
fn wait<T: Send>(py: Python<'_>, work: impl Future<Output = Result<T, Error>> + Send) -> PyResult<T> {
    py.detach(|| {
        runtime().block_on(async {
            tokio::pin!(work);
            loop {
                match tokio::time::timeout(Duration::from_millis(200), &mut work).await {
                    Ok(done) => return done.map_err(raise),
                    Err(_) => Python::attach(|py| py.check_signals())?,
                }
            }
        })
    })
}

#[derive(FromPyObject)]
enum Part {
    Int(i64),
    Str(String),
}

type Key = Vec<Part>;

fn key(parts: Key) -> PyResult<SeriesKey> {
    let part = |part| match part {
        Part::Int(value) => Component::from(value),
        Part::Str(value) => Component::from(value.as_str()),
    };
    SeriesKey::new(parts.into_iter().map(part).collect::<Vec<_>>()).map_err(raise)
}

fn keys(all: Vec<Key>) -> PyResult<Vec<SeriesKey>> {
    all.into_iter().map(key).collect()
}

fn key_to_python<'py>(py: Python<'py>, key: &SeriesKey) -> PyResult<Bound<'py, PyTuple>> {
    let part = |part: &Component| match part {
        Component::Int(value) => Ok(value.into_pyobject(py)?.into_any()),
        Component::Str(value) => Ok::<_, PyErr>((**value).into_pyobject(py)?.into_any()),
    };
    PyTuple::new(py, key.components().iter().map(part).collect::<PyResult<Vec<_>>>()?)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Definition {
    key: Vec<String>,
    cluster_by: Vec<String>,
    time: Option<String>,
    /// Columns and transforms, such as `day` or `bucket[16]`.
    partition: Option<Vec<(String, String)>>,
    /// The bytes and the keys that a partition should have, if it is not given by columns.
    auto: Option<(Option<u64>, Option<u64>)>,
    file_bytes: Option<u64>,
    file_rows: Option<u64>,
    file_keys: Option<u64>,
    time_first: bool,
    unique: bool,
    known_at: Option<String>,
    keep_days: Option<u32>,
    keep_bytes: Option<u64>,
    keep_commits_days: Option<u32>,
    keep_commits_bytes: Option<u64>,
    claim_idle_s: Option<u32>,
    units: BTreeMap<String, u32>,
}

impl Definition {
    fn spec(self) -> PyResult<TableSpec> {
        let key: Vec<&str> = self.key.iter().map(String::as_str).collect();
        let cluster: Vec<&str> = self.cluster_by.iter().map(String::as_str).collect();
        let mut spec = TableSpec::new(&key, &cluster, self.time.as_deref());
        if let Some(partition) = &self.partition {
            let divide =
                |(column, by): &(String, String)| Ok(Divide::new(column, Transform::from_str(by).map_err(wrong)?));
            spec.partition = partition.iter().map(divide).collect::<PyResult<_>>()?;
        }
        spec.goal = self.auto.map(|(bytes, keys)| Goal { bytes, keys });
        let bytes = self.file_bytes.unwrap_or(Split::default().bytes);
        spec.split = Split { bytes, rows: self.file_rows, keys: self.file_keys };
        spec.order = if self.time_first { Order::Time } else { Order::Series };
        spec.unique = self.unique;
        spec.known_at = self.known_at;
        spec.keep_days = self.keep_days;
        spec.keep_bytes = self.keep_bytes;
        spec.keep_commits_days = self.keep_commits_days;
        spec.keep_commits_bytes = self.keep_commits_bytes;
        spec.claim_idle_s = self.claim_idle_s;
        spec.units = self.units;
        Ok(spec)
    }
}

type Grids = Vec<(String, PyArrowType<ArrayData>)>;
/// The columns of a table, its identity, its key, its time, and the column that says when rows became known.
type Described = (PyArrowType<ArrowSchema>, Vec<String>, Vec<String>, Option<String>, Option<String>);
/// A series, and when it was listed and delisted.
type Listed = (Key, Option<i64>, Option<i64>);
/// A name, an address, and if the node answers, whether it leads and its memory.
type Seen = (String, String, Option<(bool, usize, Vec<Failing>)>);
/// What does not work, for which table, the error, and for how many seconds.
type Failing = (String, String, String, f64);

/// Batches as a thread of their own reads them, a few ahead: they can come from Python, or from files. It ends when nobody
/// takes them any more.
fn stream_of(reader: ArrowArrayStreamReader) -> impl Stream<Item = Result<RecordBatch, Error>> + Send {
    let (sender, batches) = tokio::sync::mpsc::channel(4);
    std::thread::spawn(move || {
        for batch in reader {
            let batch = batch.map_err(|error| Error::invalid(error.to_string()));
            let failed = batch.is_err();
            if sender.blocking_send(batch).is_err() || failed {
                break;
            }
        }
    });
    stream::unfold(batches, async |mut batches| batches.recv().await.map(|batch| (batch, batches)))
}

fn change(replace: bool) -> Change {
    let remove = if replace { Remove::Partitions { since: None } } else { Remove::Nothing };
    Change { remove, ..Change::default() }
}

async fn lookup(client: &Client, table: &str, selection: &str, columns: Option<Vec<String>>) -> Result<Lookup, Error> {
    lookup_of(&*client.table(table).await?, selection, columns).await
}

async fn lookup_of(table: &SeriesTable, selection: &str, columns: Option<Vec<String>>) -> Result<Lookup, Error> {
    let selection: Selection = serde_json::from_str(selection).map_err(|error| Error::invalid(error.to_string()))?;
    let lookup = selection.lookup(&table.spec().await?, &*table.schema().await?)?;
    Ok(match columns {
        None => lookup,
        Some(names) => lookup.select(&names.iter().map(String::as_str).collect::<Vec<_>>()),
    })
}

fn out(batches: Vec<RecordBatch>) -> Vec<PyArrowType<RecordBatch>> {
    batches.into_iter().map(PyArrowType).collect()
}

fn scan_of(
    calendar: Vec<i64>,
    by_day: bool,
    fields: Option<Vec<String>>,
    series: Option<Vec<Key>>,
    lives: Option<Vec<Listed>>,
    rows: Option<usize>,
    bytes: usize,
    ahead: (usize, usize),
) -> PyResult<MatrixRead> {
    let calendar = if by_day { Calendar::Days(calendar) } else { Calendar::Times(calendar) };
    let life = |(series, from, until)| Ok::<(SeriesKey, Life), PyErr>((key(series)?, (from, until)));
    Ok(MatrixRead {
        calendar,
        fields,
        series: series.map(keys).transpose()?,
        lives: lives.map(|lives| lives.into_iter().map(life).collect::<PyResult<_>>()).transpose()?,
        size: rows.map_or(BatchSize::Bytes(bytes), BatchSize::Rows),
        overlap: ahead.0,
        prefetch: ahead.1,
    })
}

/// The price, size and number of orders of each level.
type Levels = Vec<(f64, f64, usize)>;
/// The last number, how many changes were of unknown orders, the bids and the asks.
type Book = (Option<i64>, u64, Levels, Levels);
/// The schema of an answer and its rows.
type Answer = (PyArrowType<ArrowSchema>, Vec<PyArrowType<RecordBatch>>);

/// A lake, as this process sees it.
#[pyclass(frozen)]
struct Lake {
    client: Client,
    shared: Shared,
}

#[pymethods]
impl Lake {
    #[new]
    fn new(py: Python<'_>, url: String, cache_bytes: u64, cache_disk: Option<(PathBuf, u64)>) -> PyResult<Self> {
        wait(py, async move {
            let mut store = open_store(&url).await?;
            if cache_bytes > 0 || cache_disk.is_some() {
                store = cached(store, &url, CacheLimits { memory_bytes: cache_bytes, disk: cache_disk });
            }
            let shared = share(store, &url, own_identity()?);
            Ok(Self { client: Client::new(shared.clone()), shared })
        })
    }

    fn create_table(
        &self,
        py: Python<'_>,
        name: &str,
        schema: PyArrowType<ArrowSchema>,
        definition: &str,
    ) -> PyResult<()> {
        let definition: Definition = serde_json::from_str(definition).map_err(wrong)?;
        let spec = definition.spec()?;
        let needed = |name: &str| spec.identity().contains(&name) || spec.time.as_deref() == Some(name);
        let fields = schema.0.fields().iter().map(|field| {
            let nullable = field.is_nullable() && !needed(field.name());
            field.as_ref().clone().with_nullable(nullable)
        });
        let schema = ArrowSchema::new(fields.collect::<Vec<_>>());
        let schema = arrow_schema_to_schema_auto_assign_ids(&schema).map_err(|error| raise(ours(error)))?;
        wait(py, async { self.client.create_table(name, &spec, schema).await.map(|_| ()) })
    }

    /// The columns of a table, its identity, its time, and a day in the unit of its time.
    fn describe(&self, py: Python<'_>, name: &str) -> PyResult<Described> {
        let (schema, spec) = wait(py, async {
            let table = self.client.table(name).await?;
            Ok((table.schema().await?, table.spec().await?))
        })?;
        let arrow = schema_to_arrow_schema(&schema).map_err(|error| raise(ours(error)))?;
        let identity = spec.identity().into_iter().map(str::to_owned).collect();
        Ok((PyArrowType(arrow), identity, spec.key, spec.time, spec.known_at))
    }

    /// What a table was made with, and its partitions of now.
    fn definition(&self, py: Python<'_>, name: &str) -> PyResult<String> {
        let spec = wait(py, async { self.client.table(name).await?.spec().await })?;
        let partition: Vec<_> = spec.partition.iter().map(|by| (&by.column, by.by.to_string())).collect();
        let definition = serde_json::json!({
            "key": spec.key,
            "cluster_by": spec.cluster_by,
            "time": spec.time,
            "partition": partition,
            "auto": spec.goal.map(|goal| (goal.bytes, goal.keys)),
            "file_bytes": spec.split.bytes,
            "file_rows": spec.split.rows,
            "file_keys": spec.split.keys,
            "time_first": spec.order == Order::Time,
            "unique": spec.unique,
            "known_at": spec.known_at,
            "keep_days": spec.keep_days,
            "keep_bytes": spec.keep_bytes,
            "keep_commits_days": spec.keep_commits_days,
            "keep_commits_bytes": spec.keep_commits_bytes,
            "claim_idle_s": spec.claim_idle_s,
            "units": spec.units,
        });
        Ok(definition.to_string())
    }

    /// Set the limits that are given, by their names. `None` is no limit.
    fn set_retention(&self, py: Python<'_>, name: &str, limits: BTreeMap<String, Option<u64>>) -> PyResult<()> {
        let days = |limit: Option<u64>| limit.map(|days| u32::try_from(days).unwrap_or(u32::MAX));
        let change = |spec: &mut TableSpec| {
            for (name, limit) in limits {
                match &*name {
                    "keep_days" => spec.keep_days = days(limit),
                    "keep_bytes" => spec.keep_bytes = limit,
                    "keep_commits_days" => spec.keep_commits_days = days(limit),
                    _ => spec.keep_commits_bytes = limit,
                }
            }
        };
        wait(py, async { self.client.table(name).await?.set_retention(change).await })
    }

    fn tables(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        wait(py, self.shared.catalog.live_tables())
    }

    fn drop_table(&self, py: Python<'_>, name: &str, delete_files: bool) -> PyResult<()> {
        wait(py, self.client.drop_table(name, delete_files))
    }

    fn write(
        &self,
        py: Python<'_>,
        table: &str,
        data: PyArrowType<ArrowArrayStreamReader>,
        replace: bool,
        memory_bytes: usize,
        id: Option<String>,
    ) -> PyResult<()> {
        let rows = stream_of(data.0);
        wait(py, async {
            let load = Load { memory_bytes, replace, id };
            self.client.table(table).await?.load(rows, &load).await.map(|_| ())
        })
    }

    fn write_matrix(
        &self,
        py: Python<'_>,
        table: &str,
        times: Vec<i64>,
        series: Vec<Key>,
        fields: Grids,
        replace: bool,
    ) -> PyResult<()> {
        // The numbers stay where NumPy has them.
        let field = |(name, data): (String, PyArrowType<ArrayData>)| {
            let array = make_array(data.0);
            let values =
                array.as_any().downcast_ref::<Float64Array>().ok_or_else(|| wrong(format!("{name} is no float64")))?;
            Ok((name, values.values().clone()))
        };
        let fields = fields.into_iter().map(field).collect::<PyResult<Vec<_>>>()?;
        let matrix = Arc::new(Matrix { times, series: keys(series)?, fields });
        wait(py, async {
            let table = self.client.table(table).await?;
            table.write_matrix(matrix, change(replace)).await.map(|_| ())
        })
    }

    fn read(
        &self,
        py: Python<'_>,
        table: &str,
        selection: &str,
        columns: Option<Vec<String>>,
    ) -> PyResult<Vec<PyArrowType<RecordBatch>>> {
        wait(py, async {
            let lookup = lookup(&self.client, table, selection, columns).await?;
            self.client.read(table, &lookup).await
        })
        .map(out)
    }

    fn aggregate(
        &self,
        py: Python<'_>,
        table: &str,
        selection: &str,
        bars: &str,
    ) -> PyResult<PyArrowType<RecordBatch>> {
        let bars: Bars = serde_json::from_str(bars).map_err(wrong)?;
        wait(py, async {
            let lookup = lookup(&self.client, table, selection, None).await?;
            self.client.aggregate(table, &lookup, &bars).await
        })
        .map(PyArrowType)
    }

    fn create_bars(&self, py: Python<'_>, table: &str, name: &str, bars: &str) -> PyResult<()> {
        let bars: Bars = serde_json::from_str(bars).map_err(wrong)?;
        wait(py, async { self.client.create_bars(table, name, &bars).await })
    }

    fn update_bars(&self, py: Python<'_>, name: &str) -> PyResult<bool> {
        wait(py, async { Ok(self.client.table(name).await?.update_bars(None).await?.is_some()) })
    }

    /// `ahead` has the rows that come again, and the batches that are read ahead.
    fn iter_matrix(
        &self,
        py: Python<'_>,
        table: &str,
        calendar: Vec<i64>,
        by_day: bool,
        fields: Option<Vec<String>>,
        series: Option<Vec<Key>>,
        lives: Option<Vec<Listed>>,
        rows: Option<usize>,
        bytes: usize,
        ahead: (usize, usize),
    ) -> PyResult<DenseBatches> {
        let scan = scan_of(calendar, by_day, fields, series, lives, rows, bytes, ahead)?;
        Ok(DenseBatches(Mutex::new(wait(py, self.client.iter_matrix(table, scan))?)))
    }

    fn producer(
        &self,
        py: Python<'_>,
        table: &str,
        name: &str,
        buffer_bytes: usize,
        drop: bool,
        patience_s: f64,
        take_over: bool,
        ahead: usize,
    ) -> PyResult<Producer> {
        let settings = ProducerSettings {
            buffer_bytes,
            overflow: if drop { Overflow::Drop } else { Overflow::Wait },
            patience: Duration::from_secs_f64(patience_s),
            take_over,
            ahead,
        };
        let inner = wait(py, self.client.producer(table, name, settings))?;
        Ok(Producer(Mutex::new(inner)))
    }

    fn retire(&self, py: Python<'_>, table: &str, series: Vec<Key>) -> PyResult<usize> {
        let series = keys(series)?;
        wait(py, self.client.retire(table, &series))
    }

    fn subscribe(
        &self,
        py: Python<'_>,
        table: &str,
        selection: &str,
        history: bool,
        durable: bool,
    ) -> PyResult<Subscription> {
        let selection: Selection = serde_json::from_str(selection).map_err(wrong)?;
        let inner = wait(py, self.client.subscribe(table, selection, Start { history, durable }))?;
        Ok(Subscription(Mutex::new(Some(inner))))
    }

    /// What was known at a time: the newest revision of each row, or all.
    fn read_known(
        &self,
        py: Python<'_>,
        table: &str,
        selection: &str,
        columns: Option<Vec<String>>,
        as_of: i64,
        all: bool,
    ) -> PyResult<PyArrowType<RecordBatch>> {
        wait(py, async {
            let lookup = lookup(&self.client, table, selection, columns).await?;
            self.client.read_known(table, &lookup, as_of, all).await
        })
        .map(PyArrowType)
    }

    /// The rows that the nodes have in memory, or the newest one of each series.
    fn recent(
        &self,
        py: Python<'_>,
        table: &str,
        selection: &str,
        last: bool,
    ) -> PyResult<Vec<PyArrowType<RecordBatch>>> {
        let selection: Selection = serde_json::from_str(selection).map_err(wrong)?;
        wait(py, self.client.recent(table, &selection, last)).map(out)
    }

    /// The newest row of each series.
    fn last(
        &self,
        py: Python<'_>,
        table: &str,
        selection: &str,
        columns: Option<Vec<String>>,
    ) -> PyResult<PyArrowType<RecordBatch>> {
        wait(py, async {
            let lookup = lookup(&self.client, table, selection, columns).await?;
            self.client.last(table, &lookup).await
        })
        .map(PyArrowType)
    }

    fn pin(&self, py: Python<'_>, table: &str, as_of_us: Option<i64>) -> PyResult<Pinned> {
        wait(py, async {
            match as_of_us {
                Some(time) => self.client.pin_as_of(table, time).await,
                None => self.client.pin(table).await,
            }
        })
        .map(Pinned)
    }

    fn read_chunk(&self, py: Python<'_>, chunk: Vec<u8>) -> PyResult<Vec<PyArrowType<RecordBatch>>> {
        wait(py, async { self.client.read_chunk(&decode_chunk(chunk.into())?).await }).map(out)
    }

    /// Write files that `publish` adds later. Each is a text.
    fn stage(
        &self,
        py: Python<'_>,
        table: &str,
        data: PyArrowType<ArrowArrayStreamReader>,
        memory_bytes: usize,
    ) -> PyResult<Vec<String>> {
        let rows = stream_of(data.0);
        let files = wait(py, async { self.client.table(table).await?.stage(rows, memory_bytes).await })?;
        files.iter().map(|file| serde_json::to_string(file).map_err(wrong)).collect()
    }

    fn publish(
        &self,
        py: Python<'_>,
        table: &str,
        files: Vec<String>,
        replace: bool,
        id: Option<String>,
    ) -> PyResult<()> {
        let file = |text: &String| serde_json::from_str::<FileRef>(text).map_err(wrong);
        let files = files.iter().map(file).collect::<PyResult<Vec<_>>>()?;
        wait(py, async { self.client.table(table).await?.publish(&files, replace, id).await.map(|_| ()) })
    }

    fn follow_bars(
        &self,
        py: Python<'_>,
        table: &str,
        selection: &str,
        bars: &str,
        durable: bool,
        keep: usize,
    ) -> PyResult<LiveBars> {
        let selection: Selection = serde_json::from_str(selection).map_err(wrong)?;
        let bars: Bars = serde_json::from_str(bars).map_err(wrong)?;
        let inner = wait(py, self.client.follow_bars(table, selection, bars, durable, keep))?;
        Ok(LiveBars(Mutex::new(Some(inner))))
    }

    fn mirror(
        &self,
        py: Python<'_>,
        table: &str,
        selection: &str,
        rows: Option<usize>,
        time: Option<i64>,
        durable: bool,
    ) -> PyResult<Mirror> {
        let selection: Selection = serde_json::from_str(selection).map_err(wrong)?;
        let inner = wait(py, self.client.mirror(table, selection, Keep { rows, time }, durable))?;
        Ok(Mirror(std::sync::Mutex::new(Some(inner))))
    }

    fn replay(
        &self,
        py: Python<'_>,
        table: &str,
        selection: &str,
        order: Option<String>,
        batch_rows: usize,
        speed: Option<f64>,
    ) -> PyResult<Replay> {
        let inner = wait(py, async {
            let lookup = lookup(&self.client, table, selection, None).await?;
            self.client.replay(table, &lookup, &ReplaySettings { order, batch_rows, speed }).await
        })?;
        Ok(Replay(Mutex::new(inner)))
    }

    fn sql(&self, py: Python<'_>, statement: &str) -> PyResult<Answer> {
        let (schema, rows) = wait(py, async { Sql::new(self.client.clone()).query(statement).await })?;
        Ok((PyArrowType(schema.as_ref().clone()), out(rows)))
    }

    /// The same as its rows come. Sorts, groups and joins that need more than `memory` bytes use temporary files.
    fn sql_stream(
        &self,
        py: Python<'_>,
        statement: &str,
        memory: Option<usize>,
    ) -> PyResult<(PyArrowType<ArrowSchema>, Batches)> {
        let (schema, rows) = wait(py, async {
            let sql = Sql::new(self.client.clone());
            let sql = memory.map_or(Ok(sql.clone()), |memory| sql.with_memory(memory))?;
            sql.stream(statement).await
        })?;
        Ok((PyArrowType(schema.as_ref().clone()), Batches(Mutex::new(rows))))
    }

    /// Which files a read needs, and the rows that only the nodes have. Also whether the table has unique rows.
    fn plan(
        &self,
        py: Python<'_>,
        table: &str,
        selection: &str,
        columns: Option<Vec<String>>,
    ) -> PyResult<(Plan, bool)> {
        wait(py, async {
            let lookup = lookup(&self.client, table, selection, columns).await?;
            let unique = self.client.table(table).await?.spec().await?.unique;
            Ok((Plan(Arc::new(self.client.plan(table, &lookup, Together::Cells).await?)), unique))
        })
    }

    // Order books.

    fn create_book(
        &self,
        py: Python<'_>,
        name: String,
        key: Vec<(String, bool)>,
        cluster_by: Vec<String>,
        level: u8,
        every: i64,
        lateness: i64,
    ) -> PyResult<()> {
        let kind = |text| if text { PrimitiveType::String } else { PrimitiveType::Long };
        let key: Vec<_> = key.into_iter().map(|(name, text)| (name, kind(text))).collect();
        let spec = BookSpec { name, level, every, lateness };
        wait(py, self.client.create_book(&spec, &key, &cluster_by))
    }

    fn books_at(&self, py: Python<'_>, name: &str, selection: &str, times: Vec<i64>) -> PyResult<Vec<Book>> {
        let books = wait(py, async {
            let lookup = lookup(&self.client, &format!("{name}_deltas"), selection, None).await?;
            self.client.books_at(name, &lookup, &times).await
        })?;
        let levels = |book: &ticklake::finance::OrderBook, side| {
            book.side(side).iter().map(|level| (level.price, level.size, level.orders)).collect()
        };
        let book = |book: ticklake::finance::OrderBook| {
            (book.seq, book.unknown, levels(&book, Side::Bid), levels(&book, Side::Ask))
        };
        Ok(books.into_iter().map(book).collect())
    }

    fn advance_book(&self, py: Python<'_>, name: &str) -> PyResult<Option<i64>> {
        wait(py, self.client.advance_book(name))
    }

    fn rebuild_book(&self, py: Python<'_>, name: &str, from: i64) -> PyResult<()> {
        wait(py, self.client.rebuild_book(name, from))
    }

    // Servers.

    fn metrics(&self, py: Python<'_>) -> PyResult<String> {
        wait(py, ticklake_gateway::render(&self.client))
    }

    fn serve_gateway(
        &self,
        py: Python<'_>,
        name: String,
        bind: &str,
        token: Option<String>,
        namespace: String,
    ) -> PyResult<Server> {
        let settings =
            ticklake_gateway::Settings { producer: name, token, namespace, ..ticklake_gateway::Settings::new(bind) };
        let running = wait(py, ticklake_gateway::serve(self.client.clone(), settings))?;
        let address = running.address.to_string();
        Ok(Server { address, held: std::sync::Mutex::new(Some(Serving::Gateway(running))) })
    }

    fn serve_sql(
        &self,
        py: Python<'_>,
        bind: &str,
        token: Option<String>,
        certificate: Option<(Vec<u8>, Vec<u8>)>,
    ) -> PyResult<Server> {
        let sql = Sql::new(self.client.clone());
        let running = wait(py, ticklake_sql::serve_flight(sql, bind, token, certificate))?;
        let address = running.address.to_string();
        Ok(Server { address, held: std::sync::Mutex::new(Some(Serving::Flight(running))) })
    }

    fn promote(&self, py: Python<'_>, table: &str) -> PyResult<()> {
        wait(py, self.client.promote(table))
    }

    fn maintain(&self, py: Python<'_>, table: &str) -> PyResult<()> {
        wait(py, self.client.maintain(table))
    }

    /// The name and address of each node, whether it leads, and the bytes in its memory, if it answers.
    fn nodes(&self, py: Python<'_>) -> PyResult<Vec<Seen>> {
        let nodes = wait(py, self.client.nodes())?;
        let node = |(name, (member, state)): (Arc<str>, (Member, Option<NodeState>))| {
            let address = ticklake::without_secret(&member.endpoint).to_owned();
            let state = state.map(|state| {
                let failing = state.work.into_iter().filter(|work| work.failing_ms > 0);
                let failing = failing.map(|work| (work.work, work.table, work.error, work.failing_ms as f64 / 1e3));
                (state.leads, state.memory, failing.collect())
            });
            (name.to_string(), address, state)
        };
        Ok(nodes.into_iter().map(node).collect())
    }

    /// Run a node in this process.
    fn serve(
        &self,
        py: Python<'_>,
        name: &str,
        bind: String,
        advertise: Option<String>,
        log: Option<PathBuf>,
        has_log: bool,
        limits: (usize, u64),
        every_s: (f64, f64, f64, f64),
        encrypt: bool,
    ) -> PyResult<Node> {
        let mut settings = Serve::new(name);
        (settings.bind, settings.advertise, settings.encrypt) = (bind, advertise, encrypt);
        settings.log = log.or(settings.log).filter(|_| has_log);
        (settings.limits.memory_bytes, settings.open_files) = limits;
        let seconds = |seconds| {
            Duration::try_from_secs_f64(seconds)
                .map_err(|_| pyo3::exceptions::PyValueError::new_err(format!("{seconds} is no number of seconds")))
        };
        settings.limits.flush_every = seconds(every_s.0)?;
        settings.maintenance.promote_every = seconds(every_s.1)?;
        settings.maintenance.maintain_every = seconds(every_s.2)?;
        settings.maintenance.grace = seconds(every_s.3)?;
        let shared = self.shared.clone();
        let running = wait(py, async move {
            let running = serve(shared, settings).await?;
            running.ready(Duration::from_secs(60)).await?;
            Ok(running)
        })?;
        Ok(Node(Mutex::new(Some(running))))
    }
}

#[pymodule]
fn _core(module: &Bound<'_, PyModule>) -> PyResult<()> {
    let py = module.py();
    // Only what goes wrong, unless `TICKLAKE_LOG` says more.
    ticklake::show_log("warn").map_err(raise)?;
    module.add_class::<Lake>()?;
    module.add_class::<finance::Sessions>()?;
    module.add_function(wrap_pyfunction!(finance::asof_join, module)?)?;
    module.add_function(wrap_pyfunction!(finance::window_join, module)?)?;
    module.add_function(wrap_pyfunction!(finance::split_factors, module)?)?;
    module.add_function(wrap_pyfunction!(finance::dividend_factors, module)?)?;
    module.add_function(wrap_pyfunction!(finance::adjust, module)?)?;
    module.add_function(wrap_pyfunction!(finance::register, module)?)?;
    module.add("TicklakeError", py.get_type::<TicklakeError>())?;
    module.add("InvalidRequest", py.get_type::<InvalidRequest>())?;
    module.add("NotFound", py.get_type::<NotFound>())?;
    module.add("AlreadyExists", py.get_type::<AlreadyExists>())?;
    module.add("Unavailable", py.get_type::<Unavailable>())?;
    module.add("Forbidden", py.get_type::<Forbidden>())?;
    module.add("Claimed", py.get_type::<Claimed>())
}
