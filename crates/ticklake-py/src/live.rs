//! Things that stay open: subscriptions, producers, mirrors, pinned tables and servers.

use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Array, Float64Array, RecordBatch};
use arrow::ffi_stream::ArrowArrayStreamReader;
use arrow::pyarrow::PyArrowType;
use futures_util::stream::BoxStream;
use futures_util::{StreamExt, TryStreamExt, stream};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyTuple};
use ticklake::Running;
use ticklake::core::Error;
use ticklake::node::{Pinned as Held, encode_chunk};
use ticklake::table::Chunk;
use tokio::sync::Mutex;

use crate::{Grids, Key, Listed, key_to_python, keys, lookup_of, out, raise, scan_of, wait, wrong};

#[pyclass(frozen)]
pub struct Producer(pub Mutex<ticklake::node::Producer>);

#[pymethods]
impl Producer {
    fn write(&self, py: Python<'_>, data: PyArrowType<ArrowArrayStreamReader>) -> PyResult<()> {
        let batches = data.0.collect::<Result<Vec<_>, _>>().map_err(wrong)?;
        wait(py, async {
            let mut producer = self.0.lock().await;
            for batch in &batches {
                producer.write(batch).await?;
            }
            Ok(())
        })
    }

    fn receive(&self, py: Python<'_>) -> PyResult<()> {
        wait(py, async { self.0.lock().await.receive().await })
    }

    fn flush(&self, py: Python<'_>) -> PyResult<()> {
        wait(py, async { self.0.lock().await.flush().await })
    }

    /// The bytes that are not published yet, the batches whose copy was given up, and the rows that are lost.
    fn state(&self, py: Python<'_>) -> PyResult<(usize, u64, u64)> {
        wait(py, async {
            let producer = self.0.lock().await;
            Ok((producer.buffered(), producer.forgotten(), producer.lost()))
        })
    }
}

fn closed() -> Error {
    Error::invalid("it is closed")
}

#[pyclass(frozen)]
pub struct Subscription(pub Mutex<Option<ticklake::node::Subscription>>);

#[pymethods]
impl Subscription {
    fn next(&self, py: Python<'_>, patience_s: f64) -> PyResult<Option<PyArrowType<RecordBatch>>> {
        let found = wait(py, async {
            let mut inner = self.0.lock().await;
            inner.as_mut().ok_or_else(closed)?.next(Duration::from_secs_f64(patience_s)).await
        })?;
        Ok(found.map(PyArrowType))
    }

    fn close(&self, py: Python<'_>) -> PyResult<()> {
        wait(py, async {
            match self.0.lock().await.take() {
                Some(inner) => inner.close().await,
                None => Ok(()),
            }
        })
    }
}

#[pyclass(frozen)]
pub struct LiveBars(pub Mutex<Option<ticklake::node::LiveBars>>);

#[pymethods]
impl LiveBars {
    fn next(&self, py: Python<'_>, patience_s: f64) -> PyResult<Option<PyArrowType<RecordBatch>>> {
        let found = wait(py, async {
            let mut inner = self.0.lock().await;
            inner.as_mut().ok_or_else(closed)?.next(Duration::from_secs_f64(patience_s)).await
        })?;
        Ok(found.map(PyArrowType))
    }

    fn close(&self, py: Python<'_>) -> PyResult<()> {
        wait(py, async {
            match self.0.lock().await.take() {
                Some(inner) => inner.close().await,
                None => Ok(()),
            }
        })
    }
}

#[pyclass(frozen)]
pub struct Replay(pub Mutex<ticklake::node::Replay>);

#[pymethods]
impl Replay {
    fn next(&self, py: Python<'_>) -> PyResult<Option<PyArrowType<RecordBatch>>> {
        Ok(wait(py, async { self.0.lock().await.next().await })?.map(PyArrowType))
    }
}

/// Batches as they come.
#[pyclass(frozen)]
pub struct Batches(pub Mutex<BoxStream<'static, Result<RecordBatch, Error>>>);

#[pymethods]
impl Batches {
    fn next(&self, py: Python<'_>) -> PyResult<Option<PyArrowType<RecordBatch>>> {
        Ok(wait(py, async { self.0.lock().await.try_next().await })?.map(PyArrowType))
    }
}

/// The files of a group, the rows that only nodes had, and whether newer rows replace older ones in it.
type Group = (Vec<String>, Vec<PyArrowType<RecordBatch>>, bool);

/// A read that has not happened yet.
#[pyclass(frozen)]
pub struct Plan(pub Arc<ticklake::node::Plan>);

#[pymethods]
impl Plan {
    /// Whether any reader of Parquet can read the files by the names of the columns.
    fn is_plain(&self) -> bool {
        self.0.is_plain()
    }

    /// `unique` says whether the table has unique rows.
    fn groups(&self, unique: bool) -> PyResult<Vec<Group>> {
        let group = |chunk: &Chunk| {
            let merge = unique && chunk.files.len() + chunk.live.len() > 1;
            Ok((self.0.paths(chunk).map_err(raise)?, out(chunk.live.clone()), merge))
        };
        self.0.chunks.iter().map(group).collect()
    }

    /// Read it here.
    fn read(&self) -> Batches {
        let plan = self.0.clone();
        let chunks = stream::iter(0..plan.chunks.len()).map(move |at| plan.stream(&plan.chunks[at], 1));
        Batches(Mutex::new(chunks.flatten_unordered(8).boxed()))
    }
}

#[pyclass(frozen)]
pub struct Mirror(pub std::sync::Mutex<Option<ticklake::node::Mirror>>);

impl Mirror {
    fn with<T: Send>(
        &self,
        py: Python<'_>,
        work: impl FnOnce(&ticklake::node::Mirror) -> Result<T, Error> + Send,
    ) -> PyResult<T> {
        py.detach(|| {
            let held = self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            held.as_ref().ok_or_else(closed).and_then(work)
        })
        .map_err(raise)
    }
}

#[pymethods]
impl Mirror {
    fn last(&self, py: Python<'_>) -> PyResult<PyArrowType<RecordBatch>> {
        self.with(py, |mirror| mirror.last()).map(PyArrowType)
    }

    fn rows(&self, py: Python<'_>, series: Option<Vec<Key>>) -> PyResult<PyArrowType<RecordBatch>> {
        let series = series.map(keys).transpose()?;
        self.with(py, |mirror| mirror.rows(series.as_deref())).map(PyArrowType)
    }

    fn received(&self, py: Python<'_>) -> PyResult<u64> {
        self.with(py, |mirror| mirror.received())
    }

    fn close(&self) {
        *self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    }
}

#[pyclass(frozen)]
pub struct Windows(pub Mutex<ticklake::table::Windows>);

type Window = (Vec<i64>, Vec<usize>, Grids);

#[pymethods]
impl Windows {
    /// Every series of the scan: the columns of the grids.
    fn series<'py>(&self, py: Python<'py>) -> PyResult<Vec<Bound<'py, PyTuple>>> {
        let names = wait(py, async { Ok(self.0.lock().await.all_series().to_vec()) })?;
        names.iter().map(|series| key_to_python(py, series)).collect()
    }

    /// The times, the columns and the whole grids of the next window. The grids share their memory with it.
    fn next(&self, py: Python<'_>) -> PyResult<Option<Window>> {
        wait(py, async {
            let mut windows = self.0.lock().await;
            let Some(window) = windows.next().await? else { return Ok(None) };
            let grid = |(name, values)| (name, PyArrowType(Float64Array::new(values, None).into_data()));
            Ok(Some((window.times().to_vec(), window.columns().to_vec(), window.shared().map(grid).collect())))
        })
    }
}

/// A matrix for Python: its series and its grids.
pub fn matrix_out(py: Python<'_>, found: ticklake::table::Matrix) -> PyResult<(Vec<Bound<'_, PyTuple>>, Grids)> {
    let names = found.series.iter().map(|series| key_to_python(py, series)).collect::<PyResult<_>>()?;
    let grid = |(name, values)| (name, PyArrowType(Float64Array::new(values, None).into_data()));
    Ok((names, found.fields.into_iter().map(grid).collect()))
}

/// One moment of a table.
#[pyclass(frozen)]
pub struct Pinned(pub Held);

#[pymethods]
impl Pinned {
    fn read(
        &self,
        py: Python<'_>,
        selection: &str,
        columns: Option<Vec<String>>,
    ) -> PyResult<Vec<PyArrowType<RecordBatch>>> {
        wait(py, async { self.0.read(&lookup_of(self.0.table(), selection, columns).await?).await }).map(out)
    }

    fn read_matrix<'py>(
        &self,
        py: Python<'py>,
        times: Vec<i64>,
        series: Option<Vec<Key>>,
        fields: Option<Vec<String>>,
    ) -> PyResult<(Vec<Bound<'py, PyTuple>>, Grids)> {
        let series = series.map(keys).transpose()?;
        matrix_out(py, wait(py, self.0.read_matrix(times, series, fields))?)
    }

    fn scan_window(
        &self,
        py: Python<'_>,
        calendar: Vec<i64>,
        by_day: bool,
        size: usize,
        step: usize,
        fields: Option<Vec<String>>,
        series: Option<Vec<Key>>,
        lives: Option<Vec<Listed>>,
        chunk_bytes: usize,
    ) -> PyResult<Windows> {
        let scan = scan_of(calendar, by_day, size, step, fields, series, lives, chunk_bytes)?;
        Ok(Windows(Mutex::new(wait(py, self.0.scan_window(scan))?)))
    }

    /// Parts of a read as bytes, for `Lake.read_chunk` of any process.
    fn split<'py>(
        &self,
        py: Python<'py>,
        selection: &str,
        columns: Option<Vec<String>>,
        rows: u64,
    ) -> PyResult<Vec<Bound<'py, PyBytes>>> {
        let chunks = wait(py, async {
            let lookup = lookup_of(self.0.table(), selection, columns).await?;
            self.0.split(&lookup, rows).await?.iter().map(encode_chunk).collect::<Result<Vec<_>, _>>()
        })?;
        Ok(chunks.iter().map(|chunk| PyBytes::new(py, chunk)).collect())
    }
}

#[pyclass(frozen)]
pub struct Node(pub Mutex<Option<Running>>);

#[pymethods]
impl Node {
    fn address(&self, py: Python<'_>) -> PyResult<Option<String>> {
        wait(py, async { Ok(self.0.lock().await.as_ref().map(|running| running.address.clone())) })
    }

    fn stop(&self, py: Python<'_>, leave: bool) -> PyResult<()> {
        wait(py, async {
            let mut held = self.0.lock().await;
            if let Some(running) = held.as_ref() {
                if leave { running.node.leave().await? } else { running.node.stop().await? }
            }
            *held = None;
            Ok(())
        })
    }
}

/// What keeps a server running.
pub enum Serving {
    // They only have to live.
    Gateway(#[allow(dead_code)] ticklake_gateway::Running),
    Flight(#[allow(dead_code)] ticklake_sql::FlightServer),
}

#[pyclass(frozen)]
pub struct Server {
    #[pyo3(get)]
    pub address: String,
    pub held: std::sync::Mutex<Option<Serving>>,
}

#[pymethods]
impl Server {
    fn stop(&self) {
        *self.held.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    }
}
