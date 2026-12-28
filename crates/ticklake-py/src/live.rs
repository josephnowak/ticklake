//! Things that stay open: subscriptions, producers, mirrors, pinned tables and servers.

use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Array, ArrayData, Float64Array, RecordBatch};
use arrow::buffer::ScalarBuffer;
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

use crate::{Key, Listed, key_to_python, keys, lookup_of, out, raise, scan_of, wait, wrong};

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
pub struct DenseBatches(pub Mutex<ticklake::Batches>);

/// The rows in the calendar, from the first up to the last without it, how many come again, and the grids.
type Dense = (usize, usize, usize, Vec<PyArrowType<ArrayData>>);

#[pymethods]
impl DenseBatches {
    fn series<'py>(&self, py: Python<'py>) -> PyResult<Vec<Bound<'py, PyTuple>>> {
        let names = wait(py, async { Ok(self.0.lock().await.series().to_vec()) })?;
        names.iter().map(|series| key_to_python(py, series)).collect()
    }

    fn fields(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        wait(py, async { Ok(self.0.lock().await.fields().map(str::to_owned).collect()) })
    }

    /// The next batch. Its grids share their memory with it.
    fn next(&self, py: Python<'_>) -> PyResult<Option<Dense>> {
        wait(py, async {
            let Some(batch) = self.0.lock().await.next().await? else { return Ok(None) };
            let grid = |grid: &ScalarBuffer<f64>| PyArrowType(Float64Array::new(grid.clone(), None).into_data());
            let rows = batch.rows();
            Ok(Some((rows.start, rows.end, batch.overlap(), batch.grids().iter().map(grid).collect())))
        })
    }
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

    /// `ahead` has the rows that come again, and the batches that are read ahead.
    fn scan_matrix(
        &self,
        py: Python<'_>,
        calendar: Vec<i64>,
        by_day: bool,
        fields: Option<Vec<String>>,
        series: Option<Vec<Key>>,
        lives: Option<Vec<Listed>>,
        rows: Option<usize>,
        bytes: usize,
        ahead: (usize, usize, bool),
    ) -> PyResult<DenseBatches> {
        let scan = scan_of(calendar, by_day, fields, series, lives, rows, bytes, ahead)?;
        Ok(DenseBatches(Mutex::new(wait(py, self.0.scan_matrix(scan))?)))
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
