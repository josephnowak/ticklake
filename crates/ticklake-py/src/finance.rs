//! `ticklake.finance`: functions on Arrow data.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow::array::{Array, Float64Array, Int64Array, RecordBatch, RecordBatchReader};
use arrow::ffi_stream::ArrowArrayStreamReader;
use arrow::pyarrow::PyArrowType;
use pyo3::prelude::*;
use ticklake::core::Error;
use ticklake::finance::{self, Adjust, Asof, Direction, Rules, Session, WindowJoin};
use ticklake::table::{Measure, register_function};

use crate::{raise, wrong};

type Rows = PyArrowType<ArrowArrayStreamReader>;
type Out = PyResult<PyArrowType<RecordBatch>>;

/// All rows of a stream as one batch.
pub fn whole(rows: Rows) -> PyResult<RecordBatch> {
    let schema = rows.0.schema();
    let batches = rows.0.collect::<Result<Vec<_>, _>>().map_err(wrong)?;
    arrow::compute::concat_batches(&schema, &batches).map_err(wrong)
}

fn run(py: Python<'_>, work: impl FnOnce() -> Result<RecordBatch, Error> + Send) -> Out {
    py.detach(work).map(PyArrowType).map_err(raise)
}

fn measures(text: &str) -> PyResult<Vec<(String, Measure)>> {
    serde_json::from_str(text).map_err(wrong)
}

#[pyfunction]
pub fn asof_join(
    py: Python<'_>,
    left: Rows,
    right: Rows,
    by: Vec<String>,
    on: String,
    right_on: Option<String>,
    direction: &str,
    tolerance: Option<i64>,
    strict: bool,
    known_at: Option<String>,
    suffix: String,
) -> Out {
    let direction = match direction {
        "backward" => Direction::Backward,
        "forward" => Direction::Forward,
        "nearest" => Direction::Nearest,
        other => return Err(wrong(format!("no direction {other:?}: backward, forward or nearest"))),
    };
    let how = Asof { by, on, right_on, direction, tolerance, strict, known_at, suffix };
    let (left, right) = (whole(left)?, whole(right)?);
    run(py, move || finance::asof_join(&left, &right, &how))
}

#[pyfunction]
pub fn window_join(
    py: Python<'_>,
    left: Rows,
    right: Rows,
    by: Vec<String>,
    on: String,
    right_on: Option<String>,
    window: (i64, i64),
    prevailing: bool,
    aggregates: &str,
) -> Out {
    let how = WindowJoin { by, on, right_on, window, prevailing };
    let (left, right, measures) = (whole(left)?, whole(right)?, measures(aggregates)?);
    run(py, move || finance::window_join(&left, &right, &how, &measures))
}

#[pyfunction]
pub fn split_factors(py: Python<'_>, splits: Rows, by: Vec<String>, ratio: String) -> Out {
    let splits = whole(splits)?;
    run(py, move || finance::split_factors(&splits, &by, &ratio))
}

#[pyfunction]
pub fn dividend_factors(
    py: Python<'_>,
    dividends: Rows,
    closes: Rows,
    by: Vec<String>,
    amount: String,
    close: String,
    on: String,
) -> Out {
    let (dividends, closes) = (whole(dividends)?, whole(closes)?);
    run(py, move || finance::dividend_factors(&dividends, &closes, &by, &amount, &close, &on))
}

#[pyfunction]
pub fn adjust(
    py: Python<'_>,
    rows: Rows,
    actions: Rows,
    by: Vec<String>,
    on: String,
    prices: Vec<String>,
    volumes: Vec<String>,
    as_of: Option<i64>,
    known_at: Option<String>,
    sessions: Option<Bound<'_, Sessions>>,
) -> Out {
    let how = Adjust { by, on, prices, volumes, as_of, known_at };
    let (rows, actions) = (whole(rows)?, whole(actions)?);
    let sessions = sessions.map(|sessions| sessions.get().0.clone());
    run(py, move || finance::adjust(&rows, &actions, &how, sessions.as_ref()))
}

/// Give a function a name. It gets the times as whole numbers and each column as numbers with NaN for null.
#[pyfunction]
pub fn register(name: &str, function: Py<PyAny>) {
    let call = move |times: &[i64], columns: &[Vec<f64>]| {
        Python::attach(|py| {
            let times = PyArrowType(Int64Array::from(times.to_vec()).into_data());
            let column = |values: &Vec<f64>| PyArrowType(Float64Array::from(values.clone()).into_data());
            let columns: Vec<_> = columns.iter().map(column).collect();
            function.call1(py, (times, columns))?.extract::<f64>(py)
        })
        .map_err(|error: PyErr| Error::invalid(format!("a function of a measure failed: {error}")))
    };
    register_function(name, Arc::new(call));
}

#[pyclass(frozen)]
pub struct Sessions(finance::Sessions);

#[pymethods]
impl Sessions {
    /// Days since 1970, and when each opens and closes in microseconds since 1970 UTC.
    #[new]
    fn new(sessions: Vec<(i32, i64, i64)>) -> PyResult<Self> {
        let session = |(day, open, close)| Session { day, open, close };
        finance::Sessions::new(sessions.into_iter().map(session).collect()).map(Self).map_err(raise)
    }

    #[staticmethod]
    fn from_rules(
        first: i32,
        last: i32,
        zone: String,
        open: &str,
        close: &str,
        weekdays: BTreeSet<u32>,
        holidays: BTreeSet<i32>,
        early_closes: BTreeMap<i32, String>,
    ) -> PyResult<Self> {
        let early = early_closes.into_iter().map(|(day, time)| Ok((day, time.parse().map_err(wrong)?)));
        let rules = Rules {
            zone,
            open: open.parse().map_err(wrong)?,
            close: close.parse().map_err(wrong)?,
            weekdays,
            holidays,
            early_closes: early.collect::<PyResult<_>>()?,
        };
        finance::Sessions::from_rules(first, last, &rules).map(Self).map_err(raise)
    }

    fn all(&self) -> Vec<(i32, i64, i64)> {
        self.0.all().iter().map(|session| (session.day, session.open, session.close)).collect()
    }

    fn between(&self, first: i32, last: i32) -> Self {
        Self(self.0.between(first, last))
    }

    fn shift(&self, day: i32, sessions: i64) -> PyResult<i32> {
        self.0.shift(day, sessions).map_err(raise)
    }

    fn label(&self, py: Python<'_>, rows: Rows, on: &str, name: &str, include_close: bool) -> Out {
        let rows = whole(rows)?;
        run(py, || self.0.label(&rows, on, name, include_close))
    }

    fn only(&self, py: Python<'_>, rows: Rows, on: &str, include_close: bool) -> Out {
        let rows = whole(rows)?;
        run(py, || self.0.only(&rows, on, include_close))
    }

    fn bars(
        &self,
        py: Python<'_>,
        rows: Rows,
        by: Vec<String>,
        aggregates: &str,
        every: Option<i64>,
        on: &str,
        include_close: bool,
    ) -> Out {
        let (rows, measures) = (whole(rows)?, measures(aggregates)?);
        run(py, || self.0.bars(&rows, &by, &measures, every, on, include_close))
    }
}
