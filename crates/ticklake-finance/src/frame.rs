//! What the functions of this crate need of record batches: times, numbers and groups.

use std::collections::HashMap;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal64Type, Decimal128Type, Float32Type, Float64Type, Int32Type, Int64Type,
    TimestampMicrosecondType, TimestampNanosecondType,
};
use arrow_array::{Array, ArrayRef, RecordBatch, UInt64Array};
use arrow_schema::{ArrowError, DataType, TimeUnit};
use arrow_select::take::take;
use ticklake_core::{Component, Error, Result};
use ticklake_table::Measure;

pub(crate) fn arrow(error: ArrowError) -> Error {
    Error::invalid(format!("arrow: {error}"))
}

pub(crate) fn get<'a>(rows: &'a RecordBatch, name: &str) -> Result<&'a ArrayRef> {
    rows.column_by_name(name).ok_or_else(|| Error::invalid(format!("no column {name:?}")))
}

/// A day in the unit of a time column.
pub(crate) fn day_of(column: &ArrayRef) -> Result<i64> {
    match column.data_type() {
        DataType::Date32 => Ok(1),
        DataType::Timestamp(TimeUnit::Microsecond, _) => Ok(86_400_000_000),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => Ok(86_400_000_000_000),
        other => Err(Error::invalid(format!("{other} is no time in days, microseconds or nanoseconds"))),
    }
}

/// The values of a time column, in its unit.
pub(crate) fn times(rows: &RecordBatch, name: &str) -> Result<Vec<i64>> {
    let column = get(rows, name)?;
    if column.null_count() > 0 {
        return Err(Error::invalid(format!("{name} has nulls")));
    }
    day_of(column)?;
    Ok(match column.data_type() {
        DataType::Date32 => column.as_primitive::<Date32Type>().values().iter().map(|&day| i64::from(day)).collect(),
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            column.as_primitive::<TimestampMicrosecondType>().values().to_vec()
        }
        _ => column.as_primitive::<TimestampNanosecondType>().values().to_vec(),
    })
}

/// The numbers of a column, with NaN for null.
pub(crate) fn numbers(rows: &RecordBatch, name: &str) -> Result<Vec<f64>> {
    let column = get(rows, name)?;
    let scaled = |scale: i8| 10f64.powi(i32::from(scale));
    let mut values: Vec<f64> = match column.data_type() {
        DataType::Float64 => column.as_primitive::<Float64Type>().values().to_vec(),
        DataType::Float32 => {
            column.as_primitive::<Float32Type>().values().iter().map(|&value| f64::from(value)).collect()
        }
        DataType::Int64 => column.as_primitive::<Int64Type>().values().iter().map(|&value| value as f64).collect(),
        DataType::Int32 => column.as_primitive::<Int32Type>().values().iter().map(|&value| f64::from(value)).collect(),
        DataType::Decimal128(_, scale) => {
            let one = scaled(*scale);
            column.as_primitive::<Decimal128Type>().values().iter().map(|&value| value as f64 / one).collect()
        }
        DataType::Decimal64(_, scale) => {
            let one = scaled(*scale);
            column.as_primitive::<Decimal64Type>().values().iter().map(|&value| value as f64 / one).collect()
        }
        other => return Err(Error::invalid(format!("{name} is {other}, and not a number"))),
    };
    if column.null_count() > 0 {
        for (_, value) in values.iter_mut().enumerate().filter(|(row, _)| column.is_null(*row)) {
            *value = f64::NAN;
        }
    }
    Ok(values)
}

pub(crate) type Key = Vec<Component>;

/// The key of each row, or `None` if a part of it is null.
pub(crate) fn keys(rows: &RecordBatch, by: &[String]) -> Result<Vec<Option<Key>>> {
    let columns = by.iter().map(|name| get(rows, name)).collect::<Result<Vec<_>>>()?;
    let part = |column: &ArrayRef, row: usize| -> Result<Option<Component>> {
        if column.is_null(row) {
            return Ok(None);
        }
        Ok(Some(match column.data_type() {
            DataType::Int64 => column.as_primitive::<Int64Type>().value(row).into(),
            DataType::Int32 => i64::from(column.as_primitive::<Int32Type>().value(row)).into(),
            DataType::Utf8 => column.as_string::<i32>().value(row).into(),
            DataType::LargeUtf8 => column.as_string::<i64>().value(row).into(),
            other => return Err(Error::invalid(format!("{other} is no key: keys are integers or text"))),
        }))
    };
    (0..rows.num_rows()).map(|row| columns.iter().map(|column| part(column, row)).collect()).collect()
}

/// The rows of each key, ordered by a time, and by their place for equal times.
pub(crate) fn sorted_groups(rows: &RecordBatch, by: &[String], times: &[i64]) -> Result<HashMap<Key, Vec<usize>>> {
    let mut groups = HashMap::<Key, Vec<usize>>::new();
    for (row, key) in keys(rows, by)?.into_iter().enumerate() {
        if let Some(key) = key {
            groups.entry(key).or_default().push(row);
        }
    }
    for group in groups.values_mut() {
        group.sort_by_key(|&row| (times[row], row));
    }
    Ok(groups)
}

pub(crate) fn take_rows(rows: &RecordBatch, order: impl IntoIterator<Item = usize>) -> Result<RecordBatch> {
    let order = UInt64Array::from_iter_values(order.into_iter().map(|row| row as u64));
    let columns = rows.columns().iter().map(|column| take(column, &order, None).map_err(arrow));
    RecordBatch::try_new(rows.schema(), columns.collect::<Result<_>>()?).map_err(arrow)
}

/// The columns that a measure looks at, as numbers.
pub(crate) struct Prepared {
    measure: Measure,
    columns: Vec<Vec<f64>>,
}

impl Prepared {
    pub(crate) fn new(rows: &RecordBatch, measure: &Measure) -> Result<Self> {
        let columns = measure.columns().into_iter().map(|name| numbers(rows, name)).collect::<Result<_>>()?;
        Ok(Self { measure: measure.clone(), columns })
    }

    /// What the measure says of some rows, which are in the order of time.
    pub(crate) fn over(&self, rows: &[usize], times: &[i64]) -> Result<Option<f64>> {
        if let Measure::Custom { function, .. } = &self.measure {
            let times: Vec<i64> = rows.iter().map(|&row| times[row]).collect();
            let columns: Vec<Vec<f64>> =
                self.columns.iter().map(|column| rows.iter().map(|&row| column[row]).collect()).collect();
            return ticklake_table::call_function(function, &times, &columns)
                .map(|value| (!value.is_nan()).then_some(value));
        }
        let first = &self.columns[0];
        let mut values = rows.iter().map(|&row| first[row]).filter(|value| !value.is_nan());
        Ok(match &self.measure {
            Measure::First(_) => values.next(),
            Measure::Last(_) => values.next_back(),
            Measure::Min(_) => values.reduce(f64::min),
            Measure::Max(_) => values.reduce(f64::max),
            Measure::Sum(_) => values.reduce(|a, b| a + b),
            Measure::Count(_) => Some(values.count() as f64),
            _ => {
                let by = &self.columns[1];
                let pairs = rows.iter().map(|&row| (first[row], by[row]));
                let pairs = pairs.filter(|(value, weight)| !value.is_nan() && !weight.is_nan());
                let (sum, weight) = pairs.fold((0.0, 0.0), |all, (value, by)| (all.0 + value * by, all.1 + by));
                (weight != 0.0).then_some(sum / weight)
            }
        })
    }
}
