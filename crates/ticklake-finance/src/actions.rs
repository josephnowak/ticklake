//! Splits and dividends: prices and volumes on one basis.
//!
//! Stored prices never change. `adjust` multiplies the rows of a read by the factors of the actions that came after
//! them. The price of a past day so depends on the actions that are known: give `as_of` to a backtest, or it knows
//! the splits and dividends of its future.
//!
//! Actions are rows with the key, `ex` (from when on they count), `price_factor` and `volume_factor`.

use std::sync::Arc;

use arrow_array::{ArrayRef, Float64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use ticklake_core::{Error, Result};

use crate::Sessions;
use crate::frame::{arrow, day_of, get, keys, numbers, sorted_groups, times};
use crate::joins::{Asof, asof_join};

const EX: &str = "ex";
const FACTORS: [&str; 2] = ["price_factor", "volume_factor"];

fn positive(values: &[f64], what: &str) -> Result<()> {
    if values.iter().all(|value| value.is_finite() && *value > 0.0) {
        return Ok(());
    }
    Err(Error::invalid(format!("{what} must be positive numbers")))
}

/// The key, `ex` and the factors as rows.
fn actions_of(rows: &RecordBatch, by: &[String], factors: [Vec<f64>; 2]) -> Result<RecordBatch> {
    let mut fields = Vec::new();
    let mut columns: Vec<ArrayRef> = Vec::new();
    for name in by.iter().map(String::as_str).chain([EX]) {
        fields.push(Field::new(name, get(rows, name)?.data_type().clone(), false));
        columns.push(get(rows, name)?.clone());
    }
    for (name, values) in FACTORS.into_iter().zip(factors) {
        fields.push(Field::new(name, DataType::Float64, false));
        columns.push(Arc::new(Float64Array::from(values)));
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(arrow)
}

/// Actions from splits. `ratio` has the new shares for each old one: 2 for a 2:1 split, and 0.1 for a reverse split.
pub fn split_factors(splits: &RecordBatch, by: &[String], ratio: &str) -> Result<RecordBatch> {
    let sizes = numbers(splits, ratio)?;
    positive(&sizes, "the ratios of splits")?;
    actions_of(splits, by, [sizes.iter().map(|size| 1.0 / size).collect(), sizes])
}

/// Actions from cash dividends: the factor is `1 - amount / close`, with the last close before `ex` that is not
/// adjusted. `closes` has the key, the time `on` in the type of `ex`, and `close`. Dividends of one key and day add up.
pub fn dividend_factors(
    dividends: &RecordBatch,
    closes: &RecordBatch,
    by: &[String],
    amount: &str,
    close: &str,
    on: &str,
) -> Result<RecordBatch> {
    let days = times(dividends, EX)?;
    let amounts = numbers(dividends, amount)?;
    // The first row of each key and day stands for all.
    let mut first = std::collections::HashMap::new();
    let mut kept = Vec::new();
    let mut paid: Vec<f64> = Vec::new();
    for (row, key) in keys(dividends, by)?.into_iter().enumerate() {
        let key = key.ok_or_else(|| Error::invalid("a dividend without a key"))?;
        let place = *first.entry((key, days[row])).or_insert_with(|| {
            kept.push(row);
            paid.push(0.0);
            paid.len() - 1
        });
        paid[place] += amounts[row];
    }
    let names: Vec<&str> = by.iter().map(String::as_str).collect();
    let own = crate::frame::take_rows(dividends, kept)?;
    let mut fields = Vec::new();
    let mut columns = Vec::new();
    for name in names.iter().copied().chain([EX]) {
        fields.push(Field::new(name, get(&own, name)?.data_type().clone(), false));
        columns.push(get(&own, name)?.clone());
    }
    let own = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(arrow)?;
    let how = Asof { right_on: Some(on.into()), strict: true, suffix: "_close".into(), ..Asof::new(&names, EX) };
    let found = numbers(&asof_join(&own, closes, &how)?, close)?;
    let factors: Vec<f64> = paid.iter().zip(&found).map(|(paid, close)| 1.0 - paid / close).collect();
    if !factors.iter().all(|factor| *factor > 0.0 && *factor <= 1.0) {
        return Err(Error::invalid("each dividend needs an earlier close, and is less than it"));
    }
    let ones = vec![1.0; factors.len()];
    actions_of(&own, by, [factors, ones])
}

/// Which columns to adjust, and what was known.
#[derive(Clone, Debug, Default)]
pub struct Adjust {
    pub by: Vec<String>,
    pub on: String,
    pub prices: Vec<String>,
    pub volumes: Vec<String>,
    /// Actions with a later `ex` do not count. In the unit of the time of the rows.
    pub as_of: Option<i64>,
    /// A column of the actions with the time at which they were announced, in the type of the time of the rows:
    /// later ones do not count either.
    pub known_at: Option<String>,
}

/// The rows with prices and volumes on the basis of the latest action, as doubles. An `ex` that is a date needs rows
/// with dates, or `sessions`: then it counts from the open of that day.
pub fn adjust(
    rows: &RecordBatch,
    actions: &RecordBatch,
    how: &Adjust,
    sessions: Option<&Sessions>,
) -> Result<RecordBatch> {
    if how.prices.is_empty() && how.volumes.is_empty() {
        return Err(Error::invalid("name the prices or volumes to adjust"));
    }
    if how.known_at.is_some() && how.as_of.is_none() {
        return Err(Error::invalid("what was known needs a time"));
    }
    let instants = times(rows, &how.on)?;
    let (unit, ex_unit) = (day_of(get(rows, &how.on)?)?, day_of(get(actions, EX)?)?);
    let mut ex = times(actions, EX)?;
    if ex_unit != unit {
        let sessions = sessions.filter(|_| ex_unit == 1).ok_or_else(|| {
            Error::invalid("ex and the time of the rows must both be dates or both be instants, or give the sessions")
        })?;
        let per_micro = unit / 86_400_000_000;
        for day in &mut ex {
            *day = sessions.of_day(*day as i32)?.open * per_micro;
        }
    }
    let factors = FACTORS.map(|name| numbers(actions, name));
    let [price, volume] = factors;
    let (price, volume) = (price?, volume?);
    positive(&price, "the factors of actions")?;
    positive(&volume, "the factors of actions")?;
    let known = how.known_at.as_deref().map(|name| times(actions, name)).transpose()?;
    let counts = |row: usize| {
        how.as_of.is_none_or(|limit| ex[row] <= limit && known.as_ref().is_none_or(|known| known[row] <= limit))
    };
    let groups = sorted_groups(actions, &how.by, &ex)?;
    let mut scales = [vec![1.0; rows.num_rows()], vec![1.0; rows.num_rows()]];
    for (row, key) in keys(rows, &how.by)?.into_iter().enumerate() {
        let Some(group) = key.and_then(|key| groups.get(&key)) else { continue };
        for &action in group.iter().filter(|&&action| ex[action] > instants[row] && counts(action)) {
            scales[0][row] *= price[action];
            scales[1][row] *= volume[action];
        }
    }
    let mut fields: Vec<_> = rows.schema().fields().iter().cloned().collect();
    let mut columns = rows.columns().to_vec();
    for (names, scale) in [&how.prices, &how.volumes].into_iter().zip(&scales) {
        for name in names {
            let at = rows.schema().index_of(name).map_err(arrow)?;
            let values = numbers(rows, name)?;
            let scaled = values.iter().zip(scale).map(|(value, by)| (!value.is_nan()).then_some(value * by));
            columns[at] = Arc::new(scaled.collect::<Float64Array>());
            fields[at] = Arc::new(Field::new(name, DataType::Float64, true));
        }
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(arrow)
}
