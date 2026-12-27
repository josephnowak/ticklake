//! As-of and window joins, the `aj` and `wj` of kdb+. The left rows keep their number and their order.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, Float64Array, RecordBatch, UInt64Array};
use arrow_schema::{Field, Schema};
use arrow_select::take::take;
use ticklake_core::{Error, Result};
use ticklake_table::Measure;

use crate::frame::{Key, Prepared, arrow, get, keys, sorted_groups, times};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Direction {
    /// The last right row at or before the left one.
    #[default]
    Backward,
    /// The first at or after it.
    Forward,
    /// The closer of both, and the earlier one if they are as close.
    Nearest,
}

#[derive(Clone, Debug)]
pub struct Asof {
    /// The columns that must be equal.
    pub by: Vec<String>,
    /// The time of the left rows, and of the right ones if it has another name.
    pub on: String,
    pub right_on: Option<String>,
    pub direction: Direction,
    /// How far the right row may be, in the unit of the time.
    pub tolerance: Option<i64>,
    /// Leave out a right row of the same time: a quote may be the effect of the trade.
    pub strict: bool,
    /// The right column that says when each row became known. The join then only uses what was known at the time of
    /// the left row, and of that the newest period. A late revision of an old period does not displace it.
    pub known_at: Option<String>,
    /// What right columns get after their name if the left rows have one of the same name.
    pub suffix: String,
}

impl Asof {
    pub fn new(by: &[&str], on: &str) -> Self {
        Self {
            by: by.iter().map(|&name| name.to_owned()).collect(),
            on: on.to_owned(),
            right_on: None,
            direction: Direction::Backward,
            tolerance: None,
            strict: false,
            known_at: None,
            suffix: "_right".into(),
        }
    }
}

fn check(left: &RecordBatch, right: &RecordBatch, on: &str, right_on: &str, by: &[String]) -> Result<()> {
    let mut names: Vec<&str> = by.iter().map(String::as_str).collect();
    names.sort_unstable();
    names.dedup();
    if names.len() != by.len() || by.iter().any(|name| name == on || name == right_on) {
        return Err(Error::invalid("name each column of a join once, apart from the time"));
    }
    let same = |a: &str, b: &str| Ok::<_, Error>(get(left, a)?.data_type() == get(right, b)?.data_type());
    for (a, b) in by.iter().map(|name| (name.as_str(), name.as_str())).chain([(on, right_on)]) {
        if !same(a, b)? {
            return Err(Error::invalid(format!("{a} has another type on each side")));
        }
    }
    Ok(())
}

/// Give each left row the right row of its key that is nearest in time. Of several right rows of one time a
/// backward join takes the last.
pub fn asof_join(left: &RecordBatch, right: &RecordBatch, how: &Asof) -> Result<RecordBatch> {
    let time = how.right_on.as_deref().unwrap_or(&how.on);
    check(left, right, &how.on, time, &how.by)?;
    if how.tolerance.is_some_and(|tolerance| tolerance < 0) {
        return Err(Error::invalid("a tolerance is not negative"));
    }
    let mut right_times = times(right, time)?;
    let mut groups;
    if let Some(known) = &how.known_at {
        if how.direction != Direction::Backward {
            return Err(Error::invalid("a join by what was known goes backward"));
        }
        let periods = right_times;
        right_times = times(right, known)?;
        groups = sorted_groups(right, &how.by, &right_times)?;
        for group in groups.values_mut() {
            group.sort_by_key(|&row| (right_times[row], periods[row], row));
            // A row that becomes known after one of a newer period is never the newest.
            let mut newest = i64::MIN;
            group.retain(|&row| {
                newest = newest.max(periods[row]);
                periods[row] >= newest
            });
        }
    } else {
        groups = sorted_groups(right, &how.by, &right_times)?;
    }
    let left_times = times(left, &how.on)?;
    let empty = Vec::new();
    let find =
        |(row, key): (usize, Option<Key>)| -> Option<u64> {
            let group = key.and_then(|key| groups.get(&key)).unwrap_or(&empty);
            let wanted = left_times[row];
            let before = group.partition_point(|&other| {
                if how.strict { right_times[other] < wanted } else { right_times[other] <= wanted }
            });
            let after = group.partition_point(|&other| {
                if how.strict { right_times[other] <= wanted } else { right_times[other] < wanted }
            });
            let (before, after) = (before.checked_sub(1).map(|at| group[at]), group.get(after).copied());
            let distance = |other: usize| right_times[other].abs_diff(wanted);
            let found = match how.direction {
                Direction::Backward => before,
                Direction::Forward => after,
                Direction::Nearest => match (before, after) {
                    (Some(a), Some(b)) => Some(if distance(a) <= distance(b) { a } else { b }),
                    (a, b) => a.or(b),
                },
            };
            let near = |other: &usize| how.tolerance.is_none_or(|limit| distance(*other) <= limit as u64);
            found.filter(near).map(|row| row as u64)
        };
    let slots: UInt64Array = keys(left, &how.by)?.into_iter().enumerate().map(find).collect();

    let mut fields: Vec<_> = left.schema().fields().iter().cloned().collect();
    let mut columns = left.columns().to_vec();
    for (field, column) in right.schema().fields().iter().zip(right.columns()) {
        if how.by.contains(field.name()) {
            continue;
        }
        let taken = left.schema().index_of(field.name()).is_ok();
        let name = if taken { format!("{}{}", field.name(), how.suffix) } else { field.name().clone() };
        if fields.iter().any(|field| *field.name() == name) {
            return Err(Error::invalid(format!("the suffix {:?} does not make {name} a new name", how.suffix)));
        }
        fields.push(Arc::new(Field::new(name, field.data_type().clone(), true)));
        columns.push(take(column, &slots, None).map_err(arrow)?);
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(arrow)
}

#[derive(Clone, Debug)]
pub struct WindowJoin {
    pub by: Vec<String>,
    pub on: String,
    pub right_on: Option<String>,
    /// From where to where, relative to the time of the left row and in its unit, both included.
    pub window: (i64, i64),
    /// Start with the row that is in force when the window opens, as `wj` does. Without it only rows inside
    /// count, as in `wj1`.
    pub prevailing: bool,
}

/// Add to each left row what some measures say of the right rows of its key in a window around it.
pub fn window_join(
    left: &RecordBatch,
    right: &RecordBatch,
    how: &WindowJoin,
    measures: &[(String, Measure)],
) -> Result<RecordBatch> {
    let time = how.right_on.as_deref().unwrap_or(&how.on);
    check(left, right, &how.on, time, &how.by)?;
    let (low, high) = how.window;
    if low > high {
        return Err(Error::invalid("a window ends after it starts"));
    }
    if measures.is_empty() || measures.iter().any(|(name, _)| left.schema().index_of(name).is_ok()) {
        return Err(Error::invalid("name at least one measure, unlike the left columns"));
    }
    let (left_times, right_times) = (times(left, &how.on)?, times(right, time)?);
    let groups: HashMap<Key, Vec<usize>> = sorted_groups(right, &how.by, &right_times)?;
    let prepared = measures.iter().map(|(_, measure)| Prepared::new(right, measure)).collect::<Result<Vec<_>>>()?;
    let mut found: Vec<Vec<Option<f64>>> = vec![Vec::with_capacity(left.num_rows()); measures.len()];
    let empty = Vec::new();
    for (row, key) in keys(left, &how.by)?.into_iter().enumerate() {
        let group = key.and_then(|key| groups.get(&key)).unwrap_or(&empty);
        let start = left_times[row].saturating_add(low);
        let mut opening = group.partition_point(|&other| right_times[other] < start);
        let closing = group.partition_point(|&other| right_times[other] <= left_times[row].saturating_add(high));
        let exact = group.get(opening).is_some_and(|&other| right_times[other] == start);
        if how.prevailing && !exact {
            opening = opening.saturating_sub(1);
        }
        let inside = &group[opening.min(closing)..closing];
        for (found, prepared) in found.iter_mut().zip(&prepared) {
            found.push(prepared.over(inside, &right_times)?);
        }
    }
    let mut fields: Vec<_> = left.schema().fields().iter().cloned().collect();
    let mut columns = left.columns().to_vec();
    for ((name, _), values) in measures.iter().zip(found) {
        fields.push(Arc::new(Field::new(name, arrow_schema::DataType::Float64, true)));
        columns.push(Arc::new(Float64Array::from(values)) as ArrayRef);
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(arrow)
}
