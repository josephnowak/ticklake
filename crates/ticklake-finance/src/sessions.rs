//! Trading sessions: which rows are inside one, bars that start at the open, and steps of trading days.
//!
//! The sessions come from your reference data, or from simple rules. Ticklake knows no holidays.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_array::{ArrayRef, BooleanArray, Date32Array, Float64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use arrow_select::filter::filter_record_batch;
use chrono::{Datelike, Days, NaiveDate, NaiveTime, TimeZone, Utc};
use chrono_tz::Tz;
use ticklake_core::{Error, Result};
use ticklake_table::{Measure, time_array};

use crate::frame::{Prepared, arrow, day_of, get, keys, take_rows, times};

const DAY_US: i64 = 86_400_000_000;

/// A date, and when it opens and closes in microseconds since 1970 UTC.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Session {
    /// Days since 1970.
    pub day: i32,
    pub open: i64,
    pub close: i64,
}

/// Sessions in order, which do not overlap. A row belongs to one from its open until before its close, or with
/// `include_close` until the close itself, when a closing auction prints.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Sessions(Vec<Session>);

/// Hours in a time zone, through its changes of the clock. If `open` is not before `close`, a session opens on
/// the evening before its date, as futures do.
#[derive(Clone, Debug)]
pub struct Rules {
    pub zone: String,
    pub open: NaiveTime,
    pub close: NaiveTime,
    /// 0 is Monday.
    pub weekdays: BTreeSet<u32>,
    pub holidays: BTreeSet<i32>,
    pub early_closes: BTreeMap<i32, NaiveTime>,
}

fn date(day: i32) -> Result<NaiveDate> {
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).unwrap_or_default();
    let found = if day >= 0 {
        epoch.checked_add_days(Days::new(day as u64))
    } else {
        epoch.checked_sub_days(Days::new(u64::from(day.unsigned_abs())))
    };
    found.ok_or_else(|| Error::invalid(format!("no day {day}")))
}

impl Sessions {
    pub fn new(mut sessions: Vec<Session>) -> Result<Self> {
        sessions.sort_unstable_by_key(|session| session.open);
        let good = sessions.iter().all(|session| session.open < session.close)
            && sessions.windows(2).all(|pair| pair[0].close <= pair[1].open && pair[0].day < pair[1].day);
        if !good {
            return Err(Error::invalid("sessions need different dates, a close after each open, and no overlap"));
        }
        Ok(Self(sessions))
    }

    /// One session for each weekday from the day `first` to `last`, both included, without the holidays.
    pub fn from_rules(first: i32, last: i32, rules: &Rules) -> Result<Self> {
        let zone: Tz = rules.zone.parse().map_err(|_| Error::invalid(format!("no time zone {:?}", rules.zone)))?;
        let mut sessions = Vec::new();
        for day in first..=last {
            let own = date(day)?;
            if !rules.weekdays.contains(&own.weekday().num_days_from_monday()) || rules.holidays.contains(&day) {
                continue;
            }
            let opens = if rules.open < rules.close { own } else { date(day - 1)? };
            let close = rules.early_closes.get(&day).copied().unwrap_or(rules.close);
            let instant = |day: NaiveDate, time: NaiveTime| {
                let local = zone.from_local_datetime(&day.and_time(time));
                // An hour that comes twice counts as the first, and one that does not exist is an error.
                let found = local.earliest().ok_or_else(|| Error::invalid(format!("no {time} on {day} in {zone}")))?;
                Ok::<_, Error>(found.with_timezone(&Utc).timestamp_micros())
            };
            sessions.push(Session { day, open: instant(opens, rules.open)?, close: instant(own, close)? });
        }
        Self::new(sessions)
    }

    pub fn all(&self) -> &[Session] {
        &self.0
    }

    /// The sessions with dates from `first` to `last`, both included.
    pub fn between(&self, first: i32, last: i32) -> Self {
        Self(self.0.iter().filter(|session| (first..=last).contains(&session.day)).copied().collect())
    }

    pub fn of_day(&self, day: i32) -> Result<Session> {
        let at = self.0.binary_search_by_key(&day, |session| session.day);
        at.map(|at| self.0[at]).map_err(|_| Error::invalid(format!("the day {day} is no session")))
    }

    /// The date so many sessions after a day, or before it. 0 gives the day itself, or the next session if it is none.
    pub fn shift(&self, day: i32, sessions: i64) -> Result<i32> {
        let place = self.0.partition_point(|session| session.day < day);
        let found = self.0.get(place).is_some_and(|session| session.day == day);
        // The first one after a day without a session is one step away.
        let steps = if sessions > 0 && !found { sessions - 1 } else { sessions };
        let target = usize::try_from(place as i64 + steps).ok().and_then(|at| self.0.get(at));
        target.map(|session| session.day).ok_or_else(|| Error::invalid("that is outside of the calendar"))
    }

    /// The number of the session that an instant in microseconds belongs to.
    pub fn place(&self, instant: i64, include_close: bool) -> Option<usize> {
        let place = self.0.partition_point(|session| session.open <= instant).checked_sub(1)?;
        let close = self.0[place].close;
        (instant < close || (include_close && instant == close)).then_some(place)
    }

    /// The session of each row.
    fn places(&self, rows: &RecordBatch, on: &str, include_close: bool) -> Result<Vec<Option<usize>>> {
        let day = day_of(get(rows, on)?)?;
        if day == 1 {
            return Err(Error::invalid(format!("{on} is a date, and sessions have hours")));
        }
        let per_micro = day / DAY_US;
        let place = |time: i64| {
            // A nanosecond after the close is outside.
            let exact = time.rem_euclid(per_micro) == 0;
            self.place(time.div_euclid(per_micro), include_close && exact)
        };
        Ok(times(rows, on)?.into_iter().map(place).collect())
    }

    /// Add the date of the session that each row belongs to, or null.
    pub fn label(&self, rows: &RecordBatch, on: &str, name: &str, include_close: bool) -> Result<RecordBatch> {
        if rows.schema().index_of(name).is_ok() {
            return Err(Error::invalid(format!("the rows have a column {name} already")));
        }
        let places = self.places(rows, on, include_close)?;
        let days: Date32Array = places.into_iter().map(|place| place.map(|place| self.0[place].day)).collect();
        let mut fields: Vec<_> = rows.schema().fields().iter().cloned().collect();
        fields.push(Arc::new(Field::new(name, DataType::Date32, true)));
        let mut columns = rows.columns().to_vec();
        columns.push(Arc::new(days));
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(arrow)
    }

    /// The rows inside a session.
    pub fn only(&self, rows: &RecordBatch, on: &str, include_close: bool) -> Result<RecordBatch> {
        let inside: Vec<bool> = self.places(rows, on, include_close)?.iter().map(Option::is_some).collect();
        filter_record_batch(rows, &BooleanArray::from(inside)).map_err(arrow)
    }

    /// Sum up the rows of each session by key, in buckets of `every` microseconds that start at its open, or the whole
    /// session as one. A bucket has its start as the time, and a print at the close counts in the last one.
    pub fn bars(
        &self,
        rows: &RecordBatch,
        by: &[String],
        measures: &[(String, Measure)],
        every: Option<i64>,
        on: &str,
        include_close: bool,
    ) -> Result<RecordBatch> {
        if every.is_some_and(|every| every < 1) || measures.is_empty() {
            return Err(Error::invalid("bars need a positive length and a measure"));
        }
        let places = self.places(rows, on, include_close)?;
        let instants = times(rows, on)?;
        let per_micro = day_of(get(rows, on)?)? / DAY_US;
        let mut groups = BTreeMap::<_, Vec<usize>>::new();
        for ((row, key), place) in keys(rows, by)?.into_iter().enumerate().zip(places) {
            let (Some(key), Some(place)) = (key, place) else { continue };
            let session = self.0[place];
            let last = instants[row].div_euclid(per_micro).min(session.close - 1);
            let start = session.open + every.map_or(0, |every| (last - session.open) / every * every);
            groups.entry((key, start, session.day)).or_default().push(row);
        }
        for group in groups.values_mut() {
            group.sort_by_key(|&row| (instants[row], row));
        }
        let prepared = measures.iter().map(|(_, measure)| Prepared::new(rows, measure)).collect::<Result<Vec<_>>>()?;
        // The first row of each group has its key.
        let first = take_rows(rows, groups.values().map(|group| group[0]))?;
        let mut fields = Vec::new();
        let mut columns: Vec<ArrayRef> = Vec::new();
        for name in by {
            fields.push(Field::new(name, get(rows, name)?.data_type().clone(), false));
            columns.push(get(&first, name)?.clone());
        }
        fields.push(Field::new("session", DataType::Date32, false));
        columns.push(Arc::new(Date32Array::from_iter_values(groups.keys().map(|(_, _, day)| *day))));
        let kind = get(rows, on)?.data_type().clone();
        columns.push(time_array(&kind, groups.keys().map(|(_, start, _)| start * per_micro).collect())?);
        fields.push(Field::new(on, kind, false));
        for ((name, _), prepared) in measures.iter().zip(&prepared) {
            let values = groups.values().map(|group| prepared.over(group, &instants)).collect::<Result<Vec<_>>>()?;
            fields.push(Field::new(name, DataType::Float64, true));
            columns.push(Arc::new(Float64Array::from(values)));
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(arrow)
    }
}
