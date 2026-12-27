//! How a table divides its data. There are two levels:
//!
//! * **Partitions** are Iceberg's: any transform of any columns (`Divide`). They are part of the
//!   table, every engine prunes by them, and they are the unit that a replace replaces.
//! * **Splits** divide a partition into files: by size, by rows and by the number of keys (`Split`).
//!   Files are cut where the key changes, so each holds a range of keys and the bounds in the
//!   manifests prune them. No value of the row says in which file it is, so growth needs no change.
//!
//! Partitions of a given size, or with a given number of keys, are a choice of transforms: `Goal`
//! makes it from what was measured. It is a setting of the table, and when the table outgrows its
//! transforms, `Goal::adjust` says which ones the files to come should have.

use std::collections::{BTreeMap, HashMap};

use iceberg::spec::{Literal, PartitionSpec, PrimitiveLiteral, Schema, Struct, Transform, UnboundPartitionSpec};
use ticklake_core::{Error, Result};

use crate::convert::ours;

/// One partition field: a transform of a column.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Divide {
    pub column: String,
    pub by: Transform,
}

impl Divide {
    pub fn new(column: &str, by: Transform) -> Self {
        Self { column: column.into(), by }
    }

    /// The number is in the name, because a table that changes it keeps both fields.
    fn name(&self) -> String {
        let column = &self.column;
        match self.by {
            Transform::Identity => column.clone(),
            Transform::Bucket(count) => format!("{column}_bucket_{count}"),
            Transform::Truncate(width) => format!("{column}_trunc_{width}"),
            other => format!("{column}_{other}"),
        }
    }
}

pub fn partition_spec(schema: &Schema, by: &[Divide]) -> Result<UnboundPartitionSpec> {
    let mut spec = UnboundPartitionSpec::builder();
    for field in by {
        let found = schema.field_by_name(&field.column);
        let column = found.ok_or_else(|| Error::invalid(format!("no column {:?}", field.column)))?;
        if matches!(field.by, Transform::Bucket(0) | Transform::Truncate(0) | Transform::Unknown) {
            return Err(Error::invalid(format!("cannot divide {:?} by {}", field.column, field.by)));
        }
        field.by.result_type(&column.field_type).map_err(ours)?;
        spec = spec.add_partition_field(column.id, field.name(), field.by).map_err(ours)?;
    }
    Ok(spec.build())
}

/// The largest file that writers make. Any limit that is reached starts another file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Split {
    pub bytes: u64,
    pub rows: Option<u64>,
    /// Distinct keys.
    pub keys: Option<u64>,
}

/// Iceberg's own property, which other engines follow too.
const SPLIT_BYTES: &str = "write.target-file-size-bytes";
const SPLIT_ROWS: &str = "ticklake.split.rows";
const SPLIT_KEYS: &str = "ticklake.split.keys";

/// A property that is a positive number.
fn limit(properties: &HashMap<String, String>, name: &str) -> Result<Option<u64>> {
    let Some(text) = properties.get(name) else { return Ok(None) };
    let limit = text.parse().ok().filter(|&limit: &u64| limit > 0);
    limit.map(Some).ok_or_else(|| Error::invalid(format!("{name} is {text:?}")))
}

fn limits<const N: usize>(all: [(&str, Option<u64>); N]) -> HashMap<String, String> {
    all.into_iter().filter_map(|(name, limit)| Some((name.into(), limit?.to_string()))).collect()
}

impl Default for Split {
    fn default() -> Self {
        Self { bytes: 256 << 20, rows: None, keys: None }
    }
}

impl Split {
    pub fn to_properties(self) -> HashMap<String, String> {
        limits([(SPLIT_BYTES, Some(self.bytes)), (SPLIT_ROWS, self.rows), (SPLIT_KEYS, self.keys)])
    }

    pub fn of(properties: &HashMap<String, String>) -> Result<Self> {
        Ok(Self {
            bytes: limit(properties, SPLIT_BYTES)?.unwrap_or(Self::default().bytes),
            rows: limit(properties, SPLIT_ROWS)?,
            keys: limit(properties, SPLIT_KEYS)?,
        })
    }
}

/// What a table holds, or is expected to hold.
#[derive(Clone, Copy, Debug)]
pub struct Measured {
    /// Of a typical day, or of the whole table if it has no time.
    pub bytes: u64,
    /// How many days of data `bytes` comes from. 0 without time.
    pub days: u64,
    pub series: u64,
    /// Distinct values of the column that `Goal::divide` may hash.
    pub values: u64,
}

/// How large a partition should be. At least one of the two is given.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Goal {
    /// Without it, a table with a time is divided by day.
    pub bytes: Option<u64>,
    /// Distinct series.
    pub keys: Option<u64>,
}

const GOAL_BYTES: &str = "ticklake.partition.bytes";
const GOAL_KEYS: &str = "ticklake.partition.keys";

/// More partitions than this cost more in metadata than they save.
const MAX_BUCKETS: u64 = 4096;
/// A table is divided more coarsely only after this many days: the first ones are often incomplete.
const ENOUGH_DAYS: u64 = 7;

impl Goal {
    pub fn to_properties(self) -> HashMap<String, String> {
        limits([(GOAL_BYTES, self.bytes), (GOAL_KEYS, self.keys)])
    }

    pub fn of(properties: &HashMap<String, String>) -> Result<Option<Self>> {
        let goal = Self { bytes: limit(properties, GOAL_BYTES)?, keys: limit(properties, GOAL_KEYS)? };
        Ok((goal.bytes.is_some() || goal.keys.is_some()).then_some(goal))
    }

    /// The transforms that come closest, for a table with the time column `time`, whose rows may also
    /// be divided by the hash of `spread`.
    ///
    /// Time comes first, because queries and retention follow it: the longest period that fits, down
    /// to a day. What is still too large is divided into a power of two of buckets, so that doubling
    /// them later splits each one in two.
    pub fn divide(self, measured: Measured, time: Option<&str>, spread: Option<&str>) -> Vec<Divide> {
        let goal = self.bytes.unwrap_or(u64::MAX).max(1);
        let mut by = Vec::new();
        let mut bytes = measured.bytes;
        if let Some(time) = time {
            let periods = [(365, Transform::Year), (30, Transform::Month), (1, Transform::Day)];
            let fits = |(days, _): &(u64, Transform)| self.bytes.is_some() && bytes.saturating_mul(*days) <= goal;
            let (days, period) = periods.into_iter().find(fits).unwrap_or((1, Transform::Day));
            bytes = bytes.saturating_mul(days);
            if spread.is_none() && bytes > goal {
                return vec![Divide::new(time, Transform::Hour)];
            }
            by.push(Divide::new(time, period));
        }
        if let Some(spread) = spread {
            let by_keys = self.keys.map_or(1, |keys| measured.series.div_ceil(keys.max(1)));
            // There cannot be more useful buckets than values.
            let buckets = bytes.div_ceil(goal).max(by_keys).min(measured.values).clamp(1, MAX_BUCKETS);
            if buckets > 1 {
                by.push(Divide::new(spread, Transform::Bucket(buckets.next_power_of_two() as u32)));
            }
        }
        by
    }

    /// The transforms that a table divided by `now` should change to, if they are far enough from the
    /// goal. What fits half or twice the data stays, so that a table at a limit does not go back and forth.
    pub fn adjust(
        self,
        now: &[Divide],
        measured: Measured,
        time: Option<&str>,
        spread: Option<&str>,
    ) -> Option<Vec<Divide>> {
        let times = |more: u64, less: u64| {
            let scale = |of: u64| of.saturating_mul(more) / less;
            let measured = Measured { bytes: scale(measured.bytes), series: scale(measured.series), ..measured };
            self.divide(measured, time, spread)
        };
        let best = times(1, 1);
        if [&times(1, 2), &best, &times(2, 1)].into_iter().any(|by| by == now) {
            return None;
        }
        let period = |by: &[Divide]| {
            let order = [Transform::Year, Transform::Month, Transform::Day, Transform::Hour];
            by.iter()
                .filter(|field| Some(field.column.as_str()) == time)
                .find_map(|field| order.iter().position(|period| *period == field.by))
        };
        let buckets = |by: &[Divide]| {
            let count = |field: &Divide| if let Transform::Bucket(count) = field.by { Some(count) } else { None };
            by.iter().find_map(count).unwrap_or(1)
        };
        let coarser = period(&best) < period(now) || buckets(&best) < buckets(now);
        (measured.days >= ENOUGH_DAYS || !coarser).then_some(best)
    }
}

/// The bytes of a typical day, and how many days say so: the median of the newest ones with data. Each
/// file is given by its bytes and its first and last day.
pub fn typical_day(files: impl IntoIterator<Item = (u64, i64, i64)>) -> (u64, u64) {
    let mut days = BTreeMap::<i64, u64>::new();
    for (bytes, first, last) in files {
        // A file by year counts in each of its newest days.
        let share = bytes / last.saturating_sub(first).saturating_add(1).max(1) as u64;
        for day in first.max(last.saturating_sub(ENOUGH_DAYS as i64 - 1))..=last {
            *days.entry(day).or_default() += share;
        }
    }
    let mut newest: Vec<u64> = days.into_values().rev().take(ENOUGH_DAYS as usize).collect();
    newest.sort_unstable();
    (newest.get(newest.len() / 2).copied().unwrap_or(0), newest.len() as u64)
}

/// The result of `coarser` for every row that `finer` gives `value`, if there is only one: the month
/// of a day, or the bucket of 16 that holds a bucket of 32.
fn coarsen(finer: Transform, value: &PrimitiveLiteral, coarser: Transform) -> Option<PrimitiveLiteral> {
    if finer == coarser {
        return Some(value.clone());
    }
    let PrimitiveLiteral::Int(number) = *value else { return None };
    Some(PrimitiveLiteral::Int(match (finer, coarser) {
        (Transform::Bucket(fine), Transform::Bucket(coarse)) if fine.is_multiple_of(coarse) => {
            number.rem_euclid(i32::try_from(coarse).ok()?)
        }
        (Transform::Hour, Transform::Day) => number.div_euclid(24),
        (Transform::Hour, Transform::Month) => months_of(number.div_euclid(24)),
        (Transform::Hour, Transform::Year) => months_of(number.div_euclid(24)).div_euclid(12),
        (Transform::Day, Transform::Month) => months_of(number),
        (Transform::Day, Transform::Year) => months_of(number).div_euclid(12),
        (Transform::Month, Transform::Year) => number.div_euclid(12),
        _ => return None,
    }))
}

/// Months since January 1970 of a day since 1970 (Howard Hinnant's `civil_from_days`).
fn months_of(days: i32) -> i32 {
    let days = i64::from(days) + 719_468;
    let era = days.div_euclid(146_097);
    let day = days.rem_euclid(146_097);
    let year = (day - day / 1_460 + day / 36_524 - day / 146_096) / 365;
    let month = (5 * (day - (365 * year + year / 4 - year / 100)) + 2) / 153; // from March
    ((era * 400 + year - 1970) * 12 + month + 2) as i32
}

/// Whether a partition of one spec and one of another can hold the same row. True when it cannot
/// tell.
pub(crate) fn overlap(a: (&PartitionSpec, &Struct), b: (&PartitionSpec, &Struct)) -> bool {
    let differ = |(one, x): (Transform, Option<&Literal>), (other, y): (Transform, Option<&Literal>)| {
        let (x, y) = match (x, y) {
            (Some(x), Some(y)) => (x.as_primitive_literal(), y.as_primitive_literal()),
            (None, None) => return false,
            // A null column gives a null under every transform that says anything about it.
            _ => return ![one, other].iter().any(|by| matches!(by, Transform::Void | Transform::Unknown)),
        };
        let (Some(x), Some(y)) = (x, y) else { return false };
        let down = coarsen(one, &x, other).map(|x| x != y);
        down.or_else(|| coarsen(other, &y, one).map(|y| y != x)).unwrap_or(false)
    };
    !a.0.fields().iter().zip(a.1.iter()).any(|(one, x)| {
        let mut others = b.0.fields().iter().zip(b.1.iter());
        others.any(|(other, y)| one.source_id == other.source_id && differ((one.transform, x), (other.transform, y)))
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use iceberg::spec::{Datum, NestedField, PrimitiveType, Type};
    use iceberg::transform::create_transform_function;

    use super::*;

    fn schema() -> Schema {
        let field = |id, name, kind| Arc::new(NestedField::required(id, name, Type::Primitive(kind)));
        let fields = [
            field(1, "option_id", PrimitiveType::Long),
            field(2, "underlying", PrimitiveType::String),
            field(3, "time", PrimitiveType::TimestampNs),
        ];
        Schema::builder().with_fields(fields).build().unwrap()
    }

    #[test]
    fn any_transform_divides_a_table() {
        let new = |by: &[(&str, Transform)]| {
            let by: Vec<_> = by.iter().map(|(column, by)| Divide::new(column, *by)).collect();
            partition_spec(&schema(), &by)
        };
        let spec = new(&[
            ("time", Transform::Hour),
            ("underlying", Transform::Truncate(2)),
            ("option_id", Transform::Bucket(8)),
            ("underlying", Transform::Identity),
        ]);
        let names: Vec<_> = spec.unwrap().fields().iter().map(|field| field.name.clone()).collect();
        assert_eq!(names, ["time_hour", "underlying_trunc_2", "option_id_bucket_8", "underlying"]);
        for (column, by) in [
            ("venue", Transform::Identity),
            ("option_id", Transform::Day),
            ("option_id", Transform::Bucket(0)),
            ("time", Transform::Truncate(3)),
            ("time", Transform::Unknown),
        ] {
            assert!(new(&[(column, by)]).is_err(), "{column} by {by}");
        }
    }

    #[test]
    fn splits_are_properties() {
        let split = Split { bytes: 1000, rows: None, keys: Some(50) };
        assert_eq!(Split::of(&split.to_properties()), Ok(split));
        assert_eq!(Split::of(&HashMap::new()), Ok(Split::default()));
        assert!(Split::of(&HashMap::from([(SPLIT_KEYS.into(), "0".into())])).is_err());
    }

    #[test]
    fn a_goal_chooses_the_transforms() {
        const GB: u64 = 1 << 30;
        let choose = |bytes, series, keys, spread| {
            let goal = Goal { bytes: Some(GB), keys };
            let by = goal.divide(Measured { bytes, days: 7, series, values: series }, Some("time"), spread);
            by.iter().map(Divide::name).collect::<Vec<_>>()
        };
        let id = Some("option_id");
        assert_eq!(choose(GB / 1000, 5000, None, id), ["time_year"]);
        assert_eq!(choose(GB / 100, 5000, None, id), ["time_month"]);
        assert_eq!(choose(GB / 2, 5000, None, id), ["time_day"]);
        assert_eq!(choose(GB * 20, 5000, None, id), ["time_day", "option_id_bucket_32"]);
        assert_eq!(choose(GB / 2, 5000, Some(1000), id), ["time_day", "option_id_bucket_8"]);
        assert_eq!(choose(GB * 20, 3, None, id), ["time_day", "option_id_bucket_4"]);
        assert_eq!(choose(GB * 20, 5000, None, None), ["time_hour"]);
        let measured = Measured { bytes: GB, days: 7, series: 5000, values: 5000 };
        let by_keys = Goal { bytes: None, keys: Some(1000) };
        let day = Divide::new("time", Transform::Day);
        let buckets = Divide::new("option_id", Transform::Bucket(8));
        assert_eq!(by_keys.divide(measured, Some("time"), id), [day, buckets.clone()]);
        assert_eq!(by_keys.divide(measured, None, id), [buckets]);
        let nothing = Measured { bytes: 0, days: 0, series: 0, values: 0 };
        assert_eq!(Goal { bytes: Some(GB), keys: None }.divide(nothing, None, id), []);
    }

    #[test]
    fn a_table_changes_only_when_it_is_far_from_its_goal() {
        let goal = Goal { bytes: Some(1000), keys: None };
        let adjust = |now: &[Divide], bytes, days| {
            goal.adjust(now, Measured { bytes, days, series: 500, values: 500 }, Some("time"), Some("id"))
        };
        let day = Divide::new("time", Transform::Day);
        let buckets = |count| vec![day.clone(), Divide::new("id", Transform::Bucket(count))];
        let daily = std::slice::from_ref(&day);
        assert_eq!(adjust(daily, 900, 1), None);
        assert_eq!(adjust(daily, 1900, 1), None, "less than twice the goal");
        assert_eq!(adjust(daily, 7000, 1), Some(buckets(8)));
        assert_eq!(adjust(&buckets(8), 15_000, 7), None);
        assert_eq!(adjust(&buckets(8), 17_000, 7), Some(buckets(32)));
        // Little data on the first days says little.
        assert_eq!(adjust(daily, 1, 2), None);
        assert_eq!(adjust(&buckets(8), 900, 2), None);
        assert_eq!(adjust(daily, 1, 7), Some(vec![Divide::new("time", Transform::Year)]));
        assert_eq!(adjust(&buckets(8), 900, 7), Some(vec![day.clone()]));
    }

    #[test]
    fn goals_are_properties() {
        for goal in [Goal { bytes: Some(5), keys: None }, Goal { bytes: None, keys: Some(9) }] {
            assert_eq!(Goal::of(&goal.to_properties()), Ok(Some(goal)));
        }
        assert_eq!(Goal::of(&HashMap::new()), Ok(None));
        assert!(Goal::of(&HashMap::from([(GOAL_BYTES.into(), "1 GB".into())])).is_err());
    }

    #[test]
    fn a_typical_day_is_the_median_of_the_newest() {
        assert_eq!(typical_day([]), (0, 0));
        assert_eq!(typical_day([(10, 3, 3), (20, 3, 3)]), (30, 1));
        // Old days do not count, nor does one that is unlike the others.
        let days = (0..20).map(|day| (if day < 13 { 1 } else { 100 }, day, day));
        assert_eq!(typical_day(days.chain([(9000, 19, 19)])), (100, 7));
        assert_eq!(typical_day([(3650, 0, 364)]), (10, 7));
        assert_eq!(typical_day([(u64::MAX, i64::MIN, i64::MAX)]).1, 7);
    }

    /// Against the transforms of `iceberg-rust`.
    #[test]
    fn coarser_partitions_agree_with_the_rows() {
        let families = [
            vec![Transform::Hour, Transform::Day, Transform::Month, Transform::Year],
            vec![Transform::Bucket(32), Transform::Bucket(8), Transform::Bucket(1)],
        ];
        for time in (-2000..2000).map(|i| i * 1_234_567_890_123) {
            let of = |by: Transform| {
                let row = Datum::timestamp_micros(time);
                let result = create_transform_function(&by).unwrap().transform_literal_result(&row).unwrap();
                result.literal().clone()
            };
            for family in &families {
                for (at, fine) in family.iter().enumerate() {
                    for coarse in &family[at..] {
                        assert_eq!(coarsen(*fine, &of(*fine), *coarse), Some(of(*coarse)), "{fine} to {coarse}");
                    }
                }
            }
        }
        assert_eq!(coarsen(Transform::Bucket(8), &PrimitiveLiteral::Int(1), Transform::Bucket(3)), None);
        assert_eq!(coarsen(Transform::Month, &PrimitiveLiteral::Int(1), Transform::Day), None);
    }

    #[test]
    fn partitions_that_share_rows_overlap() {
        let new = |by: &[(&str, Transform)]| {
            let by: Vec<_> = by.iter().map(|(column, by)| Divide::new(column, *by)).collect();
            partition_spec(&schema(), &by).unwrap().bind(schema()).unwrap()
        };
        let day = new(&[("time", Transform::Day), ("underlying", Transform::Bucket(8))]);
        let month = new(&[("time", Transform::Month), ("underlying", Transform::Bucket(4))]);
        let ints = |all: &[i32]| Struct::from_iter(all.iter().map(|&value| Some(Literal::int(value))));
        let own = ints(&[40, 5]);
        assert!(overlap((&day, &own), (&month, &ints(&[1, 1]))));
        assert!(!overlap((&day, &own), (&month, &ints(&[0, 1]))), "another month");
        assert!(!overlap((&day, &own), (&month, &ints(&[1, 2]))), "another bucket");
        assert!(!overlap((&month, &ints(&[1, 2])), (&day, &own)));
        assert!(overlap((&day, &own), (&PartitionSpec::unpartition_spec(), &Struct::empty())));
        let name = new(&[("underlying", Transform::Identity)]);
        let is = |text: &str| Struct::from_iter([Some(Literal::string(text))]);
        assert!(overlap((&name, &is("SPX")), (&day, &own)), "it cannot tell");
        assert!(!overlap((&name, &is("SPX")), (&name, &is("NDX"))));
        assert!(!overlap((&name, &Struct::from_iter([None])), (&name, &is("NDX"))));
    }
}
