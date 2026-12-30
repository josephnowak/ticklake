use std::collections::{BTreeMap, HashMap};

use iceberg::spec::{
    NullOrder, PrimitiveType, Schema, SortDirection, SortField, SortOrder, TableMetadata, Transform, Type,
};
use ticklake_core::{Error, Placement, Result};
use ticklake_iceberg::{Divide, Goal, NewTable, Split, iceberg, ours};

const KEY: &str = "ticklake.key";
const CLUSTER_BY: &str = "ticklake.cluster-by";
const TIME: &str = "ticklake.time";
const ORDER: &str = "ticklake.order";
const UNIQUE: &str = "ticklake.unique";
const KEEP_DAYS: &str = "ticklake.keep-days";
const KEEP_BYTES: &str = "ticklake.keep-bytes";
const KEEP_COMMITS_DAYS: &str = "ticklake.keep-commits-days";
const KEEP_COMMITS_BYTES: &str = "ticklake.keep-commits-bytes";
const CLAIM_IDLE: &str = "ticklake.claim-idle-s";
const KNOWN_AT: &str = "ticklake.known-at";
/// And the name of the column.
const UNITS: &str = "ticklake.units.";

/// 8 hours: about a trading session.
const CLAIM_IDLE_S: u32 = 8 * 3600;

/// The order of the rows in a file.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Order {
    /// The series, and then the time: for reads of some series over a long time.
    #[default]
    Series,
    /// The time, and then the series: for reads of all series at some times.
    Time,
}

/// What makes a table one of series. The owner of the data chooses all of it.
///
/// * `key` names a series: one column with an identifier of its own, or several.
/// * `cluster_by` keeps related series together, on one node and side by side in the files: the
///   underlying of an option, or the venue of a symbol. It may name columns that are not in the key.
///   Ticklake then takes both together as the identity, since the row has both, and nothing checks
///   that a key always comes with the same cluster: with two of them it is two series.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableSpec {
    pub key: Vec<String>,
    pub cluster_by: Vec<String>,
    pub time: Option<String>,
    /// How the table is divided: at first, if it has a goal.
    pub partition: Vec<Divide>,
    /// How large partitions should be. Writes of a `SeriesTable` then choose `partition`, by time first.
    pub goal: Option<Goal>,
    pub split: Split,
    pub order: Order,
    /// One row for each series and time: a newer one takes the place of the older. Without it all rows stay, as
    /// ticks need.
    pub unique: bool,
    /// A timestamp column that says when each row became known. A row without it gets the time at which it is written.
    pub known_at: Option<String>,
    /// Rows that are older go, once all of their file are.
    pub keep_days: Option<u32>,
    /// The oldest days go, while the files of the table have more bytes than this. See `SeriesTable::shrink`.
    pub keep_bytes: Option<u64>,
    /// Old commits can be read for so many days. `None`: as long as the node says, which is 7 days.
    pub keep_commits_days: Option<u32>,
    /// The oldest commits go, while the files that only old ones have are more bytes than this.
    pub keep_commits_bytes: Option<u64>,
    /// A key whose producer has sent nothing for so many seconds is free for another one. `None` is never.
    pub claim_idle_s: Option<u32>,
    /// Integer columns that count units, with so many of them in 1: 64 for prices in 1/64. Matrices hold the
    /// price, and other engines see the count.
    pub units: BTreeMap<String, u32>,
}

impl TableSpec {
    /// A table by day, or without partitions if it has no time.
    pub fn new(key: &[&str], cluster_by: &[&str], time: Option<&str>) -> Self {
        let owned = |names: &[&str]| names.iter().map(|&name| name.to_owned()).collect();
        Self {
            key: owned(key),
            cluster_by: owned(cluster_by),
            time: time.map(str::to_owned),
            partition: time.iter().map(|time| Divide::new(time, Transform::Day)).collect(),
            goal: None,
            split: Split::default(),
            order: Order::Series,
            unique: false,
            known_at: None,
            keep_days: None,
            keep_bytes: None,
            keep_commits_days: None,
            keep_commits_bytes: None,
            claim_idle_s: Some(CLAIM_IDLE_S),
            units: BTreeMap::new(),
        }
    }

    /// Divide the table by these columns instead of by day. See `partition` for what they can be. None at all: one partition.
    pub fn partition_by(mut self, by: impl IntoIterator<Item = Divide>) -> Self {
        self.partition = by.into_iter().collect();
        self.goal = None;
        self
    }

    /// Let writes choose the partitions, time first, and change them as the table grows.
    pub fn partition_auto(mut self, goal: Goal) -> Self {
        self.goal = Some(goal);
        self
    }

    /// The columns that tell one series from another: those that cluster them, and the rest of the key.
    pub fn identity(&self) -> Vec<&str> {
        let rest = self.key.iter().filter(|name| !self.cluster_by.contains(name));
        self.cluster_by.iter().chain(rest).map(String::as_str).collect()
    }

    /// The columns by which files are sorted.
    pub fn order_by(&self) -> Vec<&str> {
        let (identity, time) = (self.identity().into_iter(), self.time.as_deref().into_iter());
        match self.order {
            Order::Series => identity.chain(time).collect(),
            Order::Time => time.chain(identity).collect(),
        }
    }

    /// A day in the unit of the time column, if there is one.
    pub fn units_per_day(&self, schema: &Schema) -> Option<i64> {
        Some(day_of(column(schema, self.time.as_deref()?).ok()?))
    }

    /// Which node has a series.
    pub fn placement(&self) -> Result<Placement> {
        let cluster_by: Vec<&str> = self.cluster_by.iter().map(String::as_str).collect();
        Placement::new(&self.identity(), &cluster_by)
    }

    /// The definition of a new table. Its files are sorted by `order_by`.
    pub fn create(&self, schema: Schema) -> Result<NewTable> {
        if self.key.is_empty() {
            return Err(Error::invalid("a table of series needs a key"));
        }
        self.placement()?;
        for name in self.identity() {
            match column(&schema, name)? {
                PrimitiveType::Int | PrimitiveType::Long | PrimitiveType::String => {}
                other => return Err(Error::invalid(format!("{name} is {other}: keys are integers or text"))),
            }
        }
        if let Some(time) = &self.time {
            use PrimitiveType::{Date, Timestamp, TimestampNs, Timestamptz, TimestamptzNs};
            if !matches!(column(&schema, time)?, Date | Timestamp | TimestampNs | Timestamptz | TimestamptzNs) {
                return Err(Error::invalid(format!("{time} is no time")));
            }
        }
        if let Some(name) = &self.known_at {
            use PrimitiveType::{Timestamp, TimestampNs, Timestamptz, TimestamptzNs};
            let is_time = matches!(column(&schema, name)?, Timestamp | TimestampNs | Timestamptz | TimestamptzNs);
            if !is_time || self.time.as_ref() == Some(name) || self.time.is_none() {
                return Err(Error::invalid(format!("{name} must be a timestamp besides the time of the rows")));
            }
        }
        if let Some(goal) = self.goal {
            if goal.bytes.or(goal.keys).is_none() || [goal.bytes, goal.keys].contains(&Some(0)) {
                return Err(Error::invalid("a goal for partitions needs a size or a number of keys"));
            }
            let chosen = |by: &Divide| Some(&by.column) == self.time.as_ref() || matches!(by.by, Transform::Bucket(_));
            if let Some(other) = self.partition.iter().find(|by| !chosen(by)) {
                let column = &other.column;
                return Err(Error::invalid(format!("a table with a goal cannot also be divided by {column}")));
            }
        }
        if self.order == Order::Time && (self.time.is_none() || self.split.keys.is_some()) {
            return Err(Error::invalid("the order by time needs a time, and no split by keys"));
        }
        for (name, units) in &self.units {
            let whole = matches!(column(&schema, name)?, PrimitiveType::Int | PrimitiveType::Long);
            if !whole || *units == 0 || self.identity().contains(&name.as_str()) {
                return Err(Error::invalid(format!("{name} cannot count units: it must be an integer value")));
            }
        }
        let mut order = SortOrder::builder();
        for name in self.order_by() {
            let id = schema.field_id_by_name(name).ok_or_else(|| missing(name))?;
            let field = SortField::builder().source_id(id).transform(Transform::Identity);
            let field = field.direction(SortDirection::Ascending).null_order(NullOrder::First).build();
            order.with_sort_field(field);
        }
        let order = order.with_order_id(1).build(&schema).map_err(ours)?;
        let mut new = NewTable::new(schema).partition_by(&self.partition)?;
        new.sort = order;
        new.properties = self.split.to_properties();
        new.properties.extend(self.goal.map(Goal::to_properties).unwrap_or_default());
        let list = |names: &Vec<String>| serde_json::Value::from(names.clone()).to_string();
        new.properties.insert(KEY.into(), list(&self.key));
        new.properties.insert(CLUSTER_BY.into(), list(&self.cluster_by));
        new.properties.extend(self.units.iter().map(|(name, units)| (format!("{UNITS}{name}"), units.to_string())));
        self.check_retention()?;
        new.properties.extend(self.known_at.clone().map(|name| (KNOWN_AT.into(), name)));
        new.properties.extend(self.retention());
        if self.claim_idle_s != Some(CLAIM_IDLE_S) {
            new.properties.insert(CLAIM_IDLE.into(), self.claim_idle_s.unwrap_or(0).to_string());
        }
        if self.unique {
            new.properties.insert(UNIQUE.into(), "true".into());
        }
        if self.order == Order::Time {
            new.properties.insert(ORDER.into(), "time".into());
        }
        new.properties.extend(self.time.clone().map(|time| (TIME.into(), time)));
        Ok(new)
    }

    pub(crate) fn check_retention(&self) -> Result<()> {
        if (self.keep_days.is_some() || self.keep_bytes.is_some()) && self.time.is_none() {
            return Err(Error::invalid("only a table with a time can forget old rows"));
        }
        if self.keep_bytes == Some(0) {
            return Err(Error::invalid("a table cannot be kept in 0 bytes"));
        }
        let by_time = |by: &Divide| {
            Some(&by.column) == self.time.as_ref() && !matches!(by.by, Transform::Bucket(_) | Transform::Void)
        };
        // Else every file has rows of all times, and none could ever go.
        if self.keep_bytes.is_some() && self.goal.is_none() && !self.partition.iter().any(by_time) {
            return Err(Error::invalid("a table with a limit of bytes must be divided by its time, such as by month"));
        }
        Ok(())
    }

    /// What a table keeps, as its properties.
    pub(crate) fn retention(&self) -> HashMap<String, String> {
        let all = [
            (KEEP_DAYS, self.keep_days.map(u64::from)),
            (KEEP_BYTES, self.keep_bytes),
            (KEEP_COMMITS_DAYS, self.keep_commits_days.map(u64::from)),
            (KEEP_COMMITS_BYTES, self.keep_commits_bytes),
        ];
        all.into_iter().filter_map(|(name, limit)| Some((name.to_owned(), limit?.to_string()))).collect()
    }

    /// The specification that a table was created with, and its partitions of today.
    pub fn of(metadata: &TableMetadata) -> Result<Self> {
        let properties: &HashMap<String, String> = metadata.properties();
        let list = |name: &str| -> Result<Vec<String>> {
            let text = properties.get(name).ok_or_else(|| Error::invalid(format!("the table has no {name}")))?;
            serde_json::from_str(text).map_err(|error| Error::invalid(format!("{name}: {error}")))
        };
        let units = properties.iter().filter_map(|(name, units)| Some((name.strip_prefix(UNITS)?, units)));
        let units = units.map(|(name, units)| {
            let count = units.parse().ok().filter(|&count: &u32| count > 0);
            let count = count.ok_or_else(|| Error::invalid(format!("{UNITS}{name} is {units:?}")))?;
            Ok((name.to_owned(), count))
        });
        let order = match properties.get(ORDER).map(String::as_str) {
            None | Some("series") => Order::Series,
            Some("time") => Order::Time,
            Some(other) => return Err(Error::invalid(format!("{ORDER} is {other:?}"))),
        };
        let schema = metadata.current_schema();
        let divide = |field: &iceberg::spec::PartitionField| {
            let column = schema.name_by_field_id(field.source_id).ok_or_else(|| missing(&field.name))?;
            Ok(Divide::new(column, field.transform))
        };
        Ok(Self {
            key: list(KEY)?,
            cluster_by: list(CLUSTER_BY)?,
            time: properties.get(TIME).cloned(),
            partition: metadata.default_partition_spec().fields().iter().map(divide).collect::<Result<_>>()?,
            goal: Goal::of(properties)?,
            split: Split::of(properties)?,
            order,
            known_at: properties.get(KNOWN_AT).cloned(),
            keep_days: number(properties, KEEP_DAYS)?,
            keep_bytes: number(properties, KEEP_BYTES)?,
            keep_commits_days: number(properties, KEEP_COMMITS_DAYS)?,
            keep_commits_bytes: number(properties, KEEP_COMMITS_BYTES)?,
            claim_idle_s: match properties.get(CLAIM_IDLE).map(|text| text.parse()) {
                None => Some(CLAIM_IDLE_S),
                Some(Ok(0)) => None,
                Some(Ok(seconds)) => Some(seconds),
                Some(Err(_)) => return Err(Error::invalid(format!("{CLAIM_IDLE} is no number"))),
            },
            unique: properties.get(UNIQUE).is_some_and(|value| value == "true"),
            units: units.collect::<Result<_>>()?,
        })
    }
}

fn number<T: std::str::FromStr>(properties: &HashMap<String, String>, name: &str) -> Result<Option<T>> {
    let read = |text: &String| text.parse().map_err(|_| Error::invalid(format!("{name} is no number")));
    properties.get(name).map(read).transpose()
}

pub(crate) fn missing(name: &str) -> Error {
    Error::invalid(format!("no column {name:?}"))
}

pub(crate) fn column<'a>(schema: &'a Schema, name: &str) -> Result<&'a PrimitiveType> {
    match &*schema.field_by_name(name).ok_or_else(|| missing(name))?.field_type {
        Type::Primitive(kind) => Ok(kind),
        other => Err(Error::invalid(format!("{name} is {other}"))),
    }
}

/// A day in the unit of a time column.
pub(crate) fn day_of(kind: &PrimitiveType) -> i64 {
    match kind {
        PrimitiveType::Date => 1,
        PrimitiveType::Timestamp | PrimitiveType::Timestamptz => 86_400_000_000,
        _ => 86_400_000_000_000,
    }
}
