//! Order books: the changes of a feed, and the book that they make.
//!
//! A book named `lake.book` is two tables. `lake.book_deltas` takes the changes, live or in bulk:
//!
//! | column | content |
//! |---|---|
//! | the key, `time` | the series, and the time of the event |
//! | `seq` | the feed's number of the change. It orders those of one time, and may start again, such as every day |
//! | `action` | see below |
//! | `side` | `B` (bids) or `A` (asks) |
//! | `price`, `size`, `order_id` | what the action needs |
//!
//! In a book of level 2 (sizes by price) the action is `set`: the size at a price, and 0 takes it away. In one of level
//! 3 (single orders) it is `add`, `modify` (an order keeps its place unless its price changes or it grows), `cancel`
//! (by `size`, or all of it) or `execute` (by `size`). `clear` empties both kinds.
//!
//! Changes with one time and one number are one event, such as a message with several levels. A `clear` among them comes
//! first, so a whole book can be one event. Equal rows of an event count once: a feed may repeat what it has sent. Nothing
//! else says in which order they are, so an event has one row for each price or order: `modify`, not `cancel` and `add`.
//!
//! `lake.book_snapshots` has the whole book now and then. It only bounds how many changes a read goes through.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type};
use arrow_array::{Array, ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use chrono::{DateTime, Datelike, Months};
use iceberg::spec::{NestedField, PrimitiveType, Schema, Transform, Type};
use serde::{Deserialize, Serialize};
use ticklake_core::{Error, Result};
use ticklake_iceberg::{Divide, iceberg, ours};
use ticklake_table::TableSpec;

use crate::frame::{arrow, get, times};

/// The property of a table of snapshots that describes its book.
pub const BOOK: &str = "ticklake.book";
pub const TIME: &str = "time";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BookSpec {
    pub name: String,
    /// 2 or 3.
    pub level: u8,
    /// Microseconds between snapshots.
    pub every: i64,
    /// How far behind the present they are made, so that late changes are in.
    pub lateness: i64,
}

impl BookSpec {
    pub fn check(&self) -> Result<()> {
        if !matches!(self.level, 2 | 3) || self.every < 1 || self.lateness < 0 {
            return Err(Error::invalid("a book has level 2 or 3, and a positive time between snapshots"));
        }
        Ok(())
    }

    pub fn deltas(&self) -> String {
        format!("{}_deltas", self.name)
    }

    pub fn snapshots(&self) -> String {
        format!("{}_snapshots", self.name)
    }

    /// The last snapshot that is due.
    pub fn due(&self, now_us: i64) -> i64 {
        (now_us - self.lateness).div_euclid(self.every) * self.every
    }
}

/// The definition and the columns of both tables of a book, whose key columns are given with their types.
pub fn book_tables(key: &[(String, PrimitiveType)], cluster_by: &[String]) -> Result<[(TableSpec, Schema); 2]> {
    use PrimitiveType::{Double, Long, String, Timestamp};
    let names: Vec<&str> = key.iter().map(|(name, _)| name.as_str()).collect();
    let cluster: Vec<&str> = cluster_by.iter().map(|name| &**name).collect();
    let own: Vec<&str> = names.iter().copied().filter(|name| !cluster.contains(name)).collect();
    let make = |values: &[(&str, PrimitiveType, bool)], period: Transform| {
        let keys = key.iter().map(|(name, kind)| (name.as_str(), kind.clone(), true));
        let all = keys.chain([(TIME, Timestamp, true)]).chain(values.iter().cloned());
        let fields = all.enumerate().map(|(at, (name, kind, needed))| {
            Arc::new(NestedField::new(at as i32 + 1, name, Type::Primitive(kind), needed))
        });
        let schema = Schema::builder().with_fields(fields).build().map_err(ours)?;
        let mut spec = TableSpec::new(&own, &cluster, Some(TIME));
        spec.partition = vec![Divide::new(TIME, period)];
        Ok::<_, Error>((spec, schema))
    };
    let deltas = [
        ("seq", Long, true),
        ("action", String, true),
        ("side", String, false),
        ("price", Double, false),
        ("size", Double, false),
        ("order_id", Long, false),
    ];
    let snapshots = [
        ("rank", Long, true),
        ("side", String, true),
        ("price", Double, false),
        ("size", Double, false),
        ("order_id", Long, false),
        ("seq", Long, true),
        ("unknown", Long, false),
    ];
    Ok([make(&deltas, Transform::Day)?, make(&snapshots, Transform::Month)?])
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Side {
    Bid,
    Ask,
}

impl Side {
    pub fn name(self) -> &'static str {
        if self == Self::Bid { "B" } else { "A" }
    }

    fn of(text: &str) -> Result<Self> {
        match text {
            "B" => Ok(Self::Bid),
            "A" => Ok(Self::Ask),
            other => Err(Error::invalid(format!("{other:?} is no side: B or A"))),
        }
    }
}

/// A price in the order of numbers.
#[derive(Clone, Copy, Debug)]
struct Price(f64);

impl Ord for Price {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.total_cmp(&other.0)
    }
}
impl PartialOrd for Price {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for Price {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for Price {}

/// One change of a book.
#[derive(Clone, Debug, PartialEq)]
pub struct Change {
    pub time: i64,
    pub seq: i64,
    pub action: String,
    pub side: Option<String>,
    pub price: Option<f64>,
    pub size: Option<f64>,
    pub order_id: Option<i64>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct Order {
    side: Side,
    price: f64,
    size: f64,
    /// Lower ones came first.
    place: u64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Level {
    pub price: f64,
    pub size: f64,
    /// How many orders, or 0 in a book of level 2.
    pub orders: usize,
}

/// A row of a snapshot: side, price, size and order.
pub type Held = (&'static str, Option<f64>, Option<f64>, Option<i64>);

/// The book of one series.
#[derive(Clone, Debug, Default)]
pub struct OrderBook {
    /// 2 or 3.
    pub level: u8,
    levels: [BTreeMap<Price, f64>; 2],
    orders: HashMap<i64, Order>,
    next_place: u64,
    /// Changes since the last `clear` that could not be applied: of orders that the book does not have, or without what they
    /// need. They mean a gap in the feed or in the stored rows, so the book may be wrong. Snapshots keep it.
    pub unknown: u64,
    /// The number of the last change.
    pub seq: Option<i64>,
}

impl OrderBook {
    pub fn new(level: u8) -> Self {
        Self { level, ..Self::default() }
    }

    /// Apply a change, or count it as unknown if that is not possible: one bad row must not stop all books.
    pub fn take(&mut self, change: &Change) {
        if self.apply(change).is_err() {
            self.unknown += 1;
            self.seq = Some(change.seq);
        }
    }

    /// Apply the next change. After an error the book is as it was.
    pub fn apply(&mut self, change: &Change) -> Result<()> {
        let need = || Error::invalid(format!("a change without what it needs: {change:?}"));
        match (self.level, change.action.as_str()) {
            (_, "clear") => {
                self.levels = Default::default();
                self.orders.clear();
                self.unknown = 0;
            }
            (2, "set") => {
                let side = Side::of(change.side.as_deref().ok_or_else(need)?)?;
                let (price, size) = (change.price.ok_or_else(need)?, change.size.ok_or_else(need)?);
                if size > 0.0 {
                    self.levels[side as usize].insert(Price(price), size);
                } else {
                    self.levels[side as usize].remove(&Price(price));
                }
            }
            (3, "add") => {
                let side = Side::of(change.side.as_deref().ok_or_else(need)?)?;
                let (price, size) = (change.price.ok_or_else(need)?, change.size.ok_or_else(need)?);
                self.put(change.order_id.ok_or_else(need)?, side, price, size);
            }
            (3, "modify" | "cancel" | "execute") => {
                let id = change.order_id.ok_or_else(need)?;
                match self.orders.get(&id).copied() {
                    None => self.unknown += 1,
                    Some(held) => {
                        let (price, size) = if change.action == "modify" {
                            (change.price.unwrap_or(held.price), change.size.unwrap_or(held.size))
                        } else {
                            (held.price, change.size.map_or(0.0, |size| held.size - size))
                        };
                        if size <= 0.0 {
                            self.orders.remove(&id);
                        } else if price != held.price || size > held.size {
                            self.put(id, held.side, price, size); // it queues again
                        } else {
                            self.orders.insert(id, Order { size, ..held });
                        }
                    }
                }
            }
            (level, action) => return Err(Error::invalid(format!("no action {action:?} in a book of level {level}"))),
        }
        self.seq = Some(change.seq);
        Ok(())
    }

    fn put(&mut self, id: i64, side: Side, price: f64, size: f64) {
        let place = self.next_place;
        self.next_place += 1;
        self.orders.insert(id, Order { side, price, size, place });
    }

    pub fn is_empty(&self) -> bool {
        self.orders.is_empty() && self.levels.iter().all(BTreeMap::is_empty)
    }

    /// The levels of a side, the best one first.
    pub fn side(&self, side: Side) -> Vec<Level> {
        let mut levels: Vec<Level> = if self.level == 2 {
            let level = |(price, size): (&Price, &f64)| Level { price: price.0, size: *size, orders: 0 };
            self.levels[side as usize].iter().map(level).collect()
        } else {
            let mut found = BTreeMap::<Price, (f64, usize)>::new();
            for order in self.orders.values().filter(|order| order.side == side) {
                let level = found.entry(Price(order.price)).or_default();
                (level.0, level.1) = (level.0 + order.size, level.1 + 1);
            }
            found.into_iter().map(|(price, (size, orders))| Level { price: price.0, size, orders }).collect()
        };
        if side == Side::Bid {
            levels.reverse();
        }
        levels
    }

    /// The rows of a snapshot: side, price, size and order, in an order that keeps the places. An empty book has one row
    /// without a side, so that it differs from no snapshot.
    pub fn state(&self) -> Vec<Held> {
        let mut rows = Vec::new();
        for side in [Side::Bid, Side::Ask] {
            rows.extend(
                self.levels[side as usize].iter().map(|(price, size)| (side.name(), Some(price.0), Some(*size), None)),
            );
        }
        let mut orders: Vec<_> = self.orders.iter().collect();
        orders.sort_by_key(|(_, order)| order.place);
        rows.extend(
            orders.into_iter().map(|(id, order)| (order.side.name(), Some(order.price), Some(order.size), Some(*id))),
        );
        if rows.is_empty() {
            rows.push(("", None, None, None));
        }
        rows
    }

    /// The book of one snapshot of one series.
    pub fn restore(level: u8, rows: &RecordBatch) -> Result<Self> {
        let (sides, prices, sizes) = (text(rows, "side")?, doubles(rows, "price")?, doubles(rows, "size")?);
        let (orders, seqs, ranks) = (integers(rows, "order_id")?, integers(rows, "seq")?, integers(rows, "rank")?);
        let mut order: Vec<usize> = (0..rows.num_rows()).collect();
        order.sort_by_key(|&row| ranks[row]);
        // Books of older versions do not have it.
        let unknown = rows.column_by_name("unknown").map(|_| integers(rows, "unknown")).transpose()?;
        let mut book = Self::new(level);
        for row in order {
            book.seq = seqs[row];
            book.unknown = unknown.as_ref().and_then(|unknown| unknown[row]).unwrap_or(0) as u64;
            let (Some(side), Some(price), Some(size)) = (&sides[row], prices[row], sizes[row]) else { continue };
            if side.is_empty() {
                continue;
            }
            let side = Side::of(side)?;
            match orders[row] {
                Some(id) => book.put(id, side, price, size),
                None => drop(book.levels[side as usize].insert(Price(price), size)),
            }
        }
        Ok(book)
    }
}

fn text(rows: &RecordBatch, name: &str) -> Result<Vec<Option<String>>> {
    let column = get(rows, name)?;
    let column = column.as_string_opt::<i32>().ok_or_else(|| Error::invalid(format!("{name} is no text")))?;
    Ok(column.iter().map(|value| value.map(str::to_owned)).collect())
}

fn doubles(rows: &RecordBatch, name: &str) -> Result<Vec<Option<f64>>> {
    let column = get(rows, name)?;
    let column =
        column.as_primitive_opt::<Float64Type>().ok_or_else(|| Error::invalid(format!("{name} is no double")))?;
    Ok(column.iter().collect())
}

fn integers(rows: &RecordBatch, name: &str) -> Result<Vec<Option<i64>>> {
    let column = get(rows, name)?;
    let column =
        column.as_primitive_opt::<Int64Type>().ok_or_else(|| Error::invalid(format!("{name} is no integer")))?;
    Ok(column.iter().collect())
}

/// The changes in rows of the table of deltas of one series, in the order of the feed.
pub fn changes(rows: &[RecordBatch]) -> Result<Vec<Change>> {
    let mut all = Vec::new();
    for rows in rows {
        let (at, seqs, actions) = (times(rows, TIME)?, integers(rows, "seq")?, text(rows, "action")?);
        let (sides, prices) = (text(rows, "side")?, doubles(rows, "price")?);
        let (sizes, orders) = (doubles(rows, "size")?, integers(rows, "order_id")?);
        for row in 0..rows.num_rows() {
            all.push(Change {
                time: at[row],
                seq: seqs[row].ok_or_else(|| Error::invalid("a change without a number"))?,
                action: actions[row].clone().unwrap_or_default(),
                side: sides[row].clone(),
                price: prices[row],
                size: sizes[row],
                order_id: orders[row],
            });
        }
    }
    all.sort_by_key(|change| (change.time, change.seq, rank(&change.action)));
    let mut seen = HashSet::new();
    let mut event = None;
    let is_new: Vec<bool> = all
        .iter()
        .map(|change| {
            if event.replace((change.time, change.seq)) != Some((change.time, change.seq)) {
                seen.clear();
            }
            let (price, size) = (change.price.map(f64::to_bits), change.size.map(f64::to_bits));
            seen.insert((change.action.as_str(), change.side.as_deref(), price, size, change.order_id))
        })
        .collect();
    let mut is_new = is_new.into_iter();
    all.retain(|_| is_new.next().unwrap_or(true));
    Ok(all)
}

/// The order of actions within one event.
fn rank(action: &str) -> u8 {
    match action {
        "clear" => 0,
        "add" | "set" => 1,
        "modify" => 2,
        "execute" => 3,
        _ => 4,
    }
}

/// The month in UTC that has a time, in microseconds.
pub fn month_of(time: i64) -> Result<std::ops::Range<i64>> {
    let first = DateTime::from_timestamp_micros(time).and_then(|time| time.date_naive().with_day(1));
    let span = first.and_then(|first| {
        let next = first.checked_add_months(Months::new(1))?;
        let micros = |day: chrono::NaiveDate| day.and_time(chrono::NaiveTime::MIN).and_utc().timestamp_micros();
        Some(micros(first)..micros(next))
    });
    span.ok_or_else(|| Error::invalid(format!("no month has the time {time}")))
}

/// The rows of snapshots of some series at one time, with the given key columns.
pub fn snapshot_rows(
    books: &[(&RecordBatch, usize, &OrderBook)],
    key: &[String],
    time: ArrayRef,
) -> Result<RecordBatch> {
    let mut picks = Vec::new();
    let (mut ranks, mut sides, mut prices) = (Vec::new(), Vec::new(), Vec::new());
    let (mut sizes, mut orders, mut seqs, mut unknown) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    for (at, (_, _, book)) in books.iter().enumerate() {
        for (rank, (side, price, size, order)) in book.state().into_iter().enumerate() {
            picks.push(at);
            ranks.push(rank as i64);
            sides.push(side);
            prices.push(price);
            sizes.push(size);
            orders.push(order);
            seqs.push(book.seq.unwrap_or(-1));
            unknown.push(book.unknown as i64);
        }
    }
    let mut columns: Vec<(String, ArrayRef)> = Vec::new();
    for name in key {
        let parts =
            books.iter().map(|(rows, row, _)| Ok(get(rows, name)?.slice(*row, 1))).collect::<Result<Vec<_>>>()?;
        let parts: Vec<&dyn Array> = parts.iter().map(|part| part.as_ref()).collect();
        let each = arrow_select::concat::concat(&parts).map_err(arrow)?;
        let picks = arrow_array::UInt64Array::from_iter_values(picks.iter().map(|&at| at as u64));
        columns.push((name.clone(), arrow_select::take::take(&each, &picks, None).map_err(arrow)?));
    }
    let zeros = arrow_array::UInt64Array::from_iter_values(picks.iter().map(|_| 0));
    columns.push((TIME.into(), arrow_select::take::take(&time, &zeros, None).map_err(arrow)?));
    columns.push(("rank".into(), Arc::new(Int64Array::from(ranks))));
    columns.push(("side".into(), Arc::new(StringArray::from(sides))));
    columns.push(("price".into(), Arc::new(Float64Array::from(prices))));
    columns.push(("size".into(), Arc::new(Float64Array::from(sizes))));
    columns.push(("order_id".into(), Arc::new(Int64Array::from(orders))));
    columns.push(("seq".into(), Arc::new(Int64Array::from(seqs))));
    columns.push(("unknown".into(), Arc::new(Int64Array::from(unknown))));
    RecordBatch::try_from_iter(columns).map_err(arrow)
}
