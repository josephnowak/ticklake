//! Each function next to its definition, written out in the simplest way.

#![allow(clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Date32Type, Float64Type, TimestampMicrosecondType};
use arrow_array::{
    ArrayRef, Date32Array, Float64Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use chrono::NaiveTime;
use ticklake_core::Rng;
use ticklake_finance::{
    Adjust, Asof, Change, Direction, OrderBook, Rules, Sessions, Side, WindowJoin, adjust, asof_join, changes,
    dividend_factors, split_factors, window_join,
};
use ticklake_table::col;

type Row = (Option<i64>, i64, f64);

fn frame(rows: &[Row], value: &str) -> RecordBatch {
    let columns: [(&str, ArrayRef); 3] = [
        ("symbol", Arc::new(rows.iter().map(|row| row.0).collect::<Int64Array>())),
        ("time", Arc::new(TimestampMicrosecondArray::from_iter_values(rows.iter().map(|row| row.1)))),
        (value, Arc::new(Float64Array::from_iter_values(rows.iter().map(|row| row.2)))),
    ];
    RecordBatch::try_from_iter(columns).unwrap()
}

fn random(rng: &mut Rng, count: u64) -> Vec<Row> {
    let row =
        |at: u64, rng: &mut Rng| ((rng.below(12) > 0).then(|| rng.below(4) as i64), rng.below(60) as i64, at as f64);
    (0..count).map(|at| row(at, rng)).collect()
}

fn doubles(rows: &RecordBatch, name: &str) -> Vec<Option<f64>> {
    rows.column_by_name(name).unwrap().as_primitive::<Float64Type>().iter().collect()
}

#[test]
fn asof_joins_agree_with_their_definition() {
    for seed in 0..300 {
        let rng = &mut Rng::new(seed);
        let (left, right) = (random(rng, 30), random(rng, 60));
        let direction = [Direction::Backward, Direction::Forward, Direction::Nearest][rng.below(3) as usize];
        let how = Asof {
            direction,
            strict: rng.below(2) == 0,
            tolerance: (rng.below(2) == 0).then(|| rng.below(15) as i64),
            ..Asof::new(&["symbol"], "time")
        };
        let found = asof_join(&frame(&left, "price"), &frame(&right, "quote"), &how).unwrap();
        let wanted: Vec<Option<f64>> = left
            .iter()
            .map(|&(symbol, time, _)| {
                let fits = |row: &&Row| {
                    let (before, after) = (row.1 < time, row.1 > time);
                    let side = match direction {
                        Direction::Backward => before,
                        Direction::Forward => after,
                        Direction::Nearest => before || after,
                    };
                    symbol.is_some()
                        && row.0 == symbol
                        && (side || (!how.strict && row.1 == time))
                        && how.tolerance.is_none_or(|limit| (row.1 - time).abs() <= limit)
                };
                // The nearest. Of one time before, the last that came, and of one after, the first.
                let rank = |row: &&Row| {
                    let ahead = row.1 > time || (row.1 == time && direction == Direction::Forward);
                    ((row.1 - time).abs(), ahead, if ahead { row.2 as i64 } else { -(row.2 as i64) })
                };
                right.iter().filter(fits).min_by_key(rank).map(|row| row.2)
            })
            .collect();
        assert_eq!(doubles(&found, "quote"), wanted, "seed {seed}: {how:?}");
        assert_eq!(doubles(&found, "price").len(), left.len());
        assert!(found.column_by_name("time_right").is_some());
    }
}

#[test]
fn a_join_uses_only_what_was_known() {
    // Period, when it became known, value: a revision of period 1 comes after period 2.
    let reports = [(1, 10, 1.0), (2, 20, 2.0), (1, 30, 1.5), (3, 40, 3.0)];
    let columns: [(&str, ArrayRef); 4] = [
        ("symbol", Arc::new(Int64Array::from(vec![7; 4]))),
        ("period", Arc::new(TimestampMicrosecondArray::from_iter_values(reports.iter().map(|row| row.0)))),
        ("known", Arc::new(TimestampMicrosecondArray::from_iter_values(reports.iter().map(|row| row.1)))),
        ("eps", Arc::new(Float64Array::from_iter_values(reports.iter().map(|row| row.2)))),
    ];
    let reports = RecordBatch::try_from_iter(columns).unwrap();
    let left: Vec<Row> = [5, 10, 25, 35, 50].map(|time| (Some(7), time, 0.0)).to_vec();
    let how =
        Asof { right_on: Some("period".into()), known_at: Some("known".into()), ..Asof::new(&["symbol"], "time") };
    let found = asof_join(&frame(&left, "x"), &reports, &how).unwrap();
    assert_eq!(doubles(&found, "eps"), [None, Some(1.0), Some(2.0), Some(2.0), Some(3.0)]);
}

#[test]
fn window_joins_agree_with_their_definition() {
    for seed in 0..200 {
        let rng = &mut Rng::new(seed);
        let (left, right) = (random(rng, 20), random(rng, 80));
        let low = rng.below(20) as i64 - 15;
        let how = WindowJoin {
            by: vec!["symbol".into()],
            on: "time".into(),
            right_on: None,
            window: (low, low + rng.below(15) as i64),
            prevailing: rng.below(2) == 0,
        };
        let quote = || col("quote");
        let measures = [("n", quote().count()), ("most", quote().max()), ("last", quote().last())];
        let measures = measures.map(|(name, measure)| (name.to_owned(), measure));
        let found = window_join(&frame(&left, "price"), &frame(&right, "quote"), &how, &measures).unwrap();
        for (at, &(symbol, time, _)) in left.iter().enumerate() {
            let mut own: Vec<&Row> = right.iter().filter(|row| symbol.is_some() && row.0 == symbol).collect();
            own.sort_by_key(|row| (row.1, row.2 as i64));
            let (start, end) = (time + how.window.0, time + how.window.1);
            let mut inside: Vec<f64> =
                own.iter().filter(|row| (start..=end).contains(&row.1)).map(|row| row.2).collect();
            let opens = own.iter().any(|row| row.1 == start);
            if how.prevailing
                && !opens
                && let Some(before) = own.iter().rfind(|row| row.1 < start)
            {
                inside.insert(0, before.2);
            }
            assert_eq!(doubles(&found, "n")[at], Some(inside.len() as f64), "seed {seed} row {at}");
            assert_eq!(doubles(&found, "most")[at], inside.iter().copied().reduce(f64::max));
            assert_eq!(doubles(&found, "last")[at], inside.last().copied());
        }
    }
}

fn new_york(first: i32, last: i32) -> Sessions {
    let at = |hour, minute| NaiveTime::from_hms_opt(hour, minute, 0).unwrap();
    let rules = Rules {
        zone: "America/New_York".into(),
        open: at(9, 30),
        close: at(16, 0),
        weekdays: (0..5).collect(),
        holidays: BTreeSet::from([20_454]), // 2026-01-01
        early_closes: BTreeMap::from([(20_455, at(13, 0))]),
    };
    Sessions::from_rules(first, last, &rules).unwrap()
}

const HOUR: i64 = 3_600_000_000;
const DAY: i64 = 24 * HOUR;

#[test]
fn sessions_follow_the_clock_of_their_zone() {
    // From 2025-12-31 (a Wednesday) to 2026-03-31, over the change of the clock on 2026-03-08.
    let sessions = new_york(20_453, 20_543);
    let first: Vec<i32> = sessions.all()[..4].iter().map(|session| session.day).collect();
    assert_eq!(first, [20_453, 20_455, 20_458, 20_459]);
    let hours = |day: i32| {
        let session = sessions.of_day(day).unwrap();
        (
            (session.open - i64::from(day) * DAY) as f64 / HOUR as f64,
            (session.close - session.open) as f64 / HOUR as f64,
        )
    };
    assert_eq!((hours(20_453), hours(20_455)), ((14.5, 6.5), (14.5, 3.5)));
    assert_eq!(hours(20_521), (13.5, 6.5), "2026-03-09, in summer time");
    assert!(sessions.of_day(20_454).is_err());
    assert_eq!(
        [(20_453, 1), (20_454, 0), (20_454, 1), (20_454, -1), (20_458, -2)]
            .map(|(day, by)| sessions.shift(day, by).unwrap()),
        [20_455, 20_455, 20_455, 20_453, 20_453]
    );
    assert!(sessions.shift(20_453, -1).is_err());
    let evening = Rules {
        open: NaiveTime::from_hms_opt(18, 0, 0).unwrap(),
        close: NaiveTime::from_hms_opt(17, 0, 0).unwrap(),
        zone: "America/Chicago".into(),
        weekdays: (0..5).collect(),
        holidays: BTreeSet::new(),
        early_closes: BTreeMap::new(),
    };
    let futures = Sessions::from_rules(20_458, 20_458, &evening).unwrap().all()[0];
    assert_eq!(futures.close - futures.open, 23 * HOUR);
    assert!(Sessions::from_rules(0, 1, &Rules { zone: "Mars/Olympus".into(), ..evening }).is_err());
}

#[test]
fn bars_of_sessions_start_at_the_open() {
    let sessions = new_york(20_453, 20_456);
    let session = sessions.of_day(20_455).unwrap();
    let rows: Vec<Row> = [
        (-1, 1.0), // before the open
        (0, 2.0),
        (HOUR - 1, 3.0),
        (HOUR, 4.0),
        (session.close - session.open, 5.0), // the closing auction
        (session.close - session.open + 1, 6.0),
    ]
    .map(|(after, value)| (Some(1), session.open + after, value))
    .to_vec();
    let rows = frame(&rows, "price");
    let measures = [("sum".to_owned(), col("price").sum()), ("open".to_owned(), col("price").first())];
    let by = ["symbol".to_owned()];
    let bars = |every, close| sessions.bars(&rows, &by, &measures, every, "time", close).unwrap();
    let starts = |bars: &RecordBatch| -> Vec<i64> {
        let times = bars.column_by_name("time").unwrap().as_primitive::<TimestampMicrosecondType>();
        times.values().iter().map(|time| (time - session.open) / HOUR).collect()
    };
    let hourly = bars(Some(HOUR), true);
    assert_eq!((starts(&hourly), doubles(&hourly, "sum")), (vec![0, 1, 3], vec![Some(5.0), Some(4.0), Some(5.0)]));
    let whole = bars(None, false);
    assert_eq!(
        (starts(&whole), doubles(&whole, "sum"), doubles(&whole, "open")),
        (vec![0], vec![Some(9.0)], vec![Some(2.0)])
    );
    let labels = sessions.label(&rows, "time", "session", true).unwrap();
    let labels: Vec<_> = labels.column_by_name("session").unwrap().as_primitive::<Date32Type>().iter().collect();
    assert_eq!(labels, [None, Some(20_455), Some(20_455), Some(20_455), Some(20_455), None]);
    assert_eq!(sessions.only(&rows, "time", false).unwrap().num_rows(), 3);
}

fn daily(rows: &[(i64, i32, f64)], time: &str, value: &str) -> RecordBatch {
    let columns: [(&str, ArrayRef); 3] = [
        ("symbol", Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0)))),
        (time, Arc::new(Date32Array::from_iter_values(rows.iter().map(|row| row.1)))),
        (value, Arc::new(Float64Array::from_iter_values(rows.iter().map(|row| row.2)))),
    ];
    RecordBatch::try_from_iter(columns).unwrap()
}

#[test]
fn prices_are_adjusted_by_what_came_later() {
    let by = vec!["symbol".to_owned()];
    let closes = daily(&[(1, 10, 100.0), (1, 11, 102.0), (1, 12, 50.0), (1, 13, 49.0), (2, 11, 7.0)], "date", "close");
    let splits = split_factors(&daily(&[(1, 12, 2.0)], "ex", "ratio"), &by, "ratio").unwrap();
    let how = Adjust { by: by.clone(), on: "date".into(), prices: vec!["close".into()], ..Adjust::default() };
    let adjusted =
        |actions: &RecordBatch, how: &Adjust| doubles(&adjust(&closes, actions, how, None).unwrap(), "close");
    assert_eq!(adjusted(&splits, &how), [Some(50.0), Some(51.0), Some(50.0), Some(49.0), Some(7.0)]);
    let volumes = Adjust { volumes: vec!["close".into()], prices: vec![], ..how.clone() };
    assert_eq!(adjusted(&splits, &volumes)[0], Some(200.0));
    // Before the split nobody knew of it.
    assert_eq!(adjusted(&splits, &Adjust { as_of: Some(11), ..how.clone() })[0], Some(100.0));

    // Two payments on one day are one of 5, against the close of 50 the day before.
    let dividends = daily(&[(1, 13, 2.0), (1, 13, 3.0)], "ex", "amount");
    let factors = dividend_factors(&dividends, &closes, &by, "amount", "close", "date").unwrap();
    assert_eq!(doubles(&factors, "price_factor"), [Some(0.9)]);
    assert_eq!(adjusted(&factors, &how)[2..4], [Some(45.0), Some(49.0)]);
    let early = daily(&[(1, 10, 2.0)], "ex", "amount");
    assert!(dividend_factors(&early, &closes, &by, "amount", "close", "date").is_err(), "no close before it");

    // An ex date counts from the open of its session.
    let sessions = new_york(20_453, 20_456);
    let open = sessions.of_day(20_455).unwrap().open;
    let ticks = frame(&[(Some(1), open - 1, 10.0), (Some(1), open, 5.0)], "price");
    let split = split_factors(&daily(&[(1, 20_455, 2.0)], "ex", "ratio"), &by, "ratio").unwrap();
    let how = Adjust { by, on: "time".into(), prices: vec!["price".into()], ..Adjust::default() };
    assert!(adjust(&ticks, &split, &how, None).is_err());
    assert_eq!(doubles(&adjust(&ticks, &split, &how, Some(&sessions)).unwrap(), "price"), [Some(5.0), Some(5.0)]);
}

#[test]
fn books_keep_what_the_feed_says() {
    let change = |seq, action: &str, side: Option<&str>, price, size, order_id| Change {
        time: seq,
        seq,
        action: action.into(),
        side: side.map(str::to_owned),
        price,
        size,
        order_id,
    };
    let best = |book: &OrderBook, side| {
        book.side(side).iter().map(|level| (level.price, level.size, level.orders)).collect::<Vec<_>>()
    };
    let mut book = OrderBook::new(2);
    for (seq, side, price, size) in
        [(1, "B", 10.0, 5.0), (2, "B", 11.0, 1.0), (3, "A", 12.0, 2.0), (4, "B", 11.0, 0.0), (5, "A", 11.5, 3.0)]
    {
        book.apply(&change(seq, "set", Some(side), Some(price), Some(size), None)).unwrap();
    }
    assert_eq!(
        (best(&book, Side::Bid), best(&book, Side::Ask)),
        (vec![(10.0, 5.0, 0)], vec![(11.5, 3.0, 0), (12.0, 2.0, 0)])
    );
    let bad = change(6, "add", Some("B"), Some(1.0), Some(1.0), Some(1));
    assert!(book.apply(&bad).is_err());
    book.take(&bad);
    assert_eq!((best(&book, Side::Bid).len(), book.unknown), (1, 1), "it is counted, and the book stays");
    book.take(&change(1, "set", Some("B"), Some(9.0), Some(4.0), None));
    assert_eq!(best(&book, Side::Bid).len(), 2, "the numbers of the feed started again");
    book.take(&change(2, "clear", None, None, None, None));
    assert_eq!((best(&book, Side::Bid).len(), book.unknown), (0, 0), "from here on the book is whole");

    let mut book = OrderBook::new(3);
    let feed = [
        change(1, "add", Some("B"), Some(10.0), Some(5.0), Some(1)),
        change(2, "add", Some("B"), Some(10.0), Some(6.0), Some(2)),
        change(3, "add", Some("A"), Some(11.0), Some(7.0), Some(3)),
        change(4, "execute", None, None, Some(2.0), Some(1)),
        change(5, "modify", None, None, Some(9.0), Some(1)), // it grows, and queues behind the other
        change(6, "cancel", None, None, None, Some(3)),
        change(7, "cancel", None, None, None, Some(99)),
    ];
    for change in &feed {
        book.apply(change).unwrap();
    }
    assert_eq!((best(&book, Side::Bid), best(&book, Side::Ask)), (vec![(10.0, 15.0, 2)], vec![]));
    assert_eq!(book.unknown, 1);
    let places: Vec<_> = book.state().iter().map(|row| row.3).collect();
    assert_eq!(places, [Some(2), Some(1)]);
}

#[test]
fn changes_with_one_number_are_one_event() {
    // The rows of an event come in any order, and the feed has sent one of them twice.
    let rows = [("set", Some(10.0)), ("set", Some(9.0)), ("clear", None), ("set", Some(10.0)), ("set", Some(8.0))];
    let columns: [(&str, ArrayRef); 7] = [
        ("time", Arc::new(TimestampMicrosecondArray::from(vec![5; 5]))),
        ("seq", Arc::new(Int64Array::from(vec![7; 5]))),
        ("action", Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.0)))),
        ("side", Arc::new(rows.iter().map(|row| row.1.map(|_| "B")).collect::<StringArray>())),
        ("price", Arc::new(rows.iter().map(|row| row.1).collect::<Float64Array>())),
        ("size", Arc::new(rows.iter().map(|row| row.1).collect::<Float64Array>())),
        ("order_id", Arc::new(rows.iter().map(|_| None::<i64>).collect::<Int64Array>())),
    ];
    let found = changes(&[RecordBatch::try_from_iter(columns).unwrap()]).unwrap();
    assert_eq!(found.len(), 4);
    let mut book = OrderBook::new(2);
    found.iter().for_each(|change| book.take(change));
    let prices: Vec<f64> = book.side(Side::Bid).iter().map(|level| level.price).collect();
    assert_eq!((prices, book.unknown), (vec![10.0, 9.0, 8.0], 0));
}
