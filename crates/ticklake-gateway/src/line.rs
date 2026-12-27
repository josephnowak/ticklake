//! The line protocol of InfluxDB (v2): `table,tag=1 field=2.5 1700000000000000000`.
//!
//! The checks are strict. A value never changes its type, except an integer in a column of doubles, and what does not
//! fit a column exactly is refused with the number of its line. A string may hold line breaks, so a body is read as a whole.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::builder::{
    BooleanBuilder, Decimal128Builder, Float64Builder, Int32Builder, Int64Builder, StringBuilder,
};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, SchemaRef};
use ticklake_core::{Error, Result};
use ticklake_table::{TableSpec, time_array};

#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    /// With its text, so that a decimal gets the digits that were written.
    Float(f64, String),
    Int(i64),
    Bool(bool),
    Text(String),
}

impl Value {
    fn kind(&self) -> &'static str {
        match self {
            Self::Float(..) => "a float",
            Self::Int(_) => "an integer",
            Self::Bool(_) => "a boolean",
            Self::Text(_) => "a string",
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Point {
    pub measurement: String,
    pub tags: BTreeMap<String, String>,
    pub fields: BTreeMap<String, Value>,
    /// Nanoseconds since 1970.
    pub time: Option<i64>,
    pub line: usize,
}

fn wrong(line: usize, why: impl std::fmt::Display) -> Error {
    Error::invalid(format!("line {line}: {why}"))
}

struct Parser<'a> {
    text: &'a str,
    at: usize,
    line: usize,
    counted: usize,
    /// Nanoseconds in the unit of the times.
    unit: i64,
}

/// Parse a body whose times count so many nanoseconds.
pub fn parse_lines(body: &[u8], unit: i64) -> Result<Vec<Point>> {
    let text = std::str::from_utf8(body).map_err(|_| Error::invalid("the body is not UTF-8"))?;
    let mut parser = Parser { text, at: 0, line: 1, counted: 0, unit };
    let mut points = Vec::new();
    while parser.at < text.len() {
        points.extend(parser.statement()?);
    }
    Ok(points)
}

impl Parser<'_> {
    fn rest(&self) -> &str {
        &self.text[self.at..]
    }

    fn peek(&self) -> Option<char> {
        self.rest().chars().next()
    }

    fn statement(&mut self) -> Result<Option<Point>> {
        self.line += self.text[self.counted..self.at].matches('\n').count();
        self.counted = self.at;
        let whole = self.rest().split('\n').next().unwrap_or("");
        if whole.trim_matches([' ', '\t', '\r']).is_empty() || whole.starts_with('#') {
            self.at = self.text.len().min(self.at + whole.len() + 1);
            return Ok(None);
        }
        self.point().map(Some)
    }

    /// Read up to a character of `stops` or the end of the line. A backslash before one of `escapes` gives that one, and
    /// any other stays.
    fn read(&mut self, stops: &str, escapes: &str) -> String {
        let mut found = String::new();
        let text = self.text;
        let mut rest = text[self.at..].chars();
        while let Some(char) = rest.next() {
            let next = rest.clone().next();
            if char == '\\'
                && let Some(next) = next.filter(|next| escapes.contains(*next))
            {
                found.push(next);
                rest.next();
                self.at += 1 + next.len_utf8();
                continue;
            }
            if stops.contains(char) || char == '\n' || (char == '\r' && next.is_none_or(|next| next == '\n')) {
                break;
            }
            found.push(char);
            self.at += char.len_utf8();
        }
        found
    }

    fn take(&mut self, wanted: char) -> bool {
        let found = self.peek() == Some(wanted);
        self.at += if found { wanted.len_utf8() } else { 0 };
        found
    }

    fn point(&mut self) -> Result<Point> {
        let line = self.line;
        let measurement = self.read(", ", ", ");
        if measurement.is_empty() {
            return Err(wrong(line, "no measurement"));
        }
        let mut tags = BTreeMap::new();
        while self.take(',') {
            let key = self.read(",= ", ",= ");
            if key.is_empty() || !self.take('=') {
                return Err(wrong(line, "a tag needs a name, '=' and a value"));
            }
            let value = self.read(", ", ",= ");
            if value.is_empty() {
                return Err(wrong(line, format!("the tag {key:?} is empty")));
            }
            if tags.insert(key.clone(), value).is_some() {
                return Err(wrong(line, format!("the tag {key:?} comes twice")));
            }
        }
        if !self.take(' ') {
            return Err(wrong(line, "no fields"));
        }
        let mut fields = BTreeMap::new();
        loop {
            let key = self.read(",= ", ",= ");
            if key.is_empty() || !self.take('=') {
                return Err(wrong(line, "a field needs a name, '=' and a value"));
            }
            let value = self.value(line)?;
            if fields.insert(key.clone(), value).is_some() {
                return Err(wrong(line, format!("the field {key:?} comes twice")));
            }
            if !self.take(',') {
                break;
            }
        }
        let mut time = None;
        if self.take(' ') {
            let text = self.read(" ", "");
            let number: Option<i64> = text.parse().ok();
            let nanos = number.and_then(|number| number.checked_mul(self.unit));
            time = Some(nanos.ok_or_else(|| wrong(line, format!("no time {text:?}")))?);
        }
        self.take('\r');
        if self.peek().is_some() && !self.take('\n') {
            return Err(wrong(line, "something follows the time"));
        }
        Ok(Point { measurement, tags, fields, time, line })
    }

    fn value(&mut self, line: usize) -> Result<Value> {
        if self.take('"') {
            let mut found = String::new();
            let text = self.text;
            let mut rest = text[self.at..].chars();
            while let Some(char) = rest.next() {
                self.at += char.len_utf8();
                match char {
                    '"' => return Ok(Value::Text(found)),
                    '\\' => match rest.clone().next().filter(|next| ['"', '\\'].contains(next)) {
                        Some(next) => {
                            found.push(next);
                            rest.next();
                            self.at += 1;
                        }
                        None => found.push(char),
                    },
                    other => found.push(other),
                }
            }
            return Err(wrong(line, "a string without an end"));
        }
        let text = self.read(", ", "");
        let bad = || wrong(line, format!("no value {text:?}"));
        match text.as_str() {
            "t" | "T" | "true" | "True" | "TRUE" => return Ok(Value::Bool(true)),
            "f" | "F" | "false" | "False" | "FALSE" => return Ok(Value::Bool(false)),
            _ => {}
        }
        if let Some(digits) = text.strip_suffix('i') {
            return digits.parse().map(Value::Int).map_err(|_| bad());
        }
        if let Some(digits) = text.strip_suffix('u') {
            return digits
                .parse::<u64>()
                .ok()
                .and_then(|value| i64::try_from(value).ok())
                .map(Value::Int)
                .ok_or_else(bad);
        }
        // Rust also reads words such as "inf".
        let numeric = text.chars().all(|char| char.is_ascii_digit() || "+-.eE".contains(char));
        let value: f64 = text.parse().ok().filter(|_| numeric).ok_or_else(bad)?;
        if value.is_finite() { Ok(Value::Float(value, text)) } else { Err(bad()) }
    }
}

/// How many units a number in text is, with `per_one` units in 1, if it is a whole number of them.
fn units(text: &str, per_one: i128) -> Option<i128> {
    let (mantissa, exponent) = match text.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (mantissa, exponent.parse::<i32>().ok()?),
        None => (text, 0),
    };
    let (whole, part) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits: i128 = format!("{whole}{part}").parse().ok()?;
    let exponent = exponent.checked_sub(i32::try_from(part.len()).ok()?)?;
    let scaled = digits.checked_mul(per_one)?;
    let power = 10i128.checked_pow(exponent.unsigned_abs());
    match (exponent >= 0, power) {
        (true, Some(power)) => scaled.checked_mul(power),
        (false, Some(power)) => (scaled % power == 0).then(|| scaled / power),
        (_, None) => (scaled == 0).then_some(0),
    }
}

/// The rows of one table. Tags and fields fill the columns of their name, and the time fills that of the table.
pub fn rows_of(points: &[&Point], spec: &TableSpec, schema: &SchemaRef, now_us: i64) -> Result<RecordBatch> {
    let time = spec.time.as_deref().ok_or_else(|| Error::invalid("the table has no time"))?;
    let identity = spec.identity();
    for point in points {
        let names = point.tags.keys().chain(point.fields.keys());
        if let Some(name) = names.clone().find(|name| schema.index_of(name).is_err() || *name == time) {
            return Err(wrong(point.line, format!("the table has no column {name:?} to fill")));
        }
        if let Some(name) = point.tags.keys().find(|name| point.fields.contains_key(*name)) {
            return Err(wrong(point.line, format!("{name:?} is a tag and a field")));
        }
        if let Some(name) = identity.iter().find(|name| !names.clone().any(|own| own == *name)) {
            return Err(wrong(point.line, format!("{name:?} is missing: it is part of the key")));
        }
    }
    let columns = schema.fields().iter().map(|field| {
        let name = field.name().as_str();
        if name == time {
            return times(points, field.data_type(), now_us);
        }
        column(points, name, field.data_type(), spec.units.get(name).copied())
    });
    let columns = columns.collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new(schema.clone(), columns).map_err(|error| Error::invalid(format!("arrow: {error}")))
}

fn times(points: &[&Point], kind: &DataType, now_us: i64) -> Result<ArrayRef> {
    use arrow_schema::TimeUnit::{Microsecond, Nanosecond};
    let unit = match kind {
        DataType::Date32 => 86_400_000_000_000,
        DataType::Timestamp(Microsecond, _) => 1000,
        DataType::Timestamp(Nanosecond, _) => 1,
        other => return Err(Error::invalid(format!("{other} is no time"))),
    };
    let time = |point: &&Point| match point.time {
        None => Ok((now_us * 1000).div_euclid(unit)),
        Some(time) if time.rem_euclid(unit) == 0 => Ok(time / unit),
        Some(_) => Err(wrong(point.line, "the time is finer than that of the table")),
    };
    time_array(kind, points.iter().map(time).collect::<Result<_>>()?)
}

fn column(points: &[&Point], name: &str, kind: &DataType, per_one: Option<u32>) -> Result<ArrayRef> {
    let refuse = |point: &Point, value: &Value| {
        wrong(point.line, format!("{name:?} is {}, and its column is {kind}", value.kind()))
    };
    // A tag is text, also when it fills an integer.
    let value = |point: &Point| -> Result<Option<Value>> {
        if let Some(text) = point.tags.get(name) {
            return match kind {
                DataType::Utf8 => Ok(Some(Value::Text(text.clone()))),
                DataType::Int64 | DataType::Int32 => {
                    let number = text.parse().map(Value::Int).map(Some);
                    number.map_err(|_| wrong(point.line, format!("the tag {name:?} is no integer: {text:?}")))
                }
                other => Err(wrong(point.line, format!("the tag {name:?} cannot fill a column of {other}"))),
            };
        }
        Ok(point.fields.get(name).cloned())
    };
    // The exact count of units, never through a float.
    let count = |point: &Point, value: &Value, per_one: i128| -> Result<i128> {
        let text = match value {
            Value::Float(_, text) => text.clone(),
            Value::Int(number) => number.to_string(),
            other => return Err(refuse(point, other)),
        };
        let found = units(&text, per_one);
        found.ok_or_else(|| wrong(point.line, format!("{name:?} cannot hold {text} exactly")))
    };
    let small = |point: &Point, value: i128, limit: i128| {
        if value.abs() < limit { Ok(value) } else { Err(wrong(point.line, format!("{name:?} is too large"))) }
    };
    Ok(match kind {
        DataType::Decimal128(precision, scale) => {
            let mut built = Decimal128Builder::new().with_data_type(kind.clone());
            let (one, limit) = (10i128.pow(u32::from(scale.unsigned_abs())), 10i128.pow(u32::from(*precision)));
            for point in points {
                let value = value(point)?.map(|value| small(point, count(point, &value, one)?, limit)).transpose()?;
                built.append_option(value);
            }
            Arc::new(built.finish())
        }
        DataType::Int64 | DataType::Int32 => {
            let limit = if *kind == DataType::Int64 { 1i128 << 63 } else { 1 << 31 };
            let number = |point: &&Point| -> Result<Option<i64>> {
                let Some(value) = value(point)? else { return Ok(None) };
                let found = match (&value, per_one) {
                    (_, Some(per_one)) => count(point, &value, i128::from(per_one))?,
                    (Value::Int(number), None) => i128::from(*number),
                    (other, None) => return Err(refuse(point, other)),
                };
                Ok(Some(small(point, found, limit)? as i64))
            };
            let numbers = points.iter().map(number).collect::<Result<Vec<_>>>()?;
            if *kind == DataType::Int64 {
                let mut built = Int64Builder::new();
                numbers.into_iter().for_each(|number| built.append_option(number));
                Arc::new(built.finish())
            } else {
                let mut built = Int32Builder::new();
                numbers.into_iter().for_each(|number| built.append_option(number.map(|number| number as i32)));
                Arc::new(built.finish())
            }
        }
        DataType::Float64 => {
            let mut built = Float64Builder::new();
            for point in points {
                built.append_option(match value(point)? {
                    None => None,
                    Some(Value::Float(number, _)) => Some(number),
                    Some(Value::Int(number)) => Some(number as f64),
                    Some(other) => return Err(refuse(point, &other)),
                });
            }
            Arc::new(built.finish())
        }
        DataType::Boolean => {
            let mut built = BooleanBuilder::new();
            for point in points {
                built.append_option(match value(point)? {
                    None => None,
                    Some(Value::Bool(value)) => Some(value),
                    Some(other) => return Err(refuse(point, &other)),
                });
            }
            Arc::new(built.finish())
        }
        DataType::Utf8 => {
            let mut built = StringBuilder::new();
            for point in points {
                match value(point)? {
                    None => built.append_null(),
                    Some(Value::Text(text)) => built.append_value(text),
                    Some(other) => return Err(refuse(point, &other)),
                }
            }
            Arc::new(built.finish())
        }
        DataType::Timestamp(..) | DataType::Date32 if points.iter().all(|point| !point.fields.contains_key(name)) => {
            arrow_array::new_null_array(kind, points.len())
        }
        other => return Err(Error::invalid(format!("the line protocol cannot fill {name}, which is {other}"))),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn one(text: &str) -> Result<Point> {
        parse_lines(text.as_bytes(), 1).map(|mut points| points.pop().unwrap())
    }

    #[test]
    fn lines_are_read_as_the_protocol_says() {
        let body = "# a comment\n\ntrades,sym=A\\ B,ven\\=ue=x\\,y price=1.50,size=3i,ok=t,note=\"a \\\"b\\\"\nc\\d\",n=7u 12\r\nq x=-.5e1\n";
        let points = parse_lines(body.as_bytes(), 1000).unwrap();
        assert_eq!(points.len(), 2);
        let first = &points[0];
        assert_eq!((first.measurement.as_str(), first.time, first.line), ("trades", Some(12_000), 3));
        assert_eq!(first.tags, BTreeMap::from([("sym".into(), "A B".into()), ("ven=ue".into(), "x,y".into())]));
        assert_eq!(first.fields["price"], Value::Float(1.5, "1.50".into()));
        assert_eq!(
            (&first.fields["size"], &first.fields["n"], &first.fields["ok"]),
            (&Value::Int(3), &Value::Int(7), &Value::Bool(true))
        );
        assert_eq!(first.fields["note"], Value::Text("a \"b\"\nc\\d".into()));
        // The string had a line break, and that line counts.
        assert_eq!(
            (points[1].line, points[1].time, &points[1].fields["x"]),
            (5, None, &Value::Float(-5.0, "-.5e1".into()))
        );
        for bad in [
            ",a=1 x=1",
            "t",
            "t x",
            "t x=",
            "t,a x=1",
            "t,a= x=1",
            "t,a=1,a=2 x=1",
            "t x=1,x=2",
            "t x=1 1.5",
            "t x=1 1 2",
            "t x=\"a",
            "t x=inf",
            "t x=nan",
            "t x=1e999",
            "t x=99999999999999999999i",
            "t x=-1u",
            "t x=1 ",
            "t x=1x",
        ] {
            assert!(one(bad).is_err(), "{bad}");
        }
        assert!(parse_lines(b"t x=1 9223372036854775807", 1000).is_err());
        assert!(parse_lines(&[0xff], 1).is_err());
    }

    #[test]
    fn units_are_exact() {
        for (text, per_one, wanted) in [
            ("1.25", 100, Some(125)),
            ("0.1", 10, Some(1)),
            ("1.25", 64, Some(80)),
            ("1.26", 64, None),
            ("1.255", 100, None),
            ("-3", 100, Some(-300)),
            ("1.5e3", 1, Some(1500)),
            ("12000e-3", 1, Some(12)),
            ("0e-99", 100, Some(0)),
            ("1e99", 1, None),
        ] {
            assert_eq!(units(text, per_one), wanted, "{text}");
        }
    }
}
