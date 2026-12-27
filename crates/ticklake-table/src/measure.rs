//! What the fields of a bar say: numbers of each row (`Expr`), aggregations of them (`Measure`), and arithmetic with both.
//!
//! A definition is data. It travels as JSON and is stored with a table of bars. Before rows come it becomes a `Program`: each
//! column, each expression and each aggregation is there once, however many fields use it.

use std::collections::{BTreeSet, HashMap};
use std::ops::{Add, Div, Mul, Sub};

use arrow_buffer::ScalarBuffer;
use serde::{Deserialize, Serialize};
use ticklake_core::{Error, Result};

use crate::functions::call_function;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Op {
    Add,
    Sub,
    Mul,
    Div,
}

impl Op {
    #[inline(always)]
    fn apply(self, a: f64, b: f64) -> f64 {
        match self {
            Self::Add => a + b,
            Self::Sub => a - b,
            Self::Mul => a * b,
            Self::Div => a / b,
        }
    }
}

/// Two things and what to do with them.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pair<T> {
    pub op: Op,
    pub of: (Box<T>, Box<T>),
}

/// A number for each row: a column, or arithmetic with columns. It is null where one of them is.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Expr {
    Column(String),
    Number(f64),
    Pair(Pair<Expr>),
}

/// What a field of a bar says of the rows in its bucket. Rows where the expression is null do not count.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Measure {
    First(Expr),
    Last(Expr),
    Min(Expr),
    Max(Expr),
    Sum(Expr),
    /// The rows with a value.
    Count(Expr),
    /// All rows.
    Rows,
    Mean(Expr),
    /// The variance of a sample: nothing for less than two rows.
    Var(Expr),
    /// Its root.
    Std(Expr),
    /// The mean of the first one, weighed by the second: prices by sizes.
    Weighted(Expr, Expr),
    /// What a function of the user says: see `register_function`.
    Custom {
        function: String,
        columns: Vec<Expr>,
    },
    Number(f64),
    /// Arithmetic with the results of others. It is null where one of them is.
    Pair(Pair<Measure>),
}

/// A column of the rows.
pub fn col(name: &str) -> Expr {
    Expr::Column(name.into())
}

/// How many rows there are.
pub fn count() -> Measure {
    Measure::Rows
}

impl From<&str> for Expr {
    fn from(name: &str) -> Self {
        col(name)
    }
}

impl From<f64> for Expr {
    fn from(number: f64) -> Self {
        Self::Number(number)
    }
}

impl From<f64> for Measure {
    fn from(number: f64) -> Self {
        Self::Number(number)
    }
}

impl Expr {
    pub fn first(self) -> Measure {
        Measure::First(self)
    }

    pub fn last(self) -> Measure {
        Measure::Last(self)
    }

    pub fn min(self) -> Measure {
        Measure::Min(self)
    }

    pub fn max(self) -> Measure {
        Measure::Max(self)
    }

    pub fn sum(self) -> Measure {
        Measure::Sum(self)
    }

    /// The rows with a value.
    pub fn count(self) -> Measure {
        Measure::Count(self)
    }

    pub fn mean(self) -> Measure {
        Measure::Mean(self)
    }

    pub fn var(self) -> Measure {
        Measure::Var(self)
    }

    pub fn std(self) -> Measure {
        Measure::Std(self)
    }

    pub fn weighted_mean(self, by: impl Into<Self>) -> Measure {
        Measure::Weighted(self, by.into())
    }

    /// What a function says that was registered with this name. It gets this and the `others`.
    pub fn apply(self, function: &str, others: impl IntoIterator<Item = Self>) -> Measure {
        Measure::Custom { function: function.into(), columns: std::iter::once(self).chain(others).collect() }
    }

    fn columns<'a>(&'a self, found: &mut Vec<&'a str>) {
        match self {
            Self::Column(name) => found.push(name),
            Self::Number(_) => {}
            Self::Pair(pair) => {
                pair.of.0.columns(found);
                pair.of.1.columns(found);
            }
        }
    }

    fn is_finite(&self) -> bool {
        match self {
            Self::Column(_) => true,
            Self::Number(number) => number.is_finite(),
            Self::Pair(pair) => pair.of.0.is_finite() && pair.of.1.is_finite(),
        }
    }
}

macro_rules! arithmetic {
    ($($trait:ident $method:ident)*) => {$(
        impl<T: Into<Expr>> $trait<T> for Expr {
            type Output = Expr;

            fn $method(self, other: T) -> Expr {
                Expr::Pair(Pair { op: Op::$trait, of: (Box::new(self), Box::new(other.into())) })
            }
        }

        impl<T: Into<Measure>> $trait<T> for Measure {
            type Output = Measure;

            fn $method(self, other: T) -> Measure {
                Measure::Pair(Pair { op: Op::$trait, of: (Box::new(self), Box::new(other.into())) })
            }
        }
    )*};
}
arithmetic! { Add add Sub sub Mul mul Div div }

impl Measure {
    /// The expressions that it aggregates.
    fn inputs(&self) -> Vec<&Expr> {
        match self {
            Self::First(of)
            | Self::Last(of)
            | Self::Min(of)
            | Self::Max(of)
            | Self::Sum(of)
            | Self::Count(of)
            | Self::Mean(of)
            | Self::Var(of)
            | Self::Std(of) => vec![of],
            Self::Weighted(of, by) => vec![of, by],
            Self::Custom { columns, .. } => columns.iter().collect(),
            Self::Rows | Self::Number(_) => Vec::new(),
            Self::Pair(pair) => [pair.of.0.inputs(), pair.of.1.inputs()].concat(),
        }
    }

    /// The columns that it looks at.
    pub fn columns(&self) -> Vec<&str> {
        let mut found = Vec::new();
        self.inputs().into_iter().for_each(|input| input.columns(&mut found));
        found
    }

    /// Whether it is a whole number that is always there.
    pub(crate) fn is_count(&self) -> bool {
        matches!(self, Self::Count(_) | Self::Rows)
    }
}

/// How a state grows with a row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kernel {
    First,
    Last,
    Min,
    Max,
    Sum,
    Count,
    Rows,
    Mean,
    Var,
    Weighted,
    /// It needs all rows together.
    Custom,
}

/// One aggregation of a program.
#[derive(Clone, Debug, PartialEq)]
struct Step {
    kernel: Kernel,
    /// Places in the inputs.
    of: Vec<usize>,
    function: Option<String>,
}

/// How a field comes from the states.
#[derive(Clone, Debug)]
enum Field {
    /// The value of this state.
    Value(usize),
    Count(usize),
    /// The value through the weight.
    Ratio(usize),
    Var(usize),
    Std(usize),
    Number(f64),
    Pair(Op, Box<Field>, Box<Field>),
}

/// What is known of one aggregation in one bucket.
#[derive(Clone, Copy, Debug)]
pub struct State {
    /// The time and order of the row that `value` is of, for the first and the last. The variance has its sum of squares here.
    at: (i64, i64),
    value: f64,
    weight: f64,
}

/// The rows of a bucket, for functions that need them all: the time and order, and the numbers.
pub type Kept = Vec<((i64, i64), Vec<f64>)>;

/// Fields that are ready to be computed.
#[derive(Clone, Debug)]
pub struct Program {
    inputs: Vec<Expr>,
    steps: Vec<Step>,
    fields: Vec<Field>,
}

/// The place of a thing in a list, where it is added if it is new.
fn place<T: PartialEq>(all: &mut Vec<T>, one: T) -> usize {
    all.iter().position(|other| *other == one).unwrap_or_else(|| {
        all.push(one);
        all.len() - 1
    })
}

impl Program {
    pub fn new<'a>(measures: impl IntoIterator<Item = (&'a str, &'a Measure)>) -> Result<Self> {
        let mut program = Self { inputs: Vec::new(), steps: Vec::new(), fields: Vec::new() };
        let mut names = BTreeSet::new();
        for (name, measure) in measures {
            if !names.insert(name) {
                return Err(Error::invalid(format!("two fields have the name {name:?}")));
            }
            for input in measure.inputs() {
                let mut columns = Vec::new();
                input.columns(&mut columns);
                if columns.is_empty() || !input.is_finite() {
                    return Err(Error::invalid(format!(
                        "{name:?} aggregates something that has no column, or no number"
                    )));
                }
            }
            let field = program.field(name, measure)?;
            program.fields.push(field);
        }
        if program.steps.is_empty() {
            return Err(Error::invalid("at least one field must say something of the rows"));
        }
        Ok(program)
    }

    fn field(&mut self, name: &str, measure: &Measure) -> Result<Field> {
        let kernel = match measure {
            Measure::First(_) => Kernel::First,
            Measure::Last(_) => Kernel::Last,
            Measure::Min(_) => Kernel::Min,
            Measure::Max(_) => Kernel::Max,
            Measure::Sum(_) => Kernel::Sum,
            Measure::Count(_) => Kernel::Count,
            Measure::Rows => Kernel::Rows,
            Measure::Mean(_) => Kernel::Mean,
            Measure::Var(_) | Measure::Std(_) => Kernel::Var,
            Measure::Weighted(..) => Kernel::Weighted,
            Measure::Custom { .. } => Kernel::Custom,
            Measure::Number(number) if number.is_finite() => return Ok(Field::Number(*number)),
            Measure::Number(number) => return Err(Error::invalid(format!("{number} in {name:?} is no number"))),
            Measure::Pair(pair) => {
                let (a, b) = (self.field(name, &pair.of.0)?, self.field(name, &pair.of.1)?);
                return Ok(Field::Pair(pair.op, Box::new(a), Box::new(b)));
            }
        };
        let of: Vec<usize> = measure.inputs().into_iter().map(|input| place(&mut self.inputs, input.clone())).collect();
        if kernel == Kernel::Custom && of.is_empty() {
            return Err(Error::invalid(format!("the function of {name:?} needs a column")));
        }
        let function = if let Measure::Custom { function, .. } = measure { Some(function.clone()) } else { None };
        let step = place(&mut self.steps, Step { kernel, of, function });
        Ok(match measure {
            Measure::Count(_) | Measure::Rows => Field::Count(step),
            Measure::Mean(_) | Measure::Weighted(..) => Field::Ratio(step),
            Measure::Var(_) => Field::Var(step),
            Measure::Std(_) => Field::Std(step),
            _ => Field::Value(step),
        })
    }

    /// How many states a bucket has.
    pub fn width(&self) -> usize {
        self.steps.len()
    }

    /// Whether it needs all rows of a bucket together, for a function of the user.
    pub fn needs_rows(&self) -> bool {
        self.steps.iter().any(|step| step.kernel == Kernel::Custom)
    }

    /// The numbers of all inputs, from those of the columns, which have NaN for null. Each column is asked for once.
    pub fn inputs(&self, mut column: impl FnMut(&str) -> Result<ScalarBuffer<f64>>) -> Result<Vec<ScalarBuffer<f64>>> {
        let mut known = HashMap::new();
        for input in &self.inputs {
            let mut names = Vec::new();
            input.columns(&mut names);
            for name in names {
                if !known.contains_key(name) {
                    known.insert(name, column(name)?);
                }
            }
        }
        let value = |input| match compute(input, &known) {
            Numbers::Each(values) => values,
            Numbers::One(_) => ScalarBuffer::from(Vec::new()), // `new` refuses it
        };
        Ok(self.inputs.iter().map(value).collect())
    }

    /// Take in many rows: `state` says where each goes, by the row and the step, or nowhere. One step after another, because each
    /// looks at one column.
    #[inline]
    pub(crate) fn fold(
        &self,
        inputs: &[ScalarBuffer<f64>],
        rows: usize,
        at: impl Fn(usize) -> (i64, i64),
        states: &mut [Option<State>],
        slot: impl Fn(usize) -> Option<usize>,
    ) {
        let width = self.steps.len();
        for (place, step) in self.steps.iter().enumerate() {
            let none: &[f64] = &[];
            let input = |index: usize| step.of.get(index).map_or(none, |&of| &inputs[of]);
            let (values, weights) = (input(0), input(1));
            // One loop for each kernel, so that no row has to ask which one it is.
            macro_rules! each {
                ($($kernel:ident)*) => {
                    match step.kernel {
                        $(Kernel::$kernel => for row in 0..rows {
                            let Some(slot) = slot(row) else { continue };
                            let state = &mut states[slot * width + place];
                            let value = if matches!(Kernel::$kernel, Kernel::Rows) { 0.0 } else { values[row] };
                            let by = if matches!(Kernel::$kernel, Kernel::Weighted) { weights[row] } else { 0.0 };
                            let ordered = matches!(Kernel::$kernel, Kernel::First | Kernel::Last);
                            add(Kernel::$kernel, state, if ordered { at(row) } else { (0, 0) }, value, by);
                        })*
                        Kernel::Custom => {}
                    }
                };
            }
            each!(First Last Min Max Sum Count Rows Mean Var Weighted);
        }
    }

    /// Take in some rows of one bucket. Those for functions go to `keep`, with the place of their state.
    pub(crate) fn fold_one(
        &self,
        inputs: &[ScalarBuffer<f64>],
        rows: impl Iterator<Item = usize> + Clone,
        at: impl Fn(usize) -> (i64, i64),
        states: &mut [Option<State>],
        mut keep: impl FnMut(usize, (i64, i64), Vec<f64>),
    ) {
        for (place, (step, state)) in self.steps.iter().zip(states).enumerate() {
            for row in rows.clone() {
                let input = |index: usize| step.of.get(index).map_or(0.0, |&of| inputs[of][row]);
                if step.kernel == Kernel::Custom {
                    keep(place, at(row), step.of.iter().map(|&of| inputs[of][row]).collect());
                } else {
                    add(step.kernel, state, at(row), input(0), input(1));
                }
            }
        }
    }

    /// What a function says of all rows of its bucket.
    pub(crate) fn call(&self, place: usize, rows: &mut Kept) -> Result<Option<State>> {
        let Some(function) = &self.steps[place].function else { return Ok(None) };
        rows.sort_by_key(|row| row.0);
        let times: Vec<i64> = rows.iter().map(|row| row.0.0).collect();
        let column = |at: usize| rows.iter().map(|row| row.1[at]).collect();
        let columns: Vec<Vec<f64>> = (0..self.steps[place].of.len()).map(column).collect();
        let value = call_function(function, &times, &columns)?;
        Ok((!value.is_nan()).then_some(State { at: (0, 0), value, weight: 0.0 }))
    }

    /// A field of a bucket.
    pub(crate) fn value(&self, field: usize, states: &[Option<State>]) -> Option<f64> {
        value(&self.fields[field], states).filter(|value| !value.is_nan())
    }

    /// All fields of some rows, which are in the order of time.
    pub fn over(&self, inputs: &[ScalarBuffer<f64>], rows: &[usize], times: &[i64]) -> Result<Vec<Option<f64>>> {
        let mut states = vec![None; self.steps.len()];
        let mut kept = vec![Kept::new(); self.steps.len()];
        // The place of a row is its order.
        let order = |at: usize| (at as i64, 0);
        let picked: Vec<ScalarBuffer<f64>> =
            inputs.iter().map(|input| rows.iter().map(|&row| input[row]).collect()).collect();
        self.fold_one(&picked, 0..rows.len(), order, &mut states, |place, at, numbers| kept[place].push((at, numbers)));
        for (place, (state, mut kept)) in states.iter_mut().zip(kept).enumerate() {
            if self.steps[place].kernel == Kernel::Custom {
                kept.iter_mut().zip(rows).for_each(|(kept, &row)| kept.0 = (times[row], kept.0.0));
                *state = self.call(place, &mut kept)?;
            }
        }
        Ok((0..self.fields.len()).map(|field| self.value(field, &states)).collect())
    }
}

enum Numbers {
    One(f64),
    Each(ScalarBuffer<f64>),
}

fn compute(expr: &Expr, columns: &HashMap<&str, ScalarBuffer<f64>>) -> Numbers {
    match expr {
        Expr::Column(name) => Numbers::Each(columns[name.as_str()].clone()),
        Expr::Number(number) => Numbers::One(*number),
        Expr::Pair(pair) => {
            let (a, b) = (compute(&pair.of.0, columns), compute(&pair.of.1, columns));
            // One loop for each operation.
            macro_rules! each {
                ($($op:ident)*) => {
                    match pair.op {
                        $(Op::$op => match (a, b) {
                            (Numbers::One(a), Numbers::One(b)) => Numbers::One(Op::$op.apply(a, b)),
                            (Numbers::One(a), Numbers::Each(b)) => {
                                Numbers::Each(b.iter().map(|&b| Op::$op.apply(a, b)).collect())
                            }
                            (Numbers::Each(a), Numbers::One(b)) => {
                                Numbers::Each(a.iter().map(|&a| Op::$op.apply(a, b)).collect())
                            }
                            (Numbers::Each(a), Numbers::Each(b)) => {
                                Numbers::Each(a.iter().zip(b.iter()).map(|(&a, &b)| Op::$op.apply(a, b)).collect())
                            }
                        },)*
                    }
                };
            }
            each!(Add Sub Mul Div)
        }
    }
}

fn value(field: &Field, states: &[Option<State>]) -> Option<f64> {
    Some(match field {
        Field::Value(at) => states[*at]?.value,
        Field::Count(at) => states[*at].map_or(0.0, |state| state.value),
        Field::Ratio(at) => states[*at].filter(|state| state.weight != 0.0).map(|state| state.value / state.weight)?,
        Field::Var(at) => variance(states[*at]?)?,
        Field::Std(at) => variance(states[*at]?)?.sqrt(),
        Field::Number(number) => *number,
        Field::Pair(op, a, b) => op.apply(value(a, states)?, value(b, states)?),
    })
}

fn variance(state: State) -> Option<f64> {
    (state.weight > 1.0).then(|| f64::from_bits(state.at.0 as u64) / (state.weight - 1.0))
}

#[inline(always)]
fn add(kernel: Kernel, state: &mut Option<State>, at: (i64, i64), value: f64, by: f64) {
    if value.is_nan() || by.is_nan() {
        return;
    }
    let Some(old) = state else {
        *state = Some(match kernel {
            Kernel::Count | Kernel::Rows => State { at, value: 1.0, weight: 0.0 },
            Kernel::Weighted => State { at, value: value * by, weight: by },
            Kernel::Mean => State { at, value, weight: 1.0 },
            Kernel::Var => State { at: (0f64.to_bits() as i64, 0), value, weight: 1.0 },
            _ => State { at, value, weight: 0.0 },
        });
        return;
    };
    match kernel {
        Kernel::First => {
            if at < old.at {
                *old = State { at, value, weight: 0.0 };
            }
        }
        Kernel::Last => {
            if at >= old.at {
                *old = State { at, value, weight: 0.0 };
            }
        }
        Kernel::Min => old.value = old.value.min(value),
        Kernel::Max => old.value = old.value.max(value),
        Kernel::Sum => old.value += value,
        Kernel::Count | Kernel::Rows => old.value += 1.0,
        Kernel::Mean => {
            old.value += value;
            old.weight += 1.0;
        }
        Kernel::Weighted => {
            old.value += value * by;
            old.weight += by;
        }
        // As Welford does it: the difference of two large sums would have no digits left.
        Kernel::Var => {
            let step = value - old.value;
            old.weight += 1.0;
            old.value += step / old.weight;
            let squares = f64::from_bits(old.at.0 as u64) + step * (value - old.value);
            old.at.0 = squares.to_bits() as i64;
        }
        Kernel::Custom => {}
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn a_definition_is_data() {
        let spread = (col("ask") - col("bid")).mean();
        let range = (col("price").max() - col("price").min()) / 2.0;
        for (measure, text) in [
            (col("price").first(), r#"{"first":"price"}"#),
            (col("price").weighted_mean("size"), r#"{"weighted":["price","size"]}"#),
            (count(), r#""rows""#),
            (spread, r#"{"mean":{"op":"sub","of":["ask","bid"]}}"#),
            (
                range,
                r#"{"pair":{"op":"div","of":[{"pair":{"op":"sub","of":[{"max":"price"},{"min":"price"}]}},{"number":2.0}]}}"#,
            ),
            (
                col("a").apply("f", [col("b") * 2.0]),
                r#"{"custom":{"function":"f","columns":["a",{"op":"mul","of":["b",2.0]}]}}"#,
            ),
        ] {
            assert_eq!(serde_json::to_string(&measure).unwrap(), text);
            assert_eq!(serde_json::from_str::<Measure>(text).unwrap(), measure);
        }
    }

    #[test]
    fn equal_parts_are_computed_once() {
        let mid = || (col("ask") + col("bid")) / 2.0;
        let measures = [
            ("open", mid().first()),
            ("mean", mid().mean()),
            ("var", mid().var()),
            ("std", mid().std()),
            ("range", col("bid").max() - col("bid").min()),
            ("high", col("bid").max()),
        ];
        let program = Program::new(measures.iter().map(|(name, measure)| (*name, measure))).unwrap();
        assert_eq!((program.inputs.len(), program.width()), (2, 5));
        let mut asked = Vec::new();
        let inputs = program.inputs(|name| {
            asked.push(name.to_owned());
            Ok(vec![if name == "bid" { 1.0 } else { 3.0 }, f64::NAN, 4.0].into())
        });
        assert_eq!(inputs.unwrap()[0][..1], [2.0]);
        assert_eq!(asked, ["ask", "bid"]);
    }

    #[test]
    fn what_says_nothing_is_refused() {
        let wrong = [
            Expr::from(1.0).sum(),
            Measure::Number(1.0),
            (col("a") / f64::INFINITY).sum(),
            count() * f64::NAN,
            Measure::Custom { function: "f".into(), columns: Vec::new() },
        ];
        for measure in wrong {
            assert!(Program::new([("x", &measure)]).is_err(), "{measure:?}");
        }
        assert!(Program::new([("x", &count()), ("x", &count())]).is_err());
    }
}
