//! The rows that a table got since its last segment, those of each series by themselves.
//!
//! A row is copied once, to the end of the rows of its series. So they are in the order of time, but for the late ones, and a
//! read of a series or a segment has nothing to look for. A series has one producer, so its lock is almost always free: it is
//! there for those that read.
//!
//! A row is some words of 64 bits side by side. The first has the number of its batch and which values are null, and each
//! column has one, or two if it is wide. A text is in the bytes of its series, and its word says where. The key is not
//! stored again. A reader names the last batch that it wants, so it never sees a part of one that is still coming in.

use std::ops::Range;
use std::sync::atomic::{AtomicI64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, RwLock};

use arrow_array::builder::{BooleanBufferBuilder, StringBuilder};
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, BooleanArray, Int32Array, Int64Array, RecordBatch, StringArray, make_array};
use arrow_buffer::{Buffer, NullBuffer};
use arrow_data::ArrayData;
use arrow_row::{RowConverter, SortField};
use arrow_schema::{ArrowError, DataType, SchemaRef};
use ticklake_core::{Component, Error, Result, SeriesKey};

/// Nulls of so many columns are in the first word. More have words of their own.
const FIRST_NULLS: usize = 32;

fn arrow(error: ArrowError) -> Error {
    Error::invalid(error.to_string())
}

#[derive(Debug)]
enum Kind {
    /// A part of the key, by its place in the identity.
    Key(usize),
    /// Numbers of so many bytes, up to 16.
    Fixed(usize),
    Bool,
    Text,
    /// Anything else, as the bytes that `arrow-row` makes of it.
    Other(Box<RowConverter>),
}

#[derive(Debug)]
struct Column {
    kind: Kind,
    /// Its first word in a row.
    at: usize,
    /// Its bit among the nulls.
    bit: usize,
}

/// How the rows of a table are stored.
#[derive(Debug)]
pub(super) struct Shape {
    schema: SchemaRef,
    columns: Vec<Column>,
    /// The words of a row.
    width: usize,
}

impl Shape {
    pub(super) fn new(schema: &SchemaRef, identity: &[&str]) -> Result<Self> {
        let stored = schema.fields().iter().filter(|field| !identity.contains(&field.name().as_str())).count();
        let mut width = 1 + stored.saturating_sub(FIRST_NULLS).div_ceil(64);
        let (mut columns, mut bit) = (Vec::new(), 0);
        for field in schema.fields() {
            if let Some(part) = identity.iter().position(|name| name == field.name()) {
                columns.push(Column { kind: Kind::Key(part), at: 0, bit: 0 });
                continue;
            }
            let kind = match field.data_type() {
                DataType::Boolean => Kind::Bool,
                DataType::Utf8 => Kind::Text,
                other => match other.primitive_width() {
                    Some(bytes @ (1 | 2 | 4 | 8 | 16)) => Kind::Fixed(bytes),
                    _ => Kind::Other(Box::new(RowConverter::new(vec![SortField::new(other.clone())]).map_err(arrow)?)),
                },
            };
            let words = if matches!(kind, Kind::Fixed(16)) { 2 } else { 1 };
            columns.push(Column { kind, at: width, bit });
            (width, bit) = (width + words, bit + 1);
        }
        Ok(Self { schema: schema.clone(), columns, width })
    }

    /// The word and the bit in it that say whether a value is null.
    fn null_of(column: &Column) -> (usize, u64) {
        match column.bit.checked_sub(FIRST_NULLS) {
            None => (0, 1 << (32 + column.bit)),
            Some(more) => (1 + more / 64, 1 << (more % 64)),
        }
    }

    /// A batch as it will be stored, so that little is left to do in its turn. `ids` has the series of each row.
    pub(super) fn prepare(&self, rows: &RecordBatch, ids: &[u32]) -> Result<Prepared> {
        let mut words = vec![0; rows.num_rows() * self.width];
        if words.is_empty() {
            return Ok(Prepared::default());
        }
        let mut texts = Vec::new();
        for (column, values) in self.columns.iter().zip(rows.columns()) {
            let mut put = |of: &mut dyn FnMut(usize) -> u64, at: usize| {
                words[at..].iter_mut().step_by(self.width).enumerate().for_each(|(row, word)| *word = of(row));
            };
            match &column.kind {
                Kind::Key(_) => continue,
                Kind::Fixed(bytes) => {
                    let data = values.to_data();
                    let own = &data.buffers()[0].as_slice()[data.offset() * bytes..];
                    let part = |from: usize, size: usize| {
                        let mut word = [0; 8];
                        word[..size].copy_from_slice(&own[from..from + size]);
                        u64::from_le_bytes(word)
                    };
                    match bytes {
                        8 => put(&mut |row| part(row * 8, 8), column.at),
                        16 => {
                            put(&mut |row| part(row * 16, 8), column.at);
                            put(&mut |row| part(row * 16 + 8, 8), column.at + 1);
                        }
                        _ => put(&mut |row| part(row * bytes, *bytes), column.at),
                    }
                }
                Kind::Bool => {
                    let own = values.as_boolean();
                    put(&mut |row| u64::from(own.value(row)), column.at);
                }
                Kind::Text => texts.push((column.at, Bytes::Text(values.as_string::<i32>().clone()))),
                Kind::Other(converter) => {
                    let own = converter.convert_columns(std::slice::from_ref(values)).map_err(arrow)?;
                    texts.push((column.at, Bytes::Other(own)));
                }
            }
            if let Some(nulls) = values.nulls().filter(|nulls| nulls.null_count() > 0) {
                let (at, bit) = Self::null_of(column);
                for row in (0..rows.num_rows()).filter(|&row| nulls.is_null(row)) {
                    words[row * self.width + at] |= bit;
                }
            }
        }
        let mut bytes = size_of_val(&words[..]);
        for text in texts.iter().flat_map(|(_, texts)| (0..rows.num_rows()).map(|row| texts.of(row).len())) {
            if text >= 1 << TEXT_BITS {
                return Err(Error::invalid("a value has more than 256 MB"));
            }
            bytes += text;
        }
        let (mut runs, mut start) = (Vec::new(), 0);
        for end in 1..=ids.len() {
            if end == ids.len() || ids[end] != ids[start] {
                runs.push((ids[start], start..end));
                start = end;
            }
        }
        Ok(Prepared { words, texts, runs, bytes })
    }
}

enum Bytes {
    Text(StringArray),
    Other(arrow_row::Rows),
}

impl Bytes {
    fn of(&self, row: usize) -> &[u8] {
        match self {
            Self::Text(texts) => texts.value(row).as_bytes(),
            Self::Other(rows) => rows.row(row).data(),
        }
    }
}

/// The rows of one series.
#[derive(Debug, Default)]
struct Own {
    words: Vec<u64>,
    bytes: Vec<u8>,
    /// The row with the newest time. Of one time it is the last that came.
    newest: usize,
    /// Some rows came after others with a later time.
    is_late: bool,
    /// They are in their places now, and batches are not in their order any more.
    is_settled: bool,
}

/// Rows of one series that are side by side.
#[derive(Clone, Debug)]
pub(super) struct Stretch {
    pub(super) id: u32,
    pub(super) rows: Range<usize>,
}

/// A batch as it will be stored.
#[derive(Default)]
pub(super) struct Prepared {
    words: Vec<u64>,
    /// The column and the bytes of each row.
    texts: Vec<(usize, Bytes)>,
    /// Rows of one series that came one after another.
    runs: Vec<(u32, Range<usize>)>,
    pub(super) bytes: usize,
}

/// So many bits of the word of a text are its length, and the others where it starts.
const TEXT_BITS: u32 = 28;

/// Which rows of a series are wanted.
#[derive(Clone, Copy, Debug)]
pub(super) struct Wish {
    /// Of batches up to this one.
    pub(super) upto: u32,
    pub(super) from: Option<i64>,
    pub(super) until: Option<i64>,
}

impl Wish {
    #[cfg(test)]
    pub(super) const ALL: Self = Self { upto: u32::MAX, from: None, until: None };

    fn has(&self, time: i64) -> bool {
        self.from.is_none_or(|from| time >= from) && self.until.is_none_or(|until| time < until)
    }
}

#[derive(Debug)]
pub(super) struct Block {
    shape: Arc<Shape>,
    /// The column of the time, by its word.
    time: Option<usize>,
    /// By the number of the series.
    series: RwLock<Vec<Arc<OnceLock<Mutex<Own>>>>>,
    /// Words for which a series gets room at once.
    room: usize,
    /// No row has a later time.
    latest: AtomicI64,
}

type Series = Arc<OnceLock<Mutex<Own>>>;

impl Block {
    /// `room` is how many bytes a series may have, so that its rows do not move again and again while they become more.
    pub(super) fn new(shape: Arc<Shape>, time: Option<&str>, room: usize) -> Self {
        let time = time.and_then(|name| shape.schema.index_of(name).ok()).map(|at| shape.columns[at].at);
        Self { shape, time, series: RwLock::default(), room: room / size_of::<u64>(), latest: AtomicI64::new(i64::MIN) }
    }

    fn of(&self, ids: impl Iterator<Item = u32>) -> Vec<Option<Series>> {
        let all = self.series.read().unwrap_or_else(PoisonError::into_inner);
        ids.map(|id| all.get(id as usize).cloned()).collect()
    }

    /// Add a batch. The batches of one series come one after another.
    pub(super) fn append(&self, batch: u32, rows: &Prepared) {
        let Prepared { words, texts, runs, .. } = rows;
        let width = self.shape.width;
        let Some(most) = runs.iter().map(|(id, _)| *id as usize + 1).max() else { return };
        if self.series.read().unwrap_or_else(PoisonError::into_inner).len() < most {
            let mut all = self.series.write().unwrap_or_else(PoisonError::into_inner);
            if all.len() < most {
                all.resize_with(most, Arc::default);
            }
        }
        if let Some(at) = self.time {
            let latest = words.iter().skip(at).step_by(width).map(|&time| time as i64).max();
            self.latest.fetch_max(latest.unwrap_or(i64::MIN), Relaxed);
        }
        let all = self.series.read().unwrap_or_else(PoisonError::into_inner);
        for (id, run) in runs {
            let own = all[*id as usize]
                .get_or_init(|| Mutex::new(Own { words: Vec::with_capacity(self.room), ..Own::default() }));
            let mut own = lock(own);
            let first = own.words.len();
            own.words.extend_from_slice(&words[run.start * width..run.end * width]);
            for (start, at) in (first..).step_by(width).zip(run.clone()) {
                own.words[start] |= u64::from(batch);
                for (word, texts) in texts {
                    let text = texts.of(at);
                    own.words[start + word] = (own.bytes.len() as u64) << TEXT_BITS | text.len() as u64;
                    own.bytes.extend_from_slice(text);
                }
                if let Some(word) = self.time {
                    let time = own.words[start + word] as i64;
                    if time >= own.words[own.newest * width + word] as i64 {
                        own.newest = start / width;
                    } else {
                        own.is_late = true;
                    }
                }
            }
        }
    }

    /// Nothing comes any more: put late rows in their places. Rows of one time stay in the order in which they came.
    pub(super) fn settle(&self) {
        let Some(at) = self.time else { return };
        let width = self.shape.width;
        for own in self.series.read().unwrap_or_else(PoisonError::into_inner).iter().filter_map(|own| own.get()) {
            let mut own = lock(own);
            if !own.is_late || own.is_settled {
                continue;
            }
            let mut order: Vec<usize> = (0..own.words.len() / width).collect();
            order.sort_by_key(|&row| own.words[row * width + at] as i64);
            let mut words = Vec::with_capacity(own.words.len());
            order.iter().for_each(|&row| words.extend_from_slice(&own.words[row * width..][..width]));
            (own.newest, own.words, own.is_settled) = (order.len() - 1, words, true);
        }
    }

    /// The rows of a series of a settled block, cut where the time goes from one `unit` to the next.
    pub(super) fn stretches(&self, id: u32, unit: i64) -> Vec<Stretch> {
        let own = self.of(std::iter::once(id)).pop().flatten();
        let Some(own) = own.as_ref().and_then(|own| own.get()) else { return Vec::new() };
        let own = lock(own);
        let count = own.words.len() / self.shape.width;
        let Some(at) = self.time else { return vec![Stretch { id, rows: 0..count }] };
        let time = |row: usize| (own.words[row * self.shape.width + at] as i64).div_euclid(unit);
        let (mut found, mut start) = (Vec::new(), 0);
        while start < count {
            let now = time(start);
            let end = start + partition_point(count - start, |row| time(start + row) <= now);
            found.push(Stretch { id, rows: start..end });
            start = end;
        }
        found
    }

    /// Rows of a settled block, by their places.
    pub(super) fn take(&self, some: &[Stretch], series: &dyn Fn(u32) -> SeriesKey) -> Result<RecordBatch> {
        let mut table = Out::new(&self.shape);
        for (stretch, own) in some.iter().zip(self.of(some.iter().map(|stretch| stretch.id))) {
            if let Some(own) = own.as_ref().and_then(|own| own.get()) {
                table.add(&self.shape, stretch.id, &lock(own), Places::All(stretch.rows.clone()));
            }
        }
        table.finish(&self.shape, series)
    }

    pub(super) fn count(&self, id: u32) -> usize {
        let own = self.of(std::iter::once(id)).pop().flatten();
        own.as_ref().and_then(|own| own.get()).map_or(0, |own| lock(own).words.len() / self.shape.width)
    }

    pub(super) fn newest_time(&self) -> Option<i64> {
        let at = self.time?;
        let all = self.series.read().unwrap_or_else(PoisonError::into_inner);
        let newest = |own: &Mutex<Own>| {
            let own = lock(own);
            own.words.get(own.newest * self.shape.width + at).map(|time| *time as i64)
        };
        all.iter().filter_map(|own| own.get()).filter_map(newest).max()
    }

    /// The rows of some series, one series after another, as they came. With `sorted` those of each are in the order of time.
    pub(super) fn rows(
        &self,
        ids: &[u32],
        wish: Wish,
        sorted: bool,
        series: &dyn Fn(u32) -> SeriesKey,
    ) -> Result<RecordBatch> {
        let mut table = Out::new(&self.shape);
        for (&id, own) in ids.iter().zip(self.of(ids.iter().copied())) {
            let Some(own) = own.as_ref().and_then(|own| own.get()) else { continue };
            let own = lock(own);
            let places = self.wanted(&own, wish, sorted);
            table.add(&self.shape, id, &own, places);
        }
        table.finish(&self.shape, series)
    }

    /// The newest row of each of these series, if there is a wanted one.
    pub(super) fn last(&self, ids: &[u32], wish: Wish, series: &dyn Fn(u32) -> SeriesKey) -> Result<RecordBatch> {
        let mut table = Out::new(&self.shape);
        let Some(at) = self.time else { return Err(Error::invalid("the table has no time")) };
        for (&id, own) in ids.iter().zip(self.of(ids.iter().copied())) {
            let Some(own) = own.as_ref().and_then(|own| own.get()) else { continue };
            let own = lock(own);
            if let Some(newest) = self.newest_of(&own, at, wish) {
                table.add(&self.shape, id, &own, Places::All(newest..newest + 1));
            }
        }
        table.finish(&self.shape, series)
    }

    /// The place of the newest wanted row. Of one time it is the last that came.
    fn newest_of(&self, own: &Own, at: usize, wish: Wish) -> Option<usize> {
        let count = own.words.len() / self.shape.width;
        let word = |place: usize, at: usize| own.words[place * self.shape.width + at];
        let fits = |place: &usize| word(*place, 0) as u32 <= wish.upto && wish.has(word(*place, at) as i64);
        if count == 0 || fits(&own.newest) {
            return (count > 0).then_some(own.newest);
        }
        if !own.is_late || own.is_settled {
            return (0..count).rev().find(fits);
        }
        (0..count).filter(fits).max_by_key(|&place| (word(place, at) as i64, place))
    }

    /// Of each of these series, look whether its newest wanted row is newer than the one that is known, and note its time and
    /// `mark` if so.
    pub(super) fn newer(&self, ids: &[u32], wish: Wish, mark: usize, known: &mut [Option<(i64, usize)>]) {
        let Some(at) = self.time else { return };
        let latest = self.latest.load(Relaxed);
        let all = self.series.read().unwrap_or_else(PoisonError::into_inner);
        for (&id, known) in ids.iter().zip(known) {
            if known.is_some_and(|(time, _)| time >= latest) {
                continue;
            }
            let Some(own) = all.get(id as usize).and_then(|own| own.get()) else { continue };
            let own = lock(own);
            if let Some(place) = self.newest_of(&own, at, wish) {
                let time = own.words[place * self.shape.width + at] as i64;
                if known.is_none_or(|(held, _)| time > held) {
                    *known = Some((time, mark));
                }
            }
        }
    }

    /// The series that have rows.
    pub(super) fn ids(&self) -> Vec<u32> {
        let all = self.series.read().unwrap_or_else(PoisonError::into_inner);
        (0..).zip(all.iter()).filter(|(_, own)| own.get().is_some()).map(|(id, _)| id).collect()
    }

    fn wanted(&self, own: &Own, wish: Wish, sorted: bool) -> Places {
        let width = self.shape.width;
        let count = own.words.len() / width;
        let batch = |row: usize| own.words[row * width] as u32;
        if own.is_settled && wish.upto < u32::MAX {
            let time = |row: usize| self.time.map_or(0, |at| own.words[row * width + at] as i64);
            return Places::Some((0..count).filter(|&row| batch(row) <= wish.upto && wish.has(time(row))).collect());
        }
        // Batches come one after another, so the first ones are at the start.
        let count = if count > 0 && batch(count - 1) > wish.upto {
            partition_point(count, |row| batch(row) <= wish.upto)
        } else {
            count
        };
        let Some(at) = self.time else { return Places::All(0..count) };
        let time = |row: usize| own.words[row * width + at] as i64;
        if !own.is_late || own.is_settled {
            let start = wish.from.map_or(0, |from| partition_point(count, |row| time(row) < from));
            let end = wish.until.map_or(count, |until| partition_point(count, |row| time(row) < until));
            return Places::All(start..end.max(start));
        }
        let mut places: Vec<usize> = (0..count).filter(|&row| wish.has(time(row))).collect();
        if sorted {
            places.sort_by_key(|&row| time(row));
        }
        Places::Some(places)
    }
}

fn lock(own: &Mutex<Own>) -> MutexGuard<'_, Own> {
    own.lock().unwrap_or_else(PoisonError::into_inner)
}

fn partition_point(count: usize, is_before: impl Fn(usize) -> bool) -> usize {
    let (mut low, mut high) = (0, count);
    while low < high {
        let middle = usize::midpoint(low, high);
        if is_before(middle) { low = middle + 1 } else { high = middle }
    }
    low
}

enum Places {
    All(Range<usize>),
    Some(Vec<usize>),
}

/// One column of an answer.
enum Lane {
    Key,
    One(Vec<u8>),
    Two(Vec<u16>),
    Four(Vec<u32>),
    Eight(Vec<u64>),
    Sixteen(Vec<u128>),
    Bool(BooleanBufferBuilder),
    Text(StringBuilder),
    /// The bytes of all rows, and where each ends.
    Other(Vec<u8>, Vec<usize>),
}

/// Rows on their way to Arrow.
struct Out {
    /// How many rows of each series.
    runs: Vec<(u32, usize)>,
    lanes: Vec<(Lane, BooleanBufferBuilder, bool)>,
    count: usize,
}

impl Out {
    fn new(shape: &Shape) -> Self {
        let lane = |column: &Column| match column.kind {
            Kind::Key(_) => Lane::Key,
            Kind::Fixed(1) => Lane::One(Vec::new()),
            Kind::Fixed(2) => Lane::Two(Vec::new()),
            Kind::Fixed(4) => Lane::Four(Vec::new()),
            Kind::Fixed(16) => Lane::Sixteen(Vec::new()),
            Kind::Fixed(_) => Lane::Eight(Vec::new()),
            Kind::Bool => Lane::Bool(BooleanBufferBuilder::new(0)),
            Kind::Text => Lane::Text(StringBuilder::new()),
            Kind::Other(_) => Lane::Other(Vec::new(), Vec::new()),
        };
        let lanes = shape.columns.iter().map(|column| (lane(column), BooleanBufferBuilder::new(0), false)).collect();
        Self { runs: Vec::new(), lanes, count: 0 }
    }

    fn add(&mut self, shape: &Shape, id: u32, own: &Own, places: Places) {
        match places {
            Places::All(all) => self.add_all(shape, id, own, all),
            Places::Some(some) => self.add_all(shape, id, own, some.into_iter()),
        }
    }

    fn add_all(&mut self, shape: &Shape, id: u32, own: &Own, places: impl ExactSizeIterator<Item = usize> + Clone) {
        let count = places.len();
        if count == 0 {
            return;
        }
        self.runs.push((id, count));
        self.count += count;
        for (column, (lane, valid, has_nulls)) in shape.columns.iter().zip(&mut self.lanes) {
            let words = |at: usize| places.clone().map(move |row| own.words[row * shape.width + at]);
            let text =
                |word: u64| &own.bytes[(word >> TEXT_BITS) as usize..][..(word & ((1 << TEXT_BITS) - 1)) as usize];
            match lane {
                Lane::Key => continue,
                Lane::One(to) => to.extend(words(column.at).map(|word| word as u8)),
                Lane::Two(to) => to.extend(words(column.at).map(|word| word as u16)),
                Lane::Four(to) => to.extend(words(column.at).map(|word| word as u32)),
                Lane::Eight(to) => to.extend(words(column.at)),
                Lane::Sixteen(to) => {
                    let both = words(column.at).zip(words(column.at + 1));
                    to.extend(both.map(|(low, high)| u128::from(high) << 64 | u128::from(low)));
                }
                Lane::Bool(to) => words(column.at).for_each(|word| to.append(word == 1)),
                Lane::Text(to) => {
                    // They were texts when they came.
                    words(column.at).for_each(|word| to.append_value(std::str::from_utf8(text(word)).unwrap_or("")));
                }
                Lane::Other(to, ends) => words(column.at).for_each(|word| {
                    to.extend_from_slice(text(word));
                    ends.push(to.len());
                }),
            }
            let (at, bit) = Shape::null_of(column);
            words(at).for_each(|word| {
                *has_nulls |= word & bit != 0;
                valid.append(word & bit == 0);
            });
        }
    }

    fn finish(self, shape: &Shape, series: &dyn Fn(u32) -> SeriesKey) -> Result<RecordBatch> {
        let count = self.count;
        let keys: Vec<(SeriesKey, usize)> = self.runs.iter().map(|&(id, rows)| (series(id), rows)).collect();
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(shape.columns.len());
        for ((column, field), (lane, mut valid, has_nulls)) in
            shape.columns.iter().zip(shape.schema.fields()).zip(self.lanes)
        {
            let nulls = has_nulls.then(|| NullBuffer::new(valid.finish()));
            let fixed = |buffer: Buffer| {
                let data = ArrayData::builder(field.data_type().clone()).len(count).add_buffer(buffer);
                data.nulls(nulls.clone()).build().map(make_array).map_err(arrow)
            };
            columns.push(match (lane, &column.kind) {
                (Lane::One(own), _) => fixed(Buffer::from_vec(own))?,
                (Lane::Two(own), _) => fixed(Buffer::from_vec(own))?,
                (Lane::Four(own), _) => fixed(Buffer::from_vec(own))?,
                (Lane::Eight(own), _) => fixed(Buffer::from_vec(own))?,
                (Lane::Sixteen(own), _) => fixed(Buffer::from_vec(own))?,
                (Lane::Bool(mut own), _) => Arc::new(BooleanArray::new(own.finish(), nulls)),
                (Lane::Text(mut own), _) => {
                    let (offsets, values, _) = own.finish().into_parts();
                    Arc::new(StringArray::try_new(offsets, values, nulls).map_err(arrow)?)
                }
                (Lane::Other(bytes, ends), Kind::Other(converter)) => {
                    let parser = converter.parser();
                    let starts = std::iter::once(0).chain(ends.iter().copied());
                    let rows = starts.zip(&ends).map(|(start, &end)| parser.parse(&bytes[start..end]));
                    // Its nulls are in the bytes.
                    converter.convert_rows(rows).map_err(arrow)?.remove(0)
                }
                (_, Kind::Key(part)) => key_column(&keys, *part, field.data_type(), count)?,
                _ => return Err(Error::invalid("a column of another kind")),
            });
        }
        RecordBatch::try_new(shape.schema.clone(), columns).map_err(arrow)
    }
}

/// A part of the key for each row.
fn key_column(keys: &[(SeriesKey, usize)], part: usize, kind: &DataType, count: usize) -> Result<ArrayRef> {
    let parts = || keys.iter().map(|(key, rows)| (&key.components()[part], *rows));
    let odd = || Error::invalid("a key of another type");
    if *kind == DataType::Utf8 {
        let mut to = StringBuilder::with_capacity(count, 0);
        for (part, rows) in parts() {
            let Component::Str(text) = part else { return Err(odd()) };
            (0..rows).for_each(|_| to.append_value(text));
        }
        return Ok(Arc::new(to.finish()));
    }
    let mut to = Vec::with_capacity(count);
    for (part, rows) in parts() {
        let Component::Int(value) = part else { return Err(odd()) };
        to.resize(to.len() + rows, *value);
    }
    match kind {
        DataType::Int64 => Ok(Arc::new(Int64Array::from(to))),
        DataType::Int32 => Ok(Arc::new(Int32Array::from_iter_values(to.into_iter().map(|value| value as i32)))),
        _ => Err(odd()),
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::builder::{Int32Builder, ListBuilder};
    use arrow_array::{Decimal128Array, Float64Array, Int16Array, Int32Array, TimestampMicrosecondArray, UInt32Array};
    use arrow_select::concat::concat_batches;
    use arrow_select::take::take_record_batch;
    use ticklake_core::Rng;

    use super::*;

    fn batch(rng: &mut Rng, rows: usize, time: i64) -> (RecordBatch, Vec<u32>) {
        let ids: Vec<u32> = (0..rows).map(|_| rng.below(5) as u32).collect();
        let mut maybe = |value: i64| (rng.below(4) > 0).then_some(value);
        let numbers: Vec<Option<i64>> = (0..rows as i64).map(|at| maybe(at * 37 - 50)).collect();
        let mut lists = ListBuilder::new(Int32Builder::new());
        for number in &numbers {
            lists.append_option(number.map(|number| (0..number.rem_euclid(3)).map(|at| Some(at as i32))));
        }
        let texts = numbers.iter().map(|number| number.map(|number| "é".repeat(number.rem_euclid(9) as usize)));
        let times = (0..rows as i64).map(|at| time + at - if rng.below(6) == 0 { rng.below(40) as i64 } else { 0 });
        let columns: Vec<(&str, ArrayRef, bool)> = vec![
            ("n", Arc::new(Float64Array::from_iter(numbers.iter().map(|n| n.map(|n| n as f64)))), true),
            ("id", Arc::new(Int32Array::from_iter_values(ids.iter().map(|&id| id as i32 - 2))), false),
            ("time", Arc::new(TimestampMicrosecondArray::from_iter_values(times)), false),
            ("name", Arc::new(StringArray::from_iter_values(ids.iter().map(|id| format!("name {id}")))), false),
            ("text", Arc::new(StringArray::from_iter(texts)), true),
            ("small", Arc::new(Int16Array::from_iter(numbers.iter().map(|n| n.map(|n| n as i16)))), true),
            ("flag", Arc::new(BooleanArray::from_iter(numbers.iter().map(|n| n.map(|n| n % 2 == 0)))), true),
            (
                "wide",
                Arc::new(Decimal128Array::from_iter(numbers.iter().map(|n| n.map(|n| i128::from(n) << 70)))),
                true,
            ),
            ("list", Arc::new(lists.finish()), true),
        ];
        (RecordBatch::try_from_iter_with_nullable(columns).unwrap(), ids)
    }

    /// It gives what a look at all rows gives, whatever is asked.
    #[test]
    fn rows_of_series_are_those_that_came() {
        for seed in 0..60 {
            let rng = &mut Rng::new(seed);
            let schema = batch(rng, 1, 0).0.schema();
            let block = Block::new(Arc::new(Shape::new(&schema, &["name", "id"]).unwrap()), Some("time"), 100);
            let (mut all, mut places) = (Vec::new(), Vec::new());
            for number in 1..=rng.below(12) as u32 {
                let count = rng.below(30) as usize;
                let (rows, ids) = batch(rng, count, i64::from(number) * 25);
                // A slice, so that nothing depends on where its memory starts.
                let start = (rng.below(3) as usize).min(count);
                let (rows, ids) = (rows.slice(start, count - start), &ids[start..]);
                block.append(number, &block.shape.prepare(&rows, ids).unwrap());
                places.extend(ids.iter().map(|&id| (id, number)));
                all.push(rows);
            }
            let all = concat_batches(&schema, &all).unwrap();
            let times = all.column(2).as_primitive::<arrow_array::types::TimestampMicrosecondType>().values().clone();
            let series =
                |id: u32| SeriesKey::new(vec![format!("name {id}").as_str().into(), (i64::from(id) - 2).into()]);
            let series = |id: u32| series(id).unwrap();
            for ask in 0..12 {
                if ask == 6 {
                    block.settle();
                }
                let mut some = |most: i64| (rng.below(2) == 0).then(|| rng.below(most as u64) as i64);
                let wish =
                    Wish { upto: some(13).map_or(u32::MAX, |upto| upto as u32), from: some(300), until: some(300) };
                let ids: Vec<u32> = [4, 0, 9, 2].into_iter().filter(|_| rng.below(3) > 0).collect();
                let own = |id: u32| -> Vec<u32> {
                    let fits =
                        |row: &usize| places[*row].0 == id && places[*row].1 <= wish.upto && wish.has(times[*row]);
                    (0..places.len()).filter(fits).map(|row| row as u32).collect()
                };
                let take = |rows: Vec<u32>| take_record_batch(&all, &UInt32Array::from(rows)).unwrap();
                let came: Vec<u32> = ids.iter().flat_map(|&id| own(id)).collect();
                if ask < 6 {
                    assert_eq!(block.rows(&ids, wish, false, &series).unwrap(), take(came), "seed {seed}");
                }
                let mut sorted = Vec::new();
                for &id in &ids {
                    let mut own = own(id);
                    own.sort_by_key(|&row| times[row as usize]);
                    sorted.extend(own);
                }
                assert_eq!(block.rows(&ids, wish, true, &series).unwrap(), take(sorted), "seed {seed}");
                let newest = |id: &u32| own(*id).into_iter().max_by_key(|&row| (times[row as usize], row));
                let mark = |id: &u32| newest(id).map(|row| (times[row as usize], 7));
                let mut found = vec![None; ids.len()];
                block.newer(&ids, wish, 7, &mut found);
                assert_eq!(found, ids.iter().map(mark).collect::<Vec<_>>(), "seed {seed}");
                // An older part changes nothing, also if its row has the same time.
                block.newer(&ids, wish, 3, &mut found);
                assert_eq!(found, ids.iter().map(mark).collect::<Vec<_>>(), "seed {seed}");
                let newest = ids.iter().filter_map(newest).collect();
                assert_eq!(block.last(&ids, wish, &series).unwrap(), take(newest), "seed {seed}");
            }
            let hour = |time: i64| time.div_euclid(7);
            for id in 0..5 {
                let stretches = block.stretches(id, 7);
                let rows = block.take(&stretches, &series).unwrap();
                assert_eq!(rows, block.rows(&[id], Wish::ALL, true, &series).unwrap());
                assert_eq!(rows.num_rows(), block.count(id));
                let times = rows.column(2).as_primitive::<arrow_array::types::TimestampMicrosecondType>().values();
                assert!(stretches.iter().all(|own| hour(times[own.rows.start]) == hour(times[own.rows.end - 1])));
                assert!(
                    stretches.windows(2).all(|two| hour(times[two[0].rows.start]) < hour(times[two[1].rows.start]))
                );
            }
            assert_eq!(block.newest_time(), times.iter().max().copied());
            let mut known: Vec<u32> = places.iter().map(|place| place.0).collect();
            known.sort_unstable();
            known.dedup();
            assert_eq!(block.ids(), known);
        }
    }
}
