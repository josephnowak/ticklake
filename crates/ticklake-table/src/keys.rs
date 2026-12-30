//! Numbers for series.
//!
//! Live rows come in with their keys in no order, and almost all of these keys were there before. So whoever works with
//! them gives each series a small number once. After that a row costs one look into a hash table, without a key being built,
//! and everything that is known of a series is in vectors by its number.
//!
//! This is done to every row, often twice, so it must be fast. Each part of a key becomes one word of 64 bits: a number is
//! itself, a text of up to 7 bytes is its bytes and its length, and a longer one gets a number of its own. Only words are
//! hashed and compared, and those of all series are in one vector.

use std::collections::HashMap;
use std::hash::BuildHasher;

use arrow_array::cast::AsArray;
use arrow_array::types::{Date32Type, Int32Type, Int64Type};
use arrow_array::{Array, ArrayRef, Date32Array, Int32Array, Int64Array, RecordBatch, StringArray};
use hashbrown::{DefaultHashBuilder, HashTable};
use ticklake_core::{Component, Error, Placement, Result, SeriesKey};

use crate::spec::missing;

/// A column of the identity, or of partitions.
enum Column<'a> {
    Long(&'a Int64Array),
    Int(&'a Int32Array),
    Date(&'a Date32Array),
    Text(&'a StringArray),
}

impl<'a> Column<'a> {
    fn of(rows: &'a RecordBatch, name: &str) -> Result<Self> {
        let column = rows.column_by_name(name).ok_or_else(|| missing(name))?;
        if column.null_count() > 0 {
            return Err(Error::invalid(format!("{name} is null: it is part of the identity")));
        }
        match Self::of_array(column) {
            Some(Self::Date(_)) | None => {
                Err(Error::invalid(format!("{name} is {}: keys are integers or text", column.data_type())))
            }
            Some(column) => Ok(column),
        }
    }

    fn of_array(column: &'a ArrayRef) -> Option<Self> {
        let long = column.as_primitive_opt::<Int64Type>().map(Self::Long);
        long.or_else(|| column.as_primitive_opt::<Int32Type>().map(Self::Int))
            .or_else(|| column.as_primitive_opt::<Date32Type>().map(Self::Date))
            .or_else(|| column.as_string_opt::<i32>().map(Self::Text))
    }

    /// Put the words of all rows into every `width`th place. `long` gives those of long texts. `None` if it does not know one.
    fn words(&self, mut long: impl FnMut(&[u8]) -> Option<u64>, to: &mut [u64], width: usize) -> Option<()> {
        let places = to.chunks_mut(width).map(|row| &mut row[0]);
        match self {
            Self::Long(column) => places.zip(column.values()).for_each(|(word, value)| *word = *value as u64),
            Self::Int(column) => places.zip(column.values()).for_each(|(word, value)| *word = i64::from(*value) as u64),
            Self::Date(column) => {
                places.zip(column.values()).for_each(|(word, value)| *word = i64::from(*value) as u64)
            }
            Self::Text(column) => {
                let (data, offsets) = (column.values().as_slice(), column.value_offsets());
                let (mut last, mut code) = (0..0, None);
                for (word, ends) in places.zip(offsets.windows(2)) {
                    let (start, end) = (ends[0] as usize, ends[1] as usize);
                    if end - start <= SHORT {
                        *word = short(data, start, end - start);
                        continue;
                    }
                    // Rows of one text often come together.
                    let known = code.filter(|_| data[last.clone()] == data[start..end]);
                    *word = match known {
                        Some(word) => word,
                        None => long(&data[start..end])?,
                    };
                    (last, code) = (start..end, Some(*word));
                }
            }
        }
        Some(())
    }

    fn part(&self, row: usize) -> Component {
        match self {
            Self::Long(column) => column.values()[row].into(),
            Self::Int(column) => i64::from(column.values()[row]).into(),
            Self::Date(column) => i64::from(column.values()[row]).into(),
            Self::Text(column) => column.value(row).into(),
        }
    }
}

/// A text of so many bytes is a word by itself.
const SHORT: usize = 7;
/// Where the length of a short text is, or that it is a long one.
const LENGTH: u32 = 56;

/// The word of a short text in `data`.
fn short(data: &[u8], start: usize, length: usize) -> u64 {
    let bytes = match data[start..].first_chunk::<8>() {
        Some(bytes) => u64::from_le_bytes(*bytes) & ((1 << (8 * length)) - 1),
        None => data[start..start + length].iter().rev().fold(0, |word, &byte| word << 8 | u64::from(byte)),
    };
    bytes | (length as u64) << LENGTH
}

/// The words of long texts.
#[derive(Debug, Default)]
struct Texts(HashMap<Box<[u8]>, u64, DefaultHashBuilder>);

impl Texts {
    fn number(&mut self, text: &[u8]) -> u64 {
        if let Some(&word) = self.0.get(text) {
            return word;
        }
        let word = 0xFF << LENGTH | self.0.len() as u64;
        self.0.insert(text.into(), word);
        word
    }

    /// The word of a part of a key, if any series can have it.
    fn find(&self, part: &Component) -> Option<u64> {
        match part {
            Component::Int(value) => Some(*value as u64),
            Component::Str(text) if text.len() <= SHORT => Some(short(text.as_bytes(), 0, text.len())),
            Component::Str(text) => self.0.get(text.as_bytes()).copied(),
        }
    }
}

/// The series of some rows.
#[derive(Clone, Debug, Default)]
pub struct Numbered {
    /// Of each row.
    pub ids: Vec<u32>,
    /// Each one once, in the order in which they come.
    pub distinct: Vec<u32>,
}

/// Numbers for the different rows of some columns.
#[derive(Debug)]
struct Words {
    texts: Texts,
    seed: u64,
    table: HashTable<u32>,
    hashes: Vec<u64>,
    /// Those of one series after another.
    words: Vec<u64>,
    /// The last batch that each series was in, to see which ones are new in the next.
    batch: Vec<u64>,
    batches: u64,
}

impl Default for Words {
    fn default() -> Self {
        Self {
            texts: Texts::default(),
            seed: DefaultHashBuilder::default().hash_one(0),
            table: HashTable::new(),
            hashes: Vec::new(),
            words: Vec::new(),
            batch: Vec::new(),
            batches: 0,
        }
    }
}

impl Words {
    /// The number of each row, and which rows are the first ones of new numbers.
    fn number(&mut self, columns: &[Column<'_>], rows: usize) -> Result<(Numbered, Vec<usize>)> {
        if rows == 0 {
            return Ok(Default::default());
        }
        self.batches += 1;
        let width = columns.len();
        let mut words = vec![0; rows * width];
        for (at, column) in columns.iter().enumerate() {
            let texts = &mut self.texts;
            let _ = column.words(|text| Some(texts.number(text)), &mut words[at..], width);
        }
        // The compiler knows the width of the usual ones.
        match width {
            1 => self.number_words::<1>(width, &words),
            2 => self.number_words::<2>(width, &words),
            3 => self.number_words::<3>(width, &words),
            _ => self.number_words::<0>(width, &words),
        }
    }

    /// `WIDTH` is the number of columns, or 0 if there are more.
    fn number_words<const WIDTH: usize>(&mut self, width: usize, words: &[u64]) -> Result<(Numbered, Vec<usize>)> {
        let width = if WIDTH == 0 { width } else { WIDTH };
        let mut found = Numbered { ids: Vec::with_capacity(words.len() / width), distinct: Vec::new() };
        let mut new = Vec::new();
        let mut last: Option<(&[u64], u32)> = None;
        for (row, own) in words.chunks_exact(width).enumerate() {
            // Rows of one series often come together.
            if let Some((words, id)) = last
                && is_same(words, own)
            {
                found.ids.push(id);
                continue;
            }
            let hash = hash(self.seed, own);
            let known = |&id: &u32| is_same(&self.words[id as usize * width..][..width], own);
            let id = match self.table.find(hash, known) {
                Some(&id) => id,
                None => {
                    new.push(row);
                    self.add(own, hash)?
                }
            };
            if self.batch[id as usize] != self.batches {
                self.batch[id as usize] = self.batches;
                found.distinct.push(id);
            }
            found.ids.push(id);
            last = Some((own, id));
        }
        Ok((found, new))
    }

    /// The number of each row, if all of them were seen before.
    fn find(&self, columns: &[Column<'_>], rows: usize) -> Option<Numbered> {
        if rows == 0 {
            return Some(Numbered::default());
        }
        let width = columns.len();
        let mut words = vec![0; rows * width];
        for (at, column) in columns.iter().enumerate() {
            column.words(|text| self.texts.0.get(text).copied(), &mut words[at..], width)?;
        }
        match width {
            1 => self.find_words::<1>(width, &words),
            2 => self.find_words::<2>(width, &words),
            3 => self.find_words::<3>(width, &words),
            _ => self.find_words::<0>(width, &words),
        }
    }

    fn find_words<const WIDTH: usize>(&self, width: usize, words: &[u64]) -> Option<Numbered> {
        let width = if WIDTH == 0 { width } else { WIDTH };
        let mut found = Numbered { ids: Vec::with_capacity(words.len() / width), distinct: Vec::new() };
        // A bit for each series. Others may look at the same time, so it cannot be kept.
        let mut seen = vec![0_u64; self.hashes.len().div_ceil(64)];
        let mut last: Option<(&[u64], u32)> = None;
        for own in words.chunks_exact(width) {
            if let Some((words, id)) = last
                && is_same(words, own)
            {
                found.ids.push(id);
                continue;
            }
            let known = |&id: &u32| is_same(&self.words[id as usize * width..][..width], own);
            let id = *self.table.find(hash(self.seed, own), known)?;
            let (place, bit) = (id as usize / 64, 1 << (id % 64));
            if seen[place] & bit == 0 {
                seen[place] |= bit;
                found.distinct.push(id);
            }
            found.ids.push(id);
            last = Some((own, id));
        }
        Some(found)
    }

    #[cold]
    fn add(&mut self, words: &[u64], hash: u64) -> Result<u32> {
        let id = u32::try_from(self.hashes.len()).map_err(|_| Error::invalid("too many series"))?;
        self.hashes.push(hash);
        self.words.extend(words);
        self.batch.push(0);
        let hashes = &self.hashes;
        self.table.insert_unique(hash, id, |&id| hashes[id as usize]);
        Ok(id)
    }
}

/// The series that were seen, each with its number.
#[derive(Debug)]
pub struct KeyIndex {
    identity: Vec<String>,
    placement: Placement,
    words: Words,
    series: Vec<SeriesKey>,
    places: Vec<u64>,
}

impl KeyIndex {
    pub fn new(identity: &[&str], placement: Placement) -> Self {
        Self {
            identity: identity.iter().map(|&name| name.to_owned()).collect(),
            placement,
            words: Words::default(),
            series: Vec::new(),
            places: Vec::new(),
        }
    }

    pub fn len(&self) -> usize {
        self.series.len()
    }

    pub fn is_empty(&self) -> bool {
        self.series.is_empty()
    }

    pub fn series(&self, id: u32) -> &SeriesKey {
        &self.series[id as usize]
    }

    /// Where a series is placed among the nodes.
    pub fn place(&self, id: u32) -> u64 {
        self.places[id as usize]
    }

    /// The number of a series, if it was seen.
    pub fn find(&self, series: &[Component]) -> Option<u32> {
        let words = series.iter().map(|part| self.words.texts.find(part)).collect::<Option<Vec<_>>>()?;
        // A number and a text can have the same word.
        let is = |id: &u32| *self.series[*id as usize].components() == *series;
        self.words.table.find(hash(self.words.seed, &words), is).copied()
    }

    /// Whether `number` can take these rows.
    pub fn check(identity: &[&str], rows: &RecordBatch) -> Result<()> {
        identity.iter().try_for_each(|name| Column::of(rows, name).map(|_| ()))
    }

    /// The numbers of the series of all rows, if none is new. Many can ask at the same time.
    pub fn number_known(&self, rows: &RecordBatch) -> Result<Option<Numbered>> {
        let columns = self.identity.iter().map(|name| Column::of(rows, name)).collect::<Result<Vec<_>>>()?;
        Ok(self.words.find(&columns, rows.num_rows()))
    }

    /// The numbers of the series of all rows. New ones get the next number.
    pub fn number(&mut self, rows: &RecordBatch) -> Result<Numbered> {
        let columns = self.identity.iter().map(|name| Column::of(rows, name)).collect::<Result<Vec<_>>>()?;
        let (found, new) = self.words.number(&columns, rows.num_rows())?;
        for row in new {
            let series = SeriesKey::new(columns.iter().map(|column| column.part(row)).collect::<Vec<_>>())?;
            self.places.push(self.placement.position(&series)?);
            self.series.push(series);
        }
        Ok(found)
    }

    /// All series, in the order of their numbers.
    pub(crate) fn into_series(self) -> Vec<SeriesKey> {
        self.series
    }
}

/// Which rows of some columns are equal. `None` if there are nulls, or values that are neither numbers nor text.
pub(crate) fn number_rows(columns: &[ArrayRef]) -> Option<Numbered> {
    let rows = columns.first()?.len();
    let some = columns.iter().map(|column| Column::of_array(column).filter(|_| column.null_count() == 0));
    Some(Words::default().number(&some.collect::<Option<Vec<_>>>()?, rows).ok()?.0)
}

#[inline]
fn is_same(a: &[u64], b: &[u64]) -> bool {
    a.iter().zip(b).all(|(a, b)| a == b)
}

#[inline]
fn hash(seed: u64, words: &[u64]) -> u64 {
    words.iter().fold(seed, |state, word| {
        let wide = u128::from(state ^ word) * 0x9E37_79B9_7F4A_7C15_u128;
        // Both halves: the lower one alone never sees the upper bits.
        (wide as u64) ^ (wide >> 64) as u64
    })
}

/// The rows of each series in a batch, so that those of one are found without a look at the others.
#[derive(Debug)]
pub struct ByKey {
    /// In the order of their numbers, with the place of the first row of each.
    series: Vec<(u32, u32)>,
    rows: Vec<u32>,
}

impl ByKey {
    pub fn new(ids: &[u32]) -> Self {
        let most = ids.iter().max().map_or(0, |&id| id as usize + 1);
        let mut series: Vec<(u32, u32)> = Vec::new();
        let mut rows;
        if most <= 4 * ids.len() {
            // Count, and then every row knows its place.
            let mut next = vec![0u32; most];
            ids.iter().for_each(|&id| next[id as usize] += 1);
            let mut start = 0;
            for (id, next) in next.iter_mut().enumerate().filter(|(_, count)| **count > 0) {
                series.push((id as u32, start));
                start += std::mem::replace(next, start);
            }
            rows = vec![0; ids.len()];
            for (row, &id) in ids.iter().enumerate() {
                rows[next[id as usize] as usize] = row as u32;
                next[id as usize] += 1;
            }
        } else {
            rows = (0..ids.len() as u32).collect();
            rows.sort_by_key(|&row| ids[row as usize]);
            for (at, &row) in rows.iter().enumerate() {
                let id = ids[row as usize];
                if series.last().is_none_or(|(last, _)| *last != id) {
                    series.push((id, at as u32));
                }
            }
        }
        Self { series, rows }
    }

    /// The rows of a series, in the order in which they came.
    pub fn rows(&self, id: u32) -> &[u32] {
        let Ok(at) = self.series.binary_search_by_key(&id, |(id, _)| *id) else { return &[] };
        let end = self.series.get(at + 1).map_or(self.rows.len(), |(_, next)| *next as usize);
        &self.rows[self.series[at].1 as usize..end]
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow_array::ArrayRef;
    use ticklake_core::Rng;

    use super::*;

    #[test]
    fn numbers_stand_for_series() {
        let placement = Placement::new(&["name", "id"], &["name"]).unwrap();
        let mut index = KeyIndex::new(&["name", "id"], placement.clone());
        let rng = &mut Rng::new(1);
        let mut known = HashMap::<u32, (String, i64)>::new();
        // Of 0 to 11 bytes, some of them with a zero at the end.
        let text = |n: u64| format!("{}{}", &"abcdefghijk"[..n as usize / 2], if n % 2 == 0 { "" } else { "\0" });
        for _ in 0..50 {
            let keys: Vec<(String, i64)> =
                (0..rng.below(200)).map(|_| (text(rng.below(24)), rng.below(40) as i64 - 9)).collect();
            let columns: [(&str, ArrayRef); 2] = [
                ("id", Arc::new(Int64Array::from_iter_values(keys.iter().map(|key| key.1)))),
                ("name", Arc::new(StringArray::from_iter_values(keys.iter().map(|key| &key.0)))),
            ];
            let rows = RecordBatch::try_from_iter(columns).unwrap();
            let (before, count) = (index.number_known(&rows).unwrap(), index.len());
            let found = index.number(&rows).unwrap();
            assert_eq!(before.is_some(), index.len() == count, "it says when a series is new");
            for known in before.into_iter().chain(index.number_known(&rows).unwrap()) {
                assert_eq!((known.ids, known.distinct), (found.ids.clone(), found.distinct.clone()));
            }
            let mut first = Vec::new();
            for (id, key) in found.ids.iter().zip(&keys) {
                assert_eq!(known.entry(*id).or_insert_with(|| key.clone()), key);
                if !first.contains(id) {
                    first.push(*id);
                }
                let parts = [key.0.as_str().into(), key.1.into()];
                assert_eq!((index.find(&parts), index.series(*id).components()), (Some(*id), parts.as_slice()));
                assert_eq!(index.place(*id), placement.position(index.series(*id)).unwrap());
            }
            assert_eq!(found.distinct, first);
            let by_key = ByKey::new(&found.ids);
            for id in 0..index.len() as u32 + 1 {
                let wanted: Vec<u32> = (0..keys.len() as u32).filter(|row| found.ids[*row as usize] == id).collect();
                assert_eq!(by_key.rows(id), wanted);
            }
        }
        assert_eq!(known.len(), index.len());
        assert_eq!(index.find(&["n1".into(), 99.into()]), None);
    }
}
