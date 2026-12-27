//! The position of a series in the 64-bit placement space.
//!
//! * With co-location columns, the top 32 bits have one level per column, in declaration order. Each
//!   gets `32 / n` bits and the first takes the remainder. A level hashes its value alone, so equal
//!   values share the top bits, and with them every interval up to that size.
//! * The low 32 bits are the high bits of the hash of the whole key.
//! * Without co-location columns the position is the full 64-bit hash of the key.
//!
//! The hash is BLAKE2b with an 8-byte digest, read as big-endian. A value is encoded as a type tag
//! and its bytes: int64 big-endian (0x01), or UTF-8 behind a 4-byte big-endian length (0x02).
//! `conformance/placement/positions.json` pins it for every implementation.

use blake2::digest::consts::U8;
use blake2::{Blake2b, Digest};

use crate::{Component, Error, Result, SeriesKey, Span};

pub const CLUSTER_BITS: u32 = 32;
pub const KEY_BITS: u32 = 32;
/// One bit per level at most.
pub const MAX_LEVELS: usize = CLUSTER_BITS as usize;

type Hasher = Blake2b<U8>;

fn feed(hasher: &mut Hasher, value: &Component) {
    match value {
        Component::Int(value) => {
            hasher.update([0x01]);
            hasher.update(value.to_be_bytes());
        }
        Component::Str(value) => {
            hasher.update([0x02]);
            // Keys arrive in frames far below 4 GiB.
            hasher.update((value.len() as u32).to_be_bytes());
            hasher.update(value.as_bytes());
        }
    }
}

fn digest<'a>(values: impl IntoIterator<Item = &'a Component>) -> u64 {
    let mut hasher = Hasher::new();
    for value in values {
        feed(&mut hasher, value);
    }
    u64::from_be_bytes(hasher.finalize().into())
}

/// The bits of each level: equal parts, and the first one takes what is left over.
fn level_bits(levels: usize) -> impl Iterator<Item = u32> {
    let each = CLUSTER_BITS / levels.max(1) as u32;
    let first = CLUSTER_BITS - each * (levels as u32).saturating_sub(1);
    (0..levels).map(move |level| if level == 0 { first } else { each })
}

/// The position of a series from its co-location values and its key.
pub fn position_of<'a>(together: impl ExactSizeIterator<Item = &'a Component>, key: &SeriesKey) -> Result<u64> {
    let levels = together.len();
    if levels > MAX_LEVELS {
        return Err(Error::invalid(format!("at most {MAX_LEVELS} co-location columns")));
    }
    let own = digest(key.components());
    if levels == 0 {
        return Ok(own);
    }
    let mut prefix = 0u64;
    for (value, bits) in together.zip(level_bits(levels)) {
        prefix = (prefix << bits) | (digest([value]) >> (64 - bits));
    }
    Ok((prefix << KEY_BITS) | (own >> (64 - KEY_BITS)))
}

/// How a table places its series: which of its key columns keep series together.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Placement {
    width: usize,
    together: Box<[usize]>,
}

impl Placement {
    /// `keys` are the table's key columns, and `together` some of them, in order of importance.
    pub fn new(keys: &[&str], together: &[&str]) -> Result<Self> {
        let distinct = |names: &[&str]| (1..names.len()).all(|i| !names[..i].contains(&names[i]));
        if keys.is_empty() || !distinct(keys) || !distinct(together) {
            return Err(Error::invalid("a table needs key columns, each named once"));
        }
        let place = |name: &&str| {
            let found = keys.iter().position(|key| key == name);
            found.ok_or_else(|| Error::invalid(format!("{name} keeps series together, so it must be a key column")))
        };
        let together = together.iter().map(place).collect::<Result<Box<[_]>>>()?;
        if together.len() > MAX_LEVELS {
            return Err(Error::invalid(format!("at most {MAX_LEVELS} co-location columns")));
        }
        Ok(Self { width: keys.len(), together })
    }

    pub fn position(&self, key: &SeriesKey) -> Result<u64> {
        let values = key.components();
        if values.len() != self.width {
            return Err(Error::invalid(format!("{key} needs {} components", self.width)));
        }
        position_of(self.together.iter().map(|&column| &values[column]), key)
    }

    /// Where every series is whose key has these values, one for each column, with `None` for those
    /// that are not known. The whole key gives one position, and the first co-location columns a range.
    /// Without the first one, series can be anywhere.
    pub fn span(&self, known: &[Option<Component>]) -> Result<Span> {
        if known.len() != self.width {
            return Err(Error::invalid(format!("a key has {} components", self.width)));
        }
        if let Some(all) = known.iter().cloned().collect::<Option<Vec<_>>>() {
            let position = self.position(&SeriesKey::new(all)?)?;
            return Span::new(position, position);
        }
        let levels = self.together.iter().map_while(|&column| known[column].as_ref());
        let (mut prefix, mut free) = (0u64, u64::BITS);
        for (value, bits) in levels.zip(level_bits(self.together.len())) {
            free -= bits;
            prefix |= (digest([value]) >> (u64::BITS - bits)) << free;
        }
        let rest = if free == u64::BITS { u64::MAX } else { (1 << free) - 1 };
        Span::new(prefix, prefix | rest)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn co_located_series_share_the_high_bits() {
        let table = Placement::new(&["venue", "symbol"], &["venue"]).unwrap();
        let at =
            |venue: &str, symbol: i64| table.position(&SeriesKey::new([venue.into(), symbol.into()]).unwrap()).unwrap();
        assert_eq!(at("NYSE", 1) >> 32, at("NYSE", 2) >> 32);
        assert_ne!(at("NYSE", 1), at("NYSE", 2));
        assert_ne!(at("NYSE", 1) >> 32, at("LSE", 1) >> 32);
    }

    #[test]
    fn a_part_of_the_key_gives_a_range() {
        let table = Placement::new(&["id", "venue", "sector", "tier"], &["venue", "sector", "tier"]).unwrap();
        let (id, venue, sector, tier): (Component, Component, Component, Component) =
            (7.into(), "NYSE".into(), "tech".into(), 2.into());
        let key = SeriesKey::new([id.clone(), venue.clone(), sector.clone(), tier.clone()]).unwrap();
        let position = table.position(&key).unwrap();
        let bits = |known: [Option<&Component>; 4]| {
            let span = table.span(&known.map(|value| value.cloned())).unwrap();
            assert!(span.contains(position));
            u64::BITS - (span.last() - span.first()).leading_zeros()
        };
        assert_eq!(bits([Some(&id), Some(&venue), Some(&sector), Some(&tier)]), 0);
        assert_eq!(bits([None, Some(&venue), Some(&sector), Some(&tier)]), 32);
        assert_eq!(bits([None, Some(&venue), Some(&sector), None]), 42);
        assert_eq!(bits([Some(&id), Some(&venue), None, Some(&tier)]), 52);
        assert_eq!(bits([Some(&id), None, Some(&sector), Some(&tier)]), 64);
        assert!(table.span(&[None]).is_err());
    }

    #[test]
    fn declarations_are_checked() {
        assert!(Placement::new(&["symbol"], &["venue"]).is_err());
        assert!(Placement::new(&[], &[]).is_err());
        assert!(Placement::new(&["a", "a"], &[]).is_err());
        assert!(Placement::new(&["a", "b"], &["b", "b"]).is_err());
        assert!(Placement::new(&["a", "b"], &[]).unwrap().position(&1.into()).is_err());
    }
}
