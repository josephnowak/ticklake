//! The scheduler's interval map: which node owns each part of the position space.
//!
//! The map stores only where each interval starts. An interval ends where the next one starts, so a
//! map cannot have a gap or an overlap. Every change raises epochs, so that a node can tell a stale
//! claim from a current one: a split gives both halves the epoch + 1, a merge the higher of both + 1,
//! and a move the epoch + 1.

use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::{Error, Result};

pub type NodeId = Arc<str>;
pub const MAX_INITIAL_BITS: u32 = 20;
const FORMAT_VERSION: u32 = 1;
const SPACE: u128 = 1 << 64;

/// Positions from `first` to `last`, both included, so that the whole space fits in `u64`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Span {
    first: u64,
    last: u64,
}

impl Span {
    pub const ALL: Self = Self { first: 0, last: u64::MAX };

    pub fn new(first: u64, last: u64) -> Result<Self> {
        if first > last {
            return Err(Error::invalid(format!("invalid span {first}..={last}")));
        }
        Ok(Self { first, last })
    }

    pub fn first(self) -> u64 {
        self.first
    }

    pub fn last(self) -> u64 {
        self.last
    }

    pub fn contains(self, position: u64) -> bool {
        (self.first..=self.last).contains(&position)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Piece {
    start: u64,
    node: NodeId,
    epoch: u64,
}

/// One interval of the map, as a lookup returns it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Interval<'a> {
    pub span: Span,
    pub node: &'a NodeId,
    pub epoch: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "MapDoc", into = "MapDoc")]
pub struct IntervalMap {
    /// Never empty; the first starts at 0, and the starts go up.
    pieces: Vec<Piece>,
}

impl IntervalMap {
    /// `2^bits` equal intervals at epoch 1, dealt to `nodes` in turn.
    pub fn initial(bits: u32, nodes: &[NodeId]) -> Result<Self> {
        if bits > MAX_INITIAL_BITS {
            return Err(Error::invalid(format!("at most {MAX_INITIAL_BITS} initial bits")));
        }
        if nodes.is_empty() || nodes.iter().any(|node| node.is_empty()) {
            return Err(Error::invalid("an interval map needs nodes with names"));
        }
        let start = |index: usize| ((index as u128) << (64 - bits)) as u64;
        let pieces = (0..1usize << bits)
            .map(|i| Piece { start: start(i), node: nodes[i % nodes.len()].clone(), epoch: 1 })
            .collect();
        Ok(Self { pieces })
    }

    pub fn intervals(&self) -> impl ExactSizeIterator<Item = Interval<'_>> {
        (0..self.pieces.len()).map(|index| self.at(index))
    }

    pub fn lookup(&self, position: u64) -> Interval<'_> {
        self.at(self.index(position))
    }

    pub fn owns(&self, node: &str) -> bool {
        self.pieces.iter().any(|piece| &*piece.node == node)
    }

    /// Split the interval that holds `at`, so that one starts there. Nothing changes when one does.
    pub fn split(&mut self, at: u64) {
        let index = self.index(at);
        let piece = &mut self.pieces[index];
        if piece.start == at {
            return;
        }
        piece.epoch += 1;
        let right = Piece { start: at, ..piece.clone() };
        self.pieces.insert(index + 1, right);
    }

    /// Join the interval that starts at `start` with the next one, of the same node.
    pub fn merge(&mut self, start: u64) -> Result<()> {
        let index = self.index(start);
        let left = &self.pieces[index];
        if left.start != start {
            return Err(Error::invalid(format!("no interval starts at {start}")));
        }
        let Some(right) = self.pieces.get(index + 1).filter(|right| right.node == left.node) else {
            return Err(Error::invalid("only neighbours on the same node merge"));
        };
        let epoch = left.epoch.max(right.epoch) + 1;
        self.pieces.remove(index + 1);
        self.pieces[index].epoch = epoch;
        Ok(())
    }

    /// Give a span to `node`, splitting the intervals at its ends when they cross it.
    pub fn assign(&mut self, span: Span, node: &NodeId) -> Result<()> {
        if node.is_empty() {
            return Err(Error::invalid("an interval needs a node"));
        }
        self.split(span.first);
        if let Some(after) = span.last.checked_add(1) {
            self.split(after);
        }
        let (from, to) = (self.index(span.first), self.index(span.last));
        for piece in &mut self.pieces[from..=to] {
            piece.node = node.clone();
            piece.epoch += 1;
        }
        Ok(())
    }

    fn index(&self, position: u64) -> usize {
        self.pieces.partition_point(|piece| piece.start <= position) - 1
    }

    fn at(&self, index: usize) -> Interval<'_> {
        let piece = &self.pieces[index];
        let last = self.pieces.get(index + 1).map_or(u64::MAX, |next| next.start - 1);
        Interval { span: Span { first: piece.start, last }, node: &piece.node, epoch: piece.epoch }
    }
}

/// The stored form. Bounds are decimal strings, because JavaScript cannot hold every `u64`, and
/// `end` is exclusive.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct MapDoc {
    format_version: u32,
    intervals: Vec<IntervalDoc>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct IntervalDoc {
    start: String,
    end: String,
    node_id: NodeId,
    epoch: u64,
}

impl From<IntervalMap> for MapDoc {
    fn from(map: IntervalMap) -> Self {
        let intervals = map
            .intervals()
            .map(|interval| IntervalDoc {
                start: interval.span.first.to_string(),
                end: (u128::from(interval.span.last) + 1).to_string(),
                node_id: interval.node.clone(),
                epoch: interval.epoch,
            })
            .collect();
        Self { format_version: FORMAT_VERSION, intervals }
    }
}

impl TryFrom<MapDoc> for IntervalMap {
    type Error = Error;

    fn try_from(doc: MapDoc) -> Result<Self> {
        if doc.format_version != FORMAT_VERSION {
            return Err(Error::invalid("unknown format of an interval map"));
        }
        let mut pieces = Vec::with_capacity(doc.intervals.len());
        let mut expected = 0u128;
        for item in doc.intervals {
            let (start, end) = (bound(&item.start)?, bound(&item.end)?);
            if start != expected || end <= start || item.epoch == 0 || item.node_id.is_empty() {
                return Err(Error::invalid(format!("invalid interval at {start}")));
            }
            pieces.push(Piece { start: start as u64, node: item.node_id, epoch: item.epoch });
            expected = end;
        }
        if expected != SPACE {
            return Err(Error::invalid("intervals must cover the whole space"));
        }
        Ok(Self { pieces })
    }
}

/// The canonical form only: "+1" and "01" would give the same map other bytes.
fn bound(text: &str) -> Result<u128> {
    let value = text.parse::<u128>().ok().filter(|value| *value <= SPACE && value.to_string() == text);
    value.ok_or_else(|| Error::invalid(format!("invalid bound {text:?}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Rng;

    fn nodes(count: usize) -> Vec<NodeId> {
        (0..count).map(|i| format!("n{i}").into()).collect()
    }

    #[test]
    fn initial_deals_equal_intervals() {
        let map = IntervalMap::initial(2, &nodes(3)).unwrap();
        let owners: Vec<_> = map.intervals().map(|i| i.node.to_string()).collect();
        assert_eq!(owners, ["n0", "n1", "n2", "n0"]);
        assert_eq!(map.lookup(u64::MAX).span, Span::new(3 << 62, u64::MAX).unwrap());
        assert_eq!(IntervalMap::initial(0, &nodes(1)).unwrap().lookup(5).span, Span::ALL);
        assert!(IntervalMap::initial(21, &nodes(1)).is_err());
        assert!(IntervalMap::initial(1, &[]).is_err());
    }

    #[test]
    fn epochs_go_up() {
        let map = &mut IntervalMap::initial(1, &nodes(2)).unwrap();
        map.split(100);
        assert_eq!((map.lookup(99).epoch, map.lookup(100).epoch), (2, 2));
        map.split(100);
        assert_eq!((map.intervals().len(), map.lookup(100).epoch), (3, 2));
        map.merge(0).unwrap();
        assert_eq!((map.intervals().len(), map.lookup(0).epoch), (2, 3));
        assert!(map.merge(0).is_err(), "another node");
        assert!(map.merge(7).is_err(), "nothing starts there");
        assert!(map.merge(1 << 63).is_err(), "no neighbour");
    }

    /// Random changes against a model that remembers the owner of some positions.
    #[test]
    fn changes_agree_with_a_model() {
        let names = nodes(4);
        for seed in 0..200 {
            let rng = &mut Rng::new(seed);
            let mut map = IntervalMap::initial(3, &names).unwrap();
            let probes: Vec<u64> = (0..64).map(|_| rng.next_u64()).chain([0, u64::MAX]).collect();
            let mut owners: Vec<NodeId> = probes.iter().map(|p| map.lookup(*p).node.clone()).collect();
            for _ in 0..40 {
                let (a, b) = (probes[rng.below(66) as usize], probes[rng.below(66) as usize]);
                match rng.below(3) {
                    0 => map.split(a),
                    1 => drop(map.merge(map.lookup(a).span.first())),
                    _ => {
                        let span = Span::new(a.min(b), a.max(b)).unwrap();
                        let node = &names[rng.below(4) as usize];
                        let before: Vec<u64> = probes.iter().map(|p| map.lookup(*p).epoch).collect();
                        map.assign(span, node).unwrap();
                        for (i, probe) in probes.iter().enumerate().filter(|(_, p)| span.contains(**p)) {
                            owners[i] = node.clone();
                            assert!(map.lookup(*probe).epoch > before[i]);
                        }
                    }
                }
                for (probe, owner) in probes.iter().zip(&owners) {
                    assert_eq!(map.lookup(*probe).node, owner, "seed {seed}");
                }
                assert!(map.pieces.is_sorted_by(|a, b| a.start < b.start) && map.pieces[0].start == 0);
            }
            let text = serde_json::to_string(&map).unwrap();
            assert_eq!(serde_json::from_str::<IntervalMap>(&text).unwrap(), map);
        }
    }

    #[test]
    fn bad_documents_are_refused() {
        let doc = |body: &str| format!(r#"{{"format_version":1,"intervals":[{body}]}}"#);
        let one = |start: &str, end: &str| format!(r#"{{"start":"{start}","end":"{end}","node_id":"a","epoch":1}}"#);
        let all = "18446744073709551616";
        assert!(serde_json::from_str::<IntervalMap>(&doc(&one("0", all))).is_ok());
        for bad in [
            String::new(),
            one("0", "5"),
            one("1", all),
            one("00", all),
            one("0", "18446744073709551617"),
            format!("{},{}", one("0", "5"), one("6", all)),
            format!("{},{}", one("0", "5"), one("4", all)),
            one("0", all).replace("\"epoch\":1", "\"epoch\":0"),
            one("0", all).replace("\"a\"", "\"\""),
            one("0", all).replace("\"epoch\"", "\"x\":1,\"epoch\""),
        ] {
            assert!(serde_json::from_str::<IntervalMap>(&doc(&bad)).is_err(), "{bad}");
        }
    }
}
