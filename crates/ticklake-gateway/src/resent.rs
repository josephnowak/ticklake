//! Requests that come again.
//!
//! A client sends its points again when it gets an error, or no answer in time. By then some of them may be in the table,
//! or in the buffer of the producer, which goes on to send them. So a feed remembers the points of a request until the client
//! has been told that it worked, and a point that comes again is counted and not written.

use std::collections::{HashMap, HashSet, VecDeque};
use std::hash::{BuildHasher, Hash, RandomState};
use std::time::Duration;

use tokio::time::Instant;

use crate::line::{Point, Value};

/// Clients try again for about so long.
const REMEMBER: Duration = Duration::from_secs(600);
/// So many bodies that worked are known.
const MOST_BODIES: usize = 100_000;

pub(crate) type Id = (u64, u64);

/// Gives things a number of 128 bits. Its keys are random, so nobody can make two points meet.
#[derive(Debug, Default)]
pub(crate) struct Naming(RandomState, RandomState);

impl Naming {
    pub(crate) fn id(&self, of: &impl Hash) -> Id {
        (self.0.hash_one(of), self.1.hash_one(of))
    }

    pub(crate) fn point(&self, point: &Point) -> Id {
        // A number is its text, and the kind tells `1` from `1i`.
        let field = |(name, value): (&String, &Value)| match value {
            Value::Float(_, text) => (name.clone(), 0, text.clone()),
            Value::Int(number) => (name.clone(), 1, number.to_string()),
            Value::Bool(value) => (name.clone(), 2, value.to_string()),
            Value::Text(text) => (name.clone(), 3, text.clone()),
        };
        let fields: Vec<_> = point.fields.iter().map(field).collect();
        self.id(&(&point.tags, fields, point.time))
    }
}

/// Points of requests that have not been confirmed, and how often each was taken in.
#[derive(Debug, Default)]
pub(crate) struct Owed {
    points: HashMap<Id, (usize, Instant)>,
}

impl Owed {
    /// Take note of points that were taken in.
    pub(crate) fn add(&mut self, points: &[Id]) {
        let now = Instant::now();
        for point in points {
            let held = self.points.entry(*point).or_insert((0, now));
            *held = (held.0 + 1, now);
        }
    }

    /// Whether this point was taken in before. Each time that it was counts once.
    pub(crate) fn take(&mut self, point: Id) -> bool {
        let Some(held) = self.points.get_mut(&point) else { return false };
        held.0 -= 1;
        if held.0 == 0 {
            self.points.remove(&point);
        }
        true
    }

    /// Forget points: their client knows.
    pub(crate) fn settle(&mut self, points: &[Id]) {
        for point in points {
            self.take(*point);
        }
    }

    pub(crate) fn expire(&mut self) {
        self.points.retain(|_, (_, since)| since.elapsed() < REMEMBER);
    }
}

/// Whole bodies that worked. The answer may have been lost, and then they come again.
#[derive(Debug, Default)]
pub(crate) struct Done {
    known: HashSet<Id>,
    order: VecDeque<(Instant, Id)>,
}

impl Done {
    pub(crate) fn add(&mut self, body: Id) {
        if self.known.insert(body) {
            self.order.push_back((Instant::now(), body));
        }
    }

    pub(crate) fn has(&mut self, body: Id) -> bool {
        while let Some((since, oldest)) = self.order.front()
            && (since.elapsed() >= REMEMBER || self.order.len() > MOST_BODIES)
        {
            self.known.remove(oldest);
            self.order.pop_front();
        }
        self.known.contains(&body)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn points_count_as_often_as_they_came() {
        let mut owed = Owed::default();
        owed.add(&[(1, 1), (1, 1), (2, 2)]);
        assert!(owed.take((1, 1)) && owed.take((1, 1)) && !owed.take((1, 1)));
        owed.settle(&[(2, 2), (3, 3)]);
        assert!(!owed.take((2, 2)));
        owed.add(&[(4, 4)]);
        tokio::time::advance(REMEMBER).await;
        owed.expire();
        assert!(!owed.take((4, 4)));

        let mut done = Done::default();
        done.add((5, 5));
        assert!(done.has((5, 5)) && !done.has((6, 6)));
        tokio::time::advance(REMEMBER).await;
        assert!(!done.has((5, 5)));
    }
}
