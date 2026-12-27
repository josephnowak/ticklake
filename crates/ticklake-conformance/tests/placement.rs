use serde::Deserialize;
use ticklake_conformance::placement_vectors;
use ticklake_core::{Component, IntervalMap, SeriesKey, position_of};

#[derive(Deserialize)]
struct Position {
    cluster: Vec<Component>,
    key: Vec<Component>,
    position: String,
}

#[derive(Deserialize)]
struct Lookup {
    position: String,
    start: String,
    end: String,
    node_id: String,
    epoch: u64,
}

#[test]
fn positions_and_lookups_match_the_reference() {
    let vectors = placement_vectors();
    let positions: Vec<Position> = serde_json::from_value(vectors["positions"].clone()).unwrap();
    assert!(positions.len() > 30);
    for vector in positions {
        let key = SeriesKey::new(vector.key).unwrap();
        let position = position_of(vector.cluster.iter(), &key).unwrap();
        assert_eq!(position.to_string(), vector.position, "{:?} {key}", vector.cluster);
    }
    let map: IntervalMap = serde_json::from_value(vectors["map"].clone()).unwrap();
    assert_eq!(serde_json::to_value(&map).unwrap(), vectors["map"]);
    let lookups: Vec<Lookup> = serde_json::from_value(vectors["lookups"].clone()).unwrap();
    assert!(!lookups.is_empty());
    for wanted in lookups {
        let found = map.lookup(wanted.position.parse().unwrap());
        let end = u128::from(found.span.last()) + 1;
        assert_eq!(
            (found.span.first().to_string(), end.to_string(), &**found.node, found.epoch),
            (wanted.start, wanted.end, wanted.node_id.as_str(), wanted.epoch)
        );
    }
}
