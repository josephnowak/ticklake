use std::fmt;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::{Error, Result};

/// One component of a key.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Component {
    Int(i64),
    Str(Box<str>),
}

impl From<i64> for Component {
    fn from(value: i64) -> Self {
        Self::Int(value)
    }
}

impl From<i32> for Component {
    fn from(value: i32) -> Self {
        Self::Int(value.into())
    }
}

impl From<String> for Component {
    fn from(value: String) -> Self {
        Self::Str(value.into())
    }
}

impl From<&str> for Component {
    fn from(value: &str) -> Self {
        Self::Str(value.into())
    }
}

/// The identity of a series: the values of the table's key columns, in order. It is the whole
/// identity. A table that keeps related series together names some of these same columns
/// (`Placement`), so the key alone always tells which node owns a series.
///
/// In JSON a key of one component is that component, and a longer one is an array.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SeriesKey(Box<[Component]>);

impl SeriesKey {
    pub fn new(components: impl Into<Box<[Component]>>) -> Result<Self> {
        let components = components.into();
        if components.is_empty() {
            return Err(Error::invalid("a key needs at least one component"));
        }
        Ok(Self(components))
    }

    pub fn components(&self) -> &[Component] {
        &self.0
    }
}

impl<T: Into<Component>> From<T> for SeriesKey {
    fn from(value: T) -> Self {
        Self(Box::new([value.into()]))
    }
}

impl Serialize for SeriesKey {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match &*self.0 {
            [one] => one.serialize(serializer),
            many => many.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for SeriesKey {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Wire {
            One(Component),
            Many(Vec<Component>),
        }
        match Wire::deserialize(deserializer)? {
            Wire::One(one) => Ok(Self(Box::new([one]))),
            Wire::Many(many) if many.len() > 1 => Ok(Self(many.into())),
            Wire::Many(_) => Err(serde::de::Error::custom("an array key needs two or more components")),
        }
    }
}

impl fmt::Display for SeriesKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&serde_json::to_string(self).map_err(|_| fmt::Error)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_keeps_types_and_shape() {
        for text in ["7", "\"7\"", "[7,\"a,b\"]", "[\"\",-1]"] {
            let key: SeriesKey = serde_json::from_str(text).unwrap();
            assert_eq!(key.to_string(), text);
        }
        for text in ["[]", "[1]", "1.5", "true", "null", "9223372036854775808", "[[1,2],3]"] {
            assert!(serde_json::from_str::<SeriesKey>(text).is_err(), "{text}");
        }
        assert!(SeriesKey::new(vec![]).is_err());
    }
}
