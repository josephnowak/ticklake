use serde_json::Value;

/// The bytes that a digest or a conditional put compares: sorted keys, no spaces, UTF-8, the same
/// as other implementations write. `Value` keeps its keys in a `BTreeMap`, so they are sorted as
/// long as nothing turns on serde_json's `preserve_order` (the test guards it).
pub fn canonical_json(document: &Value) -> Vec<u8> {
    document.to_string().into_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_are_sorted_and_text_is_utf8() {
        let value: Value = serde_json::from_str(r#"{"b": 1, "a": {"z": "é\n", "y": null}}"#).unwrap();
        assert_eq!(canonical_json(&value), "{\"a\":{\"y\":null,\"z\":\"é\\n\"},\"b\":1}".as_bytes());
    }
}
