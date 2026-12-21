//! JSON at rest.

use std::sync::Arc;

use serde_json::Value;

/// `serde_json` parses at most 128 levels; deeper values stay as they are.
const MAX_TEXT_DEPTH: usize = 100;

/// A JSON value kept as text while nobody reads it. Even an object with one field takes
/// over 600 bytes as a `Value`, and a backlog holds several per task. Cloning is cheap.
#[derive(Debug, Clone, Default)]
pub(crate) enum Packed {
    #[default]
    Null,
    Text(Arc<str>),
    Deep(Arc<Value>),
}

impl Packed {
    pub(crate) fn get(&self) -> Value {
        match self {
            Packed::Null => Value::Null,
            // The text was written from a `Value`, so it parses.
            Packed::Text(s) => serde_json::from_str(s).unwrap_or_default(),
            Packed::Deep(v) => Value::clone(v),
        }
    }
}

impl From<Value> for Packed {
    fn from(v: Value) -> Self {
        if v.is_null() {
            Packed::Null
        } else if nests_deeper(&v, MAX_TEXT_DEPTH) {
            Packed::Deep(Arc::new(v))
        } else {
            Packed::Text(v.to_string().into())
        }
    }
}

fn nests_deeper(v: &Value, levels: usize) -> bool {
    let Some(below) = levels.checked_sub(1) else {
        return true;
    };
    match v {
        Value::Array(items) => items.iter().any(|v| nests_deeper(v, below)),
        Value::Object(map) => map.values().any(|v| nests_deeper(v, below)),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn values_come_back_unchanged() {
        let deep = (0..300).fold(json!(1), |v, _| json!([v]));
        for v in [
            Value::Null,
            json!(true),
            json!([]),
            json!({}),
            json!({"a": [1, -2, u64::MAX, i64::MIN], "b": {"c": null}}),
            json!([1.0, 0.1, 1e300, 5e-324, 0.30000000000000004, -0.0]),
            json!("quote \" slash \\ line\n é 漢 \u{1F600} \u{7f}"),
            deep,
        ] {
            assert_eq!(Packed::from(v.clone()).get(), v);
        }
    }
}
