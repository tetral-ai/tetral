use serde_json::{Map, Value};

fn ordered(value: Value) -> Value {
    match value {
        Value::Object(members) => {
            let mut members: Vec<(String, Value)> = members.into_iter().collect();
            members.sort_by(|left, right| left.0.as_bytes().cmp(right.0.as_bytes()));
            Value::Object(
                members
                    .into_iter()
                    .map(|(key, member)| (key, ordered(member)))
                    .collect::<Map<String, Value>>(),
            )
        }
        Value::Array(items) => Value::Array(items.into_iter().map(ordered).collect()),
        scalar => scalar,
    }
}

pub(crate) fn canonical(value: Value) -> String {
    ordered(value).to_string()
}

pub(crate) fn canonical_text(json: &str) -> Option<String> {
    serde_json::from_str::<Value>(json).ok().map(canonical)
}
