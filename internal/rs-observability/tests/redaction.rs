#![cfg(test)]

use serde::Deserialize;
use serde_json::Value;
use tetral_observability::{FieldValue, redact_fields};

#[derive(Deserialize)]
struct RedactionTable {
    rows: Vec<RedactionRow>,
}

#[derive(Deserialize)]
struct RedactionRow {
    name: String,
    key: String,
    value: Value,
    want: Value,
}

fn field_value(value: &Value) -> FieldValue {
    match value {
        Value::String(text) => FieldValue::from(text.as_str()),
        Value::Bool(boolean) => FieldValue::from(*boolean),
        Value::Number(number) => number
            .as_i64()
            .map(FieldValue::from)
            .or_else(|| number.as_f64().map(FieldValue::from))
            .expect("a table number is an integer or a float"),
        other => panic!("the redaction table holds a scalar, not {other}"),
    }
}

#[test]
fn each_row_of_the_shared_redaction_table_gives_the_field_the_typescript_library_gives() {
    let table: RedactionTable = serde_json::from_str(include_str!(
        "../../ts-observability/test-support/redaction.json"
    ))
    .expect("the redaction table parses");
    assert!(!table.rows.is_empty());
    let redacted: Vec<(String, Vec<(String, FieldValue)>)> = table
        .rows
        .iter()
        .map(|row| {
            (
                row.name.clone(),
                redact_fields([(row.key.clone(), field_value(&row.value))]),
            )
        })
        .collect();
    let wanted: Vec<(String, Vec<(String, FieldValue)>)> = table
        .rows
        .iter()
        .map(|row| {
            let field = match &row.want {
                Value::Null => Vec::new(),
                want => vec![(row.key.clone(), field_value(want))],
            };
            (row.name.clone(), field)
        })
        .collect();
    assert_eq!(redacted, wanted);
}
