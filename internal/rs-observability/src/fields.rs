use std::collections::HashSet;
use std::sync::LazyLock;

use regex::Regex;
use serde_json::Value;

pub(crate) const REDACTED: &str = "[REDACTED]";
pub(crate) const TRUNCATED: &str = "[TRUNCATED]";
pub(crate) const INVALID_EVENT: &str = "diagnostic.invalid_event";
pub(crate) const STRING_LIMIT_BYTES: usize = 1_024;
const FIELD_LIMIT: usize = 64;
const KEY_LIMIT_BYTES: usize = 128;
const RESOURCE_LIMIT_BYTES: usize = 253;

const SENSITIVE_KEY_PATTERN: &str = r"(?i)(?:^|[._-])(?:authorization|api[_-]?key|access[_-]?token|refresh[_-]?token|session[_-]?token|secret|password|engine[_-]?vault[_-]?key|body|content|prompt|reasoning|arguments|payload|stack|headers|sql|exception|tool_result|provider_response)(?:[._-]|$)|^(?:authorizationToken|apiKey|accessToken|refreshToken|sessionToken|clientSecret|secretAccessKey|engineVaultKey)$";
const SENSITIVE_VALUE_PATTERN: &str = r"(?i)Bearer\s+\S+|(?:^|[^A-Za-z0-9])(?:sk|ant|ghp|github)[-_][A-Za-z0-9._-]{8,}|(?:access_token|refresh_token|client_secret|token)=|https?://";
const EVENT_NAME_PATTERN: &str = r"^[a-z][a-z0-9_.-]{0,127}$";

static APPROVED_FIELDS: LazyLock<HashSet<String>> = LazyLock::new(|| {
    serde_json::from_str::<Vec<String>>(include_str!("../../ts-observability/src/fields.json"))
        .map(|names| names.into_iter().collect())
        .unwrap_or_default()
});
static SENSITIVE_KEY: LazyLock<Option<Regex>> =
    LazyLock::new(|| Regex::new(SENSITIVE_KEY_PATTERN).ok());
static SENSITIVE_VALUE: LazyLock<Option<Regex>> =
    LazyLock::new(|| Regex::new(SENSITIVE_VALUE_PATTERN).ok());
static EVENT_NAME: LazyLock<Option<Regex>> = LazyLock::new(|| Regex::new(EVENT_NAME_PATTERN).ok());

#[derive(Clone, Debug, PartialEq)]
pub enum FieldValue {
    Text(String),
    Integer(i64),
    Unsigned(u64),
    Number(f64),
    Boolean(bool),
}

impl FieldValue {
    pub(crate) fn to_json(&self) -> Option<Value> {
        match self {
            FieldValue::Text(text) => Some(Value::from(text.as_str())),
            FieldValue::Integer(integer) => Some(Value::from(*integer)),
            FieldValue::Unsigned(unsigned) => Some(Value::from(*unsigned)),
            FieldValue::Number(number) => serde_json::Number::from_f64(*number).map(Value::Number),
            FieldValue::Boolean(boolean) => Some(Value::from(*boolean)),
        }
    }

    pub(crate) fn to_attribute(&self) -> opentelemetry::Value {
        match self {
            FieldValue::Text(text) => opentelemetry::Value::from(text.clone()),
            FieldValue::Integer(integer) => opentelemetry::Value::from(*integer),
            FieldValue::Unsigned(unsigned) => i64::try_from(*unsigned)
                .map(opentelemetry::Value::from)
                .unwrap_or_else(|_| opentelemetry::Value::from(unsigned.to_string())),
            FieldValue::Number(number) => opentelemetry::Value::from(*number),
            FieldValue::Boolean(boolean) => opentelemetry::Value::from(*boolean),
        }
    }

    fn is_numeric(&self) -> bool {
        matches!(
            self,
            FieldValue::Integer(_) | FieldValue::Unsigned(_) | FieldValue::Number(_)
        )
    }
}

impl From<&str> for FieldValue {
    fn from(value: &str) -> Self {
        FieldValue::Text(value.to_owned())
    }
}

impl From<String> for FieldValue {
    fn from(value: String) -> Self {
        FieldValue::Text(value)
    }
}

impl From<i64> for FieldValue {
    fn from(value: i64) -> Self {
        FieldValue::Integer(value)
    }
}

impl From<i32> for FieldValue {
    fn from(value: i32) -> Self {
        FieldValue::Integer(i64::from(value))
    }
}

impl From<u64> for FieldValue {
    fn from(value: u64) -> Self {
        FieldValue::Unsigned(value)
    }
}

impl From<u32> for FieldValue {
    fn from(value: u32) -> Self {
        FieldValue::Unsigned(u64::from(value))
    }
}

impl From<f64> for FieldValue {
    fn from(value: f64) -> Self {
        FieldValue::Number(value)
    }
}

impl From<bool> for FieldValue {
    fn from(value: bool) -> Self {
        FieldValue::Boolean(value)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum RawValue {
    Value(FieldValue),
    Oversized,
    Opaque,
}

impl RawValue {
    pub(crate) fn text(text: &str) -> RawValue {
        if text.len() > STRING_LIMIT_BYTES {
            RawValue::Oversized
        } else {
            RawValue::Value(FieldValue::Text(text.to_owned()))
        }
    }
}

pub(crate) type RawFields = Vec<(String, RawValue)>;

pub(crate) fn approved(key: &str) -> bool {
    APPROVED_FIELDS.contains(key)
}

fn sensitive_key(key: &str) -> bool {
    SENSITIVE_KEY
        .as_ref()
        .is_none_or(|pattern| pattern.is_match(key))
}

pub(crate) fn sensitive_value(value: &str) -> bool {
    SENSITIVE_VALUE
        .as_ref()
        .is_none_or(|pattern| pattern.is_match(value))
}

pub(crate) fn sanitize(key: &str, value: &RawValue) -> Option<FieldValue> {
    let numeric = matches!(value, RawValue::Value(field) if field.is_numeric());
    if sensitive_key(key) && !(approved(key) && key.ends_with("_count") && numeric) {
        return Some(FieldValue::from(REDACTED));
    }
    if let RawValue::Value(FieldValue::Text(text)) = value
        && text.len() <= STRING_LIMIT_BYTES
        && sensitive_value(text)
    {
        return Some(FieldValue::from(REDACTED));
    }
    if !approved(key) {
        return None;
    }
    match value {
        RawValue::Value(FieldValue::Text(text)) if text.len() > STRING_LIMIT_BYTES => {
            Some(FieldValue::from(TRUNCATED))
        }
        RawValue::Value(FieldValue::Text(text)) => Some(FieldValue::Text(without_controls(text))),
        RawValue::Value(FieldValue::Number(number)) if !number.is_finite() => None,
        RawValue::Value(field) => Some(field.clone()),
        RawValue::Oversized => Some(FieldValue::from(TRUNCATED)),
        RawValue::Opaque => Some(FieldValue::from(REDACTED)),
    }
}

pub(crate) fn merge(base: &[(String, RawValue)], added: RawFields) -> RawFields {
    let mut merged = base.to_vec();
    for (key, value) in added {
        match merged.iter_mut().find(|(existing, _)| *existing == key) {
            Some(slot) => slot.1 = value,
            None => merged.push((key, value)),
        }
    }
    merged
}

pub(crate) fn sanitize_all(fields: &[(String, RawValue)]) -> Vec<(String, FieldValue)> {
    fields
        .iter()
        .take(FIELD_LIMIT)
        .filter(|(key, _)| key.len() <= KEY_LIMIT_BYTES)
        .filter_map(|(key, value)| sanitize(key, value).map(|safe| (key.clone(), safe)))
        .collect()
}

pub fn redact_fields<I, K>(fields: I) -> Vec<(String, FieldValue)>
where
    I: IntoIterator<Item = (K, FieldValue)>,
    K: Into<String>,
{
    let raw: RawFields = fields
        .into_iter()
        .map(|(key, value)| (key.into(), RawValue::Value(value)))
        .collect();
    sanitize_all(&raw)
}

pub(crate) fn without_controls(text: &str) -> String {
    text.chars()
        .map(|character| {
            if u32::from(character) < 32 || u32::from(character) == 127 {
                ' '
            } else {
                character
            }
        })
        .collect()
}

pub(crate) fn safe_event(candidate: &str) -> Option<&str> {
    let named = EVENT_NAME
        .as_ref()
        .is_some_and(|pattern| pattern.is_match(candidate));
    (named && !sensitive_value(candidate)).then_some(candidate)
}

pub(crate) fn safe_resource(value: &str) -> String {
    if value.len() > RESOURCE_LIMIT_BYTES {
        return TRUNCATED.to_owned();
    }
    if sensitive_value(value) {
        return REDACTED.to_owned();
    }
    without_controls(value)
}
