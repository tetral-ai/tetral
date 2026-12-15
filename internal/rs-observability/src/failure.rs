use std::error::Error;
use std::sync::LazyLock;

use regex::{Captures, Regex};

use crate::fields::{TRUNCATED, without_controls};

const CAUSE_LIMIT_BYTES: usize = 1_024;
const CAUSE_CHAIN_DEPTH: usize = 8;
const URL_PATTERN: &str = "[A-Za-z][A-Za-z0-9+.-]*://[^\t\n\x0C\r \"'<>`]+";
const URL_HOST_PATTERN: &str = r"^(?:\[[0-9A-Fa-f:.]+\]|[A-Za-z0-9._~%-]*)(?::[0-9]*)?$";

static URL: LazyLock<Option<Regex>> = LazyLock::new(|| Regex::new(URL_PATTERN).ok());
static URL_HOST: LazyLock<Option<Regex>> = LazyLock::new(|| Regex::new(URL_HOST_PATTERN).ok());
const ASSIGNED_SECRET_PATTERN: &str = r#"(?i)(?-u:\b)(authorization|proxy-authorization|x-api-key|api[-_]?key|(?:access|refresh|id|auth|api|session)[-_]?token|client[-_]?secret|password|passwd|secret)(?-u:\b)("? *[:=] *[\["]*)(?:[A-Za-z]+ +)?[^ "',;&\]]+"#;
const SCHEME_SECRET_PATTERN: &str = r"(?i)(?-u:\b)(bearer|basic) +[A-Za-z0-9._~+/-]{8,}=*";
const PREFIXED_SECRET_PATTERN: &str = r"(?-u:\b)(tetral_[a-z]{2}_|sk-ant-|sk-proj-|sk-|gh[opusr]_|github_pat_|xox[abprs]-|AIza)[A-Za-z0-9_-]{8,}";
const SIGNED_TOKEN_PATTERN: &str =
    r"(?-u:\b)eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}";
static SECRETS: LazyLock<Vec<(Regex, &'static str)>> = LazyLock::new(|| {
    [
        (ASSIGNED_SECRET_PATTERN, "${1}${2}[REDACTED]"),
        (SCHEME_SECRET_PATTERN, "${1} [REDACTED]"),
        (PREFIXED_SECRET_PATTERN, "${1}[REDACTED]"),
        (SIGNED_TOKEN_PATTERN, "[REDACTED]"),
    ]
    .into_iter()
    .filter_map(|(pattern, replacement)| Regex::new(pattern).ok().map(|found| (found, replacement)))
    .collect()
});

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Cause {
    text: String,
}

pub const NO_CAUSE: Cause = Cause {
    text: String::new(),
};

impl Cause {
    pub fn of(error: &dyn Error) -> Cause {
        let mut parts: Vec<String> = Vec::new();
        let mut current: Option<&dyn Error> = Some(error);
        for _ in 0..CAUSE_CHAIN_DEPTH {
            let Some(link) = current else {
                break;
            };
            let text = link.to_string();
            if !text.is_empty() && !parts.iter().any(|part| part.contains(&text)) {
                parts.push(text);
            }
            current = link.source();
        }
        Cause {
            text: shape_cause(&parts.join(": ")),
        }
    }

    pub fn text(&self) -> &str {
        &self.text
    }

    pub fn is_none(&self) -> bool {
        self.text.is_empty()
    }
}

pub(crate) fn shape_cause(text: &str) -> String {
    let shaped = match URL.as_ref() {
        Some(pattern) => pattern
            .replace_all(text, |captures: &Captures<'_>| shape_url(&captures[0]))
            .into_owned(),
        None => text.to_owned(),
    };
    let mut shaped = without_controls(&shaped);
    for (pattern, replacement) in SECRETS.iter() {
        shaped = pattern.replace_all(&shaped, *replacement).into_owned();
    }
    if shaped.len() <= CAUSE_LIMIT_BYTES {
        return shaped;
    }
    let mut end = CAUSE_LIMIT_BYTES;
    while end > 0 && !shaped.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}{TRUNCATED}", &shaped[..end])
}

fn shape_url(raw: &str) -> String {
    let mut trimmed = raw.trim_end_matches(['.', ',', ';', ':', '!', '?', ')', ']', '}']);
    if raw[trimmed.len()..].starts_with(']')
        && trimmed.matches('[').count() > trimmed.matches(']').count()
    {
        trimmed = &raw[..trimmed.len() + 1];
    }
    let suffix = &raw[trimmed.len()..];
    let (scheme, rest) = trimmed.split_once("://").unwrap_or((trimmed, ""));
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, tail) = rest.split_at(authority_end);
    let host = authority.rsplit('@').next().unwrap_or_default();
    let host_valid = URL_HOST
        .as_ref()
        .is_some_and(|pattern| pattern.is_match(host));
    if !host_valid {
        return format!("{scheme}://[REDACTED]{suffix}");
    }
    let path = &tail[..tail.find(['?', '#']).unwrap_or(tail.len())];
    format!("{scheme}://{host}{path}{suffix}")
}
