use protocol::field::Maybe;
use protocol::tool::VisibleLimits;

pub const VISIBLE_BYTES: usize = 51_200;

pub const VISIBLE_LINES: usize = 2_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Visible {
    pub bytes: usize,
    pub lines: usize,
}

impl Visible {
    pub fn requested(requested: Option<&VisibleLimits>) -> Visible {
        let lowered = |value: Option<&Maybe<i64>>, default: usize| {
            value
                .and_then(Maybe::value)
                .and_then(|value| usize::try_from(*value).ok())
                .filter(|value| (1..default).contains(value))
                .unwrap_or(default)
        };
        Visible {
            bytes: lowered(requested.map(|limits| &limits.visible_bytes), VISIBLE_BYTES),
            lines: lowered(requested.map(|limits| &limits.visible_lines), VISIBLE_LINES),
        }
    }
}
