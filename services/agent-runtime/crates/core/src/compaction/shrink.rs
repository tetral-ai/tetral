use std::borrow::Cow;
use std::sync::Arc;

use crate::compaction::render::{Detail, earlier_summary, entry_text};
use crate::context::{ContextEntry, ContextPart, EntryKind};
use crate::ids::TokenCount;

const CLIPPED_OVER: usize = 2_000;
const CLIP_KEEPS: usize = 1_000;
const SHRINK_PERCENTS: [i64; 4] = [85, 70, 50, 35];
const FIT_RESERVE: i64 = 16_000;
const ROUND_BREAK: &str = "\n\n";

pub(super) fn clip(text: &str) -> Cow<'_, str> {
    let count = text.chars().count();
    if count <= CLIPPED_OVER {
        return Cow::Borrowed(text);
    }
    let at = |position: usize| {
        text.char_indices()
            .nth(position)
            .map_or(text.len(), |(at, _)| at)
    };
    Cow::Owned(format!(
        "{}\n[… {} characters omitted …]\n{}",
        &text[..at(CLIP_KEEPS)],
        count - 2 * CLIP_KEEPS,
        &text[at(count - CLIP_KEEPS)..]
    ))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    pub budget: TokenCount,
    pub fit: TokenCount,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    Whole,
    WithoutKept,
    Transcript,
}

impl Step {
    pub fn number(self) -> u8 {
        match self {
            Step::Whole => 1,
            Step::WithoutKept => 2,
            Step::Transcript => 3,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Shrinking {
    rejected: Option<TokenCount>,
    answers: usize,
}

impl Shrinking {
    pub fn rounds(&self) -> usize {
        self.answers
    }

    pub fn after_too_long(self, estimate: TokenCount) -> Option<Shrinking> {
        (self.answers < SHRINK_PERCENTS.len()).then(|| Shrinking {
            rejected: self.rejected.or(Some(estimate)),
            answers: self.answers + 1,
        })
    }

    pub fn limits(&self, window: TokenCount, ceiling: TokenCount, overhead: TokenCount) -> Limits {
        let shrunk = self.rejected.and_then(|rejected| {
            let percent = SHRINK_PERCENTS.get(self.answers.checked_sub(1)?)?;
            Some(rejected.0.saturating_mul(*percent) / 100)
        });
        let (budget, fit) = match shrunk {
            Some(shrunk) => (ceiling.0.min(shrunk), ceiling.0.min(shrunk)),
            None => (
                ceiling.0,
                ceiling.0.max(window.0.saturating_sub(FIT_RESERVE)),
            ),
        };
        Limits {
            budget: TokenCount(budget.saturating_sub(overhead.0).max(0)),
            fit: TokenCount(fit.saturating_sub(overhead.0).max(0)),
        }
    }
}

pub fn step_for(whole: TokenCount, without_kept: TokenCount, limits: &Limits) -> Step {
    if whole <= limits.fit {
        Step::Whole
    } else if without_kept <= limits.budget {
        Step::WithoutKept
    } else {
        Step::Transcript
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Round<'a> {
    Text(Cow<'a, str>),
    Entries(&'a [Arc<ContextEntry>]),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Level {
    Whole,
    ResultsClipped,
    ResultsOmitted,
    UserTextOnly,
    Omitted,
}

const SHORTER_LEVELS: [Level; 4] = [
    Level::ResultsClipped,
    Level::ResultsOmitted,
    Level::UserTextOnly,
    Level::Omitted,
];

pub fn rounds<'a>(recent: Option<&'a str>, covered: &'a [Arc<ContextEntry>]) -> Vec<Round<'a>> {
    let mut rounds = Vec::new();
    let copied_checkpoint = covered
        .first()
        .filter(|entry| entry.kind == EntryKind::Compaction);
    let entries = match copied_checkpoint {
        Some(checkpoint) => {
            let text = checkpoint
                .parts
                .iter()
                .find_map(|part| match part {
                    ContextPart::Text(text) => Some(earlier_summary(text)),
                    _ => None,
                })
                .unwrap_or_default();
            rounds.push(Round::Text(Cow::Owned(text)));
            &covered[1..]
        }
        None => {
            if let Some(recent) = recent {
                rounds.push(Round::Text(Cow::Borrowed(recent)));
            }
            covered
        }
    };
    let mut start = 0;
    for (at, entry) in entries.iter().enumerate() {
        if entry.kind == EntryKind::User && at > start {
            rounds.push(Round::Entries(&entries[start..at]));
            start = at;
        }
    }
    if start < entries.len() {
        rounds.push(Round::Entries(&entries[start..]));
    }
    rounds
}

fn round_text(round: &Round<'_>, level: Level) -> String {
    let detail = match (round, level) {
        (_, Level::Omitted) => return String::new(),
        (Round::Text(text), Level::UserTextOnly) => return clip(text).into_owned(),
        (Round::Text(text), _) => return text.to_string(),
        (Round::Entries(_), Level::Whole) => Detail::Whole,
        (Round::Entries(_), Level::ResultsClipped) => Detail::ResultsClipped,
        (Round::Entries(_), Level::ResultsOmitted) => Detail::ResultsOmitted,
        (Round::Entries(_), Level::UserTextOnly) => Detail::UserTextOnly,
    };
    let Round::Entries(entries) = round else {
        return String::new();
    };
    entries
        .iter()
        .map(|entry| entry_text(entry, detail))
        .filter(|text| !text.is_empty())
        .collect::<Vec<_>>()
        .join("\n")
}

fn omitted_note(omitted: usize) -> Option<String> {
    match omitted {
        0 => None,
        1 => Some("[1 older exchange omitted]".to_owned()),
        more => Some(format!("[{more} older exchanges omitted]")),
    }
}

fn pieces<'a>(note: &'a Option<String>, texts: &'a [String]) -> impl Iterator<Item = &'a str> {
    note.iter()
        .chain(texts.iter().filter(|text| !text.is_empty()))
        .map(String::as_str)
}

fn fits(texts: &[String], omitted: usize, room: TokenCount) -> Option<String> {
    let note = omitted_note(omitted);
    let (count, bytes) = pieces(&note, texts).fold((0usize, 0usize), |(count, bytes), piece| {
        (count + 1, bytes.saturating_add(piece.len()))
    });
    let bytes = bytes.saturating_add(ROUND_BREAK.len() * count.saturating_sub(1));
    let tokens = i64::try_from(bytes.saturating_add(3) / 4).unwrap_or(i64::MAX);
    (tokens <= room.0).then(|| pieces(&note, texts).collect::<Vec<_>>().join(ROUND_BREAK))
}

pub fn transcript(rounds: &[Round<'_>], room: TokenCount) -> Option<String> {
    let mut texts: Vec<String> = rounds
        .iter()
        .map(|round| round_text(round, Level::Whole))
        .collect();
    let mut omitted = 0;
    if let Some(whole) = fits(&texts, omitted, room) {
        return Some(whole);
    }
    let newest = rounds.len().checked_sub(1)?;
    for level in SHORTER_LEVELS {
        for (at, round) in rounds.iter().enumerate() {
            if level == Level::Omitted {
                if at == newest {
                    continue;
                }
                omitted += 1;
            }
            texts[at] = round_text(round, level);
            if let Some(shorter) = fits(&texts, omitted, room) {
                return Some(shorter);
            }
        }
    }
    None
}

#[cfg(test)]
mod tests;
