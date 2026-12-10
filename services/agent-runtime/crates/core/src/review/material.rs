use std::collections::BTreeSet;
use std::sync::Arc;

use serde_json::{Value, json};

use crate::context::{
    ContextEntry, ContextPart, EntryKind, ToolOutput, ToolResultPart, UserSource,
};
use crate::ids::{InputKey, MediaType, TokenCount};
use crate::ports::script_port::Hints;
use crate::review::list::{ListSequence, ReviewList};
use crate::review::messages::{EarlierMessages, MessageView};
use crate::review::settings::ReviewSettings;
use crate::review::text::{cut_to, on_one_line, tokens_of};
use crate::thread::inputs::{MessagePart, UserMessage};
use crate::thread::snapshot::ThreadAgent;

pub const LARGEST_OPENING_PARTS: usize = 16;
pub const LARGEST_OPENING_BYTES: usize = 2_097_152;

const SUPPLEMENT_HEADING: &str = "[User messages that the transcript does not hold]";
const EARLIER_MESSAGES: &str = "[Earlier user messages are not listed.]";
const ACTION_HEADING: &str = "[Action under review]";

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Cursors {
    pub given: Vec<Arc<ContextEntry>>,
    pub reviewed: ListSequence,
    pub held: BTreeSet<InputKey>,
}

impl Cursors {
    fn of_a_first_review(&self) -> bool {
        self.given.is_empty() && self.reviewed == ListSequence(0) && self.held.is_empty()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OpenTurn {
    None,
    From(usize),
}

pub struct Reviewed<'a> {
    pub agent: &'a ThreadAgent,
    pub system: Option<&'a str>,
    pub history: &'a [Arc<ContextEntry>],
    pub open_turn: OpenTurn,
    pub messages: &'a MessageView,
    pub results: &'a ReviewList,
    pub tool: &'a str,
    pub input: &'a str,
    pub annotations: Option<Hints>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OpeningPart {
    pub stored: String,
    pub sent: Vec<ContextPart>,
}

impl OpeningPart {
    fn of_text(text: String) -> OpeningPart {
        OpeningPart {
            sent: vec![ContextPart::Text(text.as_str().into())],
            stored: text,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Material {
    pub opening: Vec<OpeningPart>,
    pub carried: BTreeSet<InputKey>,
    pub completes: Cursors,
}

impl Material {
    pub fn fits_an_opening(&self) -> bool {
        let bytes = self.opening.iter().fold(0_usize, |bytes, part| {
            bytes.saturating_add(part.stored.len())
        });
        (1..=LARGEST_OPENING_PARTS).contains(&self.opening.len()) && bytes <= LARGEST_OPENING_BYTES
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Weight {
    User,
    Message,
    Tool,
}

struct Line {
    role: &'static str,
    text: String,
    tokens: i64,
    weight: Weight,
}

fn media_text(media_type: &MediaType) -> String {
    format!("[Attachment: {}]", media_type.0)
}

fn message_text(message: &UserMessage) -> String {
    message
        .parts
        .iter()
        .map(|part| match part {
            MessagePart::Text(text) => text.to_string(),
            MessagePart::Media { media_type, .. } => media_text(media_type),
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn entry_text(entry: &ContextEntry) -> String {
    entry
        .parts
        .iter()
        .filter_map(|part| match part {
            ContextPart::Text(text) => Some(text.to_string()),
            ContextPart::Media { media_type, .. } => Some(media_text(media_type)),
            ContextPart::Reasoning { .. }
            | ContextPart::ToolCall { .. }
            | ContextPart::ToolResult { .. } => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn output_text(output: &ToolOutput) -> String {
    match output {
        ToolOutput::Text(text) => text.to_string(),
        ToolOutput::Parts(parts) => parts
            .iter()
            .map(|part| match part {
                ToolResultPart::Text(text) => text.to_string(),
                ToolResultPart::Media { media_type, .. } => media_text(media_type),
            })
            .collect::<Vec<_>>()
            .join("\n"),
    }
}

fn line(role: &'static str, text: &str, limit: TokenCount, weight: Weight) -> Line {
    Line {
        role,
        tokens: tokens_of(text).0.min(limit.0),
        text: cut_to(text, limit),
        weight,
    }
}

fn lines_of(entry: &ContextEntry, settings: &ReviewSettings) -> Vec<Line> {
    let message = |role, weight| {
        vec![line(
            role,
            &entry_text(entry),
            settings.message_entry,
            weight,
        )]
    };
    match (entry.kind, entry.source) {
        (EntryKind::User, Some(UserSource::User)) => message("user", Weight::User),
        (EntryKind::User, Some(UserSource::AgentMessage)) => {
            message("agent_message", Weight::Message)
        }
        (EntryKind::User, Some(UserSource::ToolConfirmation)) => {
            message("tool_confirmation", Weight::Message)
        }
        (EntryKind::User, Some(UserSource::ApprovalReview) | None)
        | (EntryKind::Notification, _) => message("notice", Weight::Message),
        (EntryKind::Compaction, _) => message("checkpoint", Weight::Message),
        (EntryKind::Assistant, _) => entry
            .parts
            .iter()
            .filter_map(|part| match part {
                ContextPart::Text(text) => Some(line(
                    "assistant",
                    text,
                    settings.message_entry,
                    Weight::Message,
                )),
                ContextPart::Media { media_type, .. } => Some(line(
                    "assistant",
                    &media_text(media_type),
                    settings.message_entry,
                    Weight::Message,
                )),
                ContextPart::ToolCall { tool, input, .. } => Some(line(
                    "tool_call",
                    &format!("{tool} {input}"),
                    settings.tool_entry,
                    Weight::Tool,
                )),
                ContextPart::ToolResult { output, .. } => Some(line(
                    "tool_result",
                    &output_text(output),
                    settings.tool_entry,
                    Weight::Tool,
                )),
                ContextPart::Reasoning { .. } => None,
            })
            .collect(),
    }
}

fn kept(lines: Vec<Line>, settings: &ReviewSettings) -> Vec<Line> {
    let of_users = lines
        .iter()
        .filter(|line| line.weight == Weight::User)
        .fold(0_i64, |total, line| total.saturating_add(line.tokens));
    let mut messages = of_users;
    let mut tools = 0_i64;
    let mut others = 0_usize;
    let mut keeps = vec![false; lines.len()];
    for (place, line) in lines.iter().enumerate().rev() {
        let total = match line.weight {
            Weight::User => {
                keeps[place] = true;
                continue;
            }
            Weight::Message => (&mut messages, settings.message_total),
            Weight::Tool => (&mut tools, settings.tool_total),
        };
        if others >= settings.recent_non_user_entries.0 {
            continue;
        }
        let (used, limit) = total;
        if used.saturating_add(line.tokens) > limit.0 {
            continue;
        }
        *used = used.saturating_add(line.tokens);
        others += 1;
        keeps[place] = true;
    }
    lines
        .into_iter()
        .zip(keeps)
        .filter_map(|(line, keep)| keep.then_some(line))
        .collect()
}

fn numbered(lines: impl IntoIterator<Item = (&'static str, String)>) -> Vec<String> {
    lines
        .into_iter()
        .enumerate()
        .map(|(place, (role, text))| format!("[{}] {role}: {}", place + 1, on_one_line(&text)))
        .collect()
}

fn action(tool: &str, input: &str, annotations: Option<Hints>) -> String {
    let input =
        serde_json::from_str::<Value>(input).unwrap_or_else(|_| Value::String(input.into()));
    let action = match annotations {
        None => json!({"tool": tool, "input": input}),
        Some(hints) => json!({
            "tool": tool,
            "input": input,
            "annotations": {
                "readOnlyHint": hints.read_only.unwrap_or(false),
                "destructiveHint": hints.destructive.unwrap_or(true),
                "openWorldHint": hints.open_world.unwrap_or(true),
            },
        }),
    };
    format!("{ACTION_HEADING}\n{action}")
}

fn results(
    reviewed: &Reviewed<'_>,
    cursor: ListSequence,
    accepts: &dyn Fn(&MediaType) -> bool,
) -> (Option<OpeningPart>, ListSequence) {
    let carried = reviewed.results.after(cursor);
    if carried.entries.is_empty() && carried.left_out == 0 {
        return (None, carried.through);
    }
    let mut stored: Vec<String> = Vec::new();
    let mut sent: Vec<ContextPart> = Vec::new();
    let mut unsent: Vec<String> = Vec::new();
    if carried.left_out > 0 {
        let omitted = format!("[{} earlier script results omitted]", carried.left_out);
        stored.push(omitted.clone());
        unsent.push(omitted);
    }
    for entry in &carried.entries {
        let result = format!(
            "[{}] tool_result: {} {}",
            entry.sequence.0,
            on_one_line(&entry.tool),
            on_one_line(&entry.text)
        );
        stored.push(result.clone());
        unsent.push(result);
        for image in &entry.images {
            let reference = on_one_line(&image.attachment.0);
            if accepts(&image.media_type) {
                stored.push(format!("[Image {reference}, {} bytes]", image.size.0));
                sent.push(ContextPart::Text(unsent.join("\n").into()));
                unsent.clear();
                sent.push(ContextPart::Media {
                    attachment: image.attachment.clone(),
                    media_type: image.media_type.clone(),
                });
            } else {
                let not_shown = format!(
                    "[Image {reference}, {} bytes: not shown because the reviewer model does not accept images.]",
                    image.size.0
                );
                stored.push(not_shown.clone());
                unsent.push(not_shown);
            }
        }
    }
    if !unsent.is_empty() {
        sent.push(ContextPart::Text(unsent.join("\n").into()));
    }
    (
        Some(OpeningPart {
            stored: stored.join("\n"),
            sent,
        }),
        carried.through,
    )
}

pub fn material_of(
    reviewed: &Reviewed<'_>,
    cursors: &Cursors,
    settings: &ReviewSettings,
    accepts: &dyn Fn(&MediaType) -> bool,
) -> Material {
    let history = reviewed.history;
    let given = if history.starts_with(&cursors.given) {
        cursors.given.len()
    } else {
        0
    };
    let mut carried = BTreeSet::new();
    let mut lines = Vec::new();
    for entry in &history[given..] {
        if entry.has_developer_authority()
            && let Some(key) = &entry.input
        {
            if cursors.held.contains(key) {
                continue;
            }
            carried.insert(key.clone());
        }
        lines.extend(lines_of(entry, settings));
    }
    let system = match (given, reviewed.system) {
        (0, Some(system)) => {
            let role = match reviewed.agent {
                ThreadAgent::Inline { .. } => "spawn_instruction",
                ThreadAgent::Main | ThreadAgent::Predefined { .. } | ThreadAgent::SelfCopy => {
                    "agent_system"
                }
            };
            Some((role, system.to_owned()))
        }
        _ => None,
    };
    let transcript = numbered(
        system.into_iter().chain(
            kept(lines, settings)
                .into_iter()
                .map(|line| (line.role, line.text)),
        ),
    );
    let mut supplement = Vec::new();
    for row in &reviewed.messages.rows {
        for (key, message) in &row.items {
            if cursors.held.contains(key) || carried.contains(key) {
                continue;
            }
            supplement.push((key.clone(), message));
        }
    }
    let mut before = Vec::new();
    if cursors.of_a_first_review() && reviewed.messages.earlier == EarlierMessages::SomeNotListed {
        before.push(EARLIER_MESSAGES.to_owned());
    }
    if !supplement.is_empty() {
        before.push(SUPPLEMENT_HEADING.to_owned());
        before.extend(numbered(supplement.iter().map(|(_, message)| {
            (
                "user",
                cut_to(&message_text(message), settings.message_entry),
            )
        })));
    }
    carried.extend(supplement.into_iter().map(|(key, _)| key));
    let (results, reviewed_through) = results(reviewed, cursors.reviewed, accepts);
    let mut opening = Vec::new();
    if !before.is_empty() {
        opening.push(OpeningPart::of_text(before.join("\n")));
    }
    if !transcript.is_empty() {
        opening.push(OpeningPart::of_text(transcript.join("\n")));
    }
    opening.extend(results);
    opening.push(OpeningPart::of_text(action(
        reviewed.tool,
        reviewed.input,
        reviewed.annotations,
    )));
    let passed = match reviewed.open_turn {
        OpenTurn::None => history.len(),
        OpenTurn::From(first) => first.min(history.len()),
    };
    let mut held = cursors.held.clone();
    held.extend(carried.iter().cloned());
    Material {
        opening,
        carried,
        completes: Cursors {
            given: history[..passed.max(given)].to_vec(),
            reviewed: reviewed_through,
            held,
        },
    }
}

#[cfg(test)]
mod tests;
