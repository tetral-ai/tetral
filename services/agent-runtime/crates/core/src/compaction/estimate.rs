use std::sync::Arc;

use crate::context::{ContextEntry, ContextPart, EntryKind, ToolOutput, ToolResultPart};
use crate::ids::{ContextSequence, MediaType, ModelRequestId, TokenCount};
use crate::ports::turn_port::Usage;
use crate::prompt::SystemSegment;
use crate::tools::catalog::ToolSpec;

pub const DEFAULT_OPENAI_WINDOW_CAP: TokenCount = TokenCount(258_000);
pub const DEFAULT_LARGE_WINDOW_CAP: TokenCount = TokenCount(400_000);
pub const LARGE_WINDOW_THRESHOLD: TokenCount = TokenCount(1_000_000);

const OPENAI: &str = "openai";
const PDF: &str = "application/pdf";
const RESERVE_PERCENT: u64 = 10;
const LEAST_RESERVE: u64 = 16_000;
const BACKGROUND_PERCENT: u128 = 85;
const SUMMARY_HEADROOM_PERCENT: u64 = 115;
const SUMMARY_OUTPUT_FLOOR: u64 = 32_000;
const BYTES_PER_TOKEN: u64 = 4;
const IMAGE_TOKENS: u64 = 1_500;
const PDF_TOKENS: u64 = 2_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WindowLimits {
    pub native_context_window: TokenCount,
    pub supply_context_window: TokenCount,
    pub supply_input_limit: Option<TokenCount>,
    pub output_limit: TokenCount,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EstimateBase<'a> {
    pub usage: &'a Usage,
    pub request: &'a ModelRequestId,
    pub through: ContextSequence,
}

fn count(tokens: TokenCount) -> u64 {
    u64::try_from(tokens.0).unwrap_or(0)
}

fn tokens(count: u64) -> TokenCount {
    TokenCount(i64::try_from(count).unwrap_or(i64::MAX))
}

fn percent_up(value: u64, percent: u64) -> u64 {
    value.saturating_mul(percent).saturating_add(99) / 100
}

pub fn effective_window(
    provider_id: &str,
    pinned_cap: Option<TokenCount>,
    limits: &WindowLimits,
) -> TokenCount {
    let supply_actual = limits
        .supply_input_limit
        .unwrap_or(limits.supply_context_window);
    let default_cap = if provider_id == OPENAI {
        DEFAULT_OPENAI_WINDOW_CAP
    } else if limits.native_context_window >= LARGE_WINDOW_THRESHOLD {
        DEFAULT_LARGE_WINDOW_CAP
    } else {
        limits.native_context_window
    };
    pinned_cap.unwrap_or(default_cap).min(supply_actual)
}

pub fn ceiling_of(window: TokenCount) -> TokenCount {
    let window = count(window);
    let reserve = percent_up(window, RESERVE_PERCENT).max(LEAST_RESERVE);
    tokens(window.saturating_sub(reserve))
}

pub fn background_due(estimate: TokenCount, ceiling: TokenCount) -> bool {
    let (estimate, ceiling) = (count(estimate), count(ceiling));
    estimate < ceiling && u128::from(estimate) * 100 >= u128::from(ceiling) * BACKGROUND_PERCENT
}

pub fn summary_output_limit(
    window: TokenCount,
    model_output_limit: TokenCount,
    estimate: TokenCount,
) -> TokenCount {
    let (window, estimate) = (count(window), count(estimate));
    let after_headroom = window.saturating_sub(percent_up(estimate, SUMMARY_HEADROOM_PERCENT));
    let floor = SUMMARY_OUTPUT_FLOOR.min(window.saturating_sub(estimate));
    tokens(
        after_headroom
            .max(floor)
            .min(count(model_output_limit))
            .max(1),
    )
}

fn text_count(text: &str) -> u64 {
    let bytes = u64::try_from(text.len()).unwrap_or(u64::MAX);
    bytes.saturating_add(BYTES_PER_TOKEN - 1) / BYTES_PER_TOKEN
}

fn media_count(media_type: &MediaType) -> u64 {
    if media_type.0 == PDF {
        PDF_TOKENS
    } else {
        IMAGE_TOKENS
    }
}

fn part_count(part: &ContextPart) -> u64 {
    match part {
        ContextPart::Text(text) => text_count(text),
        ContextPart::Reasoning {
            text,
            provider_metadata,
        } => text_count(text).saturating_add(provider_metadata.as_deref().map_or(0, text_count)),
        ContextPart::Media { media_type, .. } => media_count(media_type),
        ContextPart::ToolCall { tool, input, .. } => {
            text_count(tool).saturating_add(text_count(input))
        }
        ContextPart::ToolResult { output, .. } => match output {
            ToolOutput::Text(text) => text_count(text),
            ToolOutput::Parts(parts) => parts
                .iter()
                .map(|part| match part {
                    ToolResultPart::Text(text) => text_count(text),
                    ToolResultPart::Media { media_type, .. } => media_count(media_type),
                })
                .fold(0, u64::saturating_add),
        },
    }
}

fn parts_count<'a>(parts: impl Iterator<Item = &'a ContextPart>) -> u64 {
    parts.map(part_count).fold(0, u64::saturating_add)
}

fn entries_count(entries: &[Arc<ContextEntry>]) -> u64 {
    parts_count(entries.iter().flat_map(|entry| entry.parts.iter()))
}

pub fn text_tokens(text: &str) -> TokenCount {
    tokens(text_count(text))
}

pub fn parts_tokens(parts: &[ContextPart]) -> TokenCount {
    tokens(parts_count(parts.iter()))
}

pub fn entry_tokens(entry: &ContextEntry) -> TokenCount {
    parts_tokens(&entry.parts)
}

pub fn prompt_tokens(segments: &[SystemSegment], tools: &[ToolSpec]) -> TokenCount {
    let segments = segments
        .iter()
        .map(|segment| text_count(&segment.text))
        .fold(0, u64::saturating_add);
    let tools = tools
        .iter()
        .map(|tool| {
            text_count(&tool.name)
                .saturating_add(text_count(&tool.description))
                .saturating_add(text_count(&tool.input_schema))
        })
        .fold(0, u64::saturating_add);
    tokens(segments.saturating_add(tools))
}

pub fn usage_tokens(usage: &Usage) -> TokenCount {
    let part = |tokens: Option<TokenCount>| tokens.map_or(0, count);
    tokens(
        part(usage.input_uncached)
            .saturating_add(part(usage.cache_read))
            .saturating_add(part(usage.cache_creation))
            .saturating_add(count(usage.output)),
    )
}

pub fn request_estimate(
    base: Option<EstimateBase<'_>>,
    prompt: TokenCount,
    inherited: &[Arc<ContextEntry>],
    own: &[Arc<ContextEntry>],
) -> TokenCount {
    let Some(base) = base else {
        return tokens(
            count(prompt)
                .saturating_add(entries_count(inherited))
                .saturating_add(entries_count(own)),
        );
    };
    let added = own
        .iter()
        .filter(|entry| entry.sequence > base.through)
        .map(|entry| {
            let answers_the_base =
                entry.kind == EntryKind::Assistant && entry.request.as_ref() == Some(base.request);
            if answers_the_base {
                parts_count(
                    entry
                        .parts
                        .iter()
                        .filter(|part| matches!(part, ContextPart::ToolResult { .. })),
                )
            } else {
                parts_count(entry.parts.iter())
            }
        })
        .fold(0, u64::saturating_add);
    tokens(count(usage_tokens(base.usage)).saturating_add(added))
}

#[cfg(test)]
mod tests;
