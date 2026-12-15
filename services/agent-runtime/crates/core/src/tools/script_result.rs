use std::time::Duration;

use crate::ids::{ByteCount, CellId, TokenCount};
use crate::ports::script_port::{CellEnd, OutputCut, OutputItem, ResultItem};

const BYTES_PER_TOKEN: usize = 4;
const COULD_NOT_START: &str =
    "The script could not be started and did not run. You may retry with a fresh execute call.";

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Status {
    Completed,
    Failed,
    Running(CellId),
    Terminated,
}

impl Status {
    pub fn of(end: &CellEnd, cell: &CellId) -> Status {
        match end {
            CellEnd::Completed => Status::Completed,
            CellEnd::Failed(_) => Status::Failed,
            CellEnd::Yielded => Status::Running(cell.clone()),
            CellEnd::Terminated => Status::Terminated,
        }
    }

    fn line(&self) -> String {
        match self {
            Status::Completed => "Script completed".to_owned(),
            Status::Failed => "Script failed".to_owned(),
            Status::Running(cell) => format!("Script running with cell ID {}", cell.0),
            Status::Terminated => "Script terminated".to_owned(),
        }
    }
}

pub fn wall_seconds(wall: Duration) -> String {
    let tenths = (wall.as_millis() + 50) / 100;
    format!("{}.{}", tenths / 10, tenths % 10)
}

pub fn not_running(cell: &str, wall: Duration) -> Vec<ResultItem> {
    failed_with(&format!("No script with cell ID {cell} is running."), wall)
}

pub fn not_started(wall: Duration) -> Vec<ResultItem> {
    failed_with(COULD_NOT_START, wall)
}

pub fn failed_with(message: &str, wall: Duration) -> Vec<ResultItem> {
    rendered(
        &Status::Failed,
        wall,
        Vec::new(),
        Some(message),
        TokenCount(i64::MAX),
    )
    .items
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Rendered {
    pub items: Vec<ResultItem>,
    pub cut: Option<OutputCut>,
}

pub fn rendered(
    status: &Status,
    wall: Duration,
    items: Vec<OutputItem>,
    error: Option<&str>,
    budget: TokenCount,
) -> Rendered {
    let mut written: Vec<ResultItem> = items
        .into_iter()
        .filter_map(|item| match item {
            OutputItem::Text(text) if text.is_empty() => None,
            OutputItem::Text(text) => Some(ResultItem::Text(text)),
            OutputItem::Image(reference) => Some(ResultItem::Image(reference)),
        })
        .collect();
    if let Some(message) = error {
        written.push(ResultItem::Text(format!("Script error:\n{message}").into()));
    }
    let mut result = vec![ResultItem::Text(
        format!(
            "{}\nWall time {} seconds\nOutput:\n",
            status.line(),
            wall_seconds(wall)
        )
        .into(),
    )];
    let (kept, cut) = cut(written, budget);
    let cut = cut.map(|cut| OutputCut {
        item: cut.item + result.len(),
        ..cut
    });
    result.extend(kept);
    Rendered { items: result, cut }
}

fn cut(items: Vec<ResultItem>, budget: TokenCount) -> (Vec<ResultItem>, Option<OutputCut>) {
    let total: usize = items
        .iter()
        .map(|item| match item {
            ResultItem::Text(text) => text.len(),
            ResultItem::Image(_) => 0,
        })
        .sum();
    let allowed = usize::try_from(budget.0.max(0))
        .unwrap_or(usize::MAX)
        .saturating_mul(BYTES_PER_TOKEN);
    if total <= allowed {
        return (items, None);
    }
    let original = total.div_ceil(BYTES_PER_TOKEN);
    let head_end = allowed / 2;
    let tail_start = total - allowed / 2;
    let mut kept = Vec::with_capacity(items.len() + 1);
    let mut offset = 0;
    let mut marked = false;
    let mut removed = 0;
    let mut pieces: Vec<(usize, String, String, bool)> = Vec::new();
    for (index, item) in items.iter().enumerate() {
        let ResultItem::Text(text) = item else {
            continue;
        };
        let (start, end) = (offset, offset + text.len());
        offset = end;
        let mut head = head_end.clamp(start, end) - start;
        while !text.is_char_boundary(head) {
            head -= 1;
        }
        let mut tail = tail_start.clamp(start, end) - start;
        while !text.is_char_boundary(tail) {
            tail += 1;
        }
        let tail = tail.max(head);
        removed += tail - head;
        let holds_the_cut = !marked && end > head_end;
        marked = marked || holds_the_cut;
        pieces.push((
            index,
            text[..head].to_owned(),
            text[tail..].to_owned(),
            holds_the_cut,
        ));
    }
    let marker = format!("…{} tokens truncated…", removed.div_ceil(BYTES_PER_TOKEN));
    let warning = format!("Warning: truncated output (original token count: {original})\n");
    let mut pieces = pieces.into_iter().peekable();
    let mut warned = false;
    let mut stated = None;
    for (index, item) in items.into_iter().enumerate() {
        match item {
            ResultItem::Image(reference) => kept.push(ResultItem::Image(reference)),
            ResultItem::Text(_) => {
                let Some((_, head, tail, holds_the_cut)) =
                    pieces.next_if(|(at, _, _, _)| *at == index)
                else {
                    continue;
                };
                let mut text = String::new();
                if !warned {
                    text.push_str(&warning);
                    warned = true;
                }
                text.push_str(&head);
                if holds_the_cut {
                    stated = Some(OutputCut {
                        item: kept.len(),
                        marker_at: bytes(text.len()),
                        removed: bytes(removed),
                        warning: bytes(warning.len()),
                    });
                    text.push_str(&marker);
                }
                text.push_str(&tail);
                if !text.is_empty() {
                    kept.push(ResultItem::Text(text.into()));
                }
            }
        }
    }
    (kept, stated)
}

fn bytes(count: usize) -> ByteCount {
    ByteCount(u64::try_from(count).unwrap_or(u64::MAX))
}
