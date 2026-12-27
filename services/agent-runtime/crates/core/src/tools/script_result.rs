use std::time::Duration;

use crate::ids::{ByteCount, CellId, TokenCount};
use crate::ports::script_port::{CellEnd, OutputCut, OutputItem, ResultItem};
use crate::tools::script_output::{Gap, Output};

const BYTES_PER_TOKEN: u64 = 4;
const MOST_COUNTED_BYTES: u64 = i64::MAX as u64;
const COULD_NOT_START: &str =
    "The script could not be started and did not run. You may retry with a fresh execute call.";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ending {
    Completed,
    Failed,
    Terminated,
}

impl Ending {
    fn word(self) -> &'static str {
        match self {
            Ending::Completed => "completed",
            Ending::Failed => "failed",
            Ending::Terminated => "terminated",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Status {
    Ended(Ending),
    EndedInItsCell(CellId, Ending),
    Running(CellId),
}

impl Status {
    pub fn of(end: &CellEnd, cell: &CellId) -> Status {
        match end {
            CellEnd::Completed => Status::Ended(Ending::Completed),
            CellEnd::Failed(_) => Status::Ended(Ending::Failed),
            CellEnd::Yielded => Status::Running(cell.clone()),
            CellEnd::Terminated => Status::Ended(Ending::Terminated),
        }
    }

    pub fn in_its_cell(self, cell: &CellId) -> Status {
        match self {
            Status::Ended(ending) => Status::EndedInItsCell(cell.clone(), ending),
            status => status,
        }
    }

    fn line(&self) -> String {
        match self {
            Status::Ended(ending) => format!("Script {}", ending.word()),
            Status::EndedInItsCell(cell, ending) => {
                format!("Script with cell ID {} {}", cell.0, ending.word())
            }
            Status::Running(cell) => format!("Script running with cell ID {}", cell.0),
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
        &Status::Ended(Ending::Failed),
        wall,
        Output::whole(Vec::new()),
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
    output: Output,
    error: Option<&str>,
    budget: TokenCount,
) -> Rendered {
    let Output {
        items,
        gap,
        images_left_out,
    } = output;
    let mut written: Vec<ResultItem> = Vec::with_capacity(items.len() + 1);
    let mut lost = None;
    for (index, item) in items.into_iter().enumerate() {
        let here = gap.filter(|gap| gap.item == index);
        match item {
            OutputItem::Text(text) if text.is_empty() && here.is_none() => continue,
            OutputItem::Text(text) => written.push(ResultItem::Text(text)),
            OutputItem::Image(reference) => written.push(ResultItem::Image(reference)),
        }
        if let Some(here) = here {
            lost = Some(Gap {
                item: written.len() - 1,
                ..here
            });
        }
    }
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
    let (kept, cut) = cut(written, lost, budget);
    let cut = cut.map(|cut| OutputCut {
        item: cut.item + result.len(),
        ..cut
    });
    result.extend(kept);
    if images_left_out > 0 {
        result.push(ResultItem::Text(
            format!("[{images_left_out} image(s) omitted: output limit reached]").into(),
        ));
    }
    Rendered { items: result, cut }
}

struct Place {
    start: u64,
    end: u64,
    lost: Option<(usize, u64)>,
}

impl Place {
    fn head(&self, text: &str, head_end: u64) -> usize {
        let whole = self.lost.map_or(text.len(), |(at, _)| at);
        let mut head = offset(head_end.saturating_sub(self.start)).min(whole);
        while !text.is_char_boundary(head) {
            head -= 1;
        }
        head
    }

    fn tail(&self, text: &str, tail_start: u64) -> usize {
        let (from, lost) = self.lost.unwrap_or((0, 0));
        let mut tail = offset(tail_start.saturating_sub(self.start.saturating_add(lost)))
            .clamp(from, text.len());
        while !text.is_char_boundary(tail) {
            tail += 1;
        }
        tail
    }
}

fn offset(bytes: u64) -> usize {
    usize::try_from(bytes).unwrap_or(usize::MAX)
}

fn length(text: &str) -> u64 {
    u64::try_from(text.len()).unwrap_or(u64::MAX)
}

fn cut(
    items: Vec<ResultItem>,
    gap: Option<Gap>,
    budget: TokenCount,
) -> (Vec<ResultItem>, Option<OutputCut>) {
    let mut total: u64 = 0;
    let mut lost_from_to = None;
    let mut places = Vec::with_capacity(items.len());
    for (index, item) in items.iter().enumerate() {
        let ResultItem::Text(text) = item else {
            continue;
        };
        let start = total;
        let lost = gap
            .filter(|gap| gap.item == index)
            .map(|gap| (gap.at, gap.bytes.0));
        total = total.saturating_add(length(text));
        if let Some((at, bytes)) = lost {
            let from = start.saturating_add(length(&text[..at]));
            lost_from_to = Some((from, from.saturating_add(bytes)));
            total = total.saturating_add(bytes);
        }
        places.push((
            index,
            Place {
                start,
                end: total,
                lost,
            },
        ));
    }
    let allowed = u64::try_from(budget.0.max(0))
        .unwrap_or(u64::MAX)
        .saturating_mul(BYTES_PER_TOKEN);
    if total <= allowed && lost_from_to.is_none() {
        return (items, None);
    }
    let original = total.min(MOST_COUNTED_BYTES).div_ceil(BYTES_PER_TOKEN);
    let (mut head_end, mut tail_start) = (allowed / 2, total.saturating_sub(allowed / 2));
    if let Some((from, to)) = lost_from_to {
        head_end = head_end.min(from);
        tail_start = tail_start.max(to);
    }
    let mut kept = Vec::with_capacity(items.len() + 1);
    let mut marked = false;
    let mut removed: u64 = 0;
    let mut pieces: Vec<(usize, String, String, bool)> = Vec::new();
    for (index, place) in places {
        let ResultItem::Text(text) = &items[index] else {
            continue;
        };
        let head = place.head(text, head_end);
        let tail = place.tail(text, tail_start).max(head);
        let lost = place.lost.map_or(0, |(_, bytes)| bytes);
        removed = removed
            .saturating_add(length(&text[head..tail]))
            .saturating_add(lost);
        let holds_the_cut = !marked && place.end > head_end;
        marked = marked || holds_the_cut;
        pieces.push((
            index,
            text[..head].to_owned(),
            text[tail..].to_owned(),
            holds_the_cut,
        ));
    }
    let removed = removed.min(MOST_COUNTED_BYTES);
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
                        removed: ByteCount(removed),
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
