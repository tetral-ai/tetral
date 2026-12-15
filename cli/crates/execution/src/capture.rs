use std::collections::VecDeque;

use protocol::field::Count;
use protocol::tool::StreamSnapshot;

use crate::report::StreamOutput;

pub const STORED_HALF_BYTES: usize = 524_288;

pub struct StreamCapture {
    cumulative: Retained,
    window: Retained,
    totals: Totals,
}

pub struct Window {
    retained: Retained,
    totals: Totals,
}

#[derive(Clone, Copy, Default)]
struct Totals {
    bytes: u64,
    lines: u64,
}

struct Retained {
    head_capacity: usize,
    tail_capacity: usize,
    head: Vec<u8>,
    tail: VecDeque<u8>,
    written: u64,
    head_split_start: Option<usize>,
    tail_split_end: Option<u64>,
    utf8: Utf8Boundary,
}

impl StreamCapture {
    pub fn new() -> StreamCapture {
        StreamCapture::with_halves(STORED_HALF_BYTES, STORED_HALF_BYTES)
    }

    pub fn with_halves(head: usize, tail: usize) -> StreamCapture {
        StreamCapture {
            cumulative: Retained::new(head, tail),
            window: Retained::new(head, tail),
            totals: Totals::default(),
        }
    }

    pub fn write(&mut self, bytes: &[u8]) {
        self.totals.bytes += bytes.len() as u64;
        self.totals.lines += bytes.iter().filter(|byte| **byte == b'\n').count() as u64;
        self.cumulative.write(bytes);
        self.window.write(bytes);
    }

    pub fn take_window(&mut self) -> Window {
        let empty = Retained::new(self.window.head_capacity, self.window.tail_capacity);
        Window {
            retained: std::mem::replace(&mut self.window, empty),
            totals: self.totals,
        }
    }

    pub fn window_has_output(&self) -> bool {
        self.window.written > 0
    }

    pub fn counters(&self) -> StreamSnapshot {
        StreamSnapshot {
            text: String::new(),
            total_bytes: Count::saturating(self.totals.bytes),
            total_lines: Count::saturating(self.totals.lines),
            returned_bytes: Count::saturating(0),
            truncated: false,
        }
    }

    pub fn stored_text(&self) -> String {
        let capacity = self.cumulative.head_capacity + self.cumulative.tail_capacity;
        self.cumulative
            .snapshot(self.totals, capacity, usize::MAX)
            .text
    }

    pub fn stored_bytes(&self) -> usize {
        self.cumulative.stored_bytes() + self.window.stored_bytes()
    }
}

impl Default for StreamCapture {
    fn default() -> StreamCapture {
        StreamCapture::new()
    }
}

impl StreamOutput for StreamCapture {
    fn snapshot(&self, visible_bytes: usize, visible_lines: usize) -> StreamSnapshot {
        self.cumulative
            .snapshot(self.totals, visible_bytes, visible_lines)
    }
}

impl StreamOutput for Window {
    fn snapshot(&self, visible_bytes: usize, visible_lines: usize) -> StreamSnapshot {
        self.retained
            .snapshot(self.totals, visible_bytes, visible_lines)
    }
}

impl Retained {
    fn new(head_capacity: usize, tail_capacity: usize) -> Retained {
        Retained {
            head_capacity,
            tail_capacity,
            head: Vec::new(),
            tail: VecDeque::new(),
            written: 0,
            head_split_start: None,
            tail_split_end: None,
            utf8: Utf8Boundary::default(),
        }
    }

    fn write(&mut self, bytes: &[u8]) {
        let before = self.written;
        self.written += bytes.len() as u64;
        let tail_start = self.written.saturating_sub(self.tail_capacity as u64);
        let old_origin = before.saturating_sub(self.tail.len() as u64);
        self.tail_split_end = self.tail_split_end.filter(|end| tail_start < *end);
        if tail_start >= old_origin && tail_start < before {
            let boundary = (tail_start - old_origin) as usize;
            let first = boundary.saturating_sub(3);
            let last = (boundary + 3).min(self.tail.len());
            let mut context = [0; 7];
            for (destination, source) in context.iter_mut().zip(first..last) {
                *destination = self.tail[source];
            }
            if let Some((_, end)) = crossing_character(&context[..last - first], boundary - first) {
                self.tail_split_end = Some(old_origin + first as u64 + end as u64);
            }
        }
        let head_boundary = self.head_capacity as u64;
        self.utf8.scan(bytes, before, |start, text| {
            let end = start + text.len() as u64;
            if start < head_boundary && head_boundary < end {
                let boundary = (head_boundary - start) as usize;
                if !text.is_char_boundary(boundary) {
                    let mut first = boundary;
                    while !text.is_char_boundary(first) {
                        first -= 1;
                    }
                    self.head_split_start = Some((start + first as u64) as usize);
                }
            }
            if start < tail_start && tail_start < end {
                let mut last = (tail_start - start) as usize;
                if !text.is_char_boundary(last) {
                    while !text.is_char_boundary(last) {
                        last += 1;
                    }
                    self.tail_split_end = Some(start + last as u64);
                }
            }
        });
        let room = self.head_capacity - self.head.len();
        self.head.extend_from_slice(&bytes[..room.min(bytes.len())]);
        let kept = &bytes[bytes.len() - self.tail_capacity.min(bytes.len())..];
        let excess = (self.tail.len() + kept.len()).saturating_sub(self.tail_capacity);
        self.tail.drain(..excess);
        self.tail.extend(kept);
    }

    fn stored_bytes(&self) -> usize {
        self.head.len() + self.tail.len()
    }

    fn snapshot(
        &self,
        totals: Totals,
        visible_bytes: usize,
        visible_lines: usize,
    ) -> StreamSnapshot {
        let head_bytes = visible_bytes / 2;
        let head_lines = visible_lines / 2;
        let mut head_end = head_end(&self.head, head_bytes, head_lines);
        let tail: Vec<u8> = self.tail.iter().copied().collect();
        let tail_origin = self.written - tail.len() as u64;
        let mut tail_first = tail_start(
            &tail,
            visible_bytes - head_bytes,
            visible_lines - head_lines,
        );
        let tail_offset = tail_origin + tail_first as u64;
        let (head, tail, retained) = if head_end as u64 >= tail_offset {
            let overlap = (head_end as u64 - tail_offset) as usize;
            let mut contiguous = self.head[..head_end].to_vec();
            contiguous.extend_from_slice(&tail[(tail_first + overlap).min(tail.len())..]);
            let retained = contiguous.len();
            (valid_text(&contiguous), String::new(), retained)
        } else {
            head_end = complete_prefix_end(&self.head, head_end);
            if let Some(first) = self.head_split_start {
                head_end = head_end.min(first);
            }
            tail_first = complete_suffix_start(&tail, tail_first);
            if let Some(end) = self.tail_split_end {
                tail_first = tail_first.max((end - tail_origin) as usize);
            }
            (
                valid_text(&self.head[..head_end]),
                valid_text(&tail[tail_first..]),
                head_end + tail.len() - tail_first,
            )
        };
        let returned = head.len() + tail.len();
        let omitted = self.written.saturating_sub(retained as u64);
        let text = if omitted > 0 {
            format!("{head}\n[... {omitted} bytes truncated ...]\n{tail}")
        } else {
            format!("{head}{tail}")
        };
        StreamSnapshot {
            text,
            total_bytes: Count::saturating(totals.bytes),
            total_lines: Count::saturating(totals.lines),
            returned_bytes: Count::saturating(returned as u64),
            truncated: omitted > 0,
        }
    }
}

fn head_end(value: &[u8], max_bytes: usize, max_lines: usize) -> usize {
    if max_bytes == 0 || max_lines == 0 {
        return 0;
    }
    let limit = value.len().min(max_bytes);
    value[..limit]
        .iter()
        .enumerate()
        .filter(|(_, byte)| **byte == b'\n')
        .nth(max_lines - 1)
        .map_or(limit, |(index, _)| index + 1)
}

fn tail_start(value: &[u8], max_bytes: usize, max_lines: usize) -> usize {
    if max_bytes == 0 || max_lines == 0 {
        return value.len();
    }
    let first = value.len() - value.len().min(max_bytes);
    first + after_last_lines(&value[first..], max_lines)
}

fn valid_text(value: &[u8]) -> String {
    value.utf8_chunks().map(|chunk| chunk.valid()).collect()
}

fn complete_prefix_end(value: &[u8], end: usize) -> usize {
    crossing_character(value, end).map_or(end, |(first, _)| first)
}

fn complete_suffix_start(value: &[u8], first: usize) -> usize {
    crossing_character(value, first).map_or(first, |(_, end)| end)
}

fn crossing_character(value: &[u8], boundary: usize) -> Option<(usize, usize)> {
    let mut offset = 0;
    for chunk in value.utf8_chunks() {
        let end = offset + chunk.valid().len();
        if offset < boundary && boundary < end {
            let index = boundary - offset;
            if !chunk.valid().is_char_boundary(index) {
                let (mut first, mut last) = (index, index);
                while !chunk.valid().is_char_boundary(first) {
                    first -= 1;
                }
                while !chunk.valid().is_char_boundary(last) {
                    last += 1;
                }
                return Some((offset + first, offset + last));
            }
        }
        offset = end + chunk.invalid().len();
    }
    None
}

#[derive(Default)]
struct Utf8Boundary {
    pending: [u8; 4],
    len: usize,
}

impl Utf8Boundary {
    fn scan(&mut self, bytes: &[u8], origin: u64, mut valid: impl FnMut(u64, &str)) {
        let mut consumed = 0;
        let pending_origin = origin.saturating_sub(self.len as u64);
        while self.len > 0 && consumed < bytes.len() {
            self.pending[self.len] = bytes[consumed];
            match std::str::from_utf8(&self.pending[..self.len + 1]) {
                Ok(text) => {
                    valid(pending_origin, text);
                    self.len = 0;
                    consumed += 1;
                }
                Err(error) if error.error_len().is_none() => {
                    self.len += 1;
                    consumed += 1;
                }
                Err(_) => {
                    self.len = 0;
                }
            }
        }
        let mut offset = origin + consumed as u64;
        for chunk in bytes[consumed..].utf8_chunks() {
            valid(offset, chunk.valid());
            offset += chunk.valid().len() as u64;
            let invalid = chunk.invalid();
            if !invalid.is_empty()
                && offset + invalid.len() as u64 == origin + bytes.len() as u64
                && std::str::from_utf8(invalid).is_err_and(|error| error.error_len().is_none())
            {
                self.pending[..invalid.len()].copy_from_slice(invalid);
                self.len = invalid.len();
            }
            offset += invalid.len() as u64;
        }
    }
}

fn after_last_lines(region: &[u8], max_lines: usize) -> usize {
    let counted = region.strip_suffix(b"\n").unwrap_or(region);
    counted
        .iter()
        .enumerate()
        .rev()
        .filter(|(_, byte)| **byte == b'\n')
        .nth(max_lines - 1)
        .map_or(0, |(index, _)| index + 1)
}
