use std::collections::VecDeque;
use std::sync::Arc;

use crate::ids::ByteCount;
use crate::ports::script_port::OutputItem;

const LARGEST_IMAGE_REFERENCE: usize = 128;
const HALF_OF_THE_TEXT: usize = 262_144;
const MOST_IMAGES: usize = 32;
const MOST_COUNTED_BYTES: u64 = i64::MAX as u64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Gap {
    pub item: usize,
    pub at: usize,
    pub bytes: ByteCount,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Output {
    pub items: Vec<OutputItem>,
    pub gap: Option<Gap>,
}

impl Output {
    pub fn whole(items: Vec<OutputItem>) -> Output {
        Output { items, gap: None }
    }
}

pub fn received(items: Vec<OutputItem>) -> Vec<OutputItem> {
    items
        .into_iter()
        .map(|item| match item {
            OutputItem::Image(reference) if reference.len() > LARGEST_IMAGE_REFERENCE => {
                OutputItem::Image("".into())
            }
            item => item,
        })
        .collect()
}

#[derive(Debug)]
enum Piece {
    Text(String),
    Image(Arc<str>),
}

impl Piece {
    fn into_item(self) -> OutputItem {
        match self {
            Piece::Text(text) => OutputItem::Text(text.into()),
            Piece::Image(reference) => OutputItem::Image(reference),
        }
    }
}

fn append(last: Option<&mut Piece>, text: &str) -> Option<Piece> {
    match last {
        Some(Piece::Text(held)) => {
            held.push_str(text);
            None
        }
        Some(Piece::Image(_)) | None => Some(Piece::Text(text.to_owned())),
    }
}

#[derive(Debug, Default)]
pub struct BufferedOutput {
    head: Vec<Piece>,
    head_bytes: usize,
    tail: VecDeque<Piece>,
    tail_bytes: usize,
    written: u64,
    images: usize,
    images_left_out: u64,
}

impl BufferedOutput {
    pub fn add(&mut self, items: Vec<OutputItem>) {
        for item in items {
            match item {
                OutputItem::Text(text) => self.add_text(&text),
                OutputItem::Image(reference) => {
                    if !self.takes_an_image() {
                        continue;
                    }
                    let image = Piece::Image(reference);
                    if self.tail.is_empty() {
                        self.head.push(image);
                    } else {
                        self.tail.push_back(image);
                    }
                }
            }
        }
        self.shorten_the_tail();
    }

    fn takes_an_image(&mut self) -> bool {
        if self.images == MOST_IMAGES {
            self.images_left_out = self.images_left_out.saturating_add(1);
            return false;
        }
        self.images += 1;
        true
    }

    fn add_text(&mut self, text: &str) {
        let length = u64::try_from(text.len()).unwrap_or(u64::MAX);
        self.written = self.written.saturating_add(length).min(MOST_COUNTED_BYTES);
        let mut of_the_head = 0;
        if self.tail.is_empty() {
            of_the_head = text.len().min(HALF_OF_THE_TEXT - self.head_bytes);
            while !text.is_char_boundary(of_the_head) {
                of_the_head -= 1;
            }
        }
        let (head, tail) = text.split_at(of_the_head);
        if !head.is_empty() {
            self.head_bytes += head.len();
            let piece = append(self.head.last_mut(), head);
            self.head.extend(piece);
        }
        if !tail.is_empty() {
            self.tail_bytes += tail.len();
            let piece = append(self.tail.back_mut(), tail);
            self.tail.extend(piece);
        }
    }

    fn shorten_the_tail(&mut self) {
        let mut excess = self.tail_bytes.saturating_sub(HALF_OF_THE_TEXT);
        self.tail.retain_mut(|piece| {
            let Piece::Text(text) = piece else {
                return true;
            };
            if excess == 0 {
                return true;
            }
            let mut cut = excess.min(text.len());
            while !text.is_char_boundary(cut) {
                cut += 1;
            }
            text.drain(..cut);
            self.tail_bytes -= cut;
            excess = excess.saturating_sub(cut);
            !text.is_empty()
        });
    }

    pub fn ended_with(mut self, mut last: Vec<OutputItem>) -> Output {
        last.retain(|item| match item {
            OutputItem::Text(_) => true,
            OutputItem::Image(_) => self.takes_an_image(),
        });
        let retained = u64::try_from(self.head_bytes + self.tail_bytes).unwrap_or(u64::MAX);
        let lost = self.written.saturating_sub(retained);
        let mut pieces = self.head;
        let mut tail = self.tail;
        let mut gap = None;
        let ends_in_text = match pieces.last() {
            Some(Piece::Text(text)) => Some(text.len()),
            Some(Piece::Image(_)) | None => None,
        };
        if lost > 0 {
            if ends_in_text.is_none() {
                pieces.push(Piece::Text(String::new()));
            }
            gap = Some(Gap {
                item: pieces.len() - 1,
                at: ends_in_text.unwrap_or(0),
                bytes: ByteCount(lost),
            });
        }
        if let (Some(Piece::Text(held)), Some(Piece::Text(text))) =
            (pieces.last_mut(), tail.front())
        {
            held.push_str(text);
            tail.pop_front();
        }
        let left_out = (self.images_left_out > 0).then(|| {
            OutputItem::Text(
                format!(
                    "[{} image(s) omitted: output limit reached]",
                    self.images_left_out
                )
                .into(),
            )
        });
        Output {
            items: pieces
                .into_iter()
                .chain(tail)
                .map(Piece::into_item)
                .chain(last)
                .chain(left_out)
                .collect(),
            gap,
        }
    }
}
