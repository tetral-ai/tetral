use std::sync::Arc;

use super::{CarriedResults, ListBounds, ListEntry, ListSequence, ReviewImage, ReviewList};
use crate::ids::{AttachmentId, ByteCount, MediaType, TokenCount};

const BOUNDS: ListBounds = ListBounds {
    result: TokenCount(6_000),
    list: ByteCount(8_000_000),
};

fn image(reference: &str, size: u64) -> ReviewImage {
    ReviewImage {
        attachment: AttachmentId(reference.to_owned()),
        media_type: MediaType("image/png".to_owned()),
        size: ByteCount(size),
    }
}

fn entry(sequence: u64, tool: &str, text: &str, images: Vec<ReviewImage>) -> Arc<ListEntry> {
    Arc::new(ListEntry {
        sequence: ListSequence(sequence),
        tool: tool.into(),
        text: text.into(),
        images,
    })
}

fn sequences(carried: &CarriedResults) -> Vec<u64> {
    carried
        .entries
        .iter()
        .map(|entry| entry.sequence.0)
        .collect()
}

#[test]
fn a_result_is_listed_under_the_next_number_with_its_text_cut_to_the_bound_of_one_result() {
    let mut list = ReviewList::default();
    list.add("read_file", "short", vec![image("att_1", 9)], BOUNDS);
    list.add(
        "exec_command",
        &"x".repeat(24_004),
        Vec::new(),
        ListBounds {
            result: TokenCount(6_000),
            list: ByteCount(8_000_000),
        },
    );
    assert_eq!(
        (list.added(), list.after(ListSequence(0))),
        (
            ListSequence(2),
            CarriedResults {
                entries: vec![
                    entry(1, "read_file", "short", vec![image("att_1", 9)]),
                    entry(
                        2,
                        "exec_command",
                        &format!(
                            "{}…1 tokens truncated…{}",
                            "x".repeat(12_000),
                            "x".repeat(12_000)
                        ),
                        Vec::new()
                    ),
                ],
                left_out: 0,
                through: ListSequence(2),
            }
        )
    );
}

#[test]
fn a_list_past_its_size_drops_its_oldest_results_and_a_review_counts_them_as_left_out() {
    let bounds = |list| ListBounds {
        result: TokenCount(6_000),
        list: ByteCount(list),
    };
    let filled = |list| {
        let mut held = ReviewList::default();
        held.add("first", "aaaa", vec![image("att_1", 96)], bounds(list));
        held.add("second", "bbbb", Vec::new(), bounds(list));
        held.add("third", "cccc", Vec::new(), bounds(list));
        held.after(ListSequence(0))
    };
    let (whole, one_byte_less) = (filled(108), filled(107));
    assert_eq!(
        (
            sequences(&whole),
            whole.left_out,
            sequences(&one_byte_less),
            one_byte_less.left_out,
            one_byte_less.through,
        ),
        (vec![1, 2, 3], 0, vec![2, 3], 1, ListSequence(3))
    );
}

#[test]
fn a_review_carries_the_newest_results_after_its_cursor_up_to_ten_thousand_tokens_and_stops_at_the_first_that_does_not_fit()
 {
    let mut list = ReviewList::default();
    list.add("small", "tiny", Vec::new(), BOUNDS);
    list.add("large", &"l".repeat(16_001), Vec::new(), BOUNDS);
    list.add("mid", &"m".repeat(16_000), Vec::new(), BOUNDS);
    list.add("new", &"n".repeat(8_000), Vec::new(), BOUNDS);
    let from_the_start = list.after(ListSequence(0));
    let mut exact = ReviewList::default();
    exact.add("old", &"o".repeat(20_000), Vec::new(), BOUNDS);
    exact.add("new", &"n".repeat(20_000), Vec::new(), BOUNDS);
    let mut one_past = ReviewList::default();
    one_past.add("old", &"o".repeat(20_001), Vec::new(), BOUNDS);
    one_past.add("new", &"n".repeat(20_000), Vec::new(), BOUNDS);
    assert_eq!(
        (
            sequences(&from_the_start),
            from_the_start.left_out,
            from_the_start.through,
            sequences(&list.after(ListSequence(3))),
            list.after(ListSequence(4)),
            list.after(ListSequence(9)),
            sequences(&exact.after(ListSequence(0))),
            sequences(&one_past.after(ListSequence(0))),
            one_past.after(ListSequence(0)).left_out,
        ),
        (
            vec![3, 4],
            2,
            ListSequence(4),
            vec![4],
            CarriedResults {
                entries: Vec::new(),
                left_out: 0,
                through: ListSequence(4),
            },
            CarriedResults {
                entries: Vec::new(),
                left_out: 0,
                through: ListSequence(4),
            },
            vec![1, 2],
            vec![2],
            1,
        )
    );
}
