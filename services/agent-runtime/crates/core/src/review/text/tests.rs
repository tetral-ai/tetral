use super::{cut_to, on_one_line, tokens_of};
use crate::ids::TokenCount;

#[test]
fn a_token_is_four_bytes_of_utf8_rounded_up() {
    assert_eq!(
        [
            tokens_of(""),
            tokens_of("a"),
            tokens_of("abcd"),
            tokens_of("abcde"),
            tokens_of("é"),
            tokens_of("ééé"),
        ],
        [
            TokenCount(0),
            TokenCount(1),
            TokenCount(1),
            TokenCount(2),
            TokenCount(1),
            TokenCount(2),
        ]
    );
}

#[test]
fn a_text_past_its_limit_keeps_half_the_limit_at_each_end_around_the_count_of_what_was_cut() {
    let at_the_limit = "a".repeat(40);
    let one_past = format!("{}{}{}", "h".repeat(20), "m", "t".repeat(20));
    let far_past = format!("{}{}{}", "h".repeat(20), "m".repeat(401), "t".repeat(20));
    let of_wide_characters = "é".repeat(30);
    assert_eq!(
        [
            cut_to(&at_the_limit, TokenCount(10)),
            cut_to(&one_past, TokenCount(10)),
            cut_to(&far_past, TokenCount(10)),
            cut_to(&of_wide_characters, TokenCount(5)),
            cut_to("abcdefgh", TokenCount(0)),
        ],
        [
            at_the_limit.clone(),
            format!("{}…1 tokens truncated…{}", "h".repeat(20), "t".repeat(20)),
            format!("{}…101 tokens truncated…{}", "h".repeat(20), "t".repeat(20)),
            format!("{}…10 tokens truncated…{}", "é".repeat(5), "é".repeat(5)),
            "…2 tokens truncated…".to_owned(),
        ]
    );
}

#[test]
fn a_line_break_inside_a_text_is_written_out_so_the_text_stays_one_line() {
    assert_eq!(
        on_one_line("first\nsecond\r\nthird\rfourth \\n kept"),
        "first\\nsecond\\r\\nthird\\rfourth \\n kept"
    );
}
