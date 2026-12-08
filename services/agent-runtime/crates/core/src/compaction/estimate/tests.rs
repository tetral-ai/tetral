use super::*;
use crate::ids::{AttachmentId, ModelToolCallId};

fn limits(native: i64, supply: i64, input: Option<i64>) -> WindowLimits {
    WindowLimits {
        native_context_window: TokenCount(native),
        supply_context_window: TokenCount(supply),
        supply_input_limit: input.map(TokenCount),
        output_limit: TokenCount(64_000),
    }
}

fn entry(sequence: i64, kind: EntryKind, parts: Vec<ContextPart>) -> Arc<ContextEntry> {
    Arc::new(ContextEntry {
        sequence: ContextSequence(sequence),
        kind,
        source: None,
        input: None,
        notice: None,
        request: None,
        parts,
    })
}

fn media(media_type: &str) -> ContextPart {
    ContextPart::Media {
        attachment: AttachmentId("att_1".to_owned()),
        media_type: MediaType(media_type.to_owned()),
    }
}

fn reply_with_a_result(request: &ModelRequestId, result: &str) -> Arc<ContextEntry> {
    let call = ModelToolCallId("call_1".to_owned());
    Arc::new(ContextEntry {
        sequence: ContextSequence(2),
        kind: EntryKind::Assistant,
        source: None,
        input: None,
        notice: None,
        request: Some(request.clone()),
        parts: vec![
            ContextPart::Text("I will read the file.".into()),
            ContextPart::Reasoning {
                text: "x".repeat(4_000).into(),
                provider_metadata: Some("y".repeat(4_000).into()),
            },
            ContextPart::ToolCall {
                call: call.clone(),
                tool: "exec_command".into(),
                input: r#"{"cmd":"cat notes.txt"}"#.into(),
            },
            ContextPart::ToolResult {
                call,
                output: ToolOutput::Text(result.into()),
                is_error: false,
            },
        ],
    })
}

#[test]
fn the_window_is_the_agents_limit_or_its_providers_default_and_never_more_than_the_supply_gives() {
    let window = |provider, pinned: Option<i64>, limits| {
        effective_window(provider, pinned.map(TokenCount), &limits).0
    };
    assert_eq!(
        [
            window("openai", None, limits(1_050_000, 1_050_000, None)),
            window("openai", None, limits(1_050_000, 272_000, None)),
            window("openai", Some(400_000), limits(1_050_000, 272_000, None)),
            window(
                "openai",
                Some(1_050_000),
                limits(1_050_000, 1_050_000, None)
            ),
            window("openai", None, limits(200_000, 200_000, None)),
            window("anthropic", None, limits(1_000_000, 1_000_000, None)),
            window("anthropic", None, limits(1_000_000, 600_000, None)),
            window("anthropic", None, limits(1_000_000, 300_000, None)),
            window(
                "anthropic",
                Some(1_000_000),
                limits(1_000_000, 1_000_000, None)
            ),
            window(
                "anthropic",
                Some(64_000),
                limits(1_000_000, 1_000_000, None)
            ),
            window("anthropic", None, limits(200_000, 200_000, None)),
            window("anthropic", None, limits(999_999, 999_999, None)),
            window(
                "anthropic",
                None,
                limits(1_000_000, 1_000_000, Some(500_000))
            ),
            window(
                "anthropic",
                Some(900_000),
                limits(1_000_000, 1_000_000, Some(500_000))
            ),
            window("anthropic", None, limits(1_000_000, 300_000, Some(350_000))),
        ],
        [
            258_000, 258_000, 272_000, 1_050_000, 200_000, 400_000, 400_000, 300_000, 1_000_000,
            64_000, 200_000, 999_999, 400_000, 500_000, 350_000,
        ]
    );
}

#[test]
fn the_ceiling_leaves_a_tenth_of_the_window_and_at_least_sixteen_thousand_tokens() {
    let windows = [
        0, 15_999, 16_000, 32_000, 100_000, 160_000, 160_001, 200_000, 258_000, 262_144, 400_000,
        1_050_000,
    ];
    assert_eq!(
        windows.map(|window| ceiling_of(TokenCount(window)).0),
        [
            0, 0, 0, 16_000, 84_000, 144_000, 144_000, 180_000, 232_200, 235_929, 360_000, 945_000,
        ]
    );
}

#[test]
fn a_background_summary_is_due_from_eighty_five_hundredths_of_the_ceiling_up_to_the_ceiling() {
    let due = |estimate, ceiling| background_due(TokenCount(estimate), TokenCount(ceiling));
    assert_eq!(
        [
            due(197_369, 232_200),
            due(197_370, 232_200),
            due(232_199, 232_200),
            due(232_200, 232_200),
            due(305_999, 360_000),
            due(306_000, 360_000),
            due(359_999, 360_000),
            due(360_000, 360_000),
            due(13_599, 16_000),
            due(13_600, 16_000),
            due(0, 0),
        ],
        [
            false, true, true, false, false, true, true, false, false, true, false
        ]
    );
}

#[test]
fn a_summary_request_may_answer_with_what_the_window_leaves_and_at_most_the_models_own_limit() {
    let limit = |window, output, estimate| {
        summary_output_limit(TokenCount(window), TokenCount(output), TokenCount(estimate)).0
    };
    assert_eq!(
        [
            limit(200_000, 64_000, 100_000),
            limit(200_000, 64_000, 150_000),
            limit(200_000, 64_000, 190_000),
            limit(200_000, 8_000, 100_000),
            limit(150_000, 64_000, 100_001),
            limit(200_000, 64_000, 200_000),
            limit(200_000, 64_000, 250_000),
            limit(200_000, 0, 100_000),
        ],
        [64_000, 32_000, 10_000, 8_000, 34_998, 1, 1, 1]
    );
}

#[test]
fn a_text_counts_a_token_for_each_four_bytes_begun_an_image_1500_and_a_pdf_2000() {
    let with_media = entry(
        1,
        EntryKind::User,
        vec![media("image/png"), media("application/pdf")],
    );
    let result_with_media = entry(
        2,
        EntryKind::Assistant,
        vec![ContextPart::ToolResult {
            call: ModelToolCallId("call_1".to_owned()),
            output: ToolOutput::Parts(vec![
                ToolResultPart::Text("abcde".into()),
                ToolResultPart::Media {
                    attachment: AttachmentId("att_2".to_owned()),
                    media_type: MediaType("image/jpeg".to_owned()),
                },
            ]),
            is_error: false,
        }],
    );
    assert_eq!(
        (
            ["", "abc", "abcd", "abcde", "好"].map(|text| text_tokens(text).0),
            entry_tokens(&with_media).0,
            entry_tokens(&result_with_media).0,
            parts_tokens(&[
                ContextPart::Text("abc".into()),
                ContextPart::Text("abc".into())
            ])
            .0,
            entry_tokens(&reply_with_a_result(
                &ModelRequestId("mreq_1".to_owned()),
                "abcde"
            ))
            .0,
        ),
        (
            [0, 1, 1, 2, 1],
            3_500,
            1_502,
            2,
            6 + 1_000 + 1_000 + 3 + 6 + 2
        )
    );
}

#[test]
fn an_estimate_adds_to_the_last_answers_usage_only_what_its_request_did_not_carry() {
    let request = ModelRequestId("mreq_base".to_owned());
    let usage = Usage {
        input: TokenCount(777),
        input_uncached: Some(TokenCount(60_000)),
        cache_read: Some(TokenCount(25_000)),
        cache_creation: Some(TokenCount(5_000)),
        output: TokenCount(10_000),
        reasoning_output: Some(TokenCount(9_000)),
        total: Some(TokenCount(999_999)),
        provider_usage: None,
    };
    let base = EstimateBase {
        usage: &usage,
        request: &request,
        through: ContextSequence(1),
    };
    let history = |result: &str| {
        vec![
            entry(
                1,
                EntryKind::User,
                vec![ContextPart::Text("z".repeat(40_000).into())],
            ),
            reply_with_a_result(&request, result),
            entry(
                3,
                EntryKind::User,
                vec![ContextPart::Text("u".repeat(400).into())],
            ),
        ]
    };
    let ascii = history(&"r".repeat(4_000));
    let chinese = history(&"好".repeat(4_000));
    let prompt = TokenCount(1_000);
    let bare = Usage {
        output: TokenCount(10),
        ..Usage::default()
    };
    assert_eq!(
        (
            request_estimate(Some(base), prompt, &[], &ascii).0,
            request_estimate(Some(base), prompt, &ascii[..1], &chinese).0,
            request_estimate(None, prompt, &ascii[..1], &ascii[2..]).0,
            usage_tokens(&bare).0,
        ),
        (101_100, 103_100, 1_000 + 10_000 + 100, 10)
    );
}

#[test]
fn a_prompt_counts_each_segment_and_each_part_of_each_tool_by_itself() {
    use crate::prompt::{CacheHint, SegmentKind};
    let segment = |text: &str| SystemSegment {
        kind: SegmentKind::Base,
        cache: CacheHint::Stable,
        text: text.into(),
    };
    let tool = ToolSpec {
        name: "edit".into(),
        description: "abcde".into(),
        input_schema: r#"{"a":1}"#.into(),
    };
    assert_eq!(
        prompt_tokens(&[segment("abc"), segment("abcde")], &[tool]).0,
        1 + 2 + 1 + 2 + 2
    );
}
