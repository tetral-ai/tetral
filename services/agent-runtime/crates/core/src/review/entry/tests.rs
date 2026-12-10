use super::{Shape, entry_of};
use crate::ids::{AttachmentId, ByteCount, MediaType};
use crate::review::list::ReviewImage;

fn image(reference: &str, media_type: &str, size: u64) -> ReviewImage {
    ReviewImage {
        attachment: AttachmentId(reference.to_owned()),
        media_type: MediaType(media_type.to_owned()),
        size: ByteCount(size),
    }
}

#[test]
fn the_result_of_a_built_in_tool_is_listed_as_its_object_and_its_image_apart() {
    assert_eq!(
        (
            entry_of(Shape::Object, r#"{"stdout":"built\n","exit_code":0}"#),
            entry_of(
                Shape::Object,
                r#"{"type":"image","attachment_ref":"att_1","size_bytes":7,"mimeType":"image/png","drive_sync":"synced"}"#
            ),
            entry_of(Shape::Object, r#""text""#),
            entry_of(Shape::Object, "not JSON"),
        ),
        (
            (r#"{"stdout":"built\n","exit_code":0}"#.to_owned(), vec![]),
            (
                r#"{"drive_sync":"synced"}"#.to_owned(),
                vec![image("att_1", "image/png", 7)]
            ),
            (r#""text""#.to_owned(), vec![]),
            ("not JSON".to_owned(), vec![]),
        )
    );
}

#[test]
fn the_result_of_an_mcp_tool_is_listed_as_its_text_blocks_or_else_its_structured_content() {
    let mixed = r#"{"content":[
        {"type":"text","text":"first"},
        {"type":"image","attachment_ref":"att_1","size_bytes":7,"mimeType":"image/png"},
        {"type":"resource","resource":{"uri":"file:///a","attachment_ref":"att_2","size_bytes":9,"mimeType":"image/jpeg"}},
        {"type":"document","title":"left out"},
        {"type":"text","text":"second"}
    ],"structuredContent":{"left":"out"}}"#;
    assert_eq!(
        (
            entry_of(Shape::McpResult, mixed),
            entry_of(
                Shape::McpResult,
                r#"{"content":[],"structuredContent":{"rows":[1,2]}}"#
            ),
            entry_of(Shape::McpResult, r#"{"content":[]}"#),
        ),
        (
            (
                "first\nsecond".to_owned(),
                vec![
                    image("att_1", "image/png", 7),
                    image("att_2", "image/jpeg", 9)
                ]
            ),
            (r#"{"rows":[1,2]}"#.to_owned(), vec![]),
            (String::new(), vec![]),
        )
    );
}

#[test]
fn the_result_of_a_custom_tool_is_listed_with_its_documents_and_search_results_as_stored() {
    let sent = r#"{"content":[
        {"type":"text","text":"found"},
        {"type":"document","attachment_ref":"att_3","mimeType":"application/pdf"},
        {"type":"search_result","title":"A page","source":"https://example.com"},
        {"type":"image","attachment_ref":"att_4","size_bytes":11,"mimeType":"image/webp"}
    ],"is_error":true}"#;
    assert_eq!(
        entry_of(Shape::CustomResult, sent),
        (
            [
                "found",
                r#"{"type":"document","attachment_ref":"att_3","mimeType":"application/pdf"}"#,
                r#"{"type":"search_result","title":"A page","source":"https://example.com"}"#,
            ]
            .join("\n"),
            vec![image("att_4", "image/webp", 11)]
        )
    );
}
