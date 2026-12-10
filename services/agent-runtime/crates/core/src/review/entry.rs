use serde_json::{Map, Value};

use crate::ids::{AttachmentId, ByteCount, MediaType};
use crate::review::list::ReviewImage;

const MEMBERS_OF_AN_IMAGE: [&str; 4] = ["type", "attachment_ref", "size_bytes", "mimeType"];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shape {
    Object,
    McpResult,
    CustomResult,
}

fn image_of(held: &Map<String, Value>) -> Option<ReviewImage> {
    Some(ReviewImage {
        attachment: AttachmentId(held.get("attachment_ref")?.as_str()?.to_owned()),
        media_type: MediaType(held.get("mimeType")?.as_str()?.to_owned()),
        size: ByteCount(held.get("size_bytes")?.as_u64()?),
    })
}

fn blocks_of(shape: Shape, result: &Value) -> (String, Vec<ReviewImage>) {
    let mut texts = Vec::new();
    let mut images = Vec::new();
    let blocks = result.get("content").and_then(Value::as_array);
    for block in blocks.into_iter().flatten() {
        match block.get("type").and_then(Value::as_str) {
            Some("text") => {
                if let Some(text) = block.get("text").and_then(Value::as_str) {
                    texts.push(text.to_owned());
                }
            }
            Some("image") => images.extend(block.as_object().and_then(image_of)),
            Some("resource") => images.extend(
                block
                    .get("resource")
                    .and_then(Value::as_object)
                    .and_then(image_of),
            ),
            Some("document" | "search_result") if shape == Shape::CustomResult => {
                texts.push(block.to_string());
            }
            _ => {}
        }
    }
    if texts.is_empty()
        && let Some(structured) = result.get("structuredContent")
    {
        texts.push(structured.to_string());
    }
    (texts.join("\n"), images)
}

pub fn entry_of(shape: Shape, data: &str) -> (String, Vec<ReviewImage>) {
    let Ok(value) = serde_json::from_str::<Value>(data) else {
        return (data.to_owned(), Vec::new());
    };
    match (shape, value) {
        (Shape::Object, Value::Object(mut object)) => {
            let image = image_of(&object);
            if image.is_some() {
                for member in MEMBERS_OF_AN_IMAGE {
                    object.shift_remove(member);
                }
            }
            (
                Value::Object(object).to_string(),
                image.into_iter().collect(),
            )
        }
        (Shape::Object, value) => (value.to_string(), Vec::new()),
        (Shape::McpResult | Shape::CustomResult, value) => blocks_of(shape, &value),
    }
}

#[cfg(test)]
mod tests;
