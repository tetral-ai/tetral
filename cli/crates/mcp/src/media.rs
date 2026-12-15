use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use protocol::image::{Acceptance, Dimensions, Format, HEADER_MAX_BYTES, SIGNATURE_BYTES};
use protocol::tool::{ImageMime, Object};
use serde_json::{Value, json};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Media {
    pub decoded: u64,
    pub encoded: usize,
}

pub(crate) fn check(content: &mut [Object]) -> Result<Media, usize> {
    let mut media = Media {
        decoded: 0,
        encoded: 0,
    };
    for (index, block) in content.iter_mut().enumerate() {
        let Some((string, mime)) = media_of(block) else {
            continue;
        };
        let decoded = STANDARD.decode(string).map_err(|_| index)?;
        let characters = string.len();
        if let Some(text) = mime.and_then(|mime| refusal(mime, &decoded)) {
            *block = text;
        } else {
            media.decoded += decoded.len() as u64;
            media.encoded += characters;
        }
    }
    Ok(media)
}

fn media_of(block: &Object) -> Option<(&str, Option<&str>)> {
    fn mime(object: &Object) -> Option<&str> {
        object.get("mimeType").and_then(Value::as_str)
    }
    match block.get("type").and_then(Value::as_str)? {
        "image" => Some((block.get("data")?.as_str()?, mime(block))),
        "audio" => Some((block.get("data")?.as_str()?, None)),
        "resource" => {
            let resource = block.get("resource")?.as_object()?;
            Some((resource.get("blob")?.as_str()?, mime(resource)))
        }
        _ => None,
    }
}

fn refusal(mime: &str, bytes: &[u8]) -> Option<Object> {
    let named: ImageMime = serde_json::from_value(json!(mime)).ok()?;
    let format = Format::of(&bytes[..bytes.len().min(SIGNATURE_BYTES)])?;
    if format.mime() != named {
        return None;
    }
    let dimensions = format.dimensions(&bytes[..bytes.len().min(HEADER_MAX_BYTES)])?;
    let size = bytes.len() as u64;
    Acceptance::default().check(size, dimensions).err()?;
    let Dimensions { width, height } = dimensions;
    let acceptance = Acceptance::default();
    let text = format!(
        "Image omitted: it is {size} bytes and {width}x{height} pixels, larger than the \
         supported models accept (at most {} bytes, {} pixels per side and {} patches of \
         32x32 pixels).",
        acceptance.max_bytes, acceptance.max_side, acceptance.max_patches
    );
    match json!({"type": "text", "text": text}) {
        Value::Object(block) => Some(block),
        _ => unreachable!("a JSON object"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn block(value: Value) -> Object {
        match value {
            Value::Object(block) => block,
            _ => panic!("an object"),
        }
    }

    #[test]
    fn media_strings_decode_only_as_padded_standard_base64() {
        for (data, valid) in [
            ("QQ==", true),
            ("QR==", false),
            ("", true),
            ("QQ", false),
            ("QQ==\n", false),
            ("Q\nQ==", false),
            ("-_8=", false),
            ("+/8=", true),
            ("QQ=A", false),
        ] {
            let mut content = vec![block(
                json!({"type": "audio", "data": data, "mimeType": "audio/wav"}),
            )];
            assert_eq!(check(&mut content).is_ok(), valid, "{data:?}");
        }
    }
}
