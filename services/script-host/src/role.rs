use ring::signature::{ED25519, UnparsedPublicKey};
use tonic::Status;
use tonic::metadata::MetadataMap;

const PREFIX: &str = "tetral-role";
const RUNTIME: &[u8] = b"runtime";
const PUBLIC_KEY_BYTES: usize = 32;
const SIGNATURE_BYTES: usize = 64;
const TOKEN_LIMIT: usize = 512;

#[derive(Clone)]
pub struct RoleKey {
    public_key: [u8; PUBLIC_KEY_BYTES],
}

impl RoleKey {
    pub fn parse(text: &str) -> Option<RoleKey> {
        let public_key = decode(text.trim())?.try_into().ok()?;
        Some(RoleKey { public_key })
    }

    pub fn admit_runtime(&self, metadata: &MetadataMap) -> Result<(), Status> {
        let token = bearer_token(metadata).ok_or_else(unauthenticated)?;
        let role = signed_role(&self.public_key, token).ok_or_else(unauthenticated)?;
        if role != RUNTIME {
            return Err(Status::permission_denied("permission denied"));
        }
        Ok(())
    }
}

fn unauthenticated() -> Status {
    Status::unauthenticated("unauthenticated")
}

fn bearer_token(metadata: &MetadataMap) -> Option<&str> {
    let mut values = metadata.get_all("authorization").iter();
    let (Some(value), None) = (values.next(), values.next()) else {
        return None;
    };
    let (prefix, token) = value.to_str().ok()?.trim().split_once(' ')?;
    let token = token.trim();
    if !prefix.eq_ignore_ascii_case("bearer") || token.is_empty() || token.contains(' ') {
        return None;
    }
    Some(token)
}

fn signed_role(public_key: &[u8; PUBLIC_KEY_BYTES], token: &str) -> Option<Vec<u8>> {
    if token.len() > TOKEN_LIMIT {
        return None;
    }
    let mut parts = token.split('.');
    let (Some(prefix), Some(role), Some(signature), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return None;
    };
    if prefix != PREFIX {
        return None;
    }
    let signature = decode(signature)?;
    if signature.len() != SIGNATURE_BYTES {
        return None;
    }
    let signed = &token[..prefix.len() + 1 + role.len()];
    UnparsedPublicKey::new(&ED25519, public_key)
        .verify(signed.as_bytes(), &signature)
        .ok()?;
    decode(role)
}

fn decode(text: &str) -> Option<Vec<u8>> {
    let mut bits: u32 = 0;
    let mut count = 0;
    let mut out = Vec::with_capacity(text.len() * 3 / 4);
    for byte in text.bytes() {
        let value = match byte {
            b'A'..=b'Z' => byte - b'A',
            b'a'..=b'z' => byte - b'a' + 26,
            b'0'..=b'9' => byte - b'0' + 52,
            b'-' => 62,
            b'_' => 63,
            _ => return None,
        };
        bits = (bits << 6) | u32::from(value);
        count += 6;
        if count >= 8 {
            count -= 8;
            out.push(u8::try_from((bits >> count) & 0xff).ok()?);
        }
    }
    if count >= 6 || bits & ((1 << count) - 1) != 0 {
        return None;
    }
    Some(out)
}
