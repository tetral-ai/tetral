use ring::signature::{ED25519, UnparsedPublicKey};
use tetral_runtime_core::answers::Role;
use tetral_runtime_core::ids::BearerToken;
use tetral_runtime_core::ports::TokenPort;

const PREFIX: &str = "tetral-role";
const AGENT_CONTROLLER: &[u8] = b"agent-controller";
const PUBLIC_KEY_BYTES: usize = 32;
const SIGNATURE_BYTES: usize = 64;
const TOKEN_LIMIT: usize = 512;

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum RoleTokenError {
    #[error("the role public key is not an Ed25519 public key")]
    PublicKey,
    #[error("the role token is not a runtime role token")]
    Token,
    #[error("the runtime identity is empty or holds whitespace")]
    RuntimeId,
}

#[derive(Clone)]
pub struct RoleTokens {
    token: BearerToken,
    runtime_id: String,
    public_key: [u8; PUBLIC_KEY_BYTES],
}

impl RoleTokens {
    pub fn new(
        token: &str,
        public_key: &str,
        runtime_id: &str,
    ) -> Result<RoleTokens, RoleTokenError> {
        let key = decode(public_key.trim()).ok_or(RoleTokenError::PublicKey)?;
        let public_key: [u8; PUBLIC_KEY_BYTES] =
            key.try_into().map_err(|_| RoleTokenError::PublicKey)?;
        if runtime_id.is_empty()
            || runtime_id.len() > 128
            || runtime_id.chars().any(char::is_whitespace)
        {
            return Err(RoleTokenError::RuntimeId);
        }
        let tokens = RoleTokens {
            token: BearerToken(token.trim().to_owned()),
            runtime_id: runtime_id.to_owned(),
            public_key,
        };
        if signed_role(&tokens.public_key, &tokens.token.0).as_deref()
            != Some(b"runtime".as_slice())
        {
            return Err(RoleTokenError::Token);
        }
        Ok(tokens)
    }
}

impl TokenPort for RoleTokens {
    fn outbound_token(&self) -> BearerToken {
        self.token.clone()
    }

    fn runtime_id(&self) -> &str {
        &self.runtime_id
    }

    fn role_of(&self, token: &BearerToken) -> Option<Role> {
        let role = signed_role(&self.public_key, &token.0)?;
        Some(if role == AGENT_CONTROLLER {
            Role::AgentController
        } else {
            Role::Other
        })
    }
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
