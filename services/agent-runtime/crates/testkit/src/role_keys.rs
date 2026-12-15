use ring::rand::SystemRandom;
use ring::signature::{Ed25519KeyPair, KeyPair};
use tetral_runtime_ports::token::RoleTokens;

pub const RUNTIME_ID: &str = "runtime-test";

pub fn shared_keys() -> &'static RoleKeys {
    static KEYS: std::sync::OnceLock<RoleKeys> = std::sync::OnceLock::new();
    KEYS.get_or_init(RoleKeys::generate)
}

pub struct RoleKeys {
    pair: Ed25519KeyPair,
}

impl RoleKeys {
    pub fn generate() -> RoleKeys {
        let document = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())
            .expect("the system random source makes an Ed25519 key");
        RoleKeys {
            pair: Ed25519KeyPair::from_pkcs8(document.as_ref())
                .expect("a generated PKCS#8 document parses"),
        }
    }

    pub fn public_key(&self) -> String {
        encode(self.pair.public_key().as_ref())
    }

    pub fn token(&self, role: &str) -> String {
        let signed = format!("tetral-role.{}", encode(role.as_bytes()));
        let signature = self.pair.sign(signed.as_bytes());
        format!("{signed}.{}", encode(signature.as_ref()))
    }

    pub fn runtime_tokens(&self) -> RoleTokens {
        RoleTokens::new(&self.token("runtime"), &self.public_key(), RUNTIME_ID)
            .expect("a runtime token signed by this key verifies")
    }
}

pub fn encode(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let value = chunk.iter().enumerate().fold(0_u32, |acc, (index, byte)| {
            acc | (u32::from(*byte) << (16 - 8 * index))
        });
        for index in 0..=chunk.len() {
            out.push(char::from(
                ALPHABET[((value >> (18 - 6 * index)) & 63) as usize],
            ));
        }
    }
    out
}
