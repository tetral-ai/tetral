#![doc = include_str!("../README.md")]
#![deny(clippy::print_stdout, clippy::print_stderr)]

pub mod bootstrap;
pub mod connection;
pub mod drive_transfer;
pub mod errors;
pub mod field;
pub mod fingerprint;
pub mod id;
pub mod image;
pub mod local;
pub mod path;
pub mod ports;
pub mod report;
pub mod strict;
pub mod time;
pub mod tool;

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

pub use strict::{StrictError, StrictErrorKind};

pub const PROTOCOL_VERSION: i64 = 1;

pub trait Message: Serialize + DeserializeOwned {
    const MAX_BYTES: usize;

    const MAX_VALUES: usize = usize::MAX;

    fn check(&self, _received: &Received<'_>) -> Result<(), DecodeError> {
        Ok(())
    }
}

pub struct Received<'a> {
    pub value: &'a Value,
    pub text: &'a [u8],
    pub bytes: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DecodeError {
    #[error("the message holds {size} bytes, over its limit of {limit}")]
    TooLarge { size: usize, limit: usize },
    #[error(transparent)]
    Strict(#[from] StrictError),
    #[error("the message does not match its schema: {0}")]
    Shape(String),
    #[error("the message breaks a protocol rule: {0}")]
    Rule(&'static str),
}

pub fn decode<M: Message>(input: &[u8]) -> Result<M, DecodeError> {
    let (message, _) = decode_value::<M>(input)?;
    Ok(message)
}

pub fn decode_value<M: Message>(input: &[u8]) -> Result<(M, Value), DecodeError> {
    decode_replaced(input, |_| ())
}

pub fn decode_replaced<M: Message>(
    input: &[u8],
    replace: impl FnOnce(&mut Value),
) -> Result<(M, Value), DecodeError> {
    if input.len() > M::MAX_BYTES {
        return Err(DecodeError::TooLarge {
            size: input.len(),
            limit: M::MAX_BYTES,
        });
    }
    let negative_zeros = strict::read(input, M::MAX_VALUES)?;
    let mut value: Value = if negative_zeros.is_empty() {
        serde_json::from_slice(input)
    } else {
        let mut unsigned = input.to_vec();
        for at in negative_zeros {
            unsigned[at] = b' ';
        }
        serde_json::from_slice(&unsigned)
    }
    .map_err(|error| DecodeError::Shape(error.to_string()))?;
    replace(&mut value);
    let message = M::deserialize(&value).map_err(|error| DecodeError::Shape(error.to_string()))?;
    message.check(&Received {
        value: &value,
        text: input,
        bytes: strict::compact_len(input),
    })?;
    Ok((message, value))
}

pub trait Answer<Request>: Message {
    fn check_answer(&self, request: &Request) -> Result<(), DecodeError>;
}

pub fn decode_answer<M: Answer<R>, R>(input: &[u8], request: &R) -> Result<M, DecodeError> {
    let message = decode::<M>(input)?;
    message.check_answer(request)?;
    Ok(message)
}

pub fn encode<M: Serialize>(message: &M) -> Vec<u8> {
    serde_json::to_vec(message).expect("protocol types always serialize")
}

pub(crate) fn rule(holds: bool, broken: &'static str) -> Result<(), DecodeError> {
    if holds {
        Ok(())
    } else {
        Err(DecodeError::Rule(broken))
    }
}
