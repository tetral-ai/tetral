use std::time::Duration;

use serde::Deserialize;
use tonic::transport::{Channel, Endpoint};

const TRANSPORT_BOUNDS: &str =
    include_str!("../../../../../internal/sessionrpc/transport-bounds.json");
const CONTENT_LIMITS: &str =
    include_str!("../../../../gateway/packages/protocol/src/content-limits.json");
pub(crate) const NAME_RESOLVER_PREFIX: &str = "dns:///";

#[derive(Deserialize)]
struct TransportBounds {
    #[serde(rename = "MaxRuntimeCommandGRPCMessageBytes")]
    max_runtime_command_message_bytes: usize,
    #[serde(rename = "MaxAttachmentGRPCMessageBytes")]
    max_attachment_message_bytes: usize,
    #[serde(rename = "MaxAgentControllerGRPCMessageBytes")]
    max_agent_controller_message_bytes: usize,
    #[serde(rename = "InternalClientKeepaliveTimeMs")]
    internal_client_keepalive_time_ms: u64,
    #[serde(rename = "InternalClientKeepaliveTimeoutMs")]
    internal_client_keepalive_timeout_ms: u64,
}

#[derive(Deserialize)]
struct ContentLimits {
    #[serde(rename = "MaxProviderRequestMessageBytes")]
    max_provider_request_message_bytes: usize,
    #[serde(rename = "MaxProviderResponseFrameBytes")]
    max_provider_response_frame_bytes: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MessageBounds {
    pub send: usize,
    pub receive: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SizeClass {
    Default,
    Attachment,
    DurableContext,
}

const SIZE_CLASSES: &[(&str, SizeClass)] = &[
    ("CreateSubagentThread", SizeClass::Attachment),
    ("DeliverInterAgentMail", SizeClass::Attachment),
    ("ListChildThreads", SizeClass::Attachment),
    ("MarkChildThreadActive", SizeClass::Attachment),
    ("AdmitChildInterrupt", SizeClass::Attachment),
    ("AwaitChildInterrupt", SizeClass::Attachment),
    ("ListLocalMcpTools", SizeClass::Attachment),
    ("LoadContext", SizeClass::DurableContext),
    ("ReadInputContent", SizeClass::DurableContext),
    ("RefreshRuntimeBindingToken", SizeClass::DurableContext),
    ("CommitInputs", SizeClass::DurableContext),
    ("ReadAgentMail", SizeClass::DurableContext),
    ("WriteEvent", SizeClass::DurableContext),
    ("SettleToolResult", SizeClass::DurableContext),
    ("SettleScriptCompletion", SizeClass::DurableContext),
    ("WriteRequestEnd", SizeClass::DurableContext),
    ("FinishIdle", SizeClass::DurableContext),
    ("CommitRuntimeTermination", SizeClass::DurableContext),
    ("StoreSummary", SizeClass::DurableContext),
    ("CommitCompaction", SizeClass::DurableContext),
];

fn transport_bounds() -> TransportBounds {
    match serde_json::from_str(TRANSPORT_BOUNDS) {
        Ok(bounds) => bounds,
        Err(error) => panic!("the embedded transport-bounds.json does not parse: {error}"),
    }
}

fn content_limits() -> ContentLimits {
    match serde_json::from_str(CONTENT_LIMITS) {
        Ok(limits) => limits,
        Err(error) => panic!("the embedded content-limits.json does not parse: {error}"),
    }
}

pub fn size_class(method: &str) -> SizeClass {
    SIZE_CLASSES
        .iter()
        .find(|(name, _)| *name == method)
        .map_or(SizeClass::Default, |(_, class)| *class)
}

pub fn agent_controller_message_bounds(method: &str) -> MessageBounds {
    let bounds = transport_bounds();
    let both = match size_class(method) {
        SizeClass::Default => bounds.max_runtime_command_message_bytes,
        SizeClass::Attachment => bounds.max_attachment_message_bytes,
        SizeClass::DurableContext => bounds.max_agent_controller_message_bytes,
    };
    MessageBounds {
        send: both,
        receive: both,
    }
}

pub fn gateway_message_bounds() -> MessageBounds {
    let limits = content_limits();
    MessageBounds {
        send: limits.max_provider_request_message_bytes,
        receive: limits.max_provider_response_frame_bytes,
    }
}

pub fn runtime_command_message_bytes() -> usize {
    transport_bounds().max_runtime_command_message_bytes
}

pub fn runtime_config_message_bytes() -> usize {
    transport_bounds().max_agent_controller_message_bytes
}

#[derive(Debug, thiserror::Error)]
#[error("the peer address is not a host and a port")]
pub struct AddressError;

pub fn keepalive() -> (Duration, Duration) {
    let bounds = transport_bounds();
    (
        Duration::from_millis(bounds.internal_client_keepalive_time_ms),
        Duration::from_millis(bounds.internal_client_keepalive_timeout_ms),
    )
}

pub fn internal_channel(address: &str) -> Result<Channel, AddressError> {
    let (time, timeout) = keepalive();
    let authority = address
        .strip_prefix(NAME_RESOLVER_PREFIX)
        .unwrap_or(address);
    let endpoint =
        Endpoint::from_shared(format!("http://{authority}")).map_err(|_| AddressError)?;
    Ok(endpoint
        .http2_keep_alive_interval(time)
        .keep_alive_timeout(timeout)
        .keep_alive_while_idle(false)
        .connect_lazy())
}
