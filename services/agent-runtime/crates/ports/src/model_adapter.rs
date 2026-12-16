use std::sync::Arc;

use tetral_runtime_core::compaction::estimate::WindowLimits;
use tetral_runtime_core::context::{
    ContextEntry, ContextPart, EntryKind, ToolOutput, ToolResultPart,
};
use tetral_runtime_core::failures::RuntimeFailure;
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ids::{EventId, Milliseconds, ModelToolCallId, TokenCount};
use tetral_runtime_core::ports::ModelPort;
use tetral_runtime_core::ports::model_port::{
    Instructions, ModelEvent, ModelFailure, ModelRequest, ModelStream, ProviderFailure,
    Retryability, ReviewInstructions, SupplyLimits,
};
use tetral_runtime_core::ports::turn_port::{ReasoningBlock, RequestErrorKind, Usage};
use tetral_runtime_core::prompt::{CacheHint, SegmentKind, SystemSegment};
use tetral_runtime_core::scope::ThreadScope;
use tetral_runtime_core::thread::snapshot::ThreadRole;
use tetral_runtime_core::tools::catalog::ToolSpec;
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::provider_gateway::v1 as gateway;
use tetral_runtime_protocol::tetral::provider_gateway::v1::{
    provider_context_item, provider_stream_event, provider_tool_result_part,
};

use crate::agent_controller_calls::AgentControllerCalls;
use crate::agent_controller_methods::RefreshRuntimeBindingToken;
use crate::canonical_json::canonical_text;
use crate::gateway_client::{
    EncodedProviderRequest, GatewayClientError, LimitsFailure, ProviderEvents, ProviderStreams,
};
use crate::peer_call::CallIds;
use crate::scope_wire::wire_scope;

const OUTPUT_CONTRACT_VERSION: u32 = 2;
const MODEL_SEPARATOR: char = '/';
const BINDING_TOKEN_UNAVAILABLE: &str = "binding_token_unavailable";
const GATEWAY_PROTOCOL_ERROR: &str = "gateway_protocol_error";

#[derive(Clone)]
pub struct GatewayModel<B: AgentControllerCalls, G: ProviderStreams> {
    calls: B,
    gateway: G,
}

pub struct GatewayModelStream<E: ProviderEvents> {
    events: E,
    frames: u32,
    ended: bool,
}

impl<B: AgentControllerCalls, G: ProviderStreams> GatewayModel<B, G> {
    pub fn new(calls: B, gateway: G) -> GatewayModel<B, G> {
        GatewayModel { calls, gateway }
    }
}

fn protocol_failure() -> ModelFailure {
    ModelFailure::of_transport(
        GATEWAY_PROTOCOL_ERROR,
        RequestErrorKind::GatewayProtocol,
        Retryability::Final,
    )
}

fn transport_failure(error: GatewayClientError) -> ModelFailure {
    match error {
        GatewayClientError::Cancelled => ModelFailure::cancelled(),
        GatewayClientError::Protocol(_) => protocol_failure(),
        GatewayClientError::Unavailable(_) => ModelFailure::of_transport(
            error.code(),
            RequestErrorKind::GatewayStream,
            Retryability::Retryable,
        ),
        GatewayClientError::Stream(_) => ModelFailure::of_transport(
            error.code(),
            RequestErrorKind::GatewayStream,
            Retryability::Final,
        ),
    }
}

fn token_failure(failure: &RuntimeFailure) -> ModelFailure {
    let retryability = match failure {
        RuntimeFailure::AgentControllerCall(
            GrpcCode::Unavailable | GrpcCode::DeadlineExceeded | GrpcCode::Cancelled,
        ) => Retryability::Retryable,
        _ => Retryability::Final,
    };
    ModelFailure::of_transport(
        BINDING_TOKEN_UNAVAILABLE,
        RequestErrorKind::RuntimePersistence,
        retryability,
    )
}

fn segment_kind(kind: SegmentKind) -> gateway::SystemSegmentKind {
    match kind {
        SegmentKind::Base => gateway::SystemSegmentKind::Base,
        SegmentKind::Agent => gateway::SystemSegmentKind::Agent,
        SegmentKind::Drives => gateway::SystemSegmentKind::Drives,
        SegmentKind::Computers => gateway::SystemSegmentKind::Computers,
    }
}

fn cache_hint(hint: CacheHint) -> gateway::SystemCacheHint {
    match hint {
        CacheHint::Stable => gateway::SystemCacheHint::Stable,
        CacheHint::Session => gateway::SystemCacheHint::Session,
    }
}

fn context_item(part: &ContextPart) -> gateway::ProviderContextItem {
    let value = match part {
        ContextPart::Text(text) => {
            provider_context_item::Value::Text(gateway::ProviderContextText {
                text: text.to_string(),
            })
        }
        ContextPart::Reasoning {
            text,
            provider_metadata,
        } => provider_context_item::Value::Reasoning(gateway::ProviderContextReasoning {
            text: text.to_string(),
            metadata_json: provider_metadata
                .as_ref()
                .map(|metadata| metadata.to_string())
                .unwrap_or_default(),
        }),
        ContextPart::Media {
            attachment,
            media_type,
        } => provider_context_item::Value::Media(gateway::ProviderMediaRef {
            attachment_ref: attachment.0.clone(),
            mime: media_type.0.clone(),
        }),
        ContextPart::ToolCall { call, tool, input } => {
            provider_context_item::Value::ToolCall(gateway::ProviderToolCall {
                model_tool_call_id: call.0.clone(),
                name: tool.to_string(),
                input_json: input.to_string(),
            })
        }
        ContextPart::ToolResult {
            call,
            output,
            is_error,
        } => {
            let (text, parts) = match output {
                ToolOutput::Text(text) => (Some(text.to_string()), Vec::new()),
                ToolOutput::Parts(parts) => (None, parts.iter().map(result_part).collect()),
            };
            provider_context_item::Value::ToolResult(gateway::ProviderToolResult {
                model_tool_call_id: call.0.clone(),
                is_error: *is_error,
                text,
                parts,
            })
        }
    };
    gateway::ProviderContextItem { value: Some(value) }
}

fn result_part(part: &ToolResultPart) -> gateway::ProviderToolResultPart {
    gateway::ProviderToolResultPart {
        value: Some(match part {
            ToolResultPart::Text(text) => provider_tool_result_part::Value::Text(text.to_string()),
            ToolResultPart::Media {
                attachment,
                media_type,
            } => provider_tool_result_part::Value::Media(gateway::ProviderMediaRef {
                attachment_ref: attachment.0.clone(),
                mime: media_type.0.clone(),
            }),
        }),
    }
}

fn context_entry(entry: &ContextEntry) -> gateway::ProviderContextEntry {
    let role = match entry.kind {
        EntryKind::Assistant => gateway::ProviderContextRole::Assistant,
        EntryKind::User | EntryKind::Notification | EntryKind::Compaction => {
            gateway::ProviderContextRole::User
        }
    };
    gateway::ProviderContextEntry {
        role: role.into(),
        content: entry.parts.iter().map(context_item).collect(),
    }
}

fn thread_role(
    role: ThreadRole,
) -> (
    gateway::ProviderThreadRole,
    gateway::ProviderThreadVisibility,
) {
    match role {
        ThreadRole::Main => (
            gateway::ProviderThreadRole::Main,
            gateway::ProviderThreadVisibility::Public,
        ),
        ThreadRole::SubAgent => (
            gateway::ProviderThreadRole::Subagent,
            gateway::ProviderThreadVisibility::Public,
        ),
        ThreadRole::Reviewer => (
            gateway::ProviderThreadRole::ApprovalReviewer,
            gateway::ProviderThreadVisibility::Internal,
        ),
    }
}

fn encoded(
    request: &ModelRequest<'_>,
    binding_token: String,
) -> Result<EncodedProviderRequest, ModelFailure> {
    let Some((provider, model)) = request.model.split_once(MODEL_SEPARATOR) else {
        return Err(protocol_failure());
    };
    let (role, visibility) = thread_role(request.role);
    let scope = request.scope;
    let tool = |tool: &ToolSpec| gateway::RuntimeToolDefinition {
        name: tool.name.to_string(),
        description: tool.description.to_string(),
        function: Some(gateway::RuntimeFunctionToolDefinition {
            input_schema_json: tool.input_schema.to_string(),
            output_schema_json: None,
        }),
    };
    let segments = |segments: &[SystemSegment]| {
        segments
            .iter()
            .map(|segment| gateway::SystemSegment {
                kind: segment_kind(segment.kind).into(),
                text: segment.text.to_string(),
                cache_hint: cache_hint(segment.cache).into(),
            })
            .collect::<Vec<_>>()
    };
    let policy = |review: &ReviewInstructions<'_>| {
        vec![gateway::SystemSegment {
            kind: gateway::SystemSegmentKind::ApprovalReviewerPolicy.into(),
            text: review.text.to_owned(),
            cache_hint: gateway::SystemCacheHint::Stable.into(),
        }]
    };
    let no_asks: &[Arc<str>] = &[];
    let (kind, variant, system, tools, answer_schema, asks) = match request.instructions {
        Instructions::OfAThread(prompt) => (
            gateway::ProviderRequestKind::AgentProviderRequest,
            String::new(),
            segments(&prompt.segments),
            prompt.tools.iter().map(tool).collect(),
            None,
            no_asks,
        ),
        Instructions::OfAReview(review) => (
            gateway::ProviderRequestKind::ApprovalReviewer,
            review.effort.to_owned(),
            policy(&review),
            review.command.into_iter().map(tool).collect(),
            Some(review.answer_schema.to_owned()),
            no_asks,
        ),
        Instructions::OfASummary(summary) => (
            gateway::ProviderRequestKind::CompactionSummary,
            String::new(),
            segments(summary.segments),
            summary.tools.iter().map(tool).collect(),
            None,
            summary.asks,
        ),
        Instructions::OfAReviewSummary(summary) => (
            gateway::ProviderRequestKind::ApprovalReviewerCompaction,
            summary.review.effort.to_owned(),
            policy(&summary.review),
            summary.review.command.into_iter().map(tool).collect(),
            None,
            summary.asks,
        ),
    };
    let asked = asks.iter().map(|ask| gateway::ProviderContextEntry {
        role: gateway::ProviderContextRole::User.into(),
        content: vec![gateway::ProviderContextItem {
            value: Some(provider_context_item::Value::Text(
                gateway::ProviderContextText {
                    text: ask.to_string(),
                },
            )),
        }],
    });
    let wire = gateway::ProviderRequest {
        request_id: request.request.0.clone(),
        model_request_id: request.request.0.clone(),
        request_kind: kind.into(),
        workspace_id: scope.workspace.0.clone(),
        session_id: scope.session.0.clone(),
        session_thread_id: scope.thread.0.clone(),
        binding_id: scope.binding.id.0.clone(),
        binding_generation: scope.binding.generation.0,
        runtime_binding_token: binding_token,
        model: Some(gateway::ModelRef {
            provider_id: provider.to_owned(),
            model_id: model.to_owned(),
            variant,
        }),
        system,
        context: request
            .history
            .iter()
            .map(|entry| context_entry(entry))
            .chain(asked)
            .collect(),
        tools,
        limits: Some(gateway::ProviderRequestLimits {
            max_output_tokens: request
                .limits
                .max_output
                .map_or(0, |limit| i32::try_from(limit.0).unwrap_or(i32::MAX)),
            timeout_ms: request
                .limits
                .timeout
                .map_or(i32::MAX, |limit| i32::try_from(limit.0).unwrap_or(i32::MAX)),
        }),
        output_schema_json: answer_schema,
        runtime_process_id: scope.binding.process.0.clone(),
        output_contract_version: OUTPUT_CONTRACT_VERSION,
        model_request_start_event_id: request.start_event.0.clone(),
        thread_role: role.into(),
        thread_visibility: visibility.into(),
    };
    let ids = CallIds {
        workspace: scope.workspace.0.clone(),
        session: scope.session.0.clone(),
        thread: scope.thread.0.clone(),
        model_request: request.request.0.clone(),
        ..CallIds::default()
    };
    EncodedProviderRequest::of(&wire)
        .map(|encoded| encoded.identified(ids))
        .map_err(transport_failure)
}

fn finish_reason(reason: i32) -> &'static str {
    match gateway::ProviderFinishReason::try_from(reason) {
        Ok(gateway::ProviderFinishReason::Stop) => "stop",
        Ok(gateway::ProviderFinishReason::Length) => "length",
        Ok(gateway::ProviderFinishReason::ToolCalls) => "tool_calls",
        Ok(gateway::ProviderFinishReason::ContentFilter) => "content_filter",
        Ok(gateway::ProviderFinishReason::Error) => "error",
        Ok(gateway::ProviderFinishReason::Other) => "other",
        Ok(gateway::ProviderFinishReason::Unknown | gateway::ProviderFinishReason::Unspecified)
        | Err(_) => "unknown",
    }
}

fn usage(usage: Option<gateway::RequestUsage>) -> Usage {
    let Some(usage) = usage else {
        return Usage::default();
    };
    Usage {
        input: TokenCount(usage.input_total_tokens),
        input_uncached: Some(TokenCount(usage.input_uncached_tokens)),
        cache_read: usage.input_cache_read_tokens.map(TokenCount),
        cache_creation: usage.input_cache_write_tokens.map(TokenCount),
        output: TokenCount(usage.output_total_tokens),
        reasoning_output: usage.output_reasoning_tokens.map(TokenCount),
        total: usage.total_tokens.map(TokenCount),
        provider_usage: (!usage.provider_usage_json.is_empty())
            .then(|| Arc::from(usage.provider_usage_json)),
    }
}

fn provider_failure(error: Option<gateway::ProviderError>) -> ModelFailure {
    let Some(error) = error else {
        return protocol_failure();
    };
    ModelFailure::of_provider(ProviderFailure {
        code: &error.code,
        message: &error.message,
        retryability: if error.retryable && !error.fatal {
            Retryability::Retryable
        } else {
            Retryability::Final
        },
        retry_after: u64::try_from(error.retry_after_ms)
            .ok()
            .filter(|after| *after > 0)
            .map(Milliseconds),
    })
}

fn model_event(event: gateway::ProviderStreamEvent) -> Result<ModelEvent, ModelFailure> {
    match event.payload {
        Some(provider_stream_event::Payload::ThinkingStarted(started)) => {
            Ok(ModelEvent::ThinkingStarted {
                event: EventId(started.event_id),
            })
        }
        Some(provider_stream_event::Payload::ReasoningComplete(reasoning)) => {
            Ok(ModelEvent::Reasoning {
                thinking: EventId(reasoning.thinking_event_id),
                block: ReasoningBlock {
                    text: reasoning.text.into(),
                    provider_metadata: (!reasoning.provider_metadata_json.is_empty())
                        .then(|| Arc::from(reasoning.provider_metadata_json)),
                },
            })
        }
        Some(provider_stream_event::Payload::TextComplete(text)) => Ok(ModelEvent::Text {
            event: EventId(text.event_id),
            text: text.text.into(),
        }),
        Some(provider_stream_event::Payload::Finish(finish)) => Ok(ModelEvent::Finished {
            reason: finish_reason(finish.reason).into(),
            limits: SupplyLimits {
                context_window: finish.context_window_tokens.map(TokenCount),
                input_limit: finish.input_limit_tokens.map(TokenCount),
                output_limit: finish.output_token_limit.map(TokenCount),
            },
            usage: usage(finish.usage),
        }),
        Some(provider_stream_event::Payload::ProviderError(failed)) => {
            Err(provider_failure(failed.error))
        }
        Some(provider_stream_event::Payload::ToolCallComplete(called)) => {
            let input = canonical_text(&called.input_json).ok_or_else(protocol_failure)?;
            Ok(ModelEvent::ToolUse {
                call: ModelToolCallId(called.model_tool_call_id),
                tool: called.name.into(),
                input: input.into(),
            })
        }
        None => Err(protocol_failure()),
    }
}

impl<E: ProviderEvents> ModelStream for GatewayModelStream<E> {
    async fn next(&mut self) -> Option<Result<ModelEvent, ModelFailure>> {
        if self.ended {
            return None;
        }
        let event = match self.events.next().await? {
            Ok(event) => event,
            Err(error) => {
                self.ended = true;
                return Some(Err(transport_failure(error)));
            }
        };
        self.frames += 1;
        let translated = if event.frame_sequence == self.frames {
            model_event(event)
        } else {
            Err(protocol_failure())
        };
        self.ended = !matches!(
            translated,
            Ok(ModelEvent::ThinkingStarted { .. }
                | ModelEvent::Reasoning { .. }
                | ModelEvent::Text { .. }
                | ModelEvent::ToolUse { .. })
        );
        Some(translated)
    }
}

impl<B: AgentControllerCalls, G: ProviderStreams> ModelPort for GatewayModel<B, G> {
    type Stream = GatewayModelStream<G::Events>;

    async fn request(
        &self,
        request: ModelRequest<'_>,
    ) -> Result<GatewayModelStream<G::Events>, ModelFailure> {
        let token = self.binding_token(request.scope).await?;
        let encoded = encoded(&request, token)?;
        let events = self
            .gateway
            .stream_provider_request(encoded)
            .await
            .map_err(transport_failure)?;
        Ok(GatewayModelStream {
            events,
            frames: 0,
            ended: false,
        })
    }

    async fn describe_limits(
        &self,
        scope: &ThreadScope,
        role: ThreadRole,
        model: &str,
    ) -> Result<WindowLimits, ModelFailure> {
        let Some((provider, model)) = model.split_once(MODEL_SEPARATOR) else {
            return Err(protocol_failure());
        };
        let token = self.binding_token(scope).await?;
        let request = gateway::DescribeModelLimitsRequest {
            workspace_id: scope.workspace.0.clone(),
            session_id: scope.session.0.clone(),
            session_thread_id: scope.thread.0.clone(),
            binding_id: scope.binding.id.0.clone(),
            binding_generation: scope.binding.generation.0,
            runtime_binding_token: token,
            runtime_process_id: scope.binding.process.0.clone(),
            request_kind: match role {
                ThreadRole::Main | ThreadRole::SubAgent => {
                    gateway::ProviderRequestKind::AgentProviderRequest
                }
                ThreadRole::Reviewer => gateway::ProviderRequestKind::ApprovalReviewer,
            }
            .into(),
            model: Some(gateway::ModelRef {
                provider_id: provider.to_owned(),
                model_id: model.to_owned(),
                variant: String::new(),
            }),
        };
        let limits = self
            .gateway
            .describe_model_limits(request)
            .await
            .map_err(|failure| match failure {
                LimitsFailure::Refused(refusal) => ModelFailure::of_provider(ProviderFailure {
                    code: refusal.reason(),
                    message: refusal.reason(),
                    retryability: Retryability::Final,
                    retry_after: None,
                }),
                LimitsFailure::Failed(error) => transport_failure(error),
            })?;
        if limits.context_window_tokens <= 0
            || limits.output_token_limit <= 0
            || limits.native_context_window_tokens <= 0
            || limits.input_limit_tokens.is_some_and(|limit| limit <= 0)
        {
            return Err(protocol_failure());
        }
        Ok(WindowLimits {
            native_context_window: TokenCount(limits.native_context_window_tokens),
            supply_context_window: TokenCount(limits.context_window_tokens),
            supply_input_limit: limits.input_limit_tokens.map(TokenCount),
            output_limit: TokenCount(limits.output_token_limit),
        })
    }
}

impl<B: AgentControllerCalls, G: ProviderStreams> GatewayModel<B, G> {
    async fn binding_token(&self, scope: &ThreadScope) -> Result<String, ModelFailure> {
        let refresh = agent_controller::RefreshRuntimeBindingTokenRequest {
            scope: Some(wire_scope(scope)),
        };
        Ok(self
            .calls
            .call::<RefreshRuntimeBindingToken>(refresh, None)
            .await
            .map_err(|failure| token_failure(&failure))?
            .runtime_binding_token)
    }
}
