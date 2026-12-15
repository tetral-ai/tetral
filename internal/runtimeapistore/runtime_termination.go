package runtimeapistore

import (
	"strings"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const runtimeTerminationFailureMaxBytes = 64 * 1024

func parseRuntimeTerminationFailure(declared *agentcontrollerv1.RuntimeFailure) (runtimecontrol.RuntimeTerminationFailure, string, error) {
	if declared == nil || len(declared.GetType())+len(declared.GetCode())+len(declared.GetMessage())+len(declared.GetReason()) > runtimeTerminationFailureMaxBytes {
		return runtimecontrol.RuntimeTerminationFailure{}, "", status.Error(codes.InvalidArgument, "runtime termination failure is invalid")
	}
	failure := runtimecontrol.RuntimeTerminationFailure{
		Type: declared.GetType(), Code: declared.GetCode(), Message: declared.GetMessage(), Reason: declared.GetReason(),
	}
	failure.RetryStatus.Type = runtimecontrol.RetryStatusTerminal
	if !isWhitelistedRuntimeTerminationFailure(failure) {
		return runtimecontrol.RuntimeTerminationFailure{}, "", status.Error(codes.InvalidArgument, "runtime failure is not terminal")
	}
	canonical, err := runtimecontrol.MarshalJSON(failure)
	if err != nil {
		return runtimecontrol.RuntimeTerminationFailure{}, "", status.Error(codes.InvalidArgument, "runtime termination failure is invalid")
	}
	return failure, canonical, nil
}

func isWhitelistedRuntimeTerminationFailure(failure runtimecontrol.RuntimeTerminationFailure) bool {
	if failure.Type == "runtime" {
		return (failure.Code == "runtime_invalid_sequence" && failure.Reason == "runtime_contract_validation") ||
			(failure.Code == "runtime_persistence_exhausted" && failure.Reason == "runtime_input_commit_exhausted")
	}
	if failure.Type != "provider" {
		return false
	}
	switch failure.Code {
	case "credential_required", "platform_keys_exhausted", "provider_key_unavailable",
		"provider_rate_limited", "provider_timeout", "provider_stream_error", "provider_unavailable",
		"provider_cancelled", "attachment_unavailable":
		return false
	default:
		return strings.HasPrefix(failure.Code, "provider_") || failure.Code == "context_overflow"
	}
}
