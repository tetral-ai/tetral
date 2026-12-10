package deliverystore

import (
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
)

type RuntimeInterruptDeliveryAuthority struct {
	Active  bool
	Settled bool
}

type RuntimeCommandPlan struct {
	StaleAccepted         bool
	Waiting               bool
	DeliveryAuthorityLost bool
	SettledAccepted       bool
	Settled               bool
	CleanupTargetGone     bool
	RecoveryPrepared      bool
	Target                runtimecontrol.RuntimeTarget
	AttemptedBinding      RuntimeAttemptedBinding
	AcceptInput           *agentruntimev1.AcceptInputRequest
	AcceptAgentMail       *agentruntimev1.AcceptAgentMailRequest
	AcceptTask            *agentruntimev1.AcceptTaskNotificationRequest
	AcceptNonStarting     *agentruntimev1.AcceptNonStartingInputRequest
	Interrupt             *agentruntimev1.InterruptRequest
	ToolConfirmation      *agentruntimev1.ResolveToolConfirmationRequest
	CustomToolResult      *agentruntimev1.ResolveCustomToolResultRequest
	RuntimeConfig         *agentruntimev1.ApplyRuntimeConfigRequest
	CleanupSession        *agentruntimev1.CleanupSessionRequest
	RecoverThread         *agentruntimev1.RecoverThreadRequest
	TaskNotification      *RuntimeTaskNotificationPlan
}

type RuntimeAttemptedBinding struct {
	BindingID        string
	Generation       int64
	TargetRuntimeID  string
	RuntimeProcessID string
}

func (p RuntimeCommandPlan) HasCommand() bool {
	count := 0
	for _, present := range []bool{
		p.AcceptInput != nil, p.AcceptAgentMail != nil, p.AcceptTask != nil, p.AcceptNonStarting != nil,
		p.Interrupt != nil, p.ToolConfirmation != nil, p.CustomToolResult != nil, p.RuntimeConfig != nil, p.CleanupSession != nil, p.RecoverThread != nil,
	} {
		if present {
			count++
		}
	}
	return count == 1
}

type RuntimeTaskNotificationPlan struct {
	TaskID               string
	SourceToolUseEventID string
	ResultJSON           string
}
