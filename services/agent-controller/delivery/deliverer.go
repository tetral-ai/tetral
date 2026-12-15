package delivery

import (
	"context"
	"errors"
	"log/slog"
	"strings"

	"github.com/tetral-ai/tetral/internal/deliverystore"
	"github.com/tetral-ai/tetral/internal/incharge"

	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/services/agent-controller/runtimes"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type RuntimeDeliveryStore interface {
	PrepareRuntimeCommand(context.Context, deliverystore.OwedWork) (deliverystore.RuntimeCommandPlan, error)
	MarkRuntimeInputAccepted(context.Context, deliverystore.OwedWork, deliverystore.RuntimeAttemptedBinding) (bool, error)
	PrepareRuntimeInputRejection(context.Context, deliverystore.OwedWork, deliverystore.RuntimeDeliveryResult) (bool, error)
}

type RuntimeRecoveryActivationStore interface {
	ActivateRuntimeRecovery(context.Context, deliverystore.OwedWork) (deliverystore.RuntimeCommandPlan, error)
}

type SessionDeleteCleanupFinalizer interface {
	FinalizeSessionDeleteCleanup(context.Context, deliverystore.OwedWork) (deliverystore.RuntimeDeliveryResult, error)
}

type RuntimeDeliveryFinalizationStore interface {
	FinalizeRuntimeDelivery(context.Context, deliverystore.OwedWork, deliverystore.RuntimeDeliveryResult) (deliverystore.RuntimeDeliveryResult, error)
	ReplayRuntimeDeliveryFinalization(context.Context, deliverystore.OwedWork) (deliverystore.RuntimeDeliveryResult, bool, error)
}

type RuntimeCommandSender interface {
	AcceptInput(context.Context, runtimecontrol.RuntimeTarget, *agentruntimev1.AcceptInputRequest) (*agentruntimev1.AcceptInputResponse, error)
	AcceptAgentMail(context.Context, runtimecontrol.RuntimeTarget, *agentruntimev1.AcceptAgentMailRequest) (*agentruntimev1.AcceptAgentMailResponse, error)
	AcceptTaskNotification(context.Context, runtimecontrol.RuntimeTarget, *agentruntimev1.AcceptTaskNotificationRequest) (*agentruntimev1.AcceptTaskNotificationResponse, error)
	AcceptNonStartingInput(context.Context, runtimecontrol.RuntimeTarget, *agentruntimev1.AcceptNonStartingInputRequest) (*agentruntimev1.AcceptNonStartingInputResponse, error)
	Interrupt(context.Context, runtimecontrol.RuntimeTarget, *agentruntimev1.InterruptRequest) (*agentruntimev1.InterruptResponse, error)
	ResolveToolConfirmation(context.Context, runtimecontrol.RuntimeTarget, *agentruntimev1.ResolveToolConfirmationRequest) (*agentruntimev1.ResolveToolConfirmationResponse, error)
	ResolveCustomToolResult(context.Context, runtimecontrol.RuntimeTarget, *agentruntimev1.ResolveCustomToolResultRequest) (*agentruntimev1.ResolveCustomToolResultResponse, error)
	ApplyRuntimeConfig(context.Context, runtimecontrol.RuntimeTarget, *agentruntimev1.ApplyRuntimeConfigRequest) (*agentruntimev1.ApplyRuntimeConfigResponse, error)
	CleanupSession(context.Context, runtimecontrol.RuntimeTarget, *agentruntimev1.CleanupSessionRequest) (*agentruntimev1.CleanupSessionResponse, error)
}

type RuntimeRecoveryCommandSender interface {
	RecoverThread(context.Context, runtimecontrol.RuntimeTarget, *agentruntimev1.RecoverThreadRequest) (*agentruntimev1.RecoverThreadResponse, error)
}

func sendPlan(ctx context.Context, p deliverystore.RuntimeCommandPlan, sender RuntimeCommandSender) (deliverystore.RuntimeDeliveryResult, error) {
	switch {
	case p.RecoverThread != nil:
		recoverySender, ok := sender.(RuntimeRecoveryCommandSender)
		if !ok {
			return deliverystore.RuntimeDeliveryResult{Status: deliverystore.RuntimeDeliveryRejected, Retryable: true, ErrorKind: "runtime_transport_unavailable", ErrorMessage: "runtime recovery sender is unavailable"}, nil
		}
		response, err := recoverySender.RecoverThread(ctx, p.Target, p.RecoverThread)
		return runtimeResultFromRecoverThread(response), err
	case p.AcceptInput != nil:
		response, err := sender.AcceptInput(ctx, p.Target, p.AcceptInput)
		return runtimeResultFromAcceptInput(response), err
	case p.AcceptAgentMail != nil:
		response, err := sender.AcceptAgentMail(ctx, p.Target, p.AcceptAgentMail)
		return runtimeResultFromAcceptAgentMail(response), err
	case p.AcceptTask != nil:
		response, err := sender.AcceptTaskNotification(ctx, p.Target, p.AcceptTask)
		return runtimeResultFromAcceptTask(response), err
	case p.AcceptNonStarting != nil:
		response, err := sender.AcceptNonStartingInput(ctx, p.Target, p.AcceptNonStarting)
		return runtimeResultFromAcceptNonStartingInput(response), err
	case p.Interrupt != nil:
		response, err := sender.Interrupt(ctx, p.Target, p.Interrupt)
		return runtimeResultFromInterrupt(response), err
	case p.ToolConfirmation != nil:
		response, err := sender.ResolveToolConfirmation(ctx, p.Target, p.ToolConfirmation)
		return runtimeResultFromToolConfirmation(response), err
	case p.CustomToolResult != nil:
		response, err := sender.ResolveCustomToolResult(ctx, p.Target, p.CustomToolResult)
		return runtimeResultFromCustomToolResult(response), err
	case p.RuntimeConfig != nil:
		response, err := sender.ApplyRuntimeConfig(ctx, p.Target, p.RuntimeConfig)
		return runtimeResultFromRuntimeConfig(response), err
	case p.CleanupSession != nil:
		response, err := sender.CleanupSession(ctx, p.Target, p.CleanupSession)
		return runtimeResultFromCleanup(response), err
	default:
		return deliverystore.RuntimeDeliveryResult{Status: deliverystore.RuntimeDeliveryRejected, ErrorKind: "runtime_command_plan_invalid", ErrorMessage: "runtime command request is missing"}, nil
	}
}

func runtimeResultFromRecoverThread(response *agentruntimev1.RecoverThreadResponse) deliverystore.RuntimeDeliveryResult {
	if response == nil {
		return invalidRuntimeResponse()
	}
	if response.GetAccepted() != nil {
		return deliverystore.RuntimeDeliveryResult{Status: deliverystore.RuntimeDeliveryAccepted}
	}
	if response.GetDuplicate() != nil {
		return deliverystore.RuntimeDeliveryResult{Status: deliverystore.RuntimeDeliveryDuplicate}
	}
	if rejected := response.GetRejected(); rejected != nil {
		return rejectedRuntimeResponse(runtimeFailureKind(rejected.GetReason().String()), rejected.GetRetryable())
	}
	return invalidRuntimeResponse()
}

func invalidRuntimeResponse() deliverystore.RuntimeDeliveryResult {
	return deliverystore.RuntimeDeliveryResult{Status: deliverystore.RuntimeDeliveryRejected, ErrorKind: "invalid_runtime_response", ErrorMessage: "runtime response is missing or invalid"}
}

func rejectedRuntimeResponse(reason string, retryable bool) deliverystore.RuntimeDeliveryResult {
	return deliverystore.RuntimeDeliveryResult{Status: deliverystore.RuntimeDeliveryRejected, Retryable: retryable, ErrorKind: reason, ErrorMessage: "runtime rejected operation"}
}

func runtimeFailureKind(value string) string {
	value = strings.ToLower(value)
	if index := strings.LastIndex(value, "_failure_"); index >= 0 {
		value = value[index+len("_failure_"):]
	}
	return value
}

func runtimeResultFromAcceptInput(response *agentruntimev1.AcceptInputResponse) deliverystore.RuntimeDeliveryResult {
	if response == nil {
		return invalidRuntimeResponse()
	}
	if response.GetAccepted() != nil {
		return deliverystore.RuntimeDeliveryResult{Status: deliverystore.RuntimeDeliveryAccepted}
	}
	if response.GetDuplicate() != nil {
		return deliverystore.RuntimeDeliveryResult{Status: deliverystore.RuntimeDeliveryDuplicate}
	}
	if rejected := response.GetRejected(); rejected != nil {
		if rejected.GetReason() == agentruntimev1.AcceptInputFailure_ACCEPT_INPUT_FAILURE_SESSION_INTERRUPT_BARRIER_STALE {
			return deliverystore.RuntimeDeliveryResult{Status: deliverystore.RuntimeDeliveryBarrierStale}
		}
		return rejectedRuntimeResponse(runtimeFailureKind(rejected.GetReason().String()), rejected.GetRetryable())
	}
	return invalidRuntimeResponse()
}

func runtimeResultFromAcceptAgentMail(response *agentruntimev1.AcceptAgentMailResponse) deliverystore.RuntimeDeliveryResult {
	if response == nil {
		return invalidRuntimeResponse()
	}
	if response.GetAccepted() != nil {
		return deliverystore.RuntimeDeliveryResult{Status: deliverystore.RuntimeDeliveryAccepted}
	}
	if response.GetDuplicate() != nil {
		return deliverystore.RuntimeDeliveryResult{Status: deliverystore.RuntimeDeliveryDuplicate}
	}
	if rejected := response.GetRejected(); rejected != nil {
		if rejected.GetReason() == agentruntimev1.AcceptAgentMailFailure_ACCEPT_AGENT_MAIL_FAILURE_SESSION_INTERRUPT_BARRIER_STALE {
			return deliverystore.RuntimeDeliveryResult{Status: deliverystore.RuntimeDeliveryBarrierStale}
		}
		return rejectedRuntimeResponse(runtimeFailureKind(rejected.GetReason().String()), rejected.GetRetryable())
	}
	return invalidRuntimeResponse()
}

func runtimeResultFromAcceptTask(response *agentruntimev1.AcceptTaskNotificationResponse) deliverystore.RuntimeDeliveryResult {
	if response == nil {
		return invalidRuntimeResponse()
	}
	if response.GetAccepted() != nil {
		return deliverystore.RuntimeDeliveryResult{Status: deliverystore.RuntimeDeliveryAccepted}
	}
	if response.GetDuplicate() != nil {
		return deliverystore.RuntimeDeliveryResult{Status: deliverystore.RuntimeDeliveryDuplicate}
	}
	if rejected := response.GetRejected(); rejected != nil {
		if rejected.GetReason() == agentruntimev1.AcceptTaskNotificationFailure_ACCEPT_TASK_NOTIFICATION_FAILURE_SESSION_INTERRUPT_BARRIER_STALE {
			return deliverystore.RuntimeDeliveryResult{Status: deliverystore.RuntimeDeliveryBarrierStale}
		}
		return rejectedRuntimeResponse(runtimeFailureKind(rejected.GetReason().String()), rejected.GetRetryable())
	}
	return invalidRuntimeResponse()
}

func runtimeResultFromAcceptNonStartingInput(response *agentruntimev1.AcceptNonStartingInputResponse) deliverystore.RuntimeDeliveryResult {
	switch outcome := response.GetOutcome().(type) {
	case *agentruntimev1.AcceptNonStartingInputResponse_Accepted:
		return deliverystore.RuntimeDeliveryResult{Status: deliverystore.RuntimeDeliveryAccepted}
	case *agentruntimev1.AcceptNonStartingInputResponse_Duplicate:
		return deliverystore.RuntimeDeliveryResult{Status: deliverystore.RuntimeDeliveryDuplicate}
	case *agentruntimev1.AcceptNonStartingInputResponse_Rejected:
		return rejectedRuntimeResponse(outcome.Rejected.GetReason().String(), outcome.Rejected.GetRetryable())
	default:
		return invalidRuntimeResponse()
	}
}

func runtimeResultFromInterrupt(response *agentruntimev1.InterruptResponse) deliverystore.RuntimeDeliveryResult {
	if response == nil {
		return invalidRuntimeResponse()
	}
	if response.GetAccepted() != nil {
		return deliverystore.RuntimeDeliveryResult{Status: deliverystore.RuntimeDeliveryAccepted}
	}
	if response.GetDuplicate() != nil {
		return deliverystore.RuntimeDeliveryResult{Status: deliverystore.RuntimeDeliveryDuplicate}
	}
	if rejected := response.GetRejected(); rejected != nil {
		return rejectedRuntimeResponse(runtimeFailureKind(rejected.GetReason().String()), rejected.GetRetryable())
	}
	return invalidRuntimeResponse()
}

func runtimeResultFromToolConfirmation(response *agentruntimev1.ResolveToolConfirmationResponse) deliverystore.RuntimeDeliveryResult {
	if response == nil {
		return invalidRuntimeResponse()
	}
	if response.GetAccepted() != nil {
		return deliverystore.RuntimeDeliveryResult{Status: deliverystore.RuntimeDeliveryAccepted}
	}
	if response.GetDuplicate() != nil {
		return deliverystore.RuntimeDeliveryResult{Status: deliverystore.RuntimeDeliveryDuplicate}
	}
	if response.GetStale() != nil {
		return deliverystore.RuntimeDeliveryResult{Status: deliverystore.RuntimeDeliveryDuplicate}
	}
	if rejected := response.GetRejected(); rejected != nil {
		if rejected.GetReason() == agentruntimev1.ResolveToolConfirmationFailure_RESOLVE_TOOL_CONFIRMATION_FAILURE_SESSION_INTERRUPT_BARRIER_STALE {
			return deliverystore.RuntimeDeliveryResult{Status: deliverystore.RuntimeDeliveryBarrierStale}
		}
		return rejectedRuntimeResponse(runtimeFailureKind(rejected.GetReason().String()), rejected.GetRetryable())
	}
	return invalidRuntimeResponse()
}

func runtimeResultFromCustomToolResult(response *agentruntimev1.ResolveCustomToolResultResponse) deliverystore.RuntimeDeliveryResult {
	switch outcome := response.GetOutcome().(type) {
	case *agentruntimev1.ResolveCustomToolResultResponse_Accepted:
		return runtimeResultFromToolConfirmation(&agentruntimev1.ResolveToolConfirmationResponse{Outcome: &agentruntimev1.ResolveToolConfirmationResponse_Accepted{Accepted: outcome.Accepted}})
	case *agentruntimev1.ResolveCustomToolResultResponse_Duplicate:
		return runtimeResultFromToolConfirmation(&agentruntimev1.ResolveToolConfirmationResponse{Outcome: &agentruntimev1.ResolveToolConfirmationResponse_Duplicate{Duplicate: outcome.Duplicate}})
	case *agentruntimev1.ResolveCustomToolResultResponse_Stale:
		return runtimeResultFromToolConfirmation(&agentruntimev1.ResolveToolConfirmationResponse{Outcome: &agentruntimev1.ResolveToolConfirmationResponse_Stale{Stale: outcome.Stale}})
	case *agentruntimev1.ResolveCustomToolResultResponse_Rejected:
		return runtimeResultFromToolConfirmation(&agentruntimev1.ResolveToolConfirmationResponse{Outcome: &agentruntimev1.ResolveToolConfirmationResponse_Rejected{Rejected: outcome.Rejected}})
	default:
		return invalidRuntimeResponse()
	}
}

func runtimeResultFromRuntimeConfig(response *agentruntimev1.ApplyRuntimeConfigResponse) deliverystore.RuntimeDeliveryResult {
	if response == nil {
		return invalidRuntimeResponse()
	}
	if response.GetApplied() != nil || response.GetNoResidency() != nil {
		return deliverystore.RuntimeDeliveryResult{Status: deliverystore.RuntimeDeliveryAccepted}
	}
	if response.GetDuplicate() != nil {
		return deliverystore.RuntimeDeliveryResult{Status: deliverystore.RuntimeDeliveryDuplicate}
	}
	if rejected := response.GetRejected(); rejected != nil {
		return rejectedRuntimeResponse(runtimeFailureKind(rejected.GetReason().String()), rejected.GetRetryable())
	}
	return invalidRuntimeResponse()
}

func runtimeResultFromCleanup(response *agentruntimev1.CleanupSessionResponse) deliverystore.RuntimeDeliveryResult {
	if response == nil {
		return invalidRuntimeResponse()
	}
	if response.GetCompleted() != nil {
		return deliverystore.RuntimeDeliveryResult{Status: deliverystore.RuntimeDeliveryAccepted}
	}
	if response.GetDuplicate() != nil {
		return deliverystore.RuntimeDeliveryResult{Status: deliverystore.RuntimeDeliveryDuplicate}
	}
	if rejected := response.GetRejected(); rejected != nil {
		return rejectedRuntimeResponse(runtimeFailureKind(rejected.GetReason().String()), rejected.GetRetryable())
	}
	return invalidRuntimeResponse()
}

type RuntimeDirectDeliverer struct {
	Store  RuntimeDeliveryStore
	Sender RuntimeCommandSender
}

func (d RuntimeDirectDeliverer) FinalizeRuntimeDelivery(ctx context.Context, owed deliverystore.OwedWork, result deliverystore.RuntimeDeliveryResult) (deliverystore.RuntimeDeliveryResult, error) {
	if owed.Kind == deliverystore.KindSessionDeleteCleanup {
		cleanup, ok := d.Store.(SessionDeleteCleanupFinalizer)
		if !ok || cleanup == nil {
			return deliverystore.RuntimeDeliveryResult{}, errors.New("cleanup finalizer is unavailable")
		}
		return cleanup.FinalizeSessionDeleteCleanup(ctx, owed)
	}
	finalizer, ok := d.Store.(RuntimeDeliveryFinalizationStore)
	if !ok || finalizer == nil {
		return deliverystore.RuntimeDeliveryResult{}, errors.New("runtime delivery finalizer is unavailable")
	}
	return finalizer.FinalizeRuntimeDelivery(ctx, owed, result)
}

func (d RuntimeDirectDeliverer) ReplayRuntimeDeliveryFinalization(ctx context.Context, owed deliverystore.OwedWork) (deliverystore.RuntimeDeliveryResult, bool, error) {
	replayer, ok := d.Store.(RuntimeDeliveryFinalizationStore)
	if !ok || replayer == nil {
		return deliverystore.RuntimeDeliveryResult{}, false, errors.New("runtime delivery finalization replayer is unavailable")
	}
	return replayer.ReplayRuntimeDeliveryFinalization(ctx, owed)
}

func (d RuntimeDirectDeliverer) Deliver(ctx context.Context, owed deliverystore.OwedWork) (deliverystore.RuntimeDeliveryResult, error) {
	if d.Store == nil {
		return deliverystore.RuntimeDeliveryResult{
			Status:       deliverystore.RuntimeDeliveryRejected,
			Retryable:    true,
			ErrorKind:    "runtime_reconcile_unavailable",
			ErrorMessage: "runtime delivery store is unavailable",
		}, nil
	}
	plan, err := d.Store.PrepareRuntimeCommand(ctx, owed)
	if err != nil {
		return nothingDecided(err), nil
	}
	if plan.SettledAccepted {
		return deliverystore.RuntimeDeliveryResult{Status: deliverystore.RuntimeDeliveryAccepted, Settled: plan.Settled}, nil
	}
	if plan.StaleAccepted {
		status := deliverystore.RuntimeDeliveryDuplicate
		if plan.DeliveryAuthorityLost {
			status = deliverystore.RuntimeDeliveryAuthorityLost
		}
		return deliverystore.RuntimeDeliveryResult{Status: status, Settled: plan.Settled}, nil
	}
	if plan.Waiting {
		return deliverystore.RuntimeDeliveryResult{Waiting: true}, nil
	}
	if owed.Kind == deliverystore.KindSessionDeleteCleanup && plan.CleanupTargetGone {
		finalizer, ok := d.Store.(SessionDeleteCleanupFinalizer)
		if !ok {
			return deliverystore.RuntimeDeliveryResult{
				Status:       deliverystore.RuntimeDeliveryRejected,
				Retryable:    true,
				ErrorKind:    "cleanup_finalizer_unavailable",
				ErrorMessage: "cleanup finalizer is unavailable",
			}, nil
		}
		return finalizer.FinalizeSessionDeleteCleanup(ctx, owed)
	}
	if plan.RecoveryPrepared {
		activator, ok := d.Store.(RuntimeRecoveryActivationStore)
		if !ok || activator == nil {
			return deliverystore.RuntimeDeliveryResult{
				Status: deliverystore.RuntimeDeliveryRejected, Retryable: true,
				ErrorKind: "runtime_recovery_authority_unavailable", ErrorMessage: "runtime recovery authority is unavailable",
			}, nil
		}
		plan, err = activator.ActivateRuntimeRecovery(ctx, owed)
		if err != nil {
			return nothingDecided(err), nil
		}
		if plan.StaleAccepted || plan.DeliveryAuthorityLost {
			resultStatus := deliverystore.RuntimeDeliveryDuplicate
			if plan.DeliveryAuthorityLost {
				resultStatus = deliverystore.RuntimeDeliveryAuthorityLost
			}
			return deliverystore.RuntimeDeliveryResult{Status: resultStatus, Settled: plan.Settled}, nil
		}
	}
	if d.Sender == nil {
		return runtimeDeliveryResultWithAttemptedBinding(deliverystore.RuntimeDeliveryResult{
			Status:       deliverystore.RuntimeDeliveryRejected,
			Retryable:    true,
			ErrorKind:    "runtime_transport_unavailable",
			ErrorMessage: "runtime command sender is unavailable",
		}, plan.AttemptedBinding), nil
	}
	if !plan.HasCommand() {
		return deliverystore.RuntimeDeliveryResult{
			Status:       deliverystore.RuntimeDeliveryRejected,
			Retryable:    false,
			ErrorKind:    "runtime_command_plan_invalid",
			ErrorMessage: "runtime command request is missing",
		}, nil
	}
	result, err := sendPlan(ctx, plan, d.Sender)
	if err != nil && owed.Kind == deliverystore.KindSessionDeleteCleanup {
		return runtimeDeliveryResultWithAttemptedBinding(deliverystore.RuntimeDeliveryResult{}, plan.AttemptedBinding), err
	}
	if err != nil {
		result, deliveryErr := runtimeDeliveryResultFromSendError(err)
		result = runtimeDeliveryResultWithAttemptedBinding(result, plan.AttemptedBinding)
		if deliveryErr != nil {
			return result, deliveryErr
		}
		converted, err := d.prepareRuntimeInputRejection(ctx, owed, result)
		if err != nil {
			return deliverystore.RuntimeDeliveryResultFromPrepareError(err), nil
		}
		if converted {
			return d.Deliver(ctx, owed)
		}
		return result, nil
	}
	result = runtimeDeliveryResultWithAttemptedBinding(result, plan.AttemptedBinding)
	converted, err := d.prepareRuntimeInputRejection(ctx, owed, result)
	if err != nil {
		return deliverystore.RuntimeDeliveryResultFromPrepareError(err), nil
	}
	if converted {
		return d.Deliver(ctx, owed)
	}
	if owed.Kind == deliverystore.KindRuntimeInput && owed.InputKind == "interrupt_control" &&
		(result.Status == deliverystore.RuntimeDeliveryAccepted || result.Status == deliverystore.RuntimeDeliveryDuplicate) {
		replayer, ok := d.Store.(RuntimeDeliveryFinalizationStore)
		if !ok {
			return deliverystore.RuntimeDeliveryResult{Status: deliverystore.RuntimeDeliveryRejected, Retryable: true, ErrorKind: "interrupt_closeout_unavailable", ErrorMessage: "interrupt closeout receipt is unavailable"}, nil
		}
		replayed, found, replayErr := replayer.ReplayRuntimeDeliveryFinalization(ctx, owed)
		if replayErr != nil {
			return runtimeDeliveryResultWithAttemptedBinding(deliverystore.RuntimeDeliveryResultFromPrepareError(replayErr), plan.AttemptedBinding), nil
		}
		if !found {
			return runtimeDeliveryResultWithAttemptedBinding(deliverystore.RuntimeDeliveryResult{Status: deliverystore.RuntimeDeliveryRejected, Retryable: true, ErrorKind: "interrupt_closeout_pending", ErrorMessage: "interrupt closeout receipt is not committed"}, plan.AttemptedBinding), nil
		}
		return replayed, nil
	}
	if owed.Kind == deliverystore.KindRuntimeInput && (result.Status == deliverystore.RuntimeDeliveryAccepted || result.Status == deliverystore.RuntimeDeliveryDuplicate) {
		if _, err := d.Store.MarkRuntimeInputAccepted(ctx, owed, plan.AttemptedBinding); err != nil {
			return runtimeDeliveryResultWithAttemptedBinding(deliverystore.RuntimeDeliveryResultFromPrepareError(err), plan.AttemptedBinding), nil
		}
		result.Settled = true
	}
	if owed.Kind == deliverystore.KindSessionDeleteCleanup && (result.Status == deliverystore.RuntimeDeliveryAccepted || result.Status == deliverystore.RuntimeDeliveryDuplicate) {
		finalizer, ok := d.Store.(SessionDeleteCleanupFinalizer)
		if !ok {
			return deliverystore.RuntimeDeliveryResult{
				Status:       deliverystore.RuntimeDeliveryRejected,
				Retryable:    true,
				ErrorKind:    "cleanup_finalizer_unavailable",
				ErrorMessage: "cleanup finalizer is unavailable",
			}, nil
		}
		return finalizer.FinalizeSessionDeleteCleanup(ctx, owed)
	}
	return result, nil
}

func nothingDecided(err error) deliverystore.RuntimeDeliveryResult {
	result := deliverystore.RuntimeDeliveryResultFromPrepareError(err)
	if result.Status == deliverystore.RuntimeDeliveryBarrierStale {
		result.Waiting = true
	}
	return result
}

func runtimeDeliveryResultWithAttemptedBinding(
	result deliverystore.RuntimeDeliveryResult,
	attempt deliverystore.RuntimeAttemptedBinding,
) deliverystore.RuntimeDeliveryResult {
	if attempt.BindingID == "" {
		return result
	}
	result.AttemptedBindingID = attempt.BindingID
	result.AttemptedBindingGeneration = attempt.Generation
	result.AttemptedTargetRuntimeID = attempt.TargetRuntimeID
	result.AttemptedRuntimeProcessID = attempt.RuntimeProcessID
	return result
}

func (d RuntimeDirectDeliverer) prepareRuntimeInputRejection(ctx context.Context, owed deliverystore.OwedWork, result deliverystore.RuntimeDeliveryResult) (bool, error) {
	if owed.Kind != deliverystore.KindRuntimeInput || result.Status != deliverystore.RuntimeDeliveryRejected || result.Retryable {
		return false, nil
	}
	return d.Store.PrepareRuntimeInputRejection(ctx, owed, result)
}

func runtimeDeliveryResultFromSendError(err error) (deliverystore.RuntimeDeliveryResult, error) {
	var tooLarge *runtimes.PayloadTooLargeError
	if errors.As(err, &tooLarge) {
		return deliverystore.RuntimeDeliveryResult{
			Status:       deliverystore.RuntimeDeliveryRejected,
			Retryable:    false,
			ErrorKind:    deliverystore.CommandPayloadTooLarge,
			ErrorMessage: "runtime command exceeds the transport fuse",
		}, nil
	}
	switch status.Code(err) {
	case codes.InvalidArgument:
		return deliverystore.RuntimeDeliveryResult{
			Status:       deliverystore.RuntimeDeliveryRejected,
			Retryable:    false,
			ErrorKind:    "runtime_command_invalid_argument",
			ErrorMessage: "the Runtime rejected an invalid command request",
		}, nil
	case codes.Internal:
		return deliverystore.RuntimeDeliveryResult{
			Status:       deliverystore.RuntimeDeliveryRejected,
			Retryable:    false,
			ErrorKind:    "runtime_command_internal_invariant",
			ErrorMessage: "the Runtime reported a terminal command invariant failure",
		}, nil
	default:
		return deliverystore.RuntimeDeliveryResult{}, err
	}
}

func NewDeliveryStore(database incharge.Database, logger *slog.Logger, cfg Config) *deliverystore.PostgreSQLStore {
	store := deliverystore.NewPostgreSQLStore(database)
	store.Logger = logger
	store.SessionIdleCleanup = cfg.SessionIdleCleanup
	return store
}

type ControllerDependencies struct {
	Database    incharge.Database
	Observed    *dbconnect.Client
	Logger      *slog.Logger
	Config      Config
	Attachments blob.BlobStore
	Sender      RuntimeCommandSender
}

func NewController(dependencies ControllerDependencies) (*Controller, *deliverystore.PostgreSQLStore) {
	store := NewDeliveryStore(dependencies.Database, dependencies.Logger, dependencies.Config)
	store.AttachmentBlobStore = dependencies.Attachments
	return &Controller{
		Store:     store,
		Deliverer: RuntimeDirectDeliverer{Store: store, Sender: dependencies.Sender},
		Observer:  &runtimes.Observer{Client: dependencies.Observed, Interval: dependencies.Config.ProcessPolicy.ReportInterval, Logger: dependencies.Logger},
		Config:    dependencies.Config,
		Logger:    dependencies.Logger,
		Metrics:   &Metrics{},
	}, store
}
