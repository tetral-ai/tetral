package enginetest

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"time"

	"github.com/tetral-ai/tetral/integration/transporttest"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
)

type Runtime struct {
	Bridge    bridgev1.AgentRuntimeBridgeServiceClient
	ID        string
	ProcessID string
	Address   string
	Capacity  int

	delivery *jobrunner.PostgreSQLRuntimeDeliveryStore
	receipt  string
	stop     func()
}

func NewRuntime(bridge bridgev1.AgentRuntimeBridgeServiceClient, runner *dbconnect.Client, runtimeID string, processID string) (*Runtime, error) {
	return &Runtime{Bridge: bridge, ID: runtimeID, ProcessID: processID, Address: "127.0.0.1:1", Capacity: 64,
		delivery: jobrunner.NewPostgreSQLRuntimeDeliveryStore(runner, jobrunner.ProcessTargetResolver{})}, nil
}

func (r *Runtime) Close() {
	if r.stop != nil {
		r.stop()
		r.stop = nil
	}
}

func (r *Runtime) ServeCommandsOn(ctx context.Context, port int) error {
	r.Address = net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	if r.receipt == "" {
		return nil
	}
	_, err := r.delivery.Client.Exec(ctx, "enginetest.runtime_address", `UPDATE runtime_processes SET address=$3 WHERE runtime_id=$1 AND runtime_process_id=$2`, r.ID, r.ProcessID, r.Address)
	return err
}

func (r *Runtime) Deliverer(sender jobrunner.RuntimeCommandSender) jobrunner.RuntimeDirectDeliverer {
	return jobrunner.RuntimeDirectDeliverer{Store: r.delivery, Sender: sender}
}

func (r *Runtime) Register(ctx context.Context) error {
	registered, err := r.Bridge.RegisterRuntimeProcess(ctx, &bridgev1.RegisterRuntimeProcessRequest{RuntimeProcessId: r.ProcessID, Address: r.Address, Capacity: int32(r.Capacity)})
	if err != nil {
		return fmt.Errorf("register Runtime process: %w", err)
	}
	r.receipt = registered.GetRegistrationReceipt()
	reported, err := r.Bridge.ReportRuntimeProcess(ctx, &bridgev1.ReportRuntimeProcessRequest{RuntimeProcessId: r.ProcessID, RegistrationReceipt: r.receipt, Phase: bridgev1.RuntimeProcessPhase_RUNTIME_PROCESS_PHASE_ACCEPTING})
	if err != nil {
		return fmt.Errorf("report Runtime process accepting: %w", err)
	}
	if !reported.GetCurrent() {
		return fmt.Errorf("runtime process %s is not current after its accepting report", r.ProcessID)
	}
	r.Close()
	r.stop = ReportWhileInTime(r.delivery.Client, r.ID, r.ProcessID)
	return nil
}

func (r *Runtime) Restart(ctx context.Context, processID string) error {
	r.Close()
	r.ProcessID, r.receipt = processID, ""
	return r.Register(ctx)
}

func ReportWhileInTime(client *dbconnect.Client, runtimeID, processID string) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	interval := runtimecontrol.DefaultProcessPolicy().ReportInterval
	freshness := runtimecontrol.DefaultAuthority().Freshness
	go func() {
		defer close(done)
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(interval):
			}
			_, _ = client.Exec(ctx, "enginetest.runtime_report", `UPDATE runtime_process_liveness live SET reported_at=clock_timestamp()
			  WHERE live.runtime_id=$1 AND live.runtime_process_id=$2 AND live.reported_at + make_interval(secs => $3) >= clock_timestamp()
			    AND EXISTS (SELECT 1 FROM runtime_processes p WHERE p.runtime_id=live.runtime_id AND p.runtime_process_id=live.runtime_process_id AND p.is_current AND p.retired_at IS NULL)`,
				runtimeID, processID, freshness.Seconds())
		}
	}()
	return func() {
		cancel()
		<-done
	}
}

type DeliveredCommand interface {
	GetWorkspaceId() string
	GetSessionId() string
	GetBindingId() string
	GetBindingGeneration() int64
	GetTargetRuntimeId() string
	GetRuntimeProcessId() string
}

func (r *Runtime) Bind(ctx context.Context, delivered DeliveredCommand, threadID string) (*bridgev1.RuntimeScope, error) {
	if delivered.GetBindingId() == "" || delivered.GetTargetRuntimeId() != r.ID || delivered.GetRuntimeProcessId() != r.ProcessID {
		return nil, fmt.Errorf("delivered command on binding %s targets Runtime %s process %s, not this client's Runtime %s process %s",
			delivered.GetBindingId(), delivered.GetTargetRuntimeId(), delivered.GetRuntimeProcessId(), r.ID, r.ProcessID)
	}
	scope := &bridgev1.RuntimeScope{WorkspaceId: delivered.GetWorkspaceId(), SessionId: delivered.GetSessionId(), SessionThreadId: threadID, Binding: &bridgev1.RuntimeBindingRef{
		BindingId: delivered.GetBindingId(), BindingGeneration: delivered.GetBindingGeneration(), TargetRuntimeId: delivered.GetTargetRuntimeId(), RuntimeProcessId: delivered.GetRuntimeProcessId()}}
	if _, err := r.Bridge.LoadContext(ctx, &bridgev1.LoadContextRequest{Scope: scope}); err != nil {
		return nil, fmt.Errorf("load the bound context: %w", err)
	}
	return scope, nil
}

func (r *Runtime) StartModelRequest(ctx context.Context, scope *bridgev1.RuntimeScope, writeID, modelRequestID string) error {
	boundary := int64(0)
	_, err := r.Bridge.WriteEvent(ctx, &bridgev1.WriteEventRequest{
		Scope:                         scope,
		RuntimeWriteId:                writeID,
		ModelRequestId:                modelRequestID,
		EventType:                     "span.model_request_start",
		PayloadJson:                   `{"type":"span.model_request_start"}`,
		ContextThroughMessageSequence: &boundary,
		RequestKind:                   runtimecontrol.RequestKindAgentProviderRequest,
	})
	if err != nil {
		return fmt.Errorf("start model request: %w", err)
	}
	return nil
}

type ToolUse struct {
	WriteID         string
	ModelRequestID  string
	ModelToolCallID string
	Tool            string
	InputJSON       string
	RouteCapability string
	Permission      string
}

func (r *Runtime) DeclareToolUse(ctx context.Context, scope *bridgev1.RuntimeScope, use ToolUse) (string, error) {
	if use.Permission == "" {
		use.Permission = "allow"
	}
	response, err := r.Bridge.WriteEvent(ctx, &bridgev1.WriteEventRequest{
		Scope:          scope,
		RuntimeWriteId: use.WriteID,
		ModelRequestId: use.ModelRequestID,
		ToolDeclaration: &bridgev1.RuntimeToolDeclaration{
			EventKind:                bridgev1.RuntimeToolEventKind_RUNTIME_TOOL_EVENT_KIND_TOOL,
			ModelToolCallId:          use.ModelToolCallID,
			ToolName:                 use.Tool,
			PublicExecutionInputJson: use.InputJSON,
			EvaluatedPermission:      use.Permission,
			RouteCapability:          use.RouteCapability,
		},
	})
	if err != nil {
		return "", fmt.Errorf("declare tool use: %w", err)
	}
	if response.GetCommitted() == nil {
		return "", fmt.Errorf("tool use declaration not committed: %v", response)
	}
	return response.GetCommitted().GetEventId(), nil
}

func (r *Runtime) AdmitToolCall(ctx context.Context, request *bridgev1.AdmitToolCallRequest) (*bridgev1.AdmitToolCallResponse, error) {
	return r.Bridge.AdmitToolCall(ctx, request)
}

func (r *Runtime) AdmitToolControl(ctx context.Context, request *bridgev1.AdmitToolControlRequest) (*bridgev1.AdmitToolControlResponse, error) {
	return r.Bridge.AdmitToolControl(ctx, request)
}

func (r *Runtime) CancelToolCall(ctx context.Context, request *bridgev1.CancelToolCallRequest) (*bridgev1.CancelToolCallResponse, error) {
	return r.Bridge.CancelToolCall(ctx, request)
}

func (r *Runtime) AwaitToolCall(ctx context.Context, request *bridgev1.AwaitToolCallRequest) (*bridgev1.AwaitToolCallResponse, error) {
	return r.Bridge.AwaitToolCall(ctx, request)
}

func (r *Runtime) Drain(ctx context.Context) error {
	_, err := r.Bridge.ReportRuntimeProcess(ctx, &bridgev1.ReportRuntimeProcessRequest{RuntimeProcessId: r.ProcessID, RegistrationReceipt: r.receipt, Phase: bridgev1.RuntimeProcessPhase_RUNTIME_PROCESS_PHASE_DRAINING})
	if err != nil {
		return fmt.Errorf("report Runtime process draining: %w", err)
	}
	return nil
}

func (r *Runtime) Prepare(ctx context.Context, job jobrunner.RuntimeJob) (jobrunner.RuntimeCommandPlan, error) {
	return r.delivery.PrepareRuntimeCommand(ctx, job)
}

func (r *Runtime) AcceptToolConfirmation(ctx context.Context, job jobrunner.RuntimeJob) (bool, error) {
	plan, err := r.delivery.PrepareRuntimeCommand(ctx, job)
	if err != nil {
		return false, err
	}
	if err := transporttest.RuntimeCommandsTheSenderSends(plan.AcceptInput, plan.AcceptAgentMail, plan.AcceptTask, plan.AcceptNonStarting, plan.ToolConfirmation); err != nil {
		return false, fmt.Errorf("the prepared command of %s %w", job.RuntimeInputID, err)
	}
	if plan.ToolConfirmation == nil {
		return false, fmt.Errorf("delivery of %s prepares no tool confirmation; only a confirmation is taken as accepted without Job Runner's sender", job.RuntimeInputID)
	}
	if plan.AttemptedBinding.BindingID == "" {
		return false, fmt.Errorf("delivery of %s names no binding: %+v", job.RuntimeInputID, plan)
	}
	return r.delivery.MarkRuntimeInputAccepted(ctx, job, plan.AttemptedBinding)
}
