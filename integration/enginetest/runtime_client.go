package enginetest

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"

	"github.com/tetral-ai/tetral/integration/transporttest"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/kubernetes"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
)

type RuntimePod struct {
	Namespace string
	Name      string
	UID       string
}

type Runtime struct {
	Bridge    bridgev1.AgentRuntimeBridgeServiceClient
	Pod       RuntimePod
	ProcessID string

	delivery  *jobrunner.PostgreSQLRuntimeDeliveryStore
	placement *httptest.Server
	receipt   string
}

func NewRuntime(bridge bridgev1.AgentRuntimeBridgeServiceClient, runner *dbconnect.Client, pod RuntimePod, processID string) (*Runtime, error) {
	r := &Runtime{Bridge: bridge, Pod: pod, ProcessID: processID}
	r.placement = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/metrics/placement" {
			http.NotFound(w, request)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		_, _ = io.WriteString(w, "runtimepod_active_sessions 0\nruntimepod_session_capacity 64\nruntimepod_container_memory_usage_bytes 1\nruntimepod_container_memory_limit_bytes 1000\nruntimepod_ready 1\nruntimepod_accepting_commands 1\n")
	}))
	address := strings.TrimPrefix(r.placement.URL, "http://")
	load := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, address)
	}}}
	r.delivery = jobrunner.NewJobRunnerRuntimeDeliveryStore(runner, nil, jobrunner.JobRunnerConfig{AgentRuntimeGRPCPort: 9090}, func() kubernetes.BindingVisibilitySnapshot {
		return kubernetes.NewBindingVisibilitySnapshotForTest(true, []kubernetes.BindingCandidate{{Namespace: pod.Namespace, PodName: pod.Name, PodUID: pod.UID, PodIP: "127.0.0.1"}})
	})
	resolver, ok := r.delivery.TargetResolver.(jobrunner.KubernetesRuntimeTargetResolver)
	if !ok {
		r.placement.Close()
		return nil, fmt.Errorf("delivery store resolves targets with %T, not Job Runner's Kubernetes resolver", r.delivery.TargetResolver)
	}
	resolver.LoadClient = load
	r.delivery.TargetResolver = resolver
	return r, nil
}

func (r *Runtime) Close() { r.placement.Close() }

func (r *Runtime) ServeCommandsOn(port int) { r.delivery.RuntimeGRPCPort = port }

func (r *Runtime) Deliverer(sender jobrunner.RuntimeCommandSender) jobrunner.RuntimePodDirectDeliverer {
	return jobrunner.RuntimePodDirectDeliverer{Store: r.delivery, Sender: sender}
}

func (r *Runtime) Register(ctx context.Context) error {
	registered, err := r.Bridge.RegisterRuntimeProcess(ctx, &bridgev1.RegisterRuntimeProcessRequest{RuntimeProcessId: r.ProcessID})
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
	return nil
}

type DeliveredCommand interface {
	GetWorkspaceId() string
	GetSessionId() string
	GetBindingId() string
	GetBindingGeneration() int64
	GetTargetPodUid() string
	GetRuntimeProcessId() string
}

func (r *Runtime) Bind(ctx context.Context, delivered DeliveredCommand, threadID string) (*bridgev1.RuntimeScope, error) {
	if delivered.GetBindingId() == "" || delivered.GetTargetPodUid() != r.Pod.UID || delivered.GetRuntimeProcessId() != r.ProcessID {
		return nil, fmt.Errorf("delivered command on binding %s targets pod %s process %s, not this client's pod %s process %s",
			delivered.GetBindingId(), delivered.GetTargetPodUid(), delivered.GetRuntimeProcessId(), r.Pod.UID, r.ProcessID)
	}
	scope := &bridgev1.RuntimeScope{WorkspaceId: delivered.GetWorkspaceId(), SessionId: delivered.GetSessionId(), SessionThreadId: threadID, Binding: &bridgev1.RuntimeBindingRef{
		BindingId: delivered.GetBindingId(), BindingGeneration: delivered.GetBindingGeneration(), TargetPodUid: delivered.GetTargetPodUid(), RuntimeProcessId: delivered.GetRuntimeProcessId()}}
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
