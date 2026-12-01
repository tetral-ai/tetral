package integration

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/agent"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/internalgrpc"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/sessionrpc"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
)

func TestTransportProbeRuntimeServerAnswersJobRunnersClientAndTakesTheLargestRequest(t *testing.T) {
	probe := startTransportProbe(t)
	served := probe.do(map[string]any{"id": "runtime", "step": "serve_runtime"})
	address, _ := served["address"].(string)
	token, _ := served["job_runner_token"].(string)
	if address == "" || token == "" {
		t.Fatalf("the probe served no Runtime: %v", served)
	}
	options := append(internalgrpc.RuntimeCommandRPCDialOptions(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	connection, err := grpc.NewClient(address, options...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	client := agentruntimev1.NewAgentRuntimeServiceClient(connection)
	ctx, cancel := context.WithTimeout(metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+token), time.Minute)
	defer cancel()
	if _, err := client.AcceptInput(ctx, &agentruntimev1.AcceptInputRequest{WorkspaceId: "workspace-1"}); err != nil {
		t.Fatalf("a call from Job Runner's client ended %v; want an answer", err)
	}
	largest := sizedTo(sessionrpc.MaxRuntimeCommandGRPCMessageBytes, func(pad string) proto.Message {
		return &agentruntimev1.AcceptInputRequest{Content: &agentruntimev1.AcceptInputRequest_MessagesJson{MessagesJson: pad}}
	}).(*agentruntimev1.AcceptInputRequest)
	if size := proto.Size(largest); size != sessionrpc.MaxRuntimeCommandGRPCMessageBytes {
		t.Fatalf("the largest request holds %d bytes; want %d", size, sessionrpc.MaxRuntimeCommandGRPCMessageBytes)
	}
	if _, err := client.AcceptInput(ctx, largest); err != nil {
		t.Fatalf("a request of the largest allowed size ended %v; want an answer", err)
	}
	larger := proto.Clone(largest).(*agentruntimev1.AcceptInputRequest)
	larger.Content = &agentruntimev1.AcceptInputRequest_MessagesJson{MessagesJson: larger.GetMessagesJson() + "p"}
	_, err = client.AcceptInput(ctx, larger, grpc.MaxCallSendMsgSize(2*sessionrpc.MaxRuntimeCommandGRPCMessageBytes))
	if _, refused := status.FromError(err); err == nil || !refused || status.Code(err) != codes.OutOfRange {
		t.Fatalf("a request one byte larger, %d bytes, ended %v; want the Runtime's refusal before decode", proto.Size(larger), err)
	}

	largestConfig := sizedTo(sessionrpc.MaxBridgeAPIGRPCMessageBytes, func(pad string) proto.Message {
		return &agentruntimev1.ApplyRuntimeConfigRequest{Config: &agentruntimev1.ApplyRuntimeConfigRequest_SessionConfig{SessionConfig: &agentruntimev1.RuntimeSessionConfig{ContentJson: pad}}}
	}).(*agentruntimev1.ApplyRuntimeConfigRequest)
	if size := proto.Size(largestConfig); size != sessionrpc.MaxBridgeAPIGRPCMessageBytes {
		t.Fatalf("the largest config request holds %d bytes; want %d", size, sessionrpc.MaxBridgeAPIGRPCMessageBytes)
	}
	configCall := grpc.MaxCallSendMsgSize(2 * sessionrpc.MaxBridgeAPIGRPCMessageBytes)
	if _, err := client.ApplyRuntimeConfig(ctx, largestConfig, configCall); err != nil {
		t.Fatalf("a config request of the largest allowed size ended %v; want an answer", err)
	}
	largerConfig := proto.Clone(largestConfig).(*agentruntimev1.ApplyRuntimeConfigRequest)
	largerConfig.GetSessionConfig().ContentJson += "p"
	_, err = client.ApplyRuntimeConfig(ctx, largerConfig, configCall)
	if _, refused := status.FromError(err); err == nil || !refused || status.Code(err) != codes.OutOfRange {
		t.Fatalf("a config request one byte larger, %d bytes, ended %v; want the Runtime's refusal before decode", proto.Size(largerConfig), err)
	}
}

func TestJobRunnersClientEndsTheHandlersWaitByCancelAndByDeadlineAndMeetsAPanicAsInternal(t *testing.T) {
	probe := startTransportProbe(t)
	served := probe.do(map[string]any{"id": "runtime", "step": "serve_runtime"})
	address, _ := served["address"].(string)
	token, _ := served["job_runner_token"].(string)
	if address == "" || token == "" {
		t.Fatalf("the probe served no Runtime: %v", served)
	}
	options := append(internalgrpc.RuntimeCommandRPCDialOptions(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	connection, err := grpc.NewClient(address, options...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	client := agentruntimev1.NewAgentRuntimeServiceClient(connection)
	authorized := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+token)

	waited := func(input string, ctx context.Context, cancel context.CancelFunc) (codes.Code, any) {
		t.Helper()
		ended := make(chan error, 1)
		go func() {
			_, err := client.AcceptInput(ctx, &agentruntimev1.AcceptInputRequest{RuntimeInputId: input})
			ended <- err
		}()
		probe.await(input+":started", time.Minute)
		if cancel != nil {
			cancel()
		}
		err := <-ended
		handler := probe.await(input+":ended", time.Minute)
		return status.Code(err), handler["ended"]
	}
	cancelled, cancel := context.WithCancel(authorized)
	defer cancel()
	cancelCode, cancelEnd := waited("wait-cancelled", cancelled, cancel)
	late, lateCancel := context.WithTimeout(authorized, 500*time.Millisecond)
	defer lateCancel()
	lateCode, lateEnd := waited("wait-late", late, nil)

	ctx, done := context.WithTimeout(authorized, time.Minute)
	defer done()
	_, panicked := client.RecoverThread(ctx, &agentruntimev1.RecoverThreadRequest{SourceEventId: "panic"})
	_, after := client.RecoverThread(ctx, &agentruntimev1.RecoverThreadRequest{SourceEventId: "evt_after"})

	got := fmt.Sprint(cancelCode, cancelEnd, lateCode, lateEnd, status.Code(panicked), status.Convert(panicked).Message(), after)
	want := fmt.Sprint(codes.Canceled, "stopped", codes.DeadlineExceeded, "stopped", codes.Internal, "runtime command failed", nil)
	if got != want {
		t.Fatalf("cancel, deadline and panic ended %s; want %s", got, want)
	}
}

func (f *machineTools) agentListing(listed int, schemaBytes int) string {
	f.t.Helper()
	agents := agent.NewService(agent.NewPostgreSQLAgentStore(dbconnect.NewClientForTesting(storagetest.OpenRuntimeRoleDBWithTracer(f.t, f.workloads, nil))))
	create := func(body string) *agent.Agent {
		f.t.Helper()
		request, err := agent.DecodeCreateAgentRequest([]byte(body))
		if err != nil {
			f.t.Fatalf("the API's decoder refuses %.200s: %v", body, err)
		}
		created, err := agents.Create(f.ctx, f.ws, request)
		if err != nil {
			f.t.Fatalf("the API refuses the Agent %.200s: %v", body, err)
		}
		return created
	}
	var entries []string
	for index := range listed {
		tool := fmt.Sprintf(`{"type":"custom","name":"measure","description":"Measure %d.","input_schema":{"type":"object","properties":{"n":{"type":"string","description":"%s"}}}}`, index, strings.Repeat("m", schemaBytes))
		created := create(fmt.Sprintf(`{"name":"listed-%d","model":"anthropic/claude-haiku-5-5","system":"Measure.","tools":[%s]}`, index, tool))
		entries = append(entries, fmt.Sprintf(`{"type":"agent","id":%q,"version":%d}`, created.ID, created.Version))
	}
	return create(fmt.Sprintf(`{"name":"lead","model":"anthropic/claude-opus-5-5","system":"Lead.","tools":[],"multiagent":{"type":"multiagent_20261001","subagents":{"type":"enabled","inline_agents":{"type":"disabled"},"predefined_agents":[%s]}}}`, strings.Join(entries, ","))).ID
}

func TestJobRunnersDeliveryOfAConfigAboveTheCommandLimitInstallsOnTheResidentSession(t *testing.T) {
	for _, c := range []struct {
		name        string
		listed      int
		below, over int
	}{
		{name: "a text between 2 and 4 MiB", listed: 3, below: 4 * 1024 * 1024, over: 2 * 1024 * 1024},
		{name: "a command above 4 MiB", listed: 6, below: sessionrpc.MaxBridgeAPIGRPCMessageBytes, over: sessionrpc.MaxRuntimeCommandGRPCMessageBytes},
	} {
		t.Run(c.name, func(t *testing.T) {
			probe := startTransportProbe(t)
			f := newMachineTools(t)
			s := f.session()
			s.idle()
			lead := f.agentListing(c.listed, 780_000)
			f.exec(`UPDATE agent_versions SET config_json=(SELECT config_json FROM agent_versions WHERE workspace_id='default' AND agent_id=$2 AND version=1)
				WHERE workspace_id='default' AND id=$1`, "agv_"+s.id, lead)
			installed, err := f.runtime.Bridge.LoadContext(f.ctx, &bridgev1.LoadContextRequest{Scope: s.scope})
			if err != nil {
				t.Fatal(err)
			}
			served := probe.do(map[string]any{"id": "runtime", "step": "serve_runtime_commands", "runtime_id": f.runtime.ID, "process_id": f.runtime.ProcessID})
			address, _ := served["address"].(string)
			_, port, err := net.SplitHostPort(address)
			if err != nil {
				t.Fatalf("the probe served no Runtime: %v", served)
			}
			ready := probe.do(map[string]any{"id": "ready", "step": "ready", "session": s.id, "workspace": string(f.ws),
				"binding_id": s.scope.Binding.BindingId, "binding_generation": s.scope.Binding.BindingGeneration,
				"config_json": installed.GetRuntimeConfigJson(), "machine_table_json": installed.GetMachineTableJson()})
			if ready["resident"] != true {
				t.Fatalf("the cold load of %d bytes on the Runtime = %v; want the Session resident", len(installed.GetRuntimeConfigJson()), ready)
			}
			number, err := strconv.Atoi(port)
			if err != nil {
				t.Fatal(err)
			}
			if err := f.runtime.ServeCommandsOn(f.ctx, number); err != nil {
				t.Fatal(err)
			}
			team := f.createDrive()
			status, body := f.developer(http.MethodPost, "/v1/sessions/"+s.id+"/drives", driveBody(team, "read_only"))
			requireBindingBody(t, status, body, http.StatusCreated, team, "read_only")
			generation := s.configGeneration()
			dedupe := queue.FormatRuntimeConfigUpdateDedupeKey(f.ws, s.id, strconv.FormatInt(generation, 10))
			f.deliverThrough(s.id, dedupe, jobrunner.NewRuntimeCommandClient(jobRunnerCredentials(t, served["job_runner_token"].(string))))
			job := f.row(`SELECT status, attempt_count FROM queue_jobs WHERE kind='runtime_config_update' AND dedupe_key=$1`, dedupe)
			cold, err := f.runtime.Bridge.LoadContext(f.ctx, &bridgev1.LoadContextRequest{Scope: s.scope})
			if err != nil {
				t.Fatal(err)
			}
			text := cold.GetRuntimeConfigJson()
			command := proto.Size(&agentruntimev1.ApplyRuntimeConfigRequest{Config: &agentruntimev1.ApplyRuntimeConfigRequest_SessionConfig{SessionConfig: &agentruntimev1.RuntimeSessionConfig{Generation: generation, ContentJson: text}}})
			if len(text) <= c.over && command <= c.over || command >= c.below {
				t.Fatalf("the built text holds %d bytes and its command %d; want above %d and below %d", len(text), command, c.over, c.below)
			}
			read := probe.do(map[string]any{"id": "read", "step": "read", "session": s.id, "cold_json": text})
			t.Logf("generation %d: the built text holds %d bytes, its command %d, the cold load before it %d", generation, len(text), command, len(installed.GetRuntimeConfigJson()))
			if job["status"] != "acknowledged" || read["generation"] != float64(generation) || read["matches_cold"] != true || read["hot_equals_cold"] != true || read["hot_bytes"] != float64(len(text)) {
				t.Fatalf("the delivery of generation %d (%d bytes, command %d) left the job %v and the resident Session %v; want the job acknowledged, the generation installed, its config the cold load's and the hot text the cold one", generation, len(text), command, job, read)
			}
		})
	}
}
