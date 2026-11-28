package integration

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/internalgrpc"
	"github.com/tetral-ai/tetral/internal/sessionrpc"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
)

func TestTransportProbePodServerAnswersJobRunnersClientAndTakesTheLargestRequest(t *testing.T) {
	probe := startTransportProbe(t)
	served := probe.do(map[string]any{"id": "pod", "step": "serve_pod"})
	address, _ := served["address"].(string)
	if address == "" {
		t.Fatalf("the probe served no pod: %v", served)
	}
	options := append(internalgrpc.RuntimeCommandRPCDialOptions(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	connection, err := grpc.NewClient(address, options...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	client := agentruntimev1.NewAgentRuntimePodServiceClient(connection)
	ctx, cancel := context.WithTimeout(metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer job-runner-token"), time.Minute)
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
	if _, refused := status.FromError(err); err == nil || !refused || status.Code(err) == codes.OK {
		t.Fatalf("a request one byte larger, %d bytes, ended %v; want the pod's refusal", proto.Size(larger), err)
	}
}
