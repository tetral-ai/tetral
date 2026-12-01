package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/blob/blobtest"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/roletoken"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	bridge "github.com/tetral-ai/tetral/services/bridge"
)

func TestPostgreSQLReplicaAttachmentReads(t *testing.T) {
	runtimeDB, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	newBlob := replicaMinIOStores(t)
	firstBlob, secondBlob := newBlob(), newBlob()
	const sessionID, threadID, bindingID, runtimeID = "sesn_replica_attachment", "sthr_replica_attachment", "bind_replica_attachment", "runtime_replica_attachment"
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, runtimeID)

	transientStore := bridge.NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtimeDB))
	transientStore.AttachmentBlobStore = firstBlob
	if _, err := admin.ExecContext(context.Background(), `INSERT INTO session_runtime_tool_results(workspace_id,session_id,session_thread_id,tool_use_event_id,tool_kind,normalized_input_hash,tool_name,input_json,ack_status,result_json,model_tool_call_id,execution_state,task_id,created_at,updated_at) VALUES('default',$1,$2,'sevt_replica_transient','machine_tool','fixture-hash','view_image','{}','committed','{"status":"success"}','call_replica_transient','terminal_unconsumed','task_replica_transient',now(),now())`, sessionID, threadID); err != nil {
		t.Fatal(err)
	}
	createBridgeTransientAttachmentForTest(t, admin, transientStore, sessionfixture.BridgeAPIScope(sessionID, threadID, bindingID, 1, runtimeID), "replica_transient", "sevt_replica_transient", []byte("independent-transient-bytes"))
	for _, variant := range []string{"transient"} {
		t.Run(variant, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
			defer cancel()
			poolA := storagetest.OpenRuntimeRoleDBWithTracer(t, runtimeDB, nil)
			poolB := storagetest.OpenRuntimeRoleDBWithTracer(t, runtimeDB, nil)
			storeA := bridge.NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(poolA))
			storeB := bridge.NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(poolB))
			storeB.AttachmentBlobStore = secondBlob
			ledger := &replicaAttachmentLedger{}
			addressA := serveReplicaAttachmentBridge(t, storeA, "metadata", ledger)
			addressB := serveReplicaAttachmentBridge(t, storeB, "bytes", ledger)
			root, err := filepath.Abs("..")
			if err != nil {
				t.Fatal(err)
			}
			command := exec.CommandContext(ctx, "bun", "run", "packages/provider-gateway/test/fixtures/replica-attachments.ts", addressA, addressB, variant)
			command.Dir = filepath.Join(root, "services/gateway")
			output, err := command.CombinedOutput()
			if err != nil {
				t.Fatalf("actual Gateway child: %v\n%s", err, output)
			}
			var report struct {
				CompletionSamples []replicaCompletionSample `json:"completionSamples"`
				OK                bool                      `json:"ok"`
				ProviderCalls     int                       `json:"providerCalls"`
				ClientCloses      int                       `json:"clientCloses"`
			}
			if err := json.Unmarshal(output, &report); err != nil || !report.OK || report.ClientCloses != 1 {
				t.Fatalf("missing/invalid child report: %s (%v)", output, err)
			}
			if len(report.CompletionSamples) == 0 {
				t.Fatal("missing actual completion samples")
			}
			for _, sample := range report.CompletionSamples {
				replicaLogCompletion(t, sample)
			}
			ledger.mu.Lock()
			calls := append([]replicaAttachmentCall(nil), ledger.calls...)
			ledger.mu.Unlock()
			if variant == "transient" && (report.ProviderCalls != 1 || len(calls) != 1 || calls[0].Replica != "bytes") {
				t.Fatalf("transient resolution: %+v %+v", report, calls)
			}
			t.Logf("actual Gateway/Bridge replicas+PG+MinIO variant=%s calls=%+v closes=%d provider=%d", variant, calls, report.ClientCloses, report.ProviderCalls)
		})
	}
}

type replicaAttachmentCall struct {
	Replica   string
	Remaining time.Duration
}
type replicaAttachmentLedger struct {
	mu    sync.Mutex
	calls []replicaAttachmentCall
}

func serveReplicaAttachmentBridge(t *testing.T, store bridge.BridgeAPIStore, replica string, ledger *replicaAttachmentLedger) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer(grpc.MaxRecvMsgSize(11*1024*1024), grpc.MaxSendMsgSize(11*1024*1024), grpc.UnaryInterceptor(func(ctx context.Context, request any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		md, _ := metadata.FromIncomingContext(ctx)
		if values := md.Get("authorization"); len(values) != 1 || values[0] != "bearer replica-provider" {
			return nil, status.Error(codes.Unauthenticated, "the fixture Bridge refuses another token")
		}
		identity := auth.Identity{Role: roletoken.RoleProviderGateway}
		if err := bridge.BridgeAPIMethodAuthorizer(identity, info.FullMethod); err != nil {
			return nil, err
		}
		deadline, ok := ctx.Deadline()
		if !ok {
			return nil, status.Error(codes.InvalidArgument, "deadline required")
		}
		entry := replicaAttachmentCall{Replica: replica, Remaining: time.Until(deadline)}
		ledger.mu.Lock()
		ledger.calls = append(ledger.calls, entry)
		ledger.mu.Unlock()
		return handler(auth.ContextWithIdentity(ctx, identity), request)
	}))
	bridge.RegisterBridgeAPI(server, store)
	joined := make(chan struct{})
	go func() { defer close(joined); _ = server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		_ = listener.Close()
		select {
		case <-joined:
		case <-time.After(10 * time.Second):
			t.Error("Bridge failed to join")
		}
	})
	return listener.Addr().String()
}

func replicaMinIOStores(t *testing.T) func() *blob.S3BlobStore {
	t.Helper()
	endpoint := os.Getenv("TETRAL_TEST_MINIO_ENDPOINT")
	if endpoint == "" {
		t.Fatal("replica composition requires provisioned MinIO")
	}
	region := os.Getenv("TETRAL_TEST_MINIO_REGION")
	key := os.Getenv("TETRAL_TEST_MINIO_ACCESS_KEY")
	secret := os.Getenv("TETRAL_TEST_MINIO_SECRET_KEY")
	bucket := fmt.Sprintf("replica-%d", time.Now().UnixNano())
	ctx := context.Background()
	cfg := &blob.Config{Endpoint: endpoint, Region: region, Bucket: bucket, AccessKey: key, SecretKey: secret, AllowInsecure: true, LocalTestMode: true}
	if err := blobtest.CreateBucket(ctx, http.DefaultClient, *cfg); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := blobtest.DeleteBucketContents(ctx, http.DefaultClient, *cfg); err != nil {
			t.Error(err)
		}
	})
	return func() *blob.S3BlobStore {
		store, err := blob.NewS3BlobStore(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := store.Close(); err != nil {
				t.Error(err)
			}
		})
		return store
	}
}
