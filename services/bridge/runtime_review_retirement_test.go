package agentruntimebridge

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

func TestPostgreSQLRuntimeAReviewOfALostBindingEndsAtTheRetirementAndTheNextBindingHandsOffItsReviewer(t *testing.T) {
	ctx := context.Background()
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	const session, parent, reviewer = "sesn_review_loss", "thr_review_parent", "thr_review_reviewer"
	sessionfixture.SeedBridgeAPISession(t, admin, "default", session, parent)
	sessionfixture.SeedBridgeAPIInternalReviewerThread(t, admin, "default", session, parent, reviewer)
	bindAs := func(bindingID string, generation int64, runtimeID string) {
		t.Helper()
		seedBridgeAPIRuntimeBinding(t, admin, "default", session, bindingID, generation, runtimeID)
		if _, err := admin.Exec(`UPDATE session_runtime_status SET binding_id=$2, binding_generation=$3 WHERE session_id=$1`, session, bindingID, generation); err != nil {
			t.Fatal(err)
		}
	}
	bindAs("bind_review_a", 1, "runtime_review_a")
	store := NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))
	a := processRegistryRPCWithStore(t, store, "runtime_review_a", nil)
	scopeA := sessionfixture.BridgeAPIScope(session, parent, "bind_review_a", 1, "runtime_review_a")
	reviews := func() string {
		t.Helper()
		var rows string
		if err := admin.QueryRow(`SELECT coalesce(string_agg(status || ' ' || binding_id, ', ' ORDER BY created_at, runtime_input_id), 'none') FROM session_runtime_inbox WHERE session_id=$1 AND input_kind='approval_review'`, session).Scan(&rows); err != nil {
			t.Fatal(err)
		}
		return rows
	}
	if admitted, err := a.AdmitApprovalReviewInput(ctx, &bridgev1.AdmitApprovalReviewInputRequest{Scope: scopeA, ReviewerThreadId: reviewer, ReviewId: "arvw_lost"}); err != nil || admitted.GetCommitted() == nil {
		t.Fatalf("the review admitted under A: %v, %v", admitted, err)
	}
	identityA := runtimecontrol.ProcessIdentity{RuntimeID: "runtime_review_a", ID: "process_runtime_review_a"}
	var receiptA string
	if err := admin.QueryRow(`SELECT registration_receipt FROM runtime_processes WHERE runtime_process_id=$1`, identityA.ID).Scan(&receiptA); err != nil {
		t.Fatal(err)
	}
	lateReportOfA := func() string {
		_, err := a.ReportRuntimeProcess(ctx, &bridgev1.ReportRuntimeProcessRequest{RuntimeProcessId: identityA.ID, RegistrationReceipt: receiptA, Phase: bridgev1.RuntimeProcessPhase_RUNTIME_PROCESS_PHASE_ACCEPTING})
		return refusal(err)
	}
	if _, err := admin.Exec(`UPDATE runtime_process_liveness SET reported_at = reported_at - interval '1 hour' WHERE runtime_process_id=$1`, identityA.ID); err != nil {
		t.Fatal(err)
	}
	if got := lateReportOfA(); got != staleRefusal {
		t.Fatalf("A's late report: %s; want %s", got, staleRefusal)
	}
	if got := reviews(); got != "cancelled bind_review_a" {
		t.Fatalf("the review of A's lost binding after A's retirement: %s; want cancelled", got)
	}

	bindAs("bind_review_b", 2, "runtime_review_b")
	b := processRegistryRPCWithStore(t, store, "runtime_review_b", nil)
	scopeB := sessionfixture.BridgeAPIScope(session, parent, "bind_review_b", 2, "runtime_review_b")
	repeated, err := b.AdmitApprovalReviewInput(ctx, &bridgev1.AdmitApprovalReviewInputRequest{Scope: scopeB, ReviewerThreadId: reviewer, ReviewId: "arvw_lost"})
	if status.Code(err) != codes.AlreadyExists || status.Convert(err).Message() != "approval review admission idempotency conflict" || reviews() != "cancelled bind_review_a" {
		t.Fatalf("the same review key admitted again under B after the cancellation: %v, %v, reviews %s; want the idempotency conflict and nothing new", repeated, err, reviews())
	}
	if next, err := b.AdmitApprovalReviewInput(ctx, &bridgev1.AdmitApprovalReviewInputRequest{Scope: scopeB, ReviewerThreadId: reviewer, ReviewId: "arvw_next"}); err != nil || next.GetCommitted() == nil || reviews() != "cancelled bind_review_a, accepted bind_review_b" {
		t.Fatalf("a review admitted under B: %v, %v, reviews %s", next, err, reviews())
	}

	observed, _, err := runtimecontrol.RetireOverdueProcess(ctx, dbconnect.NewClientForTesting(admin), identityA, runtimecontrol.DefaultAuthority())
	if err != nil || observed || lateReportOfA() != staleRefusal || reviews() != "cancelled bind_review_a, accepted bind_review_b" {
		t.Fatalf("a repeat of A's retirement and A's late report: retired %t, %v; reviews %s; want B's review untouched", observed, err, reviews())
	}
	if _, err := admin.Exec(`UPDATE session_runtime_inbox SET status='committed', committed_at=now() WHERE session_id=$1 AND input_kind='approval_review' AND binding_id='bind_review_b'`, session); err != nil {
		t.Fatal(err)
	}
	request := &bridgev1.ReleaseRuntimeBindingRequest{WorkspaceId: "default", SessionId: session, BindingId: "bind_review_b", BindingGeneration: 2, RuntimeProcessId: "process_runtime_review_b", OperationId: "release-review-b"}
	acknowledgeHandoffDrain(t, admin, b, request)
	if released, err := b.ReleaseRuntimeBinding(ctx, request); err != nil || len(released.GetThreads()) != 2 {
		t.Fatalf("the next binding's hand-off of the Session and its reviewer: %v, %v", released, err)
	}
}
