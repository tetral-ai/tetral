package agentruntimebridge

import (
	"context"
	"database/sql"
	"fmt"
	"testing"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
)

type authorityCase struct {
	t         *testing.T
	ctx       context.Context
	admin     *sql.DB
	rpc       bridgev1.AgentRuntimeBridgeServiceClient
	runtimeID string
	first     string
	receipt   string
	scope     *bridgev1.RuntimeScope
}

func newAuthorityCase(t *testing.T, suffix string, bound bool) *authorityCase {
	t.Helper()
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	store := NewPostgreSQLBridgeAPIStore(dbconnect.NewClientForTesting(runtime))
	c := &authorityCase{t: t, ctx: context.Background(), admin: admin, runtimeID: "runtime_" + suffix}
	c.rpc = processRegistryRPCWithStore(t, store, c.runtimeID, nil)
	if !bound {
		return c
	}
	sessionID, threadID, bindingID := "sesn_"+suffix, "thr_"+suffix, "bind_"+suffix
	sessionfixture.SeedBridgeAPISession(t, admin, "default", sessionID, threadID)
	seedBridgeAPIRuntimeBinding(t, admin, "default", sessionID, bindingID, 1, c.runtimeID)
	c.scope = sessionfixture.BridgeAPIScope(sessionID, threadID, bindingID, 1, c.runtimeID)
	c.first = c.scope.Binding.RuntimeProcessId
	if err := admin.QueryRow(`SELECT registration_receipt FROM runtime_processes WHERE runtime_process_id=$1`, c.first).Scan(&c.receipt); err != nil {
		t.Fatal(err)
	}
	seedBridgeAPIEvent(t, admin, "default", sessionID, threadID, "evt_"+suffix, 1, "user.message", `{"content":[{"type":"text","text":"owed"}]}`)
	sessionfixture.SeedBridgeAPIRuntimeInbox(t, admin, "default", sessionID, threadID, "rin_"+suffix, "messages", `["evt_`+suffix+`"]`, "accepted", bindingID, c.runtimeID, 1, 1)
	return c
}

func (c *authorityCase) register(processID string) string {
	c.t.Helper()
	response, err := c.rpc.RegisterRuntimeProcess(c.ctx, &bridgev1.RegisterRuntimeProcessRequest{RuntimeProcessId: processID, Address: "127.0.0.1:19090", Capacity: 4})
	if err != nil {
		c.t.Fatalf("register %s: %v", processID, err)
	}
	return response.GetRegistrationReceipt()
}

func (c *authorityCase) report(processID, receipt string) error {
	_, err := c.rpc.ReportRuntimeProcess(c.ctx, &bridgev1.ReportRuntimeProcessRequest{RuntimeProcessId: processID, RegistrationReceipt: receipt, Phase: bridgev1.RuntimeProcessPhase_RUNTIME_PROCESS_PHASE_ACCEPTING})
	return err
}

func (c *authorityCase) passTheLimit(processID string) {
	c.t.Helper()
	if _, err := c.admin.Exec(`UPDATE runtime_process_liveness SET reported_at = reported_at - interval '1 hour' WHERE runtime_id=$1 AND runtime_process_id=$2`, c.runtimeID, processID); err != nil {
		c.t.Fatal(err)
	}
}

func (c *authorityCase) write(id string) (*bridgev1.WriteEventResponse, error) {
	return c.rpc.WriteEvent(c.ctx, &bridgev1.WriteEventRequest{Scope: c.scope, RuntimeWriteId: id, EventType: "session.status_running", PayloadJson: `{"type":"session.status_running"}`})
}

type incarnationState struct {
	current, retired bool
	reportedAt       sql.NullTime
}

func (c *authorityCase) incarnation(processID string) incarnationState {
	c.t.Helper()
	var s incarnationState
	if err := c.admin.QueryRow(`SELECT p.is_current, p.retired_at IS NOT NULL, l.reported_at FROM runtime_processes p JOIN runtime_process_liveness l USING (runtime_id, runtime_process_id) WHERE p.runtime_id=$1 AND p.runtime_process_id=$2`, c.runtimeID, processID).Scan(&s.current, &s.retired, &s.reportedAt); err != nil {
		c.t.Fatal(err)
	}
	return s
}

func (c *authorityCase) currentIncarnations() int {
	c.t.Helper()
	var n int
	if err := c.admin.QueryRow(`SELECT count(*) FROM runtime_processes WHERE runtime_id=$1 AND is_current`, c.runtimeID).Scan(&n); err != nil {
		c.t.Fatal(err)
	}
	return n
}

func (c *authorityCase) custody() string {
	c.t.Helper()
	var bindings, pending int
	var inbox string
	if err := c.admin.QueryRow(`SELECT
		(SELECT count(*) FROM session_runtime_bindings WHERE session_id=$1),
		(SELECT status || ' ' || coalesce(binding_id,'unbound') FROM session_runtime_inbox WHERE session_id=$1),
		(SELECT count(*) FROM queue_jobs WHERE kind='runtime_input' AND status='pending' AND dedupe_key LIKE '%:' || $1 || ':%')`, c.scope.SessionId).Scan(&bindings, &inbox, &pending); err != nil {
		c.t.Fatal(err)
	}
	return fmt.Sprintf("bindings=%d inbox=%s pending jobs=%d", bindings, inbox, pending)
}

const handedBack = "bindings=0 inbox=queued unbound pending jobs=1"

func refusal(err error) string {
	var reasons []string
	for _, detail := range status.Convert(err).Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok {
			reasons = append(reasons, info.GetReason())
		}
	}
	return fmt.Sprintf("%s %v", status.Code(err), reasons)
}

const staleRefusal = "FailedPrecondition [RUNTIME_PROCESS_STALE]"

func TestPostgreSQLRuntimeALaterIncarnationsPromotionHandsBackTheEarlierOnesSessionsAndInputs(t *testing.T) {
	c := newAuthorityCase(t, "handback", true)
	next := "process_" + c.runtimeID + "_next"
	receipt := c.register(next)
	if got := c.custody(); got != "bindings=1 inbox=accepted bind_handback pending jobs=0" {
		t.Fatalf("before the promotion: %s", got)
	}
	if err := c.report(next, receipt); err != nil {
		t.Fatal(err)
	}
	if got := c.custody(); got != handedBack {
		t.Fatalf("after the later incarnation's first accepting report: %s; want %s", got, handedBack)
	}
	if s := c.incarnation(c.first); s.current || !s.retired {
		t.Fatalf("the earlier incarnation after the promotion: %+v; want retired", s)
	}
}

func TestPostgreSQLRuntimeAReportOfAnIncarnationRetiredByPromotionIsRefusedAndRevivesNothing(t *testing.T) {
	c := newAuthorityCase(t, "revive", true)
	next := "process_" + c.runtimeID + "_next"
	if err := c.report(next, c.register(next)); err != nil {
		t.Fatal(err)
	}
	if got := refusal(c.report(c.first, c.receipt)); got != staleRefusal {
		t.Fatalf("the retired incarnation's report: %s; want %s", got, staleRefusal)
	}
	if s, n := c.incarnation(c.first), c.currentIncarnations(); s.current || !s.retired || n != 1 || !c.incarnation(next).current {
		t.Fatalf("after the retired incarnation's report: retired %+v, %d current; want it retired and the later one current", s, n)
	}
}

func TestPostgreSQLRuntimeAReportOfAnIncarnationRetiredForSilenceIsRefusedWithNoCurrentIncarnation(t *testing.T) {
	c := newAuthorityCase(t, "empty_slot", true)
	c.passTheLimit(c.first)
	if got := refusal(c.report(c.first, c.receipt)); got != staleRefusal {
		t.Fatalf("the late report: %s; want %s", got, staleRefusal)
	}
	if got := refusal(c.report(c.first, c.receipt)); got != staleRefusal {
		t.Fatalf("the next report of the retired incarnation, with no current one: %s; want %s", got, staleRefusal)
	}
	if s, n := c.incarnation(c.first), c.currentIncarnations(); s.current || !s.retired || n != 0 {
		t.Fatalf("after both reports: %+v, %d current; want retired and none current", s, n)
	}
}

func TestPostgreSQLRuntimeALateReportRenewsNothingAndRetiresItsIncarnation(t *testing.T) {
	c := newAuthorityCase(t, "late_renew", true)
	c.passTheLimit(c.first)
	aged := c.incarnation(c.first).reportedAt
	err := c.report(c.first, c.receipt)
	s := c.incarnation(c.first)
	t.Logf("late report: %s; reported_at %v -> %v; current=%t retired=%t", refusal(err), aged.Time, s.reportedAt.Time, s.current, s.retired)
	if refusal(err) != staleRefusal || !s.reportedAt.Time.Equal(aged.Time) || s.current {
		t.Fatalf("a report past the limit: %s, reported_at moved %t, current %t; want refused, unchanged, not current", refusal(err), !s.reportedAt.Time.Equal(aged.Time), s.current)
	}
}

func TestPostgreSQLRuntimeARefusedLateReportCommitsTheRetirementAndTheHandBack(t *testing.T) {
	c := newAuthorityCase(t, "late_refused", true)
	c.passTheLimit(c.first)
	if got := refusal(c.report(c.first, c.receipt)); got != staleRefusal {
		t.Fatalf("the late report: %s; want %s", got, staleRefusal)
	}
	if s, got := c.incarnation(c.first), c.custody(); !s.retired || got != handedBack {
		t.Fatalf("seen from another connection after the refused report: retired %t, %s; want retired and %s", s.retired, got, handedBack)
	}
}

func TestPostgreSQLRuntimeAnEarlierRegistrationReportingAfterALaterOneIsPromotedIsRefused(t *testing.T) {
	c := newAuthorityCase(t, "order", false)
	earlier, later := "process_earlier", "process_later"
	earlierReceipt, laterReceipt := c.register(earlier), c.register(later)
	if err := c.report(later, laterReceipt); err != nil {
		t.Fatal(err)
	}
	if got := refusal(c.report(earlier, earlierReceipt)); got != staleRefusal {
		t.Fatalf("the earlier registration's first accepting report: %s; want %s", got, staleRefusal)
	}
	if !c.incarnation(later).current || c.incarnation(earlier).current {
		t.Fatal("the earlier registration took the identity back")
	}
}

func TestPostgreSQLRuntimeAWritePastTheLimitIsRefusedWithNoEffect(t *testing.T) {
	c := newAuthorityCase(t, "late_write", true)
	c.passTheLimit(c.first)
	response, err := c.write("rwrite_late_write")
	var events int
	if qerr := c.admin.QueryRow(`SELECT count(*) FROM session_events WHERE runtime_write_id='rwrite_late_write'`).Scan(&events); qerr != nil {
		t.Fatal(qerr)
	}
	if err != nil || response.GetStale() == nil || events != 0 {
		t.Fatalf("a write past the limit: %v, %v, %d events; want stale and none", response, err, events)
	}
}

func TestPostgreSQLRuntimeARefusedWritePastTheLimitCommitsTheRetirementAndTheHandBack(t *testing.T) {
	c := newAuthorityCase(t, "write_refused", true)
	c.passTheLimit(c.first)
	if response, err := c.write("rwrite_write_refused"); err != nil || response.GetStale() == nil {
		t.Fatalf("a write past the limit: %v, %v; want stale", response, err)
	}
	if s, got := c.incarnation(c.first), c.custody(); !s.retired || s.current || got != handedBack {
		t.Fatalf("seen from another connection after the refused write: %+v, %s; want retired and %s", s, got, handedBack)
	}
}
