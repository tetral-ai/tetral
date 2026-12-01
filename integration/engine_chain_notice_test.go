package integration

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/deliverystore"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/runtimeinput"
	"github.com/tetral-ai/tetral/internal/workspace"
	"github.com/tetral-ai/tetral/services/agent-controller/delivery"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
)

type noticeRuntime struct {
	delivery.RuntimeCommandSender
	notices atomic.Int32
}

func (r *noticeRuntime) AcceptInput(context.Context, runtimecontrol.RuntimeTarget, *agentruntimev1.AcceptInputRequest) (*agentruntimev1.AcceptInputResponse, error) {
	return &agentruntimev1.AcceptInputResponse{Outcome: &agentruntimev1.AcceptInputResponse_Accepted{Accepted: &agentruntimev1.AcceptInputAccepted{}}}, nil
}

func (r *noticeRuntime) AcceptNonStartingInput(context.Context, runtimecontrol.RuntimeTarget, *agentruntimev1.AcceptNonStartingInputRequest) (*agentruntimev1.AcceptNonStartingInputResponse, error) {
	if r.notices.Add(1) == 1 {
		return nil, errors.New("the first call is lost on its way")
	}
	return &agentruntimev1.AcceptNonStartingInputResponse{Outcome: &agentruntimev1.AcceptNonStartingInputResponse_Accepted{Accepted: &agentruntimev1.AcceptNonStartingInputAccepted{}}}, nil
}

type noticeCase struct {
	c          *engineChain
	key        string
	session    string
	controller *playedController
}

func newNoticeCase(t *testing.T, tries int, bound bool) *noticeCase {
	c := newEngineChain(t)
	c.init()
	key := c.createWorkspace("first")
	c.start()
	session := c.createSession(key, c.createAgent(key, "agent"))
	header := apiKey(key)
	header.Set("Idempotency-Key", "add-a-computer")
	added := c.call(http.MethodPost, "/v1/sessions/"+session+"/computers", header, map[string]any{"type": "cloud"})
	if added.status != http.StatusCreated {
		t.Fatalf("add a computer: %d %s", added.status, added.body)
	}
	computerID, _ := added.json(t)["id"].(string)
	c.eventually("the addition settled with no Runtime", 20*time.Second, func() (bool, string) {
		var state string
		err := c.admin.QueryRow(`SELECT status FROM session_runtime_inbox WHERE session_id=$1 AND input_kind='machine_message'`, session).Scan(&state)
		return err == nil && state == "accepted", state
	})
	controller := c.playController()
	owner := c.workspaceOf(session)
	if err := controller.client.WithWorkspaceTx(controller.ctx, owner, "test.notice", func(tx *dbconnect.Tx) error {
		if bound {
			if _, err := runtimecontrol.LockSessionRuntimeArbitrationTx(controller.ctx, tx, owner, session); err != nil {
				return err
			}
			if _, err := runtimecontrol.ResolveRuntimeTargetTx(controller.ctx, tx, owner, session); err != nil {
				return err
			}
		}
		if err := computer.WriteMachineMessageTx(controller.ctx, tx, workspace.ID(owner), session, computerID, computer.ChangeReplaced, time.Now().UTC()); err != nil {
			return err
		}
		_, err := tx.Exec(controller.ctx, `UPDATE session_runtime_inbox SET delivery_tries=$2 WHERE session_id=$1 AND status='queued' AND input_kind='machine_message'`, session, tries)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return &noticeCase{c: c, key: key, session: session, controller: controller}
}

func (n *noticeCase) notice() string {
	n.c.t.Helper()
	var state string
	var tries, failures int
	if err := n.c.admin.QueryRow(`SELECT inbox.status, inbox.delivery_tries, (SELECT count(*) FROM session_events WHERE session_id=$1 AND type='session.error')
		FROM session_runtime_inbox inbox JOIN session_machine_messages message USING (workspace_id, runtime_input_id)
		WHERE inbox.session_id=$1 AND message.change='replaced'`, n.session).Scan(&state, &tries, &failures); err != nil {
		n.c.t.Fatal(err)
	}
	return fmt.Sprintf("%s tries=%d errors=%d", state, tries, failures)
}

func TestEngineChainAnUnboundNoticesSpentCountStartsAgainAtTheScanAndIsKeptWhenItsSessionIsBoundFirst(t *testing.T) {
	limit := runtimeinput.MaxDeliveryTries
	for _, spent := range []int{limit - 1, limit} {
		t.Run(fmt.Sprintf("the scan first, %d of %d spent", spent, limit), func(t *testing.T) {
			n := newNoticeCase(t, spent, false)
			runtime := &noticeRuntime{}

			n.controller.run(runtime)

			n.c.eventually("the scan started the unbound notice's count again", 10*time.Second, func() (bool, string) {
				state := n.notice()
				return state == "queued tries=0 errors=0", state
			})
			if sent := runtime.notices.Load(); sent != 0 {
				t.Fatalf("the notice was sent %d times with no binding", sent)
			}
			n.c.sendMessage(n.key, n.session, "a message that binds the Session")
			n.c.eventually("the notice accepted at its second call under the new binding", 20*time.Second, func() (bool, string) {
				state := n.notice()
				return state == "accepted tries=2 errors=0", state
			})
			if sent := runtime.notices.Load(); sent != 2 {
				t.Fatalf("the notice was sent %d times; want the lost call and the accepted one", sent)
			}
		})
		t.Run(fmt.Sprintf("the binding first, %d of %d spent", spent, limit), func(t *testing.T) {
			n := newNoticeCase(t, spent, true)
			runtime := &noticeRuntime{}

			n.controller.run(runtime)

			n.c.eventually("the notice ended at its limit", 20*time.Second, func() (bool, string) {
				state := n.notice()
				return state == fmt.Sprintf("dead_lettered tries=%d errors=1", limit), state
			})
			if sent, want := int(runtime.notices.Load()), limit-spent; sent != want {
				t.Fatalf("the notice was sent %d times; want %d, the tries it had left", sent, want)
			}
		})
	}
}

func TestEngineChainANoticeHandedBackAfterItsLimitWasReadIsNotEndedAndStartsAgain(t *testing.T) {
	limit := runtimeinput.MaxDeliveryTries
	n := newNoticeCase(t, 0, true)
	controller, owner := n.controller, n.c.workspaceOf(n.session)
	bound, _ := n.c.binding(n.session)
	for decision := range limit {
		owed := controller.owed(n.session)
		if len(owed) != 1 || owed[0].InputKind != runtimeinput.KindMachineMessage || int(owed[0].Tries) != decision {
			t.Fatalf("owed before decision %d: %+v", decision+1, owed)
		}
		owed[0].CallID = fmt.Sprintf("call_%d", decision+1)
		if plan, err := controller.store.PrepareRuntimeCommand(controller.ctx, owed[0]); err != nil || plan.AcceptNonStarting == nil {
			t.Fatalf("decision %d: command %v, %v", decision+1, plan.HasCommand(), err)
		}
	}
	read := controller.owed(n.session)
	if len(read) != 1 || !read[0].TriesUsedUp() {
		t.Fatalf("owed at the limit: %+v", read)
	}
	atTheLimit := read[0]
	atTheLimit.CallID = "call_that_ends_it"
	if err := controller.client.WithWorkspaceTx(controller.ctx, owner, "test.retire", func(tx *dbconnect.Tx) error {
		retired, err := runtimecontrol.RetireProcessTx(controller.ctx, tx, runtimecontrol.ProcessIdentity{RuntimeID: bound.runtimeID, ID: bound.processID}, runtimecontrol.AuthorityFrom(controller.ctx), time.Now().UTC())
		if err == nil && retired.HandedOff != 1 {
			err = fmt.Errorf("the retirement handed back %+v; want the one notice", retired)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if state := n.notice(); state != fmt.Sprintf("queued tries=%d errors=0", limit) {
		t.Fatalf("the notice after its Runtime's retirement: %s", state)
	}

	ended, err := controller.store.FinalizeRuntimeDelivery(controller.ctx, atTheLimit, deliverystore.RuntimeDeliveryExhaustedResult())

	if err != nil || ended.Status != deliverystore.RuntimeDeliveryAuthorityLost {
		t.Fatalf("the ending read before the retirement = %+v, %v; want nothing stored", ended, err)
	}
	if state := n.notice(); state != fmt.Sprintf("queued tries=%d errors=0", limit) {
		t.Fatalf("the notice after the ending read before the retirement: %s", state)
	}
	controller.run(&noticeRuntime{})
	n.c.eventually("the scan started the handed-back notice's count again", 10*time.Second, func() (bool, string) {
		state := n.notice()
		return state == "queued tries=0 errors=0", state
	})
}
