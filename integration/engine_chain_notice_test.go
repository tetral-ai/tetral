package integration

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimeinput"
	"github.com/tetral-ai/tetral/internal/workspace"
)

func TestEngineChainANoticeThatSpentItsTriesBeforeItsSessionLostItsRuntimeIsDeliveredAtTheNextBinding(t *testing.T) {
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
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	opened, err := dbconnect.OpenDSN(ctx, c.databaseURL, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = opened.Client.Close() }()
	owner := c.workspaceOf(session)
	if err := opened.Client.WithWorkspaceTx(ctx, owner, "test.spent_notice", func(tx *dbconnect.Tx) error {
		if err := computer.WriteMachineMessageTx(ctx, tx, workspace.ID(owner), session, computerID, computer.ChangeReplaced, time.Now().UTC()); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE session_runtime_inbox SET delivery_tries=$2 WHERE session_id=$1 AND status='queued' AND input_kind='machine_message'`, session, runtimeinput.MaxDeliveryTries)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	notice := func() string {
		var state string
		var tries, failures int
		if err := c.admin.QueryRow(`SELECT inbox.status, inbox.delivery_tries, (SELECT count(*) FROM session_events WHERE session_id=$1 AND type='session.error')
			FROM session_runtime_inbox inbox JOIN session_machine_messages message USING (workspace_id, runtime_input_id)
			WHERE inbox.session_id=$1 AND message.change='replaced'`, session).Scan(&state, &tries, &failures); err != nil {
			t.Fatal(err)
		}
		return fmt.Sprintf("%s tries=%d errors=%d", state, tries, failures)
	}
	if state := notice(); state != fmt.Sprintf("queued tries=%d errors=0", runtimeinput.MaxDeliveryTries) {
		t.Fatalf("the notice with no binding: %s", state)
	}

	c.sendMessage(key, session, "a message that binds the Session")

	c.eventually("the notice delivered at the new binding", 30*time.Second, func() (bool, string) {
		state := notice()
		return state == "accepted tries=1 errors=0", state
	})
}
