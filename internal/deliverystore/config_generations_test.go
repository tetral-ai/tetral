package deliverystore_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"testing"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/deliverystore"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/session"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/runtimefixture"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
)

type configStanding struct {
	SessionGeneration int64
	BindingGeneration int64
	CallID            string
	AfterAcceptOrder  int64
}

type configCommand struct {
	Generation int64
	Disabled   string
}

func TestOnlyTheLatestStoredConfigGenerationIsSentAndOnlyItsAnswerCatchesTheBindingUp(t *testing.T) {
	t.Parallel()
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	client := dbconnect.NewClientForTesting(runtime)
	ctx, controller := runtimefixture.RegisterController(context.Background(), t, client)
	const sessionID, threadID = "sesn_config_generations", "sthr_config_generations"
	sessionfixture.SeedRuntimeAPISession(t, admin, "default", sessionID, threadID)
	runtimefixture.AcceptingProcess(ctx, t, client, runtimecontrol.ProcessIdentity{RuntimeID: "runtime-1", ID: "process-1"}, 1)
	runtimefixture.Bind(ctx, t, client, "default", sessionID)
	accepted := func(runtimeInputID string) int64 {
		t.Helper()
		var acceptOrder int64
		if err := admin.QueryRowContext(ctx,
			`INSERT INTO session_runtime_inbox (workspace_id, session_id, session_thread_id, runtime_input_id, input_kind, status, created_at, updated_at)
			 VALUES ('default', $1, $2, $3, 'messages', 'cancelled', clock_timestamp(), clock_timestamp())
			 RETURNING accept_order`, sessionID, threadID, runtimeInputID).Scan(&acceptOrder); err != nil {
			t.Fatal(err)
		}
		return acceptOrder
	}
	acceptedBefore := accepted("rin_before_the_changes")

	sessions := session.NewPostgreSQLSessionStore(client)
	store := deliverystore.NewPostgreSQLStore(controller.Database(client))
	change := func(disabled string) {
		t.Helper()
		tools := []json.RawMessage{json.RawMessage(`{"type":"tetral_agent_toolset","configs":[{"name":"` + disabled + `","enabled":false}]}`)}
		if err := sessions.WithRuntimeMutationTx(ctx, "default", sessionID, func(tx session.Transaction) error {
			_, err := tx.UpdateSession(ctx, sessionID, session.UpdateSession{RuntimeAgentConfig: &session.RuntimeAgentConfig{Tools: tools}})
			return err
		}); err != nil {
			t.Fatalf("change the Session's tools: %v", err)
		}
	}
	candidate := func(callID string) deliverystore.OwedWork {
		t.Helper()
		work, err := store.ReadOwedWork(ctx, "default", sessionID)
		if err != nil || len(work) != 1 || work[0].Kind != deliverystore.KindRuntimeConfigUpdate {
			t.Fatalf("owed work = %+v, %v; want the one configuration update", work, err)
		}
		work[0].CallID = callID
		return work[0]
	}
	standing := func() configStanding {
		t.Helper()
		var read configStanding
		var callID sql.NullString
		if err := admin.QueryRowContext(ctx,
			`SELECT session.config_generation, binding.config_generation, binding.config_call_id, session.config_after_accept_order
			   FROM sessions session
			   JOIN session_runtime_bindings binding ON binding.workspace_id = session.workspace_id AND binding.session_id = session.id
			  WHERE session.workspace_id = 'default' AND session.id = $1`, sessionID,
		).Scan(&read.SessionGeneration, &read.BindingGeneration, &callID, &read.AfterAcceptOrder); err != nil {
			t.Fatal(err)
		}
		read.CallID = callID.String
		return read
	}
	sent := func(owed deliverystore.OwedWork) configCommand {
		t.Helper()
		plan, err := store.PrepareRuntimeCommand(ctx, owed)
		if err != nil || plan.RuntimeConfig == nil {
			t.Fatalf("prepare generation %s: %+v, %v; want its ApplyRuntimeConfig", owed.ConfigGeneration, plan, err)
		}
		var content struct {
			Tools []struct {
				Configs []struct {
					Name string `json:"name"`
				} `json:"configs"`
			} `json:"tools"`
		}
		config := plan.RuntimeConfig.GetSessionConfig()
		if err := json.Unmarshal([]byte(config.GetContentJson()), &content); err != nil || len(content.Tools) != 1 || len(content.Tools[0].Configs) != 1 {
			t.Fatalf("configuration content %s: %v", config.GetContentJson(), err)
		}
		return configCommand{Generation: config.GetGeneration(), Disabled: content.Tools[0].Configs[0].Name}
	}

	change("edit")
	second := candidate("call_second")
	if between := accepted("rin_between_the_changes"); between <= acceptedBefore {
		t.Fatalf("accept orders %d then %d; want them rising", acceptedBefore, between)
	}
	change("exec_command")
	plan, err := store.PrepareRuntimeCommand(ctx, second)
	if err == nil || !strings.Contains(err.Error(), "no longer this decision's") {
		t.Fatalf("prepare generation 2 after generation 3 was stored: %+v, %v; want the decision refused", plan, err)
	}
	if got, want := standing(), (configStanding{SessionGeneration: 3, BindingGeneration: 1, AfterAcceptOrder: acceptedBefore}); got != want {
		t.Fatalf("after the refused decision: %+v; want %+v", got, want)
	}

	third := candidate("call_third")
	if got, want := sent(third), (configCommand{Generation: 3, Disabled: "exec_command"}); got != want {
		t.Fatalf("sent %+v; want %+v", got, want)
	}
	change("view_image")
	if err := store.SettleOwedWork(ctx, third); err != nil {
		t.Fatalf("store the answer of generation 3: %v", err)
	}
	if got, want := standing(), (configStanding{SessionGeneration: 4, BindingGeneration: 1, CallID: "call_third", AfterAcceptOrder: acceptedBefore}); got != want {
		t.Fatalf("after the late answer of generation 3: %+v; want %+v", got, want)
	}

	fourth := candidate("call_fourth")
	if got, want := sent(fourth), (configCommand{Generation: 4, Disabled: "view_image"}); got != want {
		t.Fatalf("sent %+v; want %+v", got, want)
	}
	if _, err := admin.ExecContext(ctx,
		`UPDATE session_runtime_inbox SET status = 'queued'
		  WHERE workspace_id = 'default' AND session_id = $1 AND runtime_input_id = 'rin_before_the_changes'`, sessionID); err != nil {
		t.Fatal(err)
	}
	if out := candidate("call_fourth"); out.Key() != fourth.Key() {
		t.Fatalf("owed while the call of generation 4 is out = %s; want %s alone", out.Key(), fourth.Key())
	}
	if err := store.SettleOwedWork(ctx, fourth); err != nil {
		t.Fatalf("store the answer of generation 4: %v", err)
	}
	if got, want := standing(), (configStanding{SessionGeneration: 4, BindingGeneration: 4}); got != want {
		t.Fatalf("after the answer of generation 4: %+v; want %+v", got, want)
	}
	work, err := store.ReadOwedWork(ctx, "default", sessionID)
	if err != nil || len(work) != 1 || work[0].RuntimeInputID != "rin_before_the_changes" {
		t.Fatalf("owed work after the binding caught up = %+v, %v; want the one input that was queued again", work, err)
	}
}
