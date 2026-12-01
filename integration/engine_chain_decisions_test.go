package integration

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"image"
	"image/png"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/deliverystore"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/services/agent-controller/delivery"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
)

type playedController struct {
	c           *engineChain
	ctx         context.Context
	client      *dbconnect.Client
	store       *deliverystore.PostgreSQLStore
	incarnation int64
}

func (c *engineChain) playController() *playedController {
	c.t.Helper()
	c.kill("agent-controller")
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	c.t.Cleanup(cancel)
	opened, err := dbconnect.OpenDSN(ctx, c.databaseURL, "", "")
	if err != nil {
		c.t.Fatal(err)
	}
	c.t.Cleanup(func() { _ = opened.Client.Close() })
	objects, err := blob.NewFolderBlobStore(filepath.Join(c.home, "objects"))
	if err != nil {
		c.t.Fatal(err)
	}
	store := deliverystore.NewPostgreSQLStore(opened.Client)
	store.AttachmentBlobStore = objects
	played := &playedController{c: c, ctx: ctx, client: opened.Client, store: store}
	played.register()
	return played
}

func (p *playedController) register() int64 {
	p.c.t.Helper()
	incarnation, err := runtimecontrol.RegisterControllerIncarnation(p.ctx, p.client)
	if err != nil {
		p.c.t.Fatal(err)
	}
	p.incarnation = incarnation
	return incarnation
}

func (p *playedController) owed(session string) []deliverystore.OwedWork {
	p.c.t.Helper()
	work, err := p.store.ReadOwedWork(p.ctx, p.c.workspaceOf(session), session, p.incarnation)
	if err != nil {
		p.c.t.Fatal(err)
	}
	return work
}

func (p *playedController) run(sender delivery.RuntimeCommandSender) <-chan error {
	worker := delivery.Controller{Store: p.store, Deliverer: delivery.RuntimeDirectDeliverer{Store: p.store, Sender: sender},
		Metrics: &delivery.Metrics{}, Config: delivery.Config{ScanInterval: 10 * time.Millisecond}, Incarnation: p.incarnation}
	ctx, cancel := context.WithCancel(p.ctx)
	ended, done := make(chan error, 1), make(chan struct{})
	go func() {
		ended <- worker.Run(ctx, nil)
		close(done)
	}()
	p.c.t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			p.c.t.Error("the played controller did not end")
		}
	})
	return ended
}

func (c *engineChain) inputRow(session, input string) string {
	c.t.Helper()
	var state, call string
	var tries int
	if err := c.admin.QueryRow(`SELECT status, coalesce(delivery_call_id,''), delivery_tries FROM session_runtime_inbox WHERE session_id=$1 AND runtime_input_id=$2`, session, input).Scan(&state, &call, &tries); err != nil {
		c.t.Fatal(err)
	}
	return fmt.Sprintf("%s/%s/%d", state, call, tries)
}

func TestEngineChainAMessageWhoseTurnPassedBeforeItsDecisionIsNotSent(t *testing.T) {
	for _, overtaken := range []string{"an interrupt of its thread", "a configuration change of its Session"} {
		t.Run(overtaken, func(t *testing.T) {
			c := newEngineChain(t)
			c.init()
			key := c.createWorkspace("first")
			c.start()
			session := c.createSession(key, c.createAgent(key, "agent"))
			c.sendMessage(key, session, "a first message that binds the Session")
			c.awaitAccepted(session, 1, "runtime-1")
			controller := c.playController()
			c.sendMessage(key, session, "a message read as owed before the other request")
			read := controller.owed(session)
			if len(read) != 1 || read[0].InputKind != "messages" {
				t.Fatalf("owed before the other request: %+v; want the one message", read)
			}
			message := read[0]
			message.CallID = "call_of_the_message"

			var first func(deliverystore.OwedWork) bool
			if overtaken == "an interrupt of its thread" {
				answer := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(key), map[string]any{"events": []any{map[string]any{"type": "user.interrupt"}}})
				if answer.status != http.StatusOK {
					t.Fatalf("interrupt = %d %s", answer.status, answer.body)
				}
				first = func(work deliverystore.OwedWork) bool { return work.InputKind == "interrupt_control" }
			} else {
				answer := c.call(http.MethodPost, "/v1/sessions/"+session, apiKey(key), map[string]any{"agent": map[string]any{"mcp_servers": []any{map[string]any{"type": "url", "name": "github", "url": "https://api.githubcopilot.com/mcp/"}}}})
				if answer.status != http.StatusOK {
					t.Fatalf("configuration change = %d %s", answer.status, answer.body)
				}
				first = func(work deliverystore.OwedWork) bool { return work.Kind == deliverystore.KindRuntimeConfigUpdate }
			}
			if now := controller.owed(session); len(now) != 1 || !first(now[0]) {
				t.Fatalf("owed after the other request: %+v; want it alone, before the message", now)
			}

			plan, err := controller.store.PrepareRuntimeCommand(controller.ctx, message)

			if err == nil || plan.HasCommand() || deliverystore.RuntimeDeliveryResultFromPrepareError(err).Status != deliverystore.RuntimeDeliveryAuthorityLost {
				t.Fatalf("the decision for the message = command %v, %v; want it refused as no longer the next", plan.HasCommand(), err)
			}
			if row := c.inputRow(session, message.RuntimeInputID); row != "queued//0" {
				t.Fatalf("the message's row after its refused decision: %s; want queued, no call, no try", row)
			}
		})
	}
}

type refusingRuntime struct {
	delivery.RuntimeCommandSender
	cleanup func() (*agentruntimev1.CleanupSessionResponse, error)
	arrived chan string
	release chan struct{}
}

func (r *refusingRuntime) CleanupSession(context.Context, runtimecontrol.RuntimeTarget, *agentruntimev1.CleanupSessionRequest) (*agentruntimev1.CleanupSessionResponse, error) {
	return r.cleanup()
}

func (r *refusingRuntime) AcceptInput(ctx context.Context, _ runtimecontrol.RuntimeTarget, request *agentruntimev1.AcceptInputRequest) (*agentruntimev1.AcceptInputResponse, error) {
	select {
	case r.arrived <- request.GetRuntimeInputId():
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case <-r.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return &agentruntimev1.AcceptInputResponse{Outcome: &agentruntimev1.AcceptInputResponse_Rejected{Rejected: &agentruntimev1.AcceptInputRejected{
		Reason: agentruntimev1.AcceptInputFailure_ACCEPT_INPUT_FAILURE_SESSION_INTERRUPT_BARRIER_STALE}}}, nil
}

func TestEngineChainADeletionWhoseRuntimeRefusesItsCleanupIsFinishedOnlyWithItsBindingAndImageGone(t *testing.T) {
	refusals := map[string]func() (*agentruntimev1.CleanupSessionResponse, error){
		"a refusal for good": func() (*agentruntimev1.CleanupSessionResponse, error) {
			return &agentruntimev1.CleanupSessionResponse{Outcome: &agentruntimev1.CleanupSessionResponse_Rejected{Rejected: &agentruntimev1.CleanupSessionRejected{
				Reason: agentruntimev1.CleanupSessionFailure_CLEANUP_SESSION_FAILURE_CLEANUP_FAILED, Retryable: false}}}, nil
		},
		"an internal error": func() (*agentruntimev1.CleanupSessionResponse, error) {
			return nil, status.Error(codes.Internal, "the Runtime failed")
		},
	}
	for name, cleanup := range refusals {
		t.Run(name, func(t *testing.T) {
			c := newEngineChain(t)
			c.init()
			key := c.createWorkspace("first")
			c.start()
			session := c.createSession(key, c.createAgent(key, "agent"))
			var picture bytes.Buffer
			if err := png.Encode(&picture, image.NewRGBA(image.Rect(0, 0, 2, 2))); err != nil {
				t.Fatal(err)
			}
			sent := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(key), map[string]any{"events": []any{map[string]any{
				"type": "user.message", "content": []any{map[string]any{"type": "image", "source": map[string]any{"type": "base64", "media_type": "image/png", "data": base64.StdEncoding.EncodeToString(picture.Bytes())}}},
			}}})
			if sent.status != http.StatusOK {
				t.Fatalf("send the image: %d %s", sent.status, sent.body)
			}
			c.awaitAccepted(session, 1, "runtime-1")
			held := func() string {
				var finished bool
				var bindings, attachments int
				if err := c.admin.QueryRow(`SELECT delete_cleanup_finished_at IS NOT NULL,
					(SELECT count(*) FROM session_runtime_bindings WHERE session_id=$1),
					(SELECT count(*) FROM session_attachments WHERE session_id=$1) FROM sessions WHERE id=$1`, session).Scan(&finished, &bindings, &attachments); err != nil {
					t.Fatal(err)
				}
				return fmt.Sprintf("finished=%v bindings=%d attachments=%d", finished, bindings, attachments)
			}
			controller := c.playController()
			if answer := c.call(http.MethodDelete, "/v1/sessions/"+session, apiKey(key), nil); answer.status != http.StatusOK {
				t.Fatalf("delete = %d %s", answer.status, answer.body)
			}
			if state := held(); state != "finished=false bindings=1 attachments=1" {
				t.Fatalf("after the deletion and before its cleanup: %s", state)
			}

			controller.run(&refusingRuntime{cleanup: cleanup})

			c.eventually("the deletion's cleanup finished", 20*time.Second, func() (bool, string) {
				state := held()
				if state == "finished=true bindings=1 attachments=1" || state == "finished=true bindings=0 attachments=1" || state == "finished=true bindings=1 attachments=0" {
					t.Fatalf("the cleanup was marked finished with something still attached: %s", state)
				}
				return state == "finished=true bindings=0 attachments=0", state
			})
		})
	}
}

func TestEngineChainALateAnswerOfAReplacedControllerLeavesTheLaterDecisionsCall(t *testing.T) {
	c := newEngineChain(t)
	c.init()
	key := c.createWorkspace("first")
	c.start()
	session := c.createSession(key, c.createAgent(key, "agent"))
	c.sendMessage(key, session, "a first message that binds the Session")
	c.awaitAccepted(session, 1, "runtime-1")
	controller := c.playController()
	c.sendMessage(key, session, "a message two controllers decide")
	runtime := &refusingRuntime{arrived: make(chan string, 1), release: make(chan struct{})}
	earlier := controller.run(runtime)
	var input string
	select {
	case input = <-runtime.arrived:
	case <-time.After(20 * time.Second):
		t.Fatal("the earlier controller sent nothing")
	}

	controller.register()
	read := controller.owed(session)
	if len(read) != 1 || read[0].RuntimeInputID != input {
		t.Fatalf("owed to the later controller: %+v; want the message %s", read, input)
	}
	later := read[0]
	later.CallID = "call_of_the_later_controller"
	plan, err := controller.store.PrepareRuntimeCommand(controller.ctx, later)
	if err != nil || !plan.HasCommand() {
		t.Fatalf("the later controller's decision: command %v, %v", plan.HasCommand(), err)
	}
	decided := c.inputRow(session, input)
	if decided != "delivering/call_of_the_later_controller/2" {
		t.Fatalf("the row after the later decision: %s", decided)
	}

	close(runtime.release)

	select {
	case err := <-earlier:
		if !errors.Is(err, runtimecontrol.ErrControllerReplaced) {
			t.Fatalf("the earlier controller ended with %v; want it to find itself replaced", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the earlier controller did not end after its late answer")
	}
	if row := c.inputRow(session, input); row != decided {
		t.Fatalf("the row after the earlier controller's late answer: %s; want %s", row, decided)
	}
	if _, err := controller.store.MarkRuntimeInputAccepted(controller.ctx, later, plan.AttemptedBinding); err != nil {
		t.Fatalf("the later controller's acceptance was refused: %v", err)
	}
	if row := c.inputRow(session, input); row != "accepted//2" {
		t.Fatalf("the row after the later controller's acceptance: %s", row)
	}
}

func TestEngineChainMailDecidedByTheControllerNamesItsCallAndIsDecidedAgainAndAccepted(t *testing.T) {
	c := newEngineChain(t)
	c.init()
	key := c.createWorkspace("first")
	c.start()
	session := c.createSession(key, c.createAgent(key, "agent"))
	c.sendMessage(key, session, "a first message that binds the Session")
	c.awaitAccepted(session, 1, "runtime-1")
	controller := c.playController()
	workspace, parent, child := c.workspaceOf(session), c.mainThread(session), "thread_child_of_the_test"
	now := time.Now().UTC()
	message, err := runtimecontrol.PublicAgentMailMessageJSON("from the child")
	if err != nil {
		t.Fatal(err)
	}
	if err := controller.client.WithWorkspaceTx(controller.ctx, workspace, "test.mail", func(tx *dbconnect.Tx) error {
		if err := runtimecontrol.InsertChildThreadTx(controller.ctx, tx, runtimecontrol.ChildThread{WorkspaceID: workspace, SessionID: session, ThreadID: child, ParentThreadID: parent,
			Role: "subagent", Visibility: "public", AgentType: "general", TaskName: "a child", Now: now}); err != nil {
			return err
		}
		return runtimecontrol.BirthAgentMailCustodyTx(controller.ctx, tx, runtimecontrol.AgentMailCustody{WorkspaceID: workspace, SessionID: session, SourceThreadID: child, TargetThreadID: parent,
			DeliveryID: "delivery_of_the_test", Cause: runtimecontrol.AgentMailCauseChildCompletion, MessageJSON: message, Now: now})
	}); err != nil {
		t.Fatal(err)
	}
	decide := func(call string) (deliverystore.OwedWork, deliverystore.RuntimeCommandPlan) {
		t.Helper()
		read := controller.owed(session)
		if len(read) != 1 || read[0].InputKind != "agent_mail" {
			t.Fatalf("owed: %+v; want the one mail", read)
		}
		mail := read[0]
		mail.CallID = call
		if _, found, err := controller.store.ReplayRuntimeDeliveryFinalization(controller.ctx, mail); err != nil || found {
			t.Fatalf("the look for a stored outcome of %s: found %v, %v; want none and no refusal", call, found, err)
		}
		plan, err := controller.store.PrepareRuntimeCommand(controller.ctx, mail)
		if err != nil || plan.AcceptAgentMail == nil {
			t.Fatalf("the decision %s: mail command %v, %v", call, plan.AcceptAgentMail != nil, err)
		}
		return mail, plan
	}

	lost, lostPlan := decide("call_whose_answer_is_lost")
	if row := c.inputRow(session, lost.RuntimeInputID); row != "delivering/call_whose_answer_is_lost/1" {
		t.Fatalf("the mail's row after the first decision: %s; want the call named and one try", row)
	}
	again, plan := decide("call_decided_again")
	if row := c.inputRow(session, again.RuntimeInputID); row != "delivering/call_decided_again/2" {
		t.Fatalf("the mail's row after the second decision: %s; want the second call named and two tries", row)
	}
	if _, err := controller.store.MarkRuntimeInputAccepted(controller.ctx, lost, lostPlan.AttemptedBinding); err == nil {
		t.Fatal("the answer of the first call was stored though the row names the second")
	}
	if _, err := controller.store.MarkRuntimeInputAccepted(controller.ctx, again, plan.AttemptedBinding); err != nil {
		t.Fatalf("the acceptance of the second call was refused: %v", err)
	}
	if row := c.inputRow(session, again.RuntimeInputID); row != "accepted//2" {
		t.Fatalf("the mail's row after its acceptance: %s", row)
	}
}

type holdingRuntime struct {
	delivery.RuntimeCommandSender
	arrived chan string
	release chan struct{}
	holds   string
}

func (r *holdingRuntime) answer(ctx context.Context, command string) error {
	select {
	case r.arrived <- command:
	case <-ctx.Done():
		return ctx.Err()
	}
	if command != r.holds {
		return nil
	}
	select {
	case <-r.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *holdingRuntime) AcceptInput(ctx context.Context, _ runtimecontrol.RuntimeTarget, _ *agentruntimev1.AcceptInputRequest) (*agentruntimev1.AcceptInputResponse, error) {
	if err := r.answer(ctx, "message"); err != nil {
		return nil, err
	}
	return &agentruntimev1.AcceptInputResponse{Outcome: &agentruntimev1.AcceptInputResponse_Accepted{Accepted: &agentruntimev1.AcceptInputAccepted{}}}, nil
}

func (r *holdingRuntime) Interrupt(ctx context.Context, _ runtimecontrol.RuntimeTarget, _ *agentruntimev1.InterruptRequest) (*agentruntimev1.InterruptResponse, error) {
	if err := r.answer(ctx, "interrupt"); err != nil {
		return nil, err
	}
	return nil, status.Error(codes.Unavailable, "the test's Runtime answers no interrupt")
}

func (r *holdingRuntime) ApplyRuntimeConfig(ctx context.Context, _ runtimecontrol.RuntimeTarget, _ *agentruntimev1.ApplyRuntimeConfigRequest) (*agentruntimev1.ApplyRuntimeConfigResponse, error) {
	if err := r.answer(ctx, "configuration"); err != nil {
		return nil, err
	}
	return nil, status.Error(codes.Unavailable, "the test's Runtime answers no configuration")
}

func (r *holdingRuntime) await(t *testing.T, command string) {
	t.Helper()
	select {
	case got := <-r.arrived:
		if got != command {
			t.Fatalf("the Runtime was sent %s; want %s next", got, command)
		}
	case <-time.After(8 * time.Second):
		t.Fatalf("the Runtime was not sent %s while its %s call was out", command, r.holds)
	}
}

func TestEngineChainAnInterruptIsSentWhileAConfigurationCallIsOut(t *testing.T) {
	c := newEngineChain(t)
	c.init()
	key := c.createWorkspace("first")
	c.start()
	session := c.createSession(key, c.createAgent(key, "agent"))
	c.sendMessage(key, session, "a first message that binds the Session")
	c.awaitAccepted(session, 1, "runtime-1")
	controller := c.playController()
	if answer := c.call(http.MethodPost, "/v1/sessions/"+session, apiKey(key), map[string]any{"agent": map[string]any{"mcp_servers": []any{map[string]any{"type": "url", "name": "github", "url": "https://api.githubcopilot.com/mcp/"}}}}); answer.status != http.StatusOK {
		t.Fatalf("configuration change = %d %s", answer.status, answer.body)
	}
	if answer := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(key), map[string]any{"events": []any{map[string]any{"type": "user.interrupt"}}}); answer.status != http.StatusOK {
		t.Fatalf("interrupt = %d %s", answer.status, answer.body)
	}
	runtime := &holdingRuntime{arrived: make(chan string), release: make(chan struct{}), holds: "configuration"}
	defer close(runtime.release)

	controller.run(runtime)

	runtime.await(t, "configuration")
	runtime.await(t, "interrupt")
}

func TestEngineChainAThreadsNextInputIsSentWhileAnotherThreadsCallIsOut(t *testing.T) {
	c := newEngineChain(t)
	c.init()
	key := c.createWorkspace("first")
	c.start()
	session := c.createSession(key, c.createAgent(key, "agent"))
	c.sendMessage(key, session, "a first message that binds the Session")
	c.awaitAccepted(session, 1, "runtime-1")
	controller := c.playController()
	workspace, child := c.workspaceOf(session), "thread_child_of_the_test"
	if err := controller.client.WithWorkspaceTx(controller.ctx, workspace, "test.child", func(tx *dbconnect.Tx) error {
		return runtimecontrol.InsertChildThreadTx(controller.ctx, tx, runtimecontrol.ChildThread{WorkspaceID: workspace, SessionID: session, ThreadID: child, ParentThreadID: c.mainThread(session),
			Role: "subagent", Visibility: "public", AgentType: "general", TaskName: "a child", Now: time.Now().UTC()})
	}); err != nil {
		t.Fatal(err)
	}
	if answer := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(key), map[string]any{"events": []any{map[string]any{"type": "user.interrupt", "session_thread_id": child}}}); answer.status != http.StatusOK {
		t.Fatalf("interrupt of the child = %d %s", answer.status, answer.body)
	}
	c.sendMessage(key, session, "the main thread's next message")
	c.sendMessage(key, session, "and the one after it")
	runtime := &holdingRuntime{arrived: make(chan string, 3), release: make(chan struct{}), holds: "interrupt"}
	defer close(runtime.release)

	controller.run(runtime)

	c.eventually("both of the main thread's messages accepted while the child's interrupt call is out", 8*time.Second, func() (bool, string) {
		state := c.inputs(session)
		return state == "inbox=accepted,accepted,accepted owed=0 errors=0 messages=3", state
	})
	var interrupt string
	if err := c.admin.QueryRow(`SELECT status FROM session_runtime_inbox WHERE session_id=$1 AND input_kind='interrupt_control'`, session).Scan(&interrupt); err != nil || interrupt != "delivering" {
		t.Fatalf("the child's interrupt while its call is out: %s, %v; want delivering", interrupt, err)
	}
}
