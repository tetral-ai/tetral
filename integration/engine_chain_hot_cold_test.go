package integration

import (
	"context"
	"database/sql"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/integration/enginetest"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
	providergatewayv1 "github.com/tetral-ai/tetral/services/gateway/gen/tetral/provider_gateway/v1"
)

func (v *conversation) handedOver(request int) *providergatewayv1.ProviderRequest {
	v.c.t.Helper()
	calls := v.gateway.callsOf("StreamProviderRequest")
	if request >= len(calls) {
		v.c.t.Fatalf("the Runtime made %d model requests; want at least %d", len(calls), request+1)
	}
	handed := decoded(v.c.t, calls[request].request, &providergatewayv1.ProviderRequest{})
	handed.RequestId, handed.ModelRequestId, handed.ModelRequestStartEventId = "", "", ""
	handed.BindingId, handed.BindingGeneration, handed.RuntimeBindingToken, handed.RuntimeProcessId = "", 0, "", ""
	return handed
}

const heldCheckpointSchema = "held_checkpoint"

type heldCheckpoint struct {
	tables    []string
	sequences map[string]sql.NullInt64
}

func (c *engineChain) inOneTransaction(isolation sql.IsolationLevel, work func(tx *sql.Tx) error) {
	c.t.Helper()
	tx, err := c.admin.BeginTx(context.Background(), &sql.TxOptions{Isolation: isolation})
	if err != nil {
		c.t.Fatal(err)
	}
	if err := work(tx); err != nil {
		_ = tx.Rollback()
		c.t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		c.t.Fatal(err)
	}
}

func listed(tx *sql.Tx, query string, row func(rows *sql.Rows) error) error {
	rows, err := tx.Query(query)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		if err := row(rows); err != nil {
			return err
		}
	}
	return rows.Err()
}

func (c *engineChain) holdCheckpoint(session string) (held heldCheckpoint, sessionRows string) {
	c.t.Helper()
	held = heldCheckpoint{sequences: map[string]sql.NullInt64{}}
	c.inOneTransaction(sql.LevelRepeatableRead, func(tx *sql.Tx) error {
		if err := tx.QueryRow(rowsOfASession, session).Scan(&sessionRows); err != nil {
			return err
		}
		if err := listed(tx, `SELECT tablename FROM pg_tables WHERE schemaname = current_schema() ORDER BY tablename`, func(rows *sql.Rows) error {
			var table string
			err := rows.Scan(&table)
			held.tables = append(held.tables, table)
			return err
		}); err != nil {
			return err
		}
		if err := listed(tx, `SELECT sequencename, last_value FROM pg_sequences WHERE schemaname = current_schema()`, func(rows *sql.Rows) error {
			var name string
			var last sql.NullInt64
			err := rows.Scan(&name, &last)
			held.sequences[name] = last
			return err
		}); err != nil {
			return err
		}
		if _, err := tx.Exec(`CREATE SCHEMA ` + heldCheckpointSchema); err != nil {
			return err
		}
		for _, table := range held.tables {
			if _, err := tx.Exec(fmt.Sprintf(`CREATE TABLE %s.%q AS TABLE %q`, heldCheckpointSchema, table, table)); err != nil {
				return err
			}
		}
		return nil
	})
	return held, sessionRows
}

func (c *engineChain) returnTo(held heldCheckpoint) {
	c.t.Helper()
	c.inOneTransaction(sql.LevelDefault, func(tx *sql.Tx) error {
		if _, err := tx.Exec(`SET LOCAL session_replication_role = replica`); err != nil {
			return err
		}
		quoted := make([]string, 0, len(held.tables))
		for _, table := range held.tables {
			quoted = append(quoted, fmt.Sprintf("%q", table))
		}
		if _, err := tx.Exec(`TRUNCATE ` + strings.Join(quoted, ", ")); err != nil {
			return err
		}
		for _, table := range held.tables {
			var columns []string
			if err := listed(tx, fmt.Sprintf(`SELECT quote_ident(attname) FROM pg_attribute
				WHERE attrelid = '%q'::regclass AND attnum > 0 AND NOT attisdropped AND attgenerated = '' ORDER BY attnum`, table), func(rows *sql.Rows) error {
				var column string
				err := rows.Scan(&column)
				columns = append(columns, column)
				return err
			}); err != nil {
				return err
			}
			list := strings.Join(columns, ", ")
			if _, err := tx.Exec(fmt.Sprintf(`INSERT INTO %q (%s) OVERRIDING SYSTEM VALUE SELECT %s FROM %s.%q`, table, list, list, heldCheckpointSchema, table)); err != nil {
				return fmt.Errorf("return %s to the checkpoint: %w", table, err)
			}
		}
		for name, last := range held.sequences {
			var err error
			if last.Valid {
				_, err = tx.Exec(`SELECT setval(quote_ident($1)::regclass, $2, true)`, name, last.Int64)
			} else {
				_, err = tx.Exec(fmt.Sprintf(`ALTER SEQUENCE %q RESTART`, name))
			}
			if err != nil {
				return err
			}
		}
		return nil
	})
}

func TestTheSameTurnAskedFromOneStoredCheckpointByTheRuntimeThatHeldItsSessionAndByOneThatLoadsItIsTheSameRequestAtEveryBoundary(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	session := c.createSession(v.key, v.agent)
	picture, pictureAsked := pictureBlock(t, 16, 9)
	paper, paperAsked := paperBlock(2)
	v.provider.answers("first", "the last words", "the first reply")
	c.sendContent(v.key, session, textBlock("the first words"), picture, textBlock("the last words"), paper)
	v.provider.reached("first", "finished", 30*time.Second)
	firstTurn := append([]string{"session.thread_created"}, answered("the first words|<image>|the last words|<document>", "the first reply")...)
	c.awaitTranscript(v.key, session, 30*time.Second, firstTurn...)
	c.eventually("the first turn at rest", 30*time.Second, func() (bool, string) {
		rests := c.threadRests(session)
		return strings.HasPrefix(rests, "idle stop=end_turn run=false"), rests
	})
	checkpoint, rested := c.holdCheckpoint(session)

	bothTurns := append(append([]string{}, firstTurn...), answered("the compared message", "the second reply")...)
	ask := func(expectation string) providerArrival {
		t.Helper()
		v.provider.answers(expectation, "the compared message", "the second reply")
		c.sendMessage(v.key, session, "the compared message")
		arrival := v.provider.reached(expectation, "finished", 60*time.Second)
		c.awaitTranscript(v.key, session, 30*time.Second, bothTurns...)
		return arrival
	}
	hot := ask("held in memory")
	if loads := v.loadsOf(session); len(loads) != 1 {
		t.Fatalf("the thread was read %d times by the Runtime that held it; want the one read of its first turn and none for the compared turn", len(loads))
	}

	v.killRuntime()
	c.stop()
	c.returnTo(checkpoint)
	if again := c.rowsOf(session); again != rested {
		t.Fatalf("returned to the checkpoint, the Session's stored rows are\n%s\nwant those the checkpoint held\n%s", again, rested)
	}
	c.start()
	c.awaitTranscript(v.key, session, 30*time.Second, firstTurn...)
	v.startRuntime()
	cold := ask("loaded")

	history := []string{"user: the first words", "user: " + pictureAsked, "user: the last words", "user: " + paperAsked, "assistant: the first reply", "user: the compared message"}
	if asked := hot.asked(t); !reflect.DeepEqual(asked.history, history) || len(asked.system) == 0 {
		t.Fatalf("the Runtime that held the Session asked the model %q under %d system segments; want %q", asked.history, len(asked.system), history)
	}
	if hot.Body != cold.Body || hot.Method != cold.Method || hot.URL != cold.URL {
		t.Fatalf("the provider received from the Runtime that loaded the Session\n%s %s\n%.2000s\nwant what the Runtime that held it sent, byte for byte\n%s %s\n%.2000s", cold.Method, cold.URL, cold.Body, hot.Method, hot.URL, hot.Body)
	}

	held, loaded := v.handedOver(1), v.handedOver(2)
	if !proto.Equal(held, loaded) {
		t.Fatalf("the Runtime that loaded the Session handed Gateway\n%v\nwant what the Runtime that held it handed\n%v", loaded, held)
	}
	handed := v.handedToGateway(2)
	shape := []string{"user: the first words", "user: reference image/png ", "user: the last words", "user: reference application/pdf ", "assistant: the first reply", "user: the compared message"}
	if len(handed) != len(shape) {
		t.Fatalf("Gateway was handed %q; want the shape %q", handed, shape)
	}
	for index, line := range handed {
		reference := strings.Contains(shape[index], ": reference ")
		if reference && (!strings.HasPrefix(line, shape[index]) || len(line) == len(shape[index])) || !reference && line != shape[index] {
			t.Fatalf("Gateway was handed %q; want the shape %q, each attachment a reference where its message holds it", handed, shape)
		}
	}

	loads := v.controller.callsOf("LoadContext")
	if len(loads) != 2 || len(loads[1].answers) != 1 {
		t.Fatalf("the thread was read %d times; want one read by each Runtime", len(loads))
	}
	first, second := decoded(t, loads[0].request, &agentcontrollerv1.LoadContextRequest{}), decoded(t, loads[1].request, &agentcontrollerv1.LoadContextRequest{})
	if thread := c.mainThread(session); first.GetScope().GetSessionThreadId() != thread || second.GetScope().GetSessionThreadId() != thread || second.GetRecoveryRef() != nil {
		t.Fatalf("the reads were %v and %v; want both of the thread %s, the second for the compared message and of no recovery", first, second, thread)
	}
	answer := decoded(t, loads[1].answers[0], &agentcontrollerv1.LoadContextResponse{})
	var entries, inputs []string
	for _, entry := range answer.GetEntries() {
		entries = append(entries, fmt.Sprintf("%d %s %d parts", entry.GetSequence(), entry.GetKind(), len(entry.GetPartsJson())))
	}
	for _, input := range answer.GetInputs() {
		inputs = append(inputs, fmt.Sprintf("%s %s %s", input.GetRuntimeInputId(), input.GetInputKind(), input.GetStatus()))
	}
	inbox := c.inbox(session)
	if len(inbox) != 2 {
		t.Fatalf("the Session's stored inputs are %+v; want the two messages", inbox)
	}
	if stored, compared := []string{"1 user 4 parts", "2 assistant 1 parts"}, []string{inbox[1].id + " messages delivering"}; !reflect.DeepEqual(entries, stored) || !reflect.DeepEqual(inputs, compared) {
		t.Fatalf("the load of the second Runtime answered the entries %q and the inputs %q; want %q and %q: the committed first message read from its entry alone, the compared message as the one input", entries, inputs, stored, compared)
	}
	if arrivals := v.provider.arrivals(); len(arrivals) != 3 {
		t.Fatalf("the model was asked %d times; want the first turn and the compared turn once from each Runtime", len(arrivals))
	}
}

type comparedPoint struct {
	v          *conversation
	laptop     *connectedMachine
	session    string
	checkpoint heldCheckpoint
	rows       string
	loads      int
	requests   int
}

func (v *conversation) holdsThePoint(laptop *connectedMachine, session string) *comparedPoint {
	v.c.t.Helper()
	checkpoint, rows := v.c.holdCheckpoint(session)
	return &comparedPoint{v: v, laptop: laptop, session: session, rows: rows, checkpoint: checkpoint,
		loads: len(v.loadsOf(session)), requests: len(v.gateway.callsOf("StreamProviderRequest"))}
}

func (c *engineChain) awaitTheEndOfEachModelRequest(key, session string) {
	c.t.Helper()
	c.eventually("each model request of the Session has its end stored", 30*time.Second, func() (bool, string) {
		lines := transcript(c.sessionEvents(key, session))
		open := 0
		for _, line := range lines {
			switch {
			case line == "span.model_request_start":
				open++
			case strings.HasPrefix(line, "span.model_request_end"):
				open--
			}
		}
		return open == 0, strings.Join(lines, ", ")
	})
}

func (p *comparedPoint) wasContinuedInMemory() {
	p.v.c.t.Helper()
	if loads := p.v.loadsOf(p.session); len(loads) != p.loads {
		p.v.c.t.Fatalf("the Runtime that held the thread read it %d times after the point, %v; want none", len(loads)-p.loads, loads[p.loads:])
	}
}

func (p *comparedPoint) isReturnedToAndMetByANewRuntime() {
	c := p.v.c
	c.t.Helper()
	p.v.killRuntime()
	c.stop()
	c.returnTo(p.checkpoint)
	if again := c.rowsOf(p.session); again != p.rows {
		c.t.Fatalf("returned to the point, the Session's stored rows are\n%s\nwant those the point held\n%s", again, p.rows)
	}
	c.start()
	if p.laptop != nil {
		p.laptop.resumesItsStream()
	}
	p.v.startRuntime()
}

func (p *comparedPoint) isSentAgain(open toolInstruction) {
	p.v.c.t.Helper()
	if again := p.laptop.nextTool(30 * time.Second); again.kind != open.kind || again.message != open.message {
		p.v.c.t.Fatalf("on its stream opened again the machine was sent %s %s; want the instruction that was open at the point again, %s %s", again.kind, again.message, open.kind, open.message)
	}
}

func (p *comparedPoint) wasAskedTheSame(hot, cold providerArrival) {
	p.v.c.t.Helper()
	p.wasAskedTheSameRequests([]providerArrival{hot}, []providerArrival{cold})
}

func (p *comparedPoint) wasAskedTheSameRequests(hot, cold []providerArrival) {
	t := p.v.c.t
	t.Helper()
	p.comparesOneRequestOfEachRuntime(hot, cold)
	for request := range hot {
		if hot, cold := hot[request], cold[request]; hot.Body != cold.Body {
			t.Fatalf("the provider received from the Runtime that loaded the Session\n%s %s\n%.3000s\nwant what the Runtime that held it sent, byte for byte\n%s %s\n%.3000s", cold.Method, cold.URL, cold.Body, hot.Method, hot.URL, hot.Body)
		}
	}
	handed := p.handedOverForTheMainThread(2 * len(hot))
	for request := range hot {
		if held, loaded := handed[request], handed[len(hot)+request]; !proto.Equal(held, loaded) {
			t.Fatalf("the Runtime that loaded the Session handed Gateway\n%v\nwant what the Runtime that held it handed\n%v", loaded, held)
		}
	}
}

func (p *comparedPoint) wasAskedTheSameButForTheResult(hot, cold providerArrival, held, loaded string) {
	t := p.v.c.t
	t.Helper()
	p.comparesOneRequestOfEachRuntime([]providerArrival{hot}, []providerArrival{cold})
	inTheBody := func(result string) string { return strings.Trim(quoted(result), `"`) }
	if stood := strings.Count(hot.Body, inTheBody(held)); stood != 1 {
		t.Fatalf("the request of the Runtime that held the Session holds the result %q %d times; want it once\n%.3000s", held, stood, hot.Body)
	}
	if want := strings.Replace(hot.Body, inTheBody(held), inTheBody(loaded), 1); cold.Body != want {
		t.Fatalf("the provider received from the Runtime that loaded the Session\n%.3000s\nwant what the Runtime that held it sent with the result %q in the place of %q and every other byte the same\n%.3000s", cold.Body, loaded, held, want)
	}
	p.handedOverForTheMainThread(2)
}

func (p *comparedPoint) comparesOneRequestOfEachRuntime(hot, cold []providerArrival) {
	t := p.v.c.t
	t.Helper()
	if len(hot) == 0 || len(hot) != len(cold) {
		t.Fatalf("the compared requests are %d of the Runtime that held the Session and %d of the one that loaded it; want as many of each", len(hot), len(cold))
	}
	for request := range hot {
		hot, cold := hot[request], cold[request]
		if !strings.HasPrefix(hot.Expectation, "held in memory") || !strings.HasPrefix(cold.Expectation, "loaded") || hot.Sequence == cold.Sequence || hot.Body == "" {
			t.Fatalf("the compared requests are %d for %q and %d for %q; want one request of each Runtime", hot.Sequence, hot.Expectation, cold.Sequence, cold.Expectation)
		}
		if hot.Method != cold.Method || hot.URL != cold.URL {
			t.Fatalf("the Runtime that loaded the Session asked %s %s; want what the Runtime that held it asked, %s %s", cold.Method, cold.URL, hot.Method, hot.URL)
		}
	}
	if loads := len(p.v.loadsOf(p.session)); loads <= p.loads {
		t.Fatalf("the thread was read %d times, as often as before the point; want the new Runtime to have read it", loads)
	}
}

func (p *comparedPoint) handedOverForTheMainThread(want int) []*providergatewayv1.ProviderRequest {
	c := p.v.c
	c.t.Helper()
	mainThread := c.mainThread(p.session)
	var handed []*providergatewayv1.ProviderRequest
	for request := p.requests; request < len(p.v.gateway.callsOf("StreamProviderRequest")); request++ {
		if one := p.v.handedOver(request); one.GetSessionThreadId() == mainThread {
			handed = append(handed, one)
		}
	}
	if len(handed) != want {
		c.t.Fatalf("the Runtimes made %d model requests for the main thread after the point; want %d, as many of each Runtime", len(handed), want)
	}
	return handed
}

func TestACallAllowedAfterItWaitedIsFollowedByTheSameModelRequestFromTheRuntimeThatHeldItsThreadAndFromOneThatLoadsIt(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithToolset(v.key, "asks before an edit", toolset("always_allow", map[string]map[string]any{
		"edit": {"permission_policy": map[string]any{"type": "always_ask"}},
	}))
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
	edit := map[string]any{"path": "a.txt", "old_string": "x", "new_string": "y", "computer_id": computers[0]}
	v.provider.expect(providerExpectation{ID: "calls", Contains: "fix it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("edit", edit)}}})
	c.sendMessage(v.key, session, "fix it")
	waiting := []string{"session.thread_created", "user.message fix it", "session.status_running", "span.model_request_start",
		"agent.tool_use edit ask", "span.model_request_end is_error=false", "session.status_idle requires_action"}
	c.awaitTimelessTranscript(v.key, session, 30*time.Second, waiting...)
	c.eventually("the thread rests and waits for the answer", 30*time.Second, func() (bool, string) {
		rests := c.threadRests(session)
		return strings.HasPrefix(rests, "idle stop=requires_action run=false"), rests
	})
	uses := c.toolUses(v.key, session)
	point := v.holdsThePoint(laptop, session)

	allowed := func(expectation string) providerArrival {
		t.Helper()
		v.provider.expect(providerExpectation{ID: expectation, Contains: "Edited a.txt", Answer: textReply("Fixed.")})
		c.allow(v.key, session, uses[0])
		sent := laptop.nextTool(30 * time.Second)
		laptop.isSent(sent, uses[0], theEditSent)
		laptop.edits(sent)
		arrival := v.provider.reached(expectation, "finished", 60*time.Second)
		c.awaitTimelessTranscript(v.key, session, 30*time.Second, append(slices.Clone(waiting), "user.tool_confirmation allow", "session.status_running",
			"agent.tool_result ok "+edited, "span.model_request_start", "agent.message Fixed.", "span.model_request_end is_error=false", "session.status_idle end_turn")...)
		return arrival
	}
	hot := allowed("held in memory")
	point.wasContinuedInMemory()
	point.isReturnedToAndMetByANewRuntime()
	cold := allowed("loaded")
	point.wasAskedTheSame(hot, cold)
	if got, want := timeless(hot.asked(t).history), []string{"user: fix it", "assistant: calls edit " + quoted(edit), "user: result of edit " + quoted(edited), "user: Approval allowed"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("after the allowed edit the model was asked with the history %q; want %q", got, want)
	}
}

func TestAMessageWhileACommandRunsInTheBackgroundIsFollowedByTheSameModelRequestFromTheRuntimeThatHeldItsThreadAndFromOneThatLoadsIt(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "runs what it is asked", "always_allow")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
	serve := map[string]any{"cmd": "serve", "computer_id": computers[0]}
	v.provider.expect(providerExpectation{ID: "serves", Contains: "start it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("exec_command", serve)}}})
	v.provider.expect(providerExpectation{ID: "started", Contains: "session ID 1000", Answer: textReply("Started.")})
	c.sendMessage(v.key, session, "start it")
	started := laptop.nextTool(30 * time.Second)
	server := laptop.plays(enginetest.CaseRanThenEnded, started)
	server.keepsRunning("up\n")
	v.provider.reached("started", "finished", 30*time.Second)
	c.eventually("the thread rests with its command running", 30*time.Second, func() (bool, string) {
		rests := c.threadRests(session)
		return strings.HasPrefix(rests, "idle stop=end_turn run=false"), rests
	})
	point := v.holdsThePoint(laptop, session)

	asked := func(expectation string) providerArrival {
		t.Helper()
		v.provider.answers(expectation, "the compared message", "It still runs.")
		c.sendMessage(v.key, session, "the compared message")
		return v.provider.reached(expectation, "finished", 60*time.Second)
	}
	hot := asked("held in memory")
	point.wasContinuedInMemory()
	point.isReturnedToAndMetByANewRuntime()
	point.isSentAgain(started)
	cold := asked("loaded")
	point.wasAskedTheSame(hot, cold)
	if got, want := timeless(hot.asked(t).history), []string{"user: start it", "assistant: calls exec_command " + quoted(serve),
		"user: result of exec_command " + quoted(servesUp), "assistant: Started.", "user: the compared message"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("while the command ran the model was asked with the history %q; want %q", got, want)
	}
	v.provider.expect(providerExpectation{ID: "ended", Contains: "has ended", Answer: textReply("Noted.")})
	server.ends(2, 0, "bye\n")
	v.provider.reached("ended", "finished", 30*time.Second)
	laptop.wasSentNoOtherTool()
}

func TestTheLastEditsOfAReplyAreFollowedByTheSameModelRequestFromTheRuntimeThatHeldItsThreadAndFromOneThatLoadsItWithTheFirstResultStored(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	laptop := c.connectMachine(v.key, "laptop")
	agent := c.createAgentWithTools(v.key, "runs what it is asked", "always_allow")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"})
	edit := func(path string) map[string]any {
		return map[string]any{"path": path, "old_string": "x", "new_string": "y", "computer_id": computers[0]}
	}
	command := map[string]any{"cmd": "make", "computer_id": computers[0]}
	v.provider.expect(providerExpectation{ID: "calls", Contains: "fix all", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{
		callOf("exec_command", command), callOf("edit", edit("b.txt")), callOf("edit", edit("c.txt")),
	}}})
	c.sendMessage(v.key, session, "fix all")
	laptop.ends(laptop.nextTool(30*time.Second), 0, "built\n", "")
	second := laptop.nextTool(30 * time.Second)
	uses := c.toolUses(v.key, session)
	if len(uses) != 3 || len(c.results(v.key, session)) != 1 {
		t.Fatalf("with the second call at the machine the Session shows the calls %v and the results %v; want three calls and the command's result alone", uses, c.results(v.key, session))
	}
	laptop.isSent(second, uses[1], map[string]any{"path": "b.txt", "old_string": "x", "new_string": "y"})
	laptop.wasSentNoOtherTool()
	c.awaitTheEndOfEachModelRequest(v.key, session)
	point := v.holdsThePoint(laptop, session)

	finished := func(expectation string) providerArrival {
		t.Helper()
		v.provider.expect(providerExpectation{ID: expectation, Contains: "Edited c.txt", Answer: textReply("Fixed.")})
		laptop.edits(second)
		third := laptop.nextTool(30 * time.Second)
		laptop.isSent(third, uses[2], map[string]any{"path": "c.txt", "old_string": "x", "new_string": "y"})
		laptop.edits(third)
		arrival := v.provider.reached(expectation, "finished", 90*time.Second)
		c.awaitIdle(v.key, session, 1)
		laptop.wasSentNoOtherTool()
		return arrival
	}
	hot := finished("held in memory")
	point.wasContinuedInMemory()
	point.isReturnedToAndMetByANewRuntime()
	point.isSentAgain(second)
	cold := finished("loaded")
	point.wasAskedTheSame(hot, cold)
	if got, want := timeless(hot.asked(t).history), []string{
		"user: fix all",
		"assistant: calls exec_command " + quoted(command),
		"assistant: calls edit " + quoted(edit("b.txt")),
		"assistant: calls edit " + quoted(edit("c.txt")),
		"user: result of exec_command " + quoted(built),
		"user: result of edit " + quoted(strings.Replace(edited, "a.txt", "b.txt", 1)),
		"user: result of edit " + quoted(strings.Replace(edited, "a.txt", "c.txt", 1)),
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("after the last edits the model was asked with the history %q; want %q", got, want)
	}
}
