package integration

import (
	"context"
	"database/sql"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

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

func (c *engineChain) holdCheckpoint() heldCheckpoint {
	c.t.Helper()
	held := heldCheckpoint{sequences: map[string]sql.NullInt64{}}
	c.inOneTransaction(sql.LevelRepeatableRead, func(tx *sql.Tx) error {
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
	return held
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
	rested := c.rowsOf(session)
	checkpoint := c.holdCheckpoint()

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
