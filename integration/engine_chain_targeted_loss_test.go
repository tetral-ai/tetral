package integration

import (
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
)

type targetedLoss struct {
	method string
	point  holdPoint
	signal syscall.Signal
	hold   *heldCall
	seen   *targetedSight
}

type targetedSight struct {
	rows    map[string]bool
	running []string
	claim   mcpClaim
	row     string
	binding sessionBinding
	failed  error
	session string
}

type mcpClaim struct {
	status, claim, result string
}

func (m mcpClaim) String() string {
	switch {
	case m.status == "":
		return "no claim"
	case m.claim != "":
		return m.status + " under " + m.claim
	}
	return m.status + " holding " + m.result
}

func (t *targetedLoss) movesAClaim() bool {
	return slices.Contains(stoppedIn(inTheCallOfAnMcpTool), t.method)
}

func claimsAround(method string, request, written protoreflect.Message) (mcpClaim, mcpClaim) {
	id, _ := fieldOf(request, "claim_id")
	held := mcpClaim{status: "in_flight", claim: id.String()}
	switch method {
	case "ClaimMcpToolResult":
		return mcpClaim{}, held
	case "CommitMcpToolResult":
		stored := mcpClaim{status: "stored"}
		if written != nil {
			result, _ := fieldOf(written, "result_json")
			stored.result = result.String()
		}
		return held, stored
	}
	return held, mcpClaim{}
}

func (l *targetedLosses) claimOf(request protoreflect.Message) (mcpClaim, error) {
	scope, _ := fieldOf(request, "scope")
	workspace, _ := fieldOf(scope.Message(), "workspace_id")
	session, _ := fieldOf(scope.Message(), "session_id")
	thread, _ := fieldOf(scope.Message(), "session_thread_id")
	tool, _ := fieldOf(request, "tool_use_event_id")
	var status string
	var claim, result sql.NullString
	err := l.c.admin.QueryRow(`SELECT mcp_claim_status, mcp_claim_id, result_json FROM session_runtime_tool_results
		WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3 AND tool_use_event_id = $4 AND tool_kind = 'mcp'`,
		workspace.String(), session.String(), thread.String(), tool.String()).Scan(&status, &claim, &result)
	if errors.Is(err, sql.ErrNoRows) {
		return mcpClaim{}, nil
	}
	if status == "in_flight" {
		return mcpClaim{status: status, claim: claim.String}, err
	}
	return mcpClaim{status: status, claim: claim.String, result: result.String}, err
}

func (l *targetedLoss) String() string {
	point, signal := "before the call", "SIGKILL"
	if l.point == beforeItsAnswer {
		point = "after the write, before its answer"
	}
	if l.signal == syscall.SIGTERM {
		signal = "SIGTERM"
	}
	return l.method + " " + point + " under " + signal
}

type targetedLosses struct {
	c       *engineChain
	relay   *relay
	book    *targetedLossBook
	ours    func(session string) bool
	targets []*targetedLoss
	armed   map[string]*targetedLoss
	tables  []string
}

type targetedLossBook struct {
	mu       sync.Mutex
	where    string
	struck   map[string]bool
	calls    map[string]int
	declined map[string]int
}

func newTargetedLossBook(where string) *targetedLossBook {
	return &targetedLossBook{where: where, struck: map[string]bool{}, calls: map[string]int{}, declined: map[string]int{}}
}

func (b *targetedLossBook) has(target *targetedLoss) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.struck[target.String()]
}

func (b *targetedLossBook) claims(target *targetedLoss) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.struck[target.String()] {
		return false
	}
	b.struck[target.String()] = true
	return true
}

func (b *targetedLossBook) declines(target *targetedLoss) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.declined[target.String()]++
}

func (b *targetedLossBook) tallies(relay *relay) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, method := range stoppedIn(b.where) {
		b.calls[method] += relay.countOf(method)
	}
}

func (b *targetedLossBook) unstruck() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	var left []string
	for _, target := range targetsIn(b.where) {
		if !b.struck[target.String()] {
			left = append(left, fmt.Sprintf("%s (%d calls, %d declined)", target, b.calls[target.method], b.declined[target.String()]))
		}
	}
	return left
}

var targetedPoints = []holdPoint{beforeTheCall, beforeItsAnswer}

var targetedSignals = []syscall.Signal{syscall.SIGTERM, syscall.SIGKILL}

func targetsIn(where string) []*targetedLoss {
	var targets []*targetedLoss
	for _, method := range stoppedIn(where) {
		for _, point := range targetedPoints {
			for _, signal := range targetedSignals {
				targets = append(targets, &targetedLoss{method: method, point: point, signal: signal})
			}
		}
	}
	return targets
}

func (c *engineChain) targetedLosses(controller *relay, book *targetedLossBook, ours func(session string) bool) *targetedLosses {
	c.t.Helper()
	l := &targetedLosses{c: c, relay: controller, book: book, ours: ours, targets: targetsIn(book.where), armed: map[string]*targetedLoss{}}
	c.t.Cleanup(func() { book.tallies(controller) })
	rows, err := c.admin.Query(`SELECT table_name FROM information_schema.columns WHERE table_schema = current_schema() AND column_name = 'session_id' ORDER BY table_name`)
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var table string
		if err := rows.Scan(&table); err != nil {
			c.t.Fatal(err)
		}
		l.tables = append(l.tables, table)
	}
	return l
}

func requestOf(method string, request []byte) (protoreflect.Message, error) {
	described := agentControllerMethods().ByName(protoreflect.Name(method))
	if described == nil {
		return nil, fmt.Errorf("the Agent Controller serves no %s", method)
	}
	message := dynamicpb.NewMessage(described.Input())
	return message, proto.Unmarshal(request, message)
}

func fieldOf(message protoreflect.Message, name string) (protoreflect.Value, bool) {
	field := message.Descriptor().Fields().ByName(protoreflect.Name(name))
	if field == nil {
		return protoreflect.Value{}, false
	}
	return message.Get(field), true
}

func scopeOf(message protoreflect.Message) (string, sessionBinding) {
	held := message
	if scope, ok := fieldOf(message, "scope"); ok {
		held = scope.Message()
	}
	session, _ := fieldOf(held, "session_id")
	var binding sessionBinding
	if ref, ok := fieldOf(held, "binding"); ok {
		id, _ := fieldOf(ref.Message(), "binding_id")
		generation, _ := fieldOf(ref.Message(), "binding_generation")
		binding.bindingID, binding.generation = id.String(), generation.Int()
	} else if id, ok := fieldOf(held, "binding_id"); ok {
		generation, _ := fieldOf(held, "binding_generation")
		binding.bindingID, binding.generation = id.String(), generation.Int()
	}
	if !session.IsValid() {
		return "", binding
	}
	return session.String(), binding
}

func (l *targetedLosses) takes(method string, request []byte) bool {
	message, err := requestOf(method, request)
	if err != nil {
		return false
	}
	session, _ := scopeOf(message)
	if session != "" && !l.ours(session) {
		return false
	}
	if method == "LoadContext" {
		scope, _ := fieldOf(message, "scope")
		thread, _ := fieldOf(scope.Message(), "session_thread_id")
		var running int
		if err := l.c.admin.QueryRow(`SELECT count(*) FROM session_scripts WHERE session_id = $1 AND session_thread_id = $2 AND status = 'running'`, session, thread.String()).Scan(&running); err != nil || running == 0 {
			return false
		}
	}
	return true
}

func (l *targetedLosses) tablesOf(session string) []string {
	if session == "" {
		return []string{"runtime_identities", "runtime_processes", "runtime_process_liveness"}
	}
	return l.tables
}

func (l *targetedLosses) digestsOf(session, table string, marks []string) ([]string, error) {
	var where []string
	var args []any
	if session != "" {
		args = append(args, session)
		where = append(where, "session_id = $1")
	}
	if len(marks) > 0 {
		var holds []string
		for _, mark := range marks {
			args = append(args, mark)
			holds = append(holds, fmt.Sprintf("strpos(t::text, $%d) > 0", len(args)))
		}
		where = append(where, "("+strings.Join(holds, " OR ")+")")
	}
	query := `SELECT md5(t::text) FROM ` + table + ` t` //nolint:gosec
	if len(where) > 0 {
		query += ` WHERE ` + strings.Join(where, " AND ")
	}
	rows, err := l.c.admin.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var digests []string
	for rows.Next() {
		var digest string
		if err := rows.Scan(&digest); err != nil {
			return nil, err
		}
		digests = append(digests, table+" "+digest)
	}
	return digests, rows.Err()
}

func (l *targetedLosses) rowsOf(session string) (map[string]bool, error) {
	rows := map[string]bool{}
	for _, table := range l.tablesOf(session) {
		digests, err := l.digestsOf(session, table, nil)
		if err != nil {
			return nil, err
		}
		for _, digest := range digests {
			rows[digest] = true
		}
	}
	return rows, nil
}

func (l *targetedLosses) changedRowsHolding(session string, before map[string]bool, marks []string) (int, error) {
	changed := 0
	for _, table := range l.tablesOf(session) {
		digests, err := l.digestsOf(session, table, marks)
		if err != nil {
			return 0, err
		}
		for _, digest := range digests {
			if !before[digest] {
				changed++
			}
		}
	}
	return changed, nil
}

func (l *targetedLosses) runningScriptsOf(session string, message protoreflect.Message) ([]string, error) {
	scope, _ := fieldOf(message, "scope")
	thread, _ := fieldOf(scope.Message(), "session_thread_id")
	rows, err := l.c.admin.Query(`SELECT execution_id FROM session_scripts WHERE session_id = $1 AND session_thread_id = $2 AND status = 'running' ORDER BY execution_id`, session, thread.String())
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var running []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		running = append(running, id)
	}
	return running, rows.Err()
}

var answersThatWrite = []string{"committed", "stored", "settled", "admitted", "cancelled", "closed_out", "voided", "recorded", "acquired", "relinquished"}

var sharedIdentities = []string{"workspace_id", "session_id", "session_thread_id", "binding_id", "runtime_id"}

func writtenBy(answer protoreflect.Message) (protoreflect.Message, bool) {
	oneofs := answer.Descriptor().Oneofs()
	real := false
	for at := range oneofs.Len() {
		if oneofs.Get(at).IsSynthetic() {
			continue
		}
		real = true
		if set := answer.WhichOneof(oneofs.Get(at)); set != nil {
			return answer.Get(set).Message(), slices.Contains(answersThatWrite, string(set.Name()))
		}
	}
	return answer, !real
}

func TestAHeldWriteEarnsCreditOnlyFromTheAnswerThatSaysItsMethodWrote(t *testing.T) {
	t.Parallel()
	wrote := map[string]string{
		"CommitInputs": "committed", "CommitTaskNotificationResult": "committed", "WriteEvent": "committed", "SettleToolResult": "committed",
		"WriteRequestEnd": "committed", "FinishIdle": "committed", "CreateSubagentThread": "committed", "EnsureApprovalReviewerTrunk": "committed",
		"EnsureApprovalReviewerSidecar": "committed", "AdmitApprovalReviewInput": "committed", "DeliverInterAgentMail": "committed",
		"AdmitChildInterrupt": "committed", "CloseApprovalReviewer": "committed", "MarkChildThreadActive": "committed", "AdmitToolCall": "admitted",
		"AdmitToolControl": "admitted", "CancelToolCall": "cancelled", "AwaitToolCall": "settled", "SettleMachineCallResult": "settled",
		"CloseOutApprovalReviewerCall": "closed_out", "SettleSubAgentCall": "settled", "ClaimMcpToolResult": "acquired", "CommitMcpToolResult": "committed",
		"RelinquishMcpToolResult": "relinquished", "CommitRuntimeTermination": "committed", "StoreThreadPrompt": "stored",
		"AppendRuntimeNotification": "committed", "StoreSummary": "stored", "CommitCompaction": "committed", "VoidSummary": "voided",
		"RecordModelRequestSpans": "recorded", "SettleLostScript": "settled", "SettleScriptCompletion": "committed",
	}
	methods := agentControllerMethods()
	for _, entry := range agentControllerCensus {
		if entry.writes == "" {
			continue
		}
		output := methods.ByName(protoreflect.Name(entry.method)).Output()
		cases := 0
		for at := range output.Oneofs().Len() {
			oneof := output.Oneofs().Get(at)
			if oneof.IsSynthetic() {
				continue
			}
			for field := range oneof.Fields().Len() {
				answer := dynamicpb.NewMessage(output)
				set := oneof.Fields().Get(field)
				answer.Set(set, answer.NewField(set))
				cases++
				if _, earned := writtenBy(answer); earned != (string(set.Name()) == wrote[entry.method]) {
					t.Errorf("the answer %s of %s earns a held write its credit: %t; want it only for the answer %q", set.Name(), entry.method, earned, wrote[entry.method])
				}
			}
		}
		if (cases == 0) != (wrote[entry.method] == "") {
			t.Errorf("%s answers in %d cases and its write is named %q; want a named write exactly for a method whose answer says whether it wrote", entry.method, cases, wrote[entry.method])
		}
	}
}

func identitiesIn(message protoreflect.Message, session string) []string {
	var marks []string
	message.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		name := string(field.Name())
		shared := slices.Contains(sharedIdentities, name) || (name == "runtime_process_id" && session != "")
		switch {
		case name == "scope" || shared || field.IsMap():
		case field.Kind() == protoreflect.MessageKind && field.IsList():
			for at := range value.List().Len() {
				marks = append(marks, identitiesIn(value.List().Get(at).Message(), session)...)
			}
		case field.Kind() == protoreflect.MessageKind:
			marks = append(marks, identitiesIn(value.Message(), session)...)
		case field.Kind() == protoreflect.StringKind && (strings.HasSuffix(name, "_id") || strings.HasSuffix(name, "_ids")):
			if field.IsList() {
				for at := range value.List().Len() {
					marks = append(marks, value.List().Get(at).String())
				}
			} else {
				marks = append(marks, value.String())
			}
		}
		return true
	})
	return slices.DeleteFunc(marks, func(mark string) bool { return mark == "" })
}

func (l *targetedLosses) bindingOf(session string) sessionBinding {
	var binding sessionBinding
	if session != "" {
		_ = l.c.admin.QueryRow(`SELECT runtime_id, runtime_process_id, binding_id, binding_generation FROM session_runtime_bindings WHERE session_id = $1`, session).
			Scan(&binding.runtimeID, &binding.processID, &binding.bindingID, &binding.generation)
	}
	return binding
}

func (l *targetedLosses) arms() {
	for _, target := range l.targets {
		if l.armed[target.method] == nil && !l.book.has(target) {
			l.armsOnly(target)
		}
	}
}

func (l *targetedLosses) disarmsBut(kept *targetedLoss) {
	if l == nil {
		return
	}
	for method, target := range l.armed {
		if target == kept {
			continue
		}
		if !l.relay.withdraw(target.hold) {
			l.book.declines(target)
			target.hold.release()
		}
		delete(l.armed, method)
	}
}

func (l *targetedLosses) armsOnly(target *targetedLoss) {
	l.armed[target.method] = target
	seen := &targetedSight{}
	target.seen = seen
	ahead := func(request []byte) {
		message, err := requestOf(target.method, request)
		if err != nil {
			seen.failed = err
			return
		}
		seen.session, _ = scopeOf(message)
		seen.binding = l.bindingOf(seen.session)
		if target.movesAClaim() {
			seen.claim, seen.failed = l.claimOf(message)
			return
		}
		if target.point == beforeItsAnswer {
			seen.rows, seen.failed = l.rowsOf(seen.session)
			if seen.failed == nil && target.method == "LoadContext" {
				seen.running, seen.failed = l.runningScriptsOf(seen.session, message)
			}
			if row, held := heldRows[target.method]; held && seen.failed == nil {
				seen.row, seen.failed = l.rowOf(row, message)
			}
		}
	}
	target.hold = l.relay.holdAround(target.method, target.point, func(request []byte) bool { return l.takes(target.method, request) }, ahead)
}

func (l *targetedLosses) only(method string, point holdPoint, signal syscall.Signal) *targetedLoss {
	l.c.t.Helper()
	for _, target := range l.targets {
		if target.method == method && target.point == point && target.signal == signal {
			l.armsOnly(target)
			return target
		}
	}
	l.c.t.Fatalf("no loss is counted at %s in %s", method, l.book.where)
	return nil
}

func (v *conversation) losesItsRuntimeAt(l *targetedLosses, target *targetedLoss, provoke func(), told bool) {
	v.c.t.Helper()
	v.c.losesAt(l, target, provoke, func() *runtimeProcess { return v.runtime }, told)
}

func (c *engineChain) losesAt(l *targetedLosses, target *targetedLoss, provoke func(), lostOne func() *runtimeProcess, told bool) {
	c.t.Helper()
	provoke()
	select {
	case <-target.hold.arrived:
	case <-time.After(30 * time.Second):
		c.t.Fatalf("no call reached the hold of the loss at %s within 30s; the last calls were %s", target, strings.Join(l.relay.lastCalls(40), ", "))
	}
	strike, problem := l.judges(target)
	if problem != "" {
		c.t.Fatal(problem)
	}
	if !strike {
		c.t.Fatalf("the call held for the loss at %s had ended or wrote nothing; want a call that writes", target)
	}
	lost := lostOne()
	if !told {
		lost.signal(target.signal)
	}
	target.hold.lose()
	lost.awaitExit(60 * time.Second)
	l.struck(target)
}

func (r *relay) lastCalls(count int) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var calls []string
	for _, call := range r.calls[max(0, len(r.calls)-count):] {
		calls = append(calls, fmt.Sprintf("%s %s after %d answers", call.method, call.code, len(call.answers)))
	}
	return calls
}

func (l *targetedLosses) arrived() *targetedLoss {
	for _, target := range l.targets {
		if l.armed[target.method] != target {
			continue
		}
		select {
		case <-target.hold.arrived:
			return target
		default:
		}
	}
	return nil
}

func (l *targetedLosses) judges(target *targetedLoss) (bool, string) {
	forwarded, ended, answers := l.relay.stateOf(target.hold)
	if target.seen.failed != nil {
		delete(l.armed, target.method)
		target.hold.release()
		return false, fmt.Sprintf("the rows around the held %s could not be read: %v", target, target.seen.failed)
	}
	decline := func() (bool, string) {
		l.book.declines(target)
		delete(l.armed, target.method)
		target.hold.release()
		return false, ""
	}
	if ended {
		return decline()
	}
	if target.point == beforeTheCall {
		if forwarded {
			return false, fmt.Sprintf("the held %s reached the Agent Controller before its hold was decided", target)
		}
		if target.movesAClaim() {
			message, err := requestOf(target.method, target.hold.request())
			if err != nil {
				return false, err.Error()
			}
			if from, _ := claimsAround(target.method, message, nil); target.seen.claim != from {
				return false, fmt.Sprintf("the claim of the held %s is %s before the call; want %s", target, target.seen.claim, from)
			}
		}
		if !l.book.claims(target) {
			return decline()
		}
		return true, ""
	}
	if len(answers) == 0 {
		return decline()
	}
	method := agentControllerMethods().ByName(protoreflect.Name(target.method))
	answer := dynamicpb.NewMessage(method.Output())
	if err := proto.Unmarshal(answers[0], answer); err != nil {
		return false, fmt.Sprintf("the answer to the held %s does not decode: %v", target, err)
	}
	written, wrote := writtenBy(answer)
	if !wrote {
		return decline()
	}
	message, err := requestOf(target.method, target.hold.request())
	if err != nil {
		return false, err.Error()
	}
	switch {
	case target.method == "LoadContext":
		closed, err := l.closedAsLost(target)
		if err != nil {
			return false, fmt.Sprintf("the scripts after the held %s could not be read: %v", target, err)
		}
		if !closed {
			return decline()
		}
	case target.movesAClaim():
		from, to := claimsAround(target.method, message, written)
		if target.seen.claim != from {
			return false, fmt.Sprintf("the claim of the held %s was %s before the call was forwarded; want %s", target, target.seen.claim, from)
		}
		now, err := l.claimOf(message)
		if err != nil {
			return false, fmt.Sprintf("the claim after the held %s could not be read: %v", target, err)
		}
		if now != to {
			return false, fmt.Sprintf("the held %s answered %s while its claim is %s; want %s before the answer", target, written.Descriptor().Name(), now, to)
		}
	default:
		if row, held := heldRows[target.method]; held {
			if want, moves := row.moves(target.seen.row, message, written); moves {
				now, err := l.rowOf(row, message)
				if err != nil {
					return false, fmt.Sprintf("%s after the held %s could not be read: %v", row.what, target, err)
				}
				if now != want {
					delete(l.armed, target.method)
					target.hold.release()
					return false, fmt.Sprintf("the held %s answered %s while %s went from %s to %s; want %s before the answer", target, written.Descriptor().Name(), row.what, target.seen.row, now, want)
				}
			}
		}
		marks := append(identitiesIn(message, target.seen.session), identitiesIn(written, target.seen.session)...)
		if len(marks) == 0 {
			scope, _ := fieldOf(message, "scope")
			thread, _ := fieldOf(scope.Message(), "session_thread_id")
			marks = []string{thread.String()}
		}
		changed, err := l.changedRowsHolding(target.seen.session, target.seen.rows, marks)
		if err != nil {
			return false, fmt.Sprintf("the rows after the held %s could not be read: %v", target, err)
		}
		if changed == 0 {
			return decline()
		}
	}
	_, asked := scopeOf(message)
	if asked.bindingID != "" && (asked.bindingID != target.seen.binding.bindingID || asked.generation != target.seen.binding.generation) {
		return false, fmt.Sprintf("the held %s wrote under the binding %s/%d while the Session was bound as %s/%d", target, asked.bindingID, asked.generation, target.seen.binding.bindingID, target.seen.binding.generation)
	}
	if asked.bindingID != "" && l.unbinds(target.method, message) {
		if still := l.bindingOf(target.seen.session); still.bindingID == asked.bindingID && still.generation == asked.generation {
			return false, fmt.Sprintf("the held %s answered %s while the Session is still bound as %s/%d; want that binding released before the answer", target, written.Descriptor().Name(), still.bindingID, still.generation)
		}
	}
	if !l.book.claims(target) {
		return decline()
	}
	return true, ""
}

func (l *targetedLosses) unbinds(method string, request protoreflect.Message) bool {
	switch method {
	case "ReleaseRuntimeBinding":
		return true
	case "CommitRuntimeTermination":
		scope, _ := fieldOf(request, "scope")
		session, _ := fieldOf(scope.Message(), "session_id")
		thread, _ := fieldOf(scope.Message(), "session_thread_id")
		var role string
		_ = l.c.admin.QueryRow(`SELECT role FROM session_threads WHERE session_id = $1 AND id = $2`, session.String(), thread.String()).Scan(&role)
		return role == "main"
	}
	return false
}

type heldRow struct {
	what  string
	read  string
	keys  []string
	moves func(before string, request, written protoreflect.Message) (string, bool)
}

func valueAt(message protoreflect.Message, path string) protoreflect.Value {
	names := strings.Split(path, ".")
	for _, name := range names[:len(names)-1] {
		field, _ := fieldOf(message, name)
		message = field.Message()
	}
	value, _ := fieldOf(message, names[len(names)-1])
	return value
}

func hasPath(message protoreflect.MessageDescriptor, path string) bool {
	names := strings.Split(path, ".")
	for at, name := range names {
		field := message.Fields().ByName(protoreflect.Name(name))
		if field == nil || (at < len(names)-1 && field.Message() == nil) {
			return false
		}
		message = field.Message()
	}
	return true
}

func enumAt(message protoreflect.Message, name string) string {
	field := message.Descriptor().Fields().ByName(protoreflect.Name(name))
	return string(field.Enum().Values().ByNumber(message.Get(field).Enum()).Name())
}

func (l *targetedLosses) rowOf(row heldRow, request protoreflect.Message) (string, error) {
	var keys []any
	for _, key := range row.keys {
		keys = append(keys, valueAt(request, key).String())
	}
	var state string
	err := l.c.admin.QueryRow(row.read, keys...).Scan(&state)
	if errors.Is(err, sql.ErrNoRows) {
		return "none", nil
	}
	return state, err
}

func movesFrom(sources []string, to string) func(string, protoreflect.Message, protoreflect.Message) (string, bool) {
	return func(before string, _, _ protoreflect.Message) (string, bool) {
		return to, slices.Contains(sources, before)
	}
}

func movesOutOf(kept []string, to string) func(string, protoreflect.Message, protoreflect.Message) (string, bool) {
	return func(before string, _, _ protoreflect.Message) (string, bool) {
		return to, before != "none" && !slices.Contains(kept, before)
	}
}

const (
	threadStatusRead = `SELECT status FROM session_threads WHERE session_id = $1 AND id = $2`
	inputStatusRead  = `SELECT status FROM session_runtime_inbox WHERE session_id = $1 AND runtime_input_id = $2`
	callResultRead   = `SELECT CASE WHEN c.result_event_id IS NULL THEN 'open'
		WHEN EXISTS (SELECT 1 FROM session_events e WHERE e.session_id = c.session_id AND e.event_id = c.result_event_id) THEN 'settled'
		ELSE 'linked to no event' END
		FROM session_tool_calls c WHERE c.session_id = $1 AND c.session_thread_id = $2 AND c.tool_use_event_id = $3`
)

var (
	settledCall    = movesFrom([]string{"open"}, "settled")
	committedInput = movesFrom([]string{"queued", "delivering", "accepted"}, "committed")
)

var heldRows = map[string]heldRow{
	"SettleLostScript": {what: "its script", keys: []string{"scope.session_id", "execution_id"},
		read: `SELECT status FROM session_scripts WHERE session_id = $1 AND execution_id = $2`,
		moves: func(before string, request, _ protoreflect.Message) (string, bool) {
			if enumAt(request, "cause") == "SCRIPT_LOSS_CAUSE_LOST" {
				return "lost", before == "running"
			}
			return "ended", before == "running"
		}},
	"SettleScriptCompletion": {what: "its script", keys: []string{"scope.session_id", "execution_id"},
		read: `SELECT status FROM session_scripts WHERE session_id = $1 AND execution_id = $2`, moves: movesFrom([]string{"running"}, "ended")},
	"CommitRuntimeTermination": {what: "its thread", keys: []string{"scope.session_id", "scope.session_thread_id"},
		read: `SELECT t.role || ' thread ' || t.status || CASE WHEN t.role = 'main' THEN ' in a ' || s.status || ' Session' ELSE '' END
			FROM session_threads t JOIN sessions s ON s.workspace_id = t.workspace_id AND s.id = t.session_id WHERE t.session_id = $1 AND t.id = $2`,
		moves: func(before string, _, _ protoreflect.Message) (string, bool) {
			was := strings.Fields(before)
			if len(was) < 3 || was[2] == "failed" || was[2] == "terminated" {
				return "", false
			}
			if was[0] == "main" {
				return "main thread failed in a terminated Session", true
			}
			return was[0] + " thread failed", true
		}},
	"VoidSummary": {what: "its summary", keys: []string{"scope.session_id", "model_request_id"},
		read:  `SELECT state FROM session_thread_summaries WHERE session_id = $1 AND model_request_id = $2`,
		moves: movesOutOf([]string{"voided", "swapped"}, "voided")},
	"CommitCompaction": {what: "its summary", keys: []string{"scope.session_id", "model_request_id"},
		read: `SELECT state || coalesce(' at ' || checkpoint_message_sequence, '') FROM session_thread_summaries WHERE session_id = $1 AND model_request_id = $2`,
		moves: func(before string, _, written protoreflect.Message) (string, bool) {
			state, _, _ := strings.Cut(before, " ")
			return fmt.Sprintf("swapped at %d", valueAt(written, "message_sequence").Int()), before != "none" && state != "swapped" && state != "voided"
		}},
	"CloseApprovalReviewer": {what: "its reviewer thread", keys: []string{"scope.session_id", "reviewer_thread_id"}, read: threadStatusRead,
		moves: movesOutOf([]string{"closed_for_runtime", "failed", "terminated"}, "closed_for_runtime")},
	"MarkChildThreadActive": {what: "its child", keys: []string{"scope.session_id", "target_child_thread_id"}, read: threadStatusRead,
		moves: func(before string, _, written protoreflect.Message) (string, bool) {
			return "idle", before == "closed_for_runtime" && enumAt(written, "disposition") == "CHILD_LIFECYCLE_DISPOSITION_RESUMED"
		}},
	"CancelToolCall": {what: "its call", keys: []string{"scope.session_id", "scope.session_thread_id", "tool_use_event_id"},
		read:  `SELECT execution_state FROM session_runtime_tool_results WHERE session_id = $1 AND session_thread_id = $2 AND tool_use_event_id = $3`,
		moves: movesFrom([]string{"pending"}, "terminal_unconsumed")},
	"SettleToolResult":             {what: "its call", keys: []string{"scope.session_id", "scope.session_thread_id", "settlement.tool_use_event_id"}, read: callResultRead, moves: settledCall},
	"SettleMachineCallResult":      {what: "its call", keys: []string{"scope.session_id", "scope.session_thread_id", "tool_use_event_id"}, read: callResultRead, moves: settledCall},
	"CloseOutApprovalReviewerCall": {what: "its call", keys: []string{"scope.session_id", "scope.session_thread_id", "tool_use_event_id"}, read: callResultRead, moves: settledCall},
	"SettleSubAgentCall":           {what: "its call", keys: []string{"scope.session_id", "scope.session_thread_id", "tool_use_event_id"}, read: callResultRead, moves: settledCall},
	"CommitInputs":                 {what: "its input", keys: []string{"scope.session_id", "runtime_input_id"}, read: inputStatusRead, moves: committedInput},
	"CommitTaskNotificationResult": {what: "its input", keys: []string{"scope.session_id", "runtime_input_id"}, read: inputStatusRead, moves: committedInput},
	"WriteRequestEnd": {what: "its model request", keys: []string{"scope.session_id", "model_request_id"},
		read:  `SELECT CASE WHEN state = 'open' THEN 'open' ELSE 'ended' END FROM session_model_requests WHERE session_id = $1 AND model_request_id = $2`,
		moves: movesFrom([]string{"open"}, "ended")},
	"FinishIdle": {what: "its thread", keys: []string{"scope.session_id", "scope.session_thread_id", "run_id"},
		read:  `SELECT CASE WHEN run_id = $3 THEN 'in its run' ELSE 'out of its run' END FROM session_threads WHERE session_id = $1 AND id = $2`,
		moves: movesFrom([]string{"in its run"}, "out of its run")},
	"AppendRuntimeNotification": {what: "its prompt", keys: []string{"scope.session_id", "scope.session_thread_id"},
		read: `SELECT prompt_version::text FROM session_thread_prompts WHERE session_id = $1 AND session_thread_id = $2`,
		moves: func(before string, request, _ protoreflect.Message) (string, bool) {
			expected := valueAt(request, "expected_prompt_version").Int()
			return fmt.Sprint(expected + 1), before == fmt.Sprint(expected)
		}},
}

func (l *targetedLosses) closedAsLost(target *targetedLoss) (bool, error) {
	if len(target.seen.running) == 0 || l.bindingOf(target.seen.session) != target.seen.binding {
		return false, nil
	}
	var lost int
	err := l.c.admin.QueryRow(`SELECT count(*) FROM session_scripts WHERE session_id = $1 AND execution_id = ANY($2) AND status = 'lost'`, target.seen.session, target.seen.running).Scan(&lost)
	return lost == len(target.seen.running), err
}

func (l *targetedLosses) struck(target *targetedLoss) {
	delete(l.armed, target.method)
}
