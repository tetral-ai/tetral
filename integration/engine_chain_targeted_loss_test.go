package integration

import (
	"fmt"
	"slices"
	"strings"
	"sync"
	"syscall"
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
	rows    string
	binding sessionBinding
	failed  error
	session string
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

func (l *targetedLosses) rowsOf(session string) (string, error) {
	var parts []string
	if session == "" {
		for _, table := range []string{"runtime_identities", "runtime_processes", "runtime_process_liveness"} {
			var digest string
			if err := l.c.admin.QueryRow(`SELECT md5(coalesce(string_agg(t::text, '|' ORDER BY t::text), '')) FROM ` + table + ` t`).Scan(&digest); err != nil {
				return "", err
			}
			parts = append(parts, table+"="+digest)
		}
		return strings.Join(parts, " "), nil
	}
	for _, table := range l.tables {
		var digest string
		if err := l.c.admin.QueryRow(`SELECT md5(coalesce(string_agg(t::text, '|' ORDER BY t::text), '')) FROM `+table+` t WHERE session_id = $1`, session).Scan(&digest); err != nil {
			return "", err
		}
		parts = append(parts, table+"="+digest)
	}
	return strings.Join(parts, " "), nil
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
		if target.point == beforeItsAnswer {
			seen.rows, seen.failed = l.rowsOf(seen.session)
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
	c := v.c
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
	if !told {
		v.runtime.signal(target.signal)
	}
	target.hold.lose()
	v.runtime.awaitExit(60 * time.Second)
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

var answersThatWriteNothing = []string{"stale", "duplicate", "conflict", "barrier_stale", "exists", "summary_exists"}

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
	oneofs := answer.Descriptor().Oneofs()
	for at := range oneofs.Len() {
		if set := answer.WhichOneof(oneofs.Get(at)); set != nil && slices.Contains(answersThatWriteNothing, string(set.Name())) {
			return decline()
		}
	}
	after, err := l.rowsOf(target.seen.session)
	if err != nil {
		return false, fmt.Sprintf("the rows after the held %s could not be read: %v", target, err)
	}
	if after == target.seen.rows {
		return decline()
	}
	message, err := requestOf(target.method, target.hold.request())
	if err != nil {
		return false, err.Error()
	}
	if _, asked := scopeOf(message); asked.bindingID != "" && (asked.bindingID != target.seen.binding.bindingID || asked.generation != target.seen.binding.generation) {
		return false, fmt.Sprintf("the held %s wrote under the binding %s/%d while the Session was bound as %s/%d", target, asked.bindingID, asked.generation, target.seen.binding.bindingID, target.seen.binding.generation)
	}
	if !l.book.claims(target) {
		return decline()
	}
	return true, ""
}

func (l *targetedLosses) struck(target *targetedLoss) {
	delete(l.armed, target.method)
}
