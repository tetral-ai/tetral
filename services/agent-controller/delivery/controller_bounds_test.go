package delivery_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/deliverystore"
	"github.com/tetral-ai/tetral/internal/runtimeinput"
	"github.com/tetral-ai/tetral/services/agent-controller/delivery"
)

type owedSessions struct {
	mu         sync.Mutex
	owed       []deliverystore.OwedSession
	work       map[string]deliverystore.OwedWork
	unanswered string
	reading    int
	most       int
	scans      int
	tries      int
	read       chan string
	let        map[string]chan struct{}
	delivered  chan string
}

func (s *owedSessions) DiscoverOwedSessions(_ context.Context, afterWorkspaceID, afterSessionID string, limit int) ([]deliverystore.OwedSession, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if afterSessionID == "" {
		s.scans++
	}
	var page []deliverystore.OwedSession
	for _, owed := range s.owed {
		if cmp.Or(cmp.Compare(owed.WorkspaceID, afterWorkspaceID), cmp.Compare(owed.SessionID, afterSessionID)) > 0 && len(page) < limit {
			page = append(page, owed)
		}
	}
	return page, nil
}

func (s *owedSessions) ReadOwedWork(ctx context.Context, _, sessionID string) ([]deliverystore.OwedWork, error) {
	s.mu.Lock()
	select {
	case <-s.let[sessionID]:
		defer s.mu.Unlock()
		return s.owes(sessionID), nil
	default:
	}
	if s.reading++; s.reading > s.most {
		s.most = s.reading
	}
	let := s.let[sessionID]
	s.mu.Unlock()
	s.read <- sessionID
	select {
	case <-let:
	case <-ctx.Done():
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reading--
	if work := s.owes(sessionID); work != nil && ctx.Err() == nil {
		return work, nil
	}
	s.owed = slices.DeleteFunc(s.owed, func(owed deliverystore.OwedSession) bool { return owed.SessionID == sessionID })
	return nil, ctx.Err()
}

func (s *owedSessions) owes(sessionID string) []deliverystore.OwedWork {
	if work, owes := s.work[sessionID]; owes {
		return []deliverystore.OwedWork{work}
	}
	return nil
}

func (s *owedSessions) SettleOwedWork(context.Context, deliverystore.OwedWork) error {
	return errors.New("no work is settled in this test")
}

func (s *owedSessions) Deliver(_ context.Context, owed deliverystore.OwedWork) (deliverystore.RuntimeDeliveryResult, error) {
	s.mu.Lock()
	s.tries++
	if owed.WorkspaceID == s.unanswered {
		s.mu.Unlock()
		return deliverystore.RuntimeDeliveryResult{}, errors.New("no Runtime of this workspace answers")
	}
	delete(s.work, owed.SessionID)
	s.owed = slices.DeleteFunc(s.owed, func(other deliverystore.OwedSession) bool { return other.SessionID == owed.SessionID })
	s.mu.Unlock()
	s.delivered <- owed.SessionID
	return deliverystore.RuntimeDeliveryResult{Status: deliverystore.RuntimeDeliveryAccepted, Settled: true}, nil
}

func (s *owedSessions) FinalizeRuntimeDelivery(context.Context, deliverystore.OwedWork, deliverystore.RuntimeDeliveryResult) (deliverystore.RuntimeDeliveryResult, error) {
	return deliverystore.RuntimeDeliveryResult{}, errors.New("nothing is finalized in this test")
}

func (s *owedSessions) ReplayRuntimeDeliveryFinalization(context.Context, deliverystore.OwedWork) (deliverystore.RuntimeDeliveryResult, bool, error) {
	return deliverystore.RuntimeDeliveryResult{}, false, nil
}

func (s *owedSessions) owe(workspaceID, sessionID string, urgent bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.let[sessionID] = make(chan struct{})
	s.owed = append(s.owed, deliverystore.OwedSession{WorkspaceID: workspaceID, SessionID: sessionID, Urgent: urgent})
	slices.SortFunc(s.owed, func(a, b deliverystore.OwedSession) int {
		return cmp.Or(cmp.Compare(a.WorkspaceID, b.WorkspaceID), cmp.Compare(a.SessionID, b.SessionID))
	})
}

func (s *owedSessions) oweInterrupt(workspaceID, sessionID string, tries int32) {
	s.owe(workspaceID, sessionID, true)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.work[sessionID] = deliverystore.OwedWork{Kind: deliverystore.KindRuntimeInput, WorkspaceID: workspaceID, SessionID: sessionID, SessionThreadID: "thread_main",
		RuntimeInputID: "rin_interrupt_" + sessionID, InputKind: "interrupt_control", Tries: tries, MaxTries: runtimeinput.MaxDeliveryTries}
}

func (s *owedSessions) run(t *testing.T, config delivery.Config) (stop func()) {
	t.Helper()
	controller := &delivery.Controller{Store: s, Deliverer: s, Config: config}
	ctx, cancel := context.WithCancel(context.Background())
	ended := make(chan error, 1)
	go func() { ended <- controller.Run(ctx, nil) }()
	var once sync.Once
	return func() {
		once.Do(func() {
			cancel()
			if err := <-ended; err != nil {
				t.Errorf("Run: %v", err)
			}
		})
	}
}

func (s *owedSessions) started(t *testing.T) func(int) []string {
	return func(n int) []string {
		t.Helper()
		var sessions []string
		for range n {
			select {
			case session := <-s.read:
				sessions = append(sessions, session)
			case <-time.After(20 * time.Second):
				t.Fatalf("only %q were started; want %d Sessions", sessions, n)
			}
		}
		slices.Sort(sessions)
		return sessions
	}
}

func (s *owedSessions) noneStarted(t *testing.T) func(string) {
	return func(when string) {
		t.Helper()
		select {
		case session := <-s.read:
			t.Fatalf("%s the controller started %s; want it to wait for a worker", when, session)
		case <-time.After(150 * time.Millisecond):
		}
	}
}

func (s *owedSessions) letGo(sessions ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, session := range sessions {
		close(s.let[session])
	}
}

func TestWithItsWorkersAtTheirLimitTheControllerStartsTheWorkspaceWithTheFewestAtWorkFirstAndAnInterruptAtOnce(t *testing.T) {
	t.Parallel()
	store := &owedSessions{read: make(chan string, 32), let: map[string]chan struct{}{}}
	for _, session := range []string{"a1", "a2", "a3", "a4", "a5", "a6"} {
		store.owe("ws_a", session, false)
	}
	store.owe("ws_b", "b1", false)
	store.owe("ws_b", "b2", false)
	store.owe("ws_c", "c1", true)
	store.owe("ws_c", "c2", false)
	stop := store.run(t, delivery.Config{MaxSessions: 2, MaxWorkers: 4, ScanInterval: 10 * time.Millisecond})
	t.Cleanup(stop)
	started, noneStarted, let := store.started(t), store.noneStarted(t), store.letGo
	if first, want := started(4), []string{"a1", "a2", "b1", "c1"}; !reflect.DeepEqual(first, want) {
		t.Fatalf("with four workers and ten Sessions owed the controller started %q; want %q, the interrupt and the first of each workspace before a second of any", first, want)
	}
	noneStarted("with its four workers at work")
	let("b1")
	if next, want := started(1), []string{"b2"}; !reflect.DeepEqual(next, want) {
		t.Fatalf("when the only worker of the second workspace ended the controller started %q; want %q though the first workspace has four waiting", next, want)
	}
	let("c1")
	if next, want := started(1), []string{"c2"}; !reflect.DeepEqual(next, want) {
		t.Fatalf("when the only worker of the third workspace ended the controller started %q; want %q", next, want)
	}
	noneStarted("with its four workers at work again")
	store.owe("ws_a", "a9 with an interrupt", true)
	if next, want := started(1), []string{"a9 with an interrupt"}; !reflect.DeepEqual(next, want) {
		t.Fatalf("with its workers at their limit the controller started %q for an interrupt; want %q at once", next, want)
	}
	for _, session := range []string{"a1", "a2", "b2", "c2", "a9 with an interrupt"} {
		let(session)
	}
	if rest, want := started(4), []string{"a3", "a4", "a5", "a6"}; !reflect.DeepEqual(rest, want) {
		t.Fatalf("with the pressure gone the controller started %q; want the four that waited, %q", rest, want)
	}
	for _, session := range []string{"a3", "a4", "a5", "a6"} {
		let(session)
	}
	store.mu.Lock()
	most := store.most
	store.mu.Unlock()
	if most != 5 {
		t.Fatalf("at most %d Sessions were at work at once; want the four of the limit and the one interrupt beside them", most)
	}
}

func TestInterruptsOwedByMoreSessionsThanTheWorkersAndPlacesHoldTakeNoMoreThanBothAndEachStartsAsAnotherEndsWithoutWaitingForAScan(t *testing.T) {
	t.Parallel()
	store := &owedSessions{read: make(chan string, 32), let: map[string]chan struct{}{}}
	for _, session := range []string{"a1", "a2", "a3", "a4"} {
		store.owe("ws_a", session, false)
	}
	var burst []string
	for i := range 17 {
		burst = append(burst, fmt.Sprintf("i%02d", i+1))
		store.owe("ws_i", burst[i], true)
	}
	store.owe("ws_z", "z1", true)
	stop := store.run(t, delivery.Config{MaxSessions: 2, MaxWorkers: 4, ScanInterval: time.Hour})
	t.Cleanup(stop)
	started, noneStarted := store.started(t), store.noneStarted(t)
	if first := started(6); !reflect.DeepEqual(first, burst[:6]) {
		t.Fatalf("with four workers, two places and 17 interrupts owed the controller started %q; want the first six interrupts", first)
	}
	noneStarted("with four workers and two places at work")
	store.letGo(burst[:6]...)
	if next := started(6); !reflect.DeepEqual(next, burst[6:12]) {
		t.Fatalf("when six interrupts ended the controller started %q; want the next six at once, with no scan due for an hour", next)
	}
	store.letGo(burst[6:12]...)
	if rest, want := started(6), append(slices.Clone(burst[12:]), "z1"); !reflect.DeepEqual(rest, want) {
		t.Fatalf("when six more ended the controller started %q; want %q, the rest of the burst and the other workspace's interrupt", rest, want)
	}
	noneStarted("with the burst and the other workspace's interrupt at work")
	stop()
	store.mu.Lock()
	most, reading := store.most, store.reading
	store.mu.Unlock()
	if most != 6 || reading != 0 {
		t.Fatalf("at most %d Sessions read their work at once and %d still read when the controller stopped; want six, the four workers and the two places, and none", most, reading)
	}
}

func TestInterruptsThatKeepFindingNoRuntimePauseWithoutTakingTheWorkersOfALaterWorkspaceWhoseInterruptIsDeliveredWhileTheyStillOwe(t *testing.T) {
	t.Parallel()
	store := &owedSessions{read: make(chan string, 32), let: map[string]chan struct{}{}, work: map[string]deliverystore.OwedWork{},
		unanswered: "ws_a", delivered: make(chan string, 1)}
	front := []string{"a1", "a2", "a3", "a4"}
	for _, session := range front {
		store.oweInterrupt("ws_a", session, runtimeinput.MaxDeliveryTries-2)
	}
	store.oweInterrupt("ws_z", "z1", 0)
	stop := store.run(t, delivery.Config{MaxSessions: 1, MaxWorkers: 1, ScanInterval: time.Hour})
	t.Cleanup(stop)
	started := store.started(t)
	first := started(2)
	store.letGo(first...)
	second := started(2)
	store.letGo(second...)
	last := started(1)
	if got, want := slices.Concat(first, second, last), append(slices.Clone(front), "z1"); !reflect.DeepEqual(got, want) {
		t.Fatalf("with one worker and one place the controller started %q, two at a time as the two before ended; want %q, an interrupt that found no Runtime and paused not started again ahead of the ones behind it", got, want)
	}
	store.letGo(last...)
	select {
	case <-store.delivered:
	case <-time.After(20 * time.Second):
		t.Fatal("the interrupt of ws_z was not delivered while the four of ws_a ahead of it still owed theirs and paused")
	}
	stop()
	store.mu.Lock()
	scans, tries := store.scans, store.tries
	store.mu.Unlock()
	if scans > tries+1 {
		t.Fatalf("the controller scanned %d times for %d tries; want a scan at its start and at most one more for each try, since a worker that ends starts a scan only for an interrupt that can go", scans, tries)
	}
}
