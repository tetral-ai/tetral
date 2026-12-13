package delivery_test

import (
	"cmp"
	"context"
	"errors"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/deliverystore"
	"github.com/tetral-ai/tetral/services/agent-controller/delivery"
)

type owedSessions struct {
	mu      sync.Mutex
	owed    []deliverystore.OwedSession
	reading int
	most    int
	read    chan string
	let     map[string]chan struct{}
}

func (s *owedSessions) DiscoverOwedSessions(_ context.Context, afterWorkspaceID, afterSessionID string, limit int) ([]deliverystore.OwedSession, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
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
		s.mu.Unlock()
		return nil, nil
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
	s.owed = slices.DeleteFunc(s.owed, func(owed deliverystore.OwedSession) bool { return owed.SessionID == sessionID })
	return nil, ctx.Err()
}

func (s *owedSessions) SettleOwedWork(context.Context, deliverystore.OwedWork) error {
	return errors.New("no work is settled in this test")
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

type noDelivery struct{}

func (noDelivery) Deliver(context.Context, deliverystore.OwedWork) (deliverystore.RuntimeDeliveryResult, error) {
	return deliverystore.RuntimeDeliveryResult{}, errors.New("nothing is delivered in this test")
}

func (noDelivery) FinalizeRuntimeDelivery(context.Context, deliverystore.OwedWork, deliverystore.RuntimeDeliveryResult) (deliverystore.RuntimeDeliveryResult, error) {
	return deliverystore.RuntimeDeliveryResult{}, errors.New("nothing is delivered in this test")
}

func (noDelivery) ReplayRuntimeDeliveryFinalization(context.Context, deliverystore.OwedWork) (deliverystore.RuntimeDeliveryResult, bool, error) {
	return deliverystore.RuntimeDeliveryResult{}, false, errors.New("nothing is delivered in this test")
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
	controller := &delivery.Controller{Store: store, Deliverer: noDelivery{}, Config: delivery.Config{MaxSessions: 2, MaxWorkers: 4, ScanInterval: 10 * time.Millisecond}}
	ctx, stop := context.WithCancel(context.Background())
	ended := make(chan error, 1)
	go func() { ended <- controller.Run(ctx, nil) }()
	t.Cleanup(func() {
		stop()
		if err := <-ended; err != nil {
			t.Errorf("Run: %v", err)
		}
	})
	started := func(n int) []string {
		t.Helper()
		var sessions []string
		for range n {
			select {
			case session := <-store.read:
				sessions = append(sessions, session)
			case <-time.After(20 * time.Second):
				t.Fatalf("only %q were started; want %d Sessions", sessions, n)
			}
		}
		slices.Sort(sessions)
		return sessions
	}
	noneStarted := func(when string) {
		t.Helper()
		select {
		case session := <-store.read:
			t.Fatalf("%s the controller started %s; want it to wait for a worker", when, session)
		case <-time.After(150 * time.Millisecond):
		}
	}
	let := func(session string) {
		store.mu.Lock()
		defer store.mu.Unlock()
		close(store.let[session])
	}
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
