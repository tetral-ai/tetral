package delivery_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/deliverystore"
	"github.com/tetral-ai/tetral/services/agent-controller/delivery"
)

type settledInput struct {
	mu         sync.Mutex
	owed       []deliverystore.OwedWork
	after      []deliverystore.OwedWork
	deliveries int
	delivered  chan int
	reads      chan int
}

func (s *settledInput) DiscoverOwedSessions(_ context.Context, afterWorkspaceID, _ string, _ int) ([]deliverystore.OwedSession, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if afterWorkspaceID != "" || len(s.owed) == 0 {
		return nil, nil
	}
	return []deliverystore.OwedSession{{WorkspaceID: "ws_settled", SessionID: "sesn_settled"}}, nil
}

func (s *settledInput) ReadOwedWork(context.Context, string, string) ([]deliverystore.OwedWork, error) {
	s.mu.Lock()
	owed := append([]deliverystore.OwedWork(nil), s.owed...)
	s.mu.Unlock()
	if len(owed) == 0 {
		select {
		case s.reads <- 0:
		default:
		}
	}
	return owed, nil
}

func (s *settledInput) SettleOwedWork(context.Context, deliverystore.OwedWork) error {
	return errors.New("a settled delivery stores its own settlement in this test")
}

func (s *settledInput) Deliver(context.Context, deliverystore.OwedWork) (deliverystore.RuntimeDeliveryResult, error) {
	s.mu.Lock()
	s.deliveries++
	delivery := s.deliveries
	s.owed, s.after = s.after, nil
	s.mu.Unlock()
	s.delivered <- delivery
	return deliverystore.RuntimeDeliveryResult{Status: deliverystore.RuntimeDeliveryAccepted, Settled: true}, nil
}

func (s *settledInput) FinalizeRuntimeDelivery(context.Context, deliverystore.OwedWork, deliverystore.RuntimeDeliveryResult) (deliverystore.RuntimeDeliveryResult, error) {
	return deliverystore.RuntimeDeliveryResult{}, errors.New("nothing is finalized in this test")
}

func (s *settledInput) ReplayRuntimeDeliveryFinalization(context.Context, deliverystore.OwedWork) (deliverystore.RuntimeDeliveryResult, bool, error) {
	return deliverystore.RuntimeDeliveryResult{}, false, nil
}

type lockedRecords struct {
	mu      sync.Mutex
	written bytes.Buffer
}

func (r *lockedRecords) Write(record []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.written.Write(record)
}

func (r *lockedRecords) String() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.written.String()
}

func TestASettledInputReadAsQueuedAgainIsDeliveredAgainAtOnceAndOneReadAsStillDeliveringIsRecordedAsAFault(t *testing.T) {
	t.Parallel()
	input := deliverystore.OwedWork{Kind: deliverystore.KindRuntimeInput, WorkspaceID: "ws_settled", SessionID: "sesn_settled",
		SessionThreadID: "thread_main", RuntimeInputID: "rin_settled", InputKind: "messages", Queued: true}
	for _, read := range []struct {
		name  string
		again deliverystore.OwedWork
		fault bool
	}{
		{name: "given back to the queue", again: input},
		{name: "still delivering", again: func() deliverystore.OwedWork { again := input; again.Queued = false; return again }(), fault: true},
	} {
		t.Run(read.name, func(t *testing.T) {
			t.Parallel()
			store := &settledInput{owed: []deliverystore.OwedWork{input}, after: []deliverystore.OwedWork{read.again}, delivered: make(chan int, 8), reads: make(chan int, 64)}
			records := &lockedRecords{}
			controller := &delivery.Controller{Store: store, Deliverer: store, Logger: slog.New(slog.NewJSONHandler(records, nil)),
				Config: delivery.Config{MaxSessions: 1, MaxWorkers: 1, ScanInterval: 10 * time.Millisecond}}
			ctx, stop := context.WithCancel(context.Background())
			ended := make(chan error, 1)
			go func() { ended <- controller.Run(ctx, nil) }()
			awaits := func(what string, each <-chan int, want int) time.Time {
				t.Helper()
				for limit := time.After(20 * time.Second); ; {
					select {
					case got := <-each:
						if got == want {
							return time.Now()
						}
					case <-limit:
						t.Fatalf("the controller did not reach %s within 20s; the records are %s", what, records.String())
					}
				}
			}
			first := awaits("the first delivery", store.delivered, 1)
			second := awaits("the second delivery", store.delivered, 2)
			awaits("a read with nothing owed", store.reads, 0)
			stop()
			if err := <-ended; err != nil {
				t.Fatalf("Run: %v", err)
			}
			faults := strings.Count(records.String(), "delivery.settled_work_still_owed")
			if read.fault && faults != 1 {
				t.Fatalf("an input read as still delivering after its settlement was recorded as a fault %d times; want once, the records are %s", faults, records.String())
			}
			if !read.fault && (faults != 0 || second.Sub(first) > 500*time.Millisecond) {
				t.Fatalf("an input given back to the queue after its settlement was recorded as a fault %d times and delivered again after %s; want no fault and at once, the records are %s",
					faults, second.Sub(first), records.String())
			}
		})
	}
}
