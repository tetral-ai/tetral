package computerhub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"

	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/dbnotify"
	"github.com/tetral-ai/tetral/internal/httpapi"
	"github.com/tetral-ai/tetral/internal/workload"
	"github.com/tetral-ai/tetral/internal/workspace"
)

type RequestEvents struct {
	database *dbconnect.Client
	logger   *slog.Logger

	listening     chan struct{}
	listeningOnce sync.Once

	mu          sync.Mutex
	closed      bool
	subscribers map[workspace.ID]map[*instanceSubscriber]struct{}
}

func NewRequestEvents(database *dbconnect.Client, logger *slog.Logger) *RequestEvents {
	if logger == nil {
		logger = workload.ComponentLogger(ServiceName)
	}
	return &RequestEvents{database: database, logger: logger, listening: make(chan struct{}), subscribers: map[workspace.ID]map[*instanceSubscriber]struct{}{}}
}

func (e *RequestEvents) Run(ctx context.Context) error {
	defer e.closeAll()
	listener := dbnotify.PostgreSQLNotificationListener{Client: e.database, Operation: "computer_hub.request_events"}
	onReady := func() {
		first := false
		e.listeningOnce.Do(func() { first = true; close(e.listening) })
		if !first {
			e.endStreams(false)
		}
	}
	return dbnotify.RunListener(ctx, listener, computer.RequestEventChannel, onReady, func(payload string) { e.deliver(ctx, payload) }, func(err error) {
		workload.WriteFailure(ctx, e.logger, "request_events.listener_disconnected", "notification_listener_disconnected", workload.CauseOf(err),
			slog.String("operation", "computer_hub.request_events"))
	})
}

func (e *RequestEvents) subscribe(ws workspace.ID) (*instanceSubscriber, func()) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return nil, nil
	}
	subscriber := &instanceSubscriber{events: make(chan instanceEvent, subscriberBuffer)}
	if e.subscribers[ws] == nil {
		e.subscribers[ws] = map[*instanceSubscriber]struct{}{}
	}
	e.subscribers[ws][subscriber] = struct{}{}
	return subscriber, func() {
		e.mu.Lock()
		defer e.mu.Unlock()
		e.dropLocked(ws, subscriber)
	}
}

func (e *RequestEvents) dropLocked(ws workspace.ID, subscriber *instanceSubscriber) {
	if _, ok := e.subscribers[ws][subscriber]; !ok {
		return
	}
	delete(e.subscribers[ws], subscriber)
	if len(e.subscribers[ws]) == 0 {
		delete(e.subscribers, ws)
	}
	close(subscriber.events)
}

func (e *RequestEvents) closeAll() { e.endStreams(true) }

func (e *RequestEvents) endStreams(closed bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.closed = e.closed || closed
	for scope, subscribers := range e.subscribers {
		for subscriber := range subscribers {
			e.dropLocked(scope, subscriber)
		}
	}
}

func (e *RequestEvents) listened(ws workspace.ID) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.subscribers[ws]) > 0
}

func (e *RequestEvents) deliver(ctx context.Context, payload string) {
	var notice computer.RequestNotice
	if json.Unmarshal([]byte(payload), &notice) != nil || notice.WorkspaceID == "" {
		return
	}
	switch notice.Event {
	case computer.RequestEventCreated, computer.RequestEventClaimed, computer.RequestEventPending, computer.RequestEventExpired:
	default:
		return
	}
	ws := workspace.ID(notice.WorkspaceID)
	if !e.listened(ws) {
		return
	}
	var request computer.Request
	err := e.database.WithWorkspaceReadOnlyTx(ctx, string(ws), "computer_hub.request_events_read", func(tx *dbconnect.Tx) error {
		var err error
		request, err = computer.ReadRequest(ctx, tx, ws, notice.RequestID)
		return err
	})
	if err != nil {
		return
	}
	data, err := json.Marshal(request.Object())
	if err != nil {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	for subscriber := range e.subscribers[ws] {
		select {
		case subscriber.events <- instanceEvent{name: notice.Event, data: data}:
		default:
			e.dropLocked(ws, subscriber)
		}
	}
}

func (h *instanceHandler) streamRequests(w http.ResponseWriter, r *http.Request) {
	subscriber, unsubscribe := h.Requests.subscribe(mustPrincipal(r).Workspace.ID)
	if subscriber == nil {
		httpapi.WriteError(w, r, &httpapi.InternalError{Cause: "the request stream is shutting down"})
		return
	}
	defer unsubscribe()
	controller := http.NewResponseController(w)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	if err := controller.Flush(); err != nil {
		return
	}
	for {
		select {
		case <-r.Context().Done():
			return
		case event, ok := <-subscriber.events:
			if !ok {
				return
			}
			if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event.name, event.data); err != nil {
				return
			}
			if err := controller.Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
				return
			}
		}
	}
}
