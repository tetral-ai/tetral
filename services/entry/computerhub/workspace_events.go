package computerhub

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/tetral-ai/tetral/internal/httpapi"
	"github.com/tetral-ai/tetral/internal/workspace"
)

const (
	subscriberBuffer        = 64
	eventHeartbeatInterval  = 30 * time.Second
	eventStreamWriteTimeout = streamStallTimeout
)

type instanceSubscriber struct {
	events chan instanceEvent
}

type instanceEvent struct {
	name string
	data []byte
}

type workspaceEvents struct {
	listening     chan struct{}
	listeningOnce sync.Once

	mu          sync.Mutex
	closed      bool
	subscribers map[workspace.ID]map[*instanceSubscriber]struct{}
}

func newWorkspaceEvents() workspaceEvents {
	return workspaceEvents{listening: make(chan struct{}), subscribers: map[workspace.ID]map[*instanceSubscriber]struct{}{}}
}

func (e *workspaceEvents) listenedAgain() {
	first := false
	e.listeningOnce.Do(func() { first = true; close(e.listening) })
	if !first {
		e.endStreams(false)
	}
}

func (e *workspaceEvents) subscribe(ws workspace.ID) (*instanceSubscriber, func()) {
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

func (e *workspaceEvents) dropLocked(ws workspace.ID, subscriber *instanceSubscriber) {
	if _, ok := e.subscribers[ws][subscriber]; !ok {
		return
	}
	delete(e.subscribers[ws], subscriber)
	if len(e.subscribers[ws]) == 0 {
		delete(e.subscribers, ws)
	}
	close(subscriber.events)
}

func (e *workspaceEvents) closeAll() { e.endStreams(true) }

func (e *workspaceEvents) endStreams(closed bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.closed = e.closed || closed
	for ws, subscribers := range e.subscribers {
		for subscriber := range subscribers {
			e.dropLocked(ws, subscriber)
		}
	}
}

func (e *workspaceEvents) listened(ws workspace.ID) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.subscribers[ws]) > 0
}

func (e *workspaceEvents) offer(ws workspace.ID, event instanceEvent) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for subscriber := range e.subscribers[ws] {
		select {
		case subscriber.events <- event:
		default:
			e.dropLocked(ws, subscriber)
		}
	}
}

func (e *workspaceEvents) serve(w http.ResponseWriter, r *http.Request, heartbeat, writeTimeout time.Duration, closing string) {
	subscriber, unsubscribe := e.subscribe(mustPrincipal(r).Workspace.ID)
	if subscriber == nil {
		httpapi.WriteError(w, r, &httpapi.InternalError{Cause: closing})
		return
	}
	defer unsubscribe()
	if heartbeat <= 0 {
		heartbeat = eventHeartbeatInterval
	}
	if writeTimeout <= 0 {
		writeTimeout = eventStreamWriteTimeout
	}
	controller := http.NewResponseController(w)
	send := func(frame string) bool {
		if err := controller.SetWriteDeadline(time.Now().Add(writeTimeout)); err != nil && !errors.Is(err, http.ErrNotSupported) {
			return false
		}
		if _, err := io.WriteString(w, frame); err != nil {
			return false
		}
		err := controller.Flush()
		return err == nil || errors.Is(err, http.ErrNotSupported)
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	if err := controller.Flush(); err != nil {
		return
	}
	beat := time.NewTicker(heartbeat)
	defer beat.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-beat.C:
			if !send(": heartbeat\n\n") {
				return
			}
		case event, ok := <-subscriber.events:
			if !ok || !send(fmt.Sprintf("event: %s\ndata: %s\n\n", event.name, event.data)) {
				return
			}
		}
	}
}
