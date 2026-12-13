package computerhub

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"

	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/dbnotify"
	"github.com/tetral-ai/tetral/internal/workload"
	"github.com/tetral-ai/tetral/internal/workspace"
)

type RequestEvents struct {
	workspaceEvents
	database *dbconnect.Client
	logger   *slog.Logger
}

func NewRequestEvents(database *dbconnect.Client, logger *slog.Logger) *RequestEvents {
	if logger == nil {
		logger = workload.ComponentLogger(ServiceName)
	}
	return &RequestEvents{workspaceEvents: newWorkspaceEvents(), database: database, logger: logger}
}

func (e *RequestEvents) Run(ctx context.Context) error {
	defer e.closeAll()
	listener := dbnotify.PostgreSQLNotificationListener{Client: e.database, Operation: "computer_hub.request_events"}
	return dbnotify.RunListener(ctx, listener, computer.RequestEventChannel, e.listenedAgain, func(payload string) { e.deliver(ctx, payload) }, func(err error) {
		workload.WriteFailure(ctx, e.logger, "request_events.listener_disconnected", "notification_listener_disconnected", workload.CauseOf(err),
			slog.String("operation", "computer_hub.request_events"))
	})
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
	request, err := e.store().ReadRequest(ctx, ws, notice)
	if err != nil {
		return
	}
	data, err := json.Marshal(request.Object())
	if err != nil {
		return
	}
	e.offer(ws, instanceEvent{name: notice.Event, data: data})
}

func (h *instanceHandler) streamRequests(w http.ResponseWriter, r *http.Request) {
	h.Requests.serve(w, r, h.StreamHeartbeat, h.StreamWriteTimeout, "the request stream is shutting down")
}
