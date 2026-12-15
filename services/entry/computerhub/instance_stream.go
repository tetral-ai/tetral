package computerhub

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/dbnotify"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/workload"
	"github.com/tetral-ai/tetral/internal/workspace"
)

type InstanceEvents struct {
	workspaceEvents
	database       *dbconnect.Client
	logger         *slog.Logger
	recommendedCLI string
}

func NewInstanceEvents(database *dbconnect.Client, recommendedCLI string, logger *slog.Logger) *InstanceEvents {
	if logger == nil {
		logger = workload.ComponentLogger(ServiceName)
	}
	return &InstanceEvents{workspaceEvents: newWorkspaceEvents(), database: database, logger: logger, recommendedCLI: recommendedCLI}
}

func (e *InstanceEvents) Run(ctx context.Context) error {
	defer e.closeAll()
	listener := dbnotify.PostgreSQLNotificationListener{Client: e.database, Operation: "computer_hub.instance_events"}
	return dbnotify.RunListener(ctx, listener, instance.EventChannel, e.listenedAgain, func(payload string) { e.deliver(ctx, payload) }, func(err error) {
		workload.WriteFailure(ctx, e.logger, "instance_events.listener_disconnected", "notification_listener_disconnected", workload.CauseOf(err),
			slog.String("operation", "computer_hub.instance_events"))
	})
}

func (e *InstanceEvents) deliver(ctx context.Context, payload string) {
	var notice instance.EventNotice
	if json.Unmarshal([]byte(payload), &notice) != nil || notice.WorkspaceID == "" || (notice.Event != instance.EventCredentialReused && notice.Event != instance.EventUnused) {
		return
	}
	ws := workspace.ID(notice.WorkspaceID)
	if !e.listened(ws) {
		return
	}
	object, err := e.store().ReadNoticedInstance(ctx, ws, notice)
	if err != nil {
		return
	}
	data, err := json.Marshal(object)
	if err != nil {
		return
	}
	e.offer(ws, instanceEvent{name: notice.Event, data: data})
}

func (h *instanceHandler) streamInstances(w http.ResponseWriter, r *http.Request) {
	h.Events.serve(w, r, h.StreamHeartbeat, h.StreamWriteTimeout, "the instance stream is shutting down")
}
