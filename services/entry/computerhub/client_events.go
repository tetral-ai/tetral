package computerhub

import (
	"log/slog"
	"net/http"

	"github.com/tetral-ai/tetral/internal/hubstore"

	"github.com/go-chi/chi/v5"

	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/drive"
	"github.com/tetral-ai/tetral/internal/httpapi"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/protocol"
)

type ClientRoutes struct {
	Database      *dbconnect.Client
	MinCLIVersion string
	Streams       *Streams

	Blobs blob.BlobStore

	Drives  *drive.Service
	Uploads *drive.UploadBudget
}

const (
	routeClientEvents        = "/v1/client/events"
	routeClientReady         = "/v1/client/ready"
	routeClientHeartbeat     = "/v1/client/heartbeat"
	routeClientProtocolError = "/v1/client/protocol-error"
	routeClientCredential    = "/v1/client/credential" //nolint:gosec
	routeClientSessionStatus = "/v1/client/session-status"
	routeClientToolStatus    = "/v1/client/tool-status"
	routeClientDriveSync     = "/v1/client/drive-sync"
	routeClientMCPTools      = "/v1/client/mcp-tools"
	routeClientDisconnect    = "/v1/client/disconnect"
)

type clientHandler struct {
	ClientRoutes
	logger *slog.Logger
}

func (h *clientHandler) register(r chi.Router) {
	routes := []struct {
		method, pattern string
		handler         http.HandlerFunc
	}{
		{http.MethodGet, routeClientEvents, h.events},
		{http.MethodPost, routeClientReady, h.ready},
		{http.MethodPost, routeClientHeartbeat, h.heartbeat},
		{http.MethodPost, routeClientProtocolError, h.protocolError},
		{http.MethodPost, routeClientCredential, h.credential},
		{http.MethodPost, routeClientSessionStatus, h.sessionStatus},
		{http.MethodPost, routeClientToolStatus, h.toolStatus},
		{http.MethodPost, routeClientDriveSync, h.driveSync},
		{http.MethodPost, routeClientMCPTools, h.mcpTools},
		{http.MethodPost, routeClientDisconnect, h.disconnect},
		{http.MethodGet, routeDriveFiles, h.listDriveFiles},
		{http.MethodGet, routeDriveChanges, h.listDriveChanges},
		{http.MethodPut, routeDriveContent, h.uploadDriveContent},
		{http.MethodGet, routeDriveContent, h.downloadDriveContent},
		{http.MethodPost, routeDriveCommits, h.commitDriveChanges},
	}

	for _, route := range routes {
		r.Handle(route.pattern, http.HandlerFunc(writeClientNotFound))
	}
	for _, route := range routes {
		r.Method(route.method, route.pattern, route.handler)
	}
}

func (h *clientHandler) events(w http.ResponseWriter, r *http.Request) {
	ctx, id := r.Context(), identityOf(r)
	query, err := protocol.DecodeEventsQuery(r.URL.Query())
	if err != nil {
		writeClientFailure(w, r, err)
		return
	}
	if query.InstanceID != id.InstanceID || query.CredentialID != id.CredentialID {
		writeClientFailure(w, r, hubstore.Refuse(protocol.ErrorCredentialInvalid, "the connection key does not authenticate the named instance and credential"))
		return
	}
	if !h.Streams.accepting() {
		httpapi.WriteError(w, r, &httpapi.InternalError{Cause: "the event stream is shutting down"})
		return
	}
	var (
		started   instance.Connection
		resumed   bool
		activated string
		replaced  []string
	)
	started, resumed, activated, replaced, err = h.store().OpenEvents(ctx, id, query)
	if err != nil {
		writeClientFailure(w, r, err)
		return
	}
	h.auditActivation(ctx, id, activated, replaced)
	stream := h.Streams.hold(id.Workspace, started.ID, started.StreamCount)
	if stream == nil {
		httpapi.WriteError(w, r, &httpapi.InternalError{Cause: "the event stream is shutting down"})
		return
	}
	defer h.Streams.release(stream)
	h.Streams.serve(ctx, w, stream, started, resumed)
}
