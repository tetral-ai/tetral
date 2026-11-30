package computerhub

import (
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/drive"
	"github.com/tetral-ai/tetral/internal/httpapi"
	"github.com/tetral-ai/tetral/internal/hubflow"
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
	routeClientCredential    = "/v1/client/credential" //nolint:gosec // G101: a route path, not credential material.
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
	if query.InstanceID != id.instanceID || query.CredentialID != id.credentialID {
		writeClientFailure(w, r, refuse(protocol.ErrorCredentialInvalid, "the connection key does not authenticate the named instance and credential"))
		return
	}
	if !h.Streams.accepting() {
		httpapi.WriteError(w, r, &httpapi.UnavailableError{Message: "the pod is shutting down"})
		return
	}
	var (
		started   instance.Connection
		resumed   bool
		activated string
		replaced  []string
	)
	err = h.clientTx(ctx, id.workspace, "computer_hub.client_events", func(tx *dbconnect.Tx) error {
		activated, replaced = "", nil
		locks, ending, err := hubflow.LockPredecessorSessions(ctx, tx, id.workspace, id.instanceID)
		if err != nil {
			return err
		}
		granted, err := authorize(ctx, tx, id, true, ending, "")
		if err != nil {
			return err
		}
		activating := granted.credential.State == instance.CredentialPending

		if activating && granted.credential.Delivery == instance.DeliveryClaim {
			if err := instance.LockOtherCredentials(ctx, tx, id.workspace, id.instanceID, granted.credential.ID); err != nil {
				return err
			}
		} else if activating && granted.credential.ReplacesCredentialID != nil {
			if _, err := instance.LockCredential(ctx, tx, id.workspace, id.instanceID, *granted.credential.ReplacesCredentialID); err != nil {
				return err
			}
		}
		activate := func() error {
			if !activating {
				return nil
			}
			activated = granted.credential.ID
			replaced, err = instance.ActivateCredential(ctx, tx, id.workspace, granted.credential, granted.now)
			return err
		}
		previous, found, err := instance.LockUnendedConnection(ctx, tx, id.workspace, id.instanceID)
		if err != nil {
			return err
		}
		if found && previous.Live(granted.now) {
			if !query.PreviousConnectionID.Set || query.PreviousConnectionID.Value != previous.ID {
				return refuse(protocol.ErrorConnectionConflict, "another connection of the instance is active")
			}
			if query.Resume.Value != "true" {
				return refuseRetryAfter(protocol.ErrorPreviousConnectionActive, "the previous connection's lease is still active", retryAfterMS(previous.LeaseExpiresAt, granted.now))
			}
			if err := activate(); err != nil {
				return err
			}
			credentialID := previous.CredentialID
			if activating {
				credentialID = granted.credential.ID
			}
			started, err = instance.ResumeConnection(ctx, tx, id.workspace, previous, h.Streams.podName, credentialID)
			resumed = true
			return err
		}
		if found {
			if err := hubflow.EndConnection(ctx, tx, id.workspace, previous, instance.EndLeaseExpired, locks); err != nil {
				return err
			}
		}
		leaseExpiresAt, _, _ := instance.Grant(granted.now, granted.credential.ExpiresAt)
		if !leaseExpiresAt.After(granted.now) {
			return refuse(protocol.ErrorCredentialExpired, "no lease grant remains before the credential expires")
		}
		if err := activate(); err != nil {
			return err
		}
		started, err = instance.CreateConnection(ctx, tx, id.workspace, instance.NewConnection{
			ID: instance.NewConnectionID(), InstanceID: id.instanceID, CredentialID: id.credentialID, HubPod: h.Streams.podName,
			ConnectedAt: granted.now, LeaseExpiresAt: leaseExpiresAt,
		})
		return err
	})
	if err != nil {
		writeClientFailure(w, r, err)
		return
	}
	h.auditActivation(ctx, id, activated, replaced)
	stream := h.Streams.hold(id.workspace, started.ID, started.StreamCount)
	if stream == nil {
		httpapi.WriteError(w, r, &httpapi.UnavailableError{Message: "the pod is shutting down"})
		return
	}
	defer h.Streams.release(stream)
	h.Streams.serve(ctx, w, stream, started, resumed)
}

func retryAfterMS(leaseExpiresAt, now time.Time) int64 {
	return int64((leaseExpiresAt.Sub(now) + time.Millisecond - 1) / time.Millisecond)
}
