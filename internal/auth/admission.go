package auth

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/tetral-ai/tetral/internal/workspace"
)

const AdmissionTimeout = 5 * time.Second

const (
	OperatorKeyHeader = "X-Tetral-Operator-Key" //nolint:gosec
	WorkspaceHeader   = "X-Tetral-Workspace-Id"
	OperatorPath      = "/v1/workspaces"
)

type CredentialClass int

const (
	RequestCredentials CredentialClass = iota
	ConnectionCredentials
)

type Admitter interface {
	AuthenticateRequest(context.Context, CredentialRequest) (Principal, error)
	AuthenticateConnection(context.Context, CredentialRequest) (Principal, error)
}

func AdmissionMiddleware(authenticator Admitter, class CredentialClass, errorWriter ErrorWriter) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			principal, err := admit(r, authenticator, class)
			if err != nil {
				errorWriter(w, r, publicAdmissionError(err))
				return
			}
			r.Header.Del("Authorization")
			r.Header.Del("X-Api-Key")
			r.Header.Del(OperatorKeyHeader)
			ctx := r.Context()
			if holder, ok := ctx.Value(admittedWorkspaceKey{}).(*atomic.Pointer[string]); ok {
				workspaceID := string(principal.Workspace.ID)
				holder.Store(&workspaceID)
			}
			if gate, ok := ctx.Value(admittedGateKey{}).(AdmittedGate); ok {
				release, err := gate(principal.Workspace.ID)
				if err != nil {
					errorWriter(w, r, err)
					return
				}
				defer release()
			}
			ctx = WithPrincipal(ctx, principal)
			ctx = workspace.WithContext(ctx, principal.Workspace)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

func admit(r *http.Request, authenticator Admitter, class CredentialClass) (Principal, error) {
	if authenticator == nil {
		return Principal{}, errors.New("no admission is configured")
	}
	ctx, cancel := context.WithTimeout(r.Context(), AdmissionTimeout)
	defer cancel()
	credentials := CredentialRequest{
		Method: r.Method, Path: r.URL.Path, APIKey: r.Header.Get("X-Api-Key"),
		Authorization: r.Header.Get("Authorization"), AuthorizationValues: r.Header.Values("Authorization"),
		OperatorKeyValues: r.Header.Values(OperatorKeyHeader), WorkspaceValues: r.Header.Values(WorkspaceHeader),
	}
	var principal Principal
	var err error
	switch {
	case class == ConnectionCredentials:
		principal, err = authenticator.AuthenticateConnection(ctx, credentials)
	case HasConnectionKey(credentials):
		err = &AuthenticationError{Message: "connection key outside the client routes"}
		RecordDecision(ctx, "admission", err, AuditEvent{})
	default:
		principal, err = authenticator.AuthenticateRequest(ctx, credentials)
	}
	if err == nil {
		err = ctx.Err()
	}
	return principal, err
}

func publicAdmissionError(err error) error {
	var invalid *AuthenticationError
	var validation *ValidationError
	var notFound *NotFoundError
	switch {
	case errors.As(err, &invalid):
		return &AuthenticationError{Message: "missing or invalid credential"}
	case errors.As(err, &validation):
		return &ValidationError{Message: validation.Message}
	case errors.As(err, &notFound):
		return &NotFoundError{Message: notFound.Message}
	}
	return errors.New("internal error")
}

type admittedGateKey struct{}

type AdmittedGate func(workspace.ID) (release func(), err error)

func WithAdmittedGate(ctx context.Context, gate AdmittedGate) context.Context {
	return context.WithValue(ctx, admittedGateKey{}, gate)
}

type admittedWorkspaceKey struct{}

func WithAdmittedWorkspaceRecorder(ctx context.Context) context.Context {
	if _, ok := ctx.Value(admittedWorkspaceKey{}).(*atomic.Pointer[string]); ok {
		return ctx
	}
	return context.WithValue(ctx, admittedWorkspaceKey{}, &atomic.Pointer[string]{})
}

func AdmittedWorkspaceIDFromContext(ctx context.Context) string {
	holder, ok := ctx.Value(admittedWorkspaceKey{}).(*atomic.Pointer[string])
	if !ok {
		return ""
	}
	if value := holder.Load(); value != nil {
		return *value
	}
	return ""
}

type ErrorWriter func(w http.ResponseWriter, r *http.Request, err error)
