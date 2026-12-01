package auth

import (
	"context"
	"errors"
	"net/http"
	"reflect"
	"strings"

	"github.com/tetral-ai/tetral/internal/workspace"
)

type principalContextKey struct{}

func WithPrincipal(ctx context.Context, principal Principal) context.Context {
	return context.WithValue(ctx, principalContextKey{}, principal)
}

func PrincipalFromContext(ctx context.Context) (Principal, bool) {
	principal, ok := ctx.Value(principalContextKey{}).(Principal)
	return principal, ok
}

type Authenticator interface {
	Authenticate(ctx context.Context, rawKey string) (Principal, error)
}

type AuthenticatorFunc func(ctx context.Context, rawKey string) (Principal, error)

func (f AuthenticatorFunc) Authenticate(ctx context.Context, rawKey string) (Principal, error) {
	return f(ctx, rawKey)
}

type requestIDExtractor func(ctx context.Context) string

type AuditEvent struct {
	RequestID        string
	Method           string
	Path             string
	Result           string
	ErrorType        string
	Stage            string
	Operation        Operation
	Code             string
	IdentityKind     string
	RuleRevision     int64
	IdentityRevision int64
	GrantRevision    int64

	Err error
}

type AuditRecorder interface {
	RecordAuthEvent(context.Context, AuditEvent)
}

func Middleware(authenticator Authenticator, errorWriter ErrorWriter, requestID requestIDExtractor) func(http.Handler) http.Handler {
	return MiddlewareWithAudit(authenticator, errorWriter, requestID, nil)
}

func MiddlewareWithAudit(authenticator Authenticator, errorWriter ErrorWriter, requestID requestIDExtractor, recorder AuditRecorder) func(http.Handler) http.Handler {
	if requestID == nil {
		requestID = func(_ context.Context) string { return "" }
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ctx := r.Context()
			id := requestID(ctx)
			provided := r.Header.Get("x-api-key")
			path := safeAuditPath(r)
			if provided == "" {
				missing := &AuthenticationError{Message: "missing x-api-key header"}
				recordAuthEvent(ctx, recorder, AuditEvent{RequestID: id, Method: r.Method, Path: path, Result: "failure", Err: missing})
				errorWriter(w, r, missing)
				return
			}
			principal, err := authenticator.Authenticate(ctx, provided)
			if err == nil {
				err = principal.Validate()
			}
			if err != nil {
				var authErr *AuthenticationError
				if errors.As(err, &authErr) {
					recordAuthEvent(ctx, recorder, AuditEvent{RequestID: id, Method: r.Method, Path: path, Result: "failure", Err: authErr})
					errorWriter(w, r, authErr)
					return
				}
				recordAuthEvent(ctx, recorder, AuditEvent{RequestID: id, Method: r.Method, Path: path, Result: "error", ErrorType: safeErrorType(err), Err: err})
				errorWriter(w, r, err)
				return
			}
			ctx = WithPrincipal(ctx, principal)
			ctx = workspace.WithContext(ctx, principal.Workspace)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

func recordAuthEvent(ctx context.Context, recorder AuditRecorder, event AuditEvent) {
	if recorder != nil {
		recorder.RecordAuthEvent(ctx, event)
	}
}

func safeErrorType(err error) string {
	if err == nil {
		return ""
	}
	return strings.TrimPrefix(reflect.TypeOf(err).String(), "*")
}

func safeAuditPath(r *http.Request) string {
	if strings.HasPrefix(r.URL.Path, "/v1/api_keys/") {
		return "/v1/api_keys/{api_key_id}"
	}
	return r.URL.Path
}

type ErrorWriter func(w http.ResponseWriter, r *http.Request, err error)
