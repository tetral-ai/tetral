package httpapi

import (
	"net/http"
	"slices"
	"strings"
	"sync"

	"github.com/go-chi/chi/v5"

	"github.com/tetral-ai/tetral/internal/auth"
)

const tokenExchangeRoute = "/v1/oauth/token" //nolint:gosec

var declaredRoutes = sync.OnceValue(func() *chi.Mux {
	routes := chi.NewRouter()
	ignore := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
	for _, route := range auth.OperationRoutes() {
		routes.Method(route.Method, route.Pattern, ignore)
	}
	routes.Method(http.MethodPost, tokenExchangeRoute, ignore)
	return routes
})

var routeMethods = []string{http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodOptions}

func declaredMethods(path string) []string {
	routes := declaredRoutes()
	var methods []string
	for _, method := range routeMethods {
		if routes.Match(chi.NewRouteContext(), method, path) {
			methods = append(methods, method)
		}
	}
	return methods
}

func WriteUndeclaredPath(w http.ResponseWriter, r *http.Request) {
	if isUnsupportedSDKSurfacePath(strings.TrimPrefix(r.URL.Path, "/v1")) {
		writeError(w, r, &ValidationError{Message: "unsupported SDK surface for this stage"})
		return
	}
	if methods := declaredMethods(r.URL.Path); len(methods) > 0 && !slices.Contains(methods, r.Method) {
		w.Header().Set("Allow", strings.Join(methods, ", "))
		writeErrorResponse(w, r, classified(http.StatusMethodNotAllowed, "invalid_request_error", "the path does not take this method"))
		return
	}
	writeError(w, r, &NotFoundError{Message: "not found"})
}
