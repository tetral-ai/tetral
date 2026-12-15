package httpapitest

import (
	"fmt"
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/httpapi"
)

func PublicRouteCoverage(router http.Handler) error {
	routes, ok := router.(chi.Routes)
	if !ok {
		return fmt.Errorf("router does not expose registrations")
	}
	return chi.Walk(routes, func(method, pattern string, handler http.Handler, _ ...func(http.Handler) http.Handler) error {
		if pattern == "/health" && method == http.MethodGet {
			return nil
		}
		classified, ok := handler.(*httpapi.PublicOperationHandler)
		if !ok {
			return fmt.Errorf("unclassified route %s %s", method, pattern)
		}
		route, ok := auth.RouteFor(method, pattern)
		if !ok || classified.Method != method || classified.Pattern != pattern || classified.Operation != route.Operation || !auth.IsRegisteredOperation(route.Operation) {
			return fmt.Errorf("invalid route classification %s %s", method, pattern)
		}
		return nil
	})
}
