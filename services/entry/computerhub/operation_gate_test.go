package computerhub

import (
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/enginetest"
	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/protocol"
)

func TestInstanceRoutesRequireTheirOwnOperations(t *testing.T) {
	t.Parallel()
	f := newHubFixture(t, time.Hour)
	for _, route := range []struct {
		method, path string
		operation    auth.Operation
	}{
		{http.MethodPost, "/v1/instances", "instances.create"},
		{http.MethodGet, "/v1/instances", "instances.list"},
		{http.MethodGet, "/v1/instances/stream", "instances.stream"},
		{http.MethodGet, "/v1/instances/inst_absent", "instances.read"},
		{http.MethodDelete, "/v1/instances/inst_absent", "instances.delete"},
		{http.MethodPost, "/v1/instances/inst_absent/credentials", "instance_credentials.create"},
		{http.MethodGet, "/v1/instances/inst_absent/credentials", "instance_credentials.list"},
		{http.MethodDelete, "/v1/instances/inst_absent/credentials/ccred_absent", "instance_credentials.delete"},
	} {
		t.Run(route.method+" "+route.path, func(t *testing.T) {
			others := slices.DeleteFunc(auth.RegisteredOperations(), func(operation auth.Operation) bool { return operation == route.operation })
			status, body := f.gateResponse(route.method, route.path, others)
			requireAPIError(t, status, body, http.StatusForbidden, "permission_error", "")
			if status, body := f.gateResponse(route.method, route.path, []auth.Operation{route.operation}); status == http.StatusForbidden {
				t.Fatalf("with only %s: status %d body=%s", route.operation, status, body)
			}
		})
	}
}

func (f *hubFixture) gateResponse(method, path string, operations []auth.Operation) (int, []byte) {
	f.t.Helper()
	principal := f.principal
	principal.Authority.Operations = operations
	token := f.admission.Token(principal)
	request, err := http.NewRequestWithContext(f.ctx, method, f.url+path, nil)
	if err != nil {
		f.t.Fatal(err)
	}
	request.Header.Set("X-Api-Key", token)
	if method == http.MethodPost {
		request = enginetest.InvalidRequest(request)
	}
	response, err := f.http.Do(request)
	if err != nil {
		f.t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusForbidden {
		return response.StatusCode, nil
	}
	body, err := io.ReadAll(response.Body)
	if err != nil {
		f.t.Fatal(err)
	}
	return response.StatusCode, body
}

func TestPathsOutsideTheRouteGroupsVerifyThePrincipalFirst(t *testing.T) {
	t.Parallel()
	f := newHubFixture(t, time.Hour)
	for _, path := range []string{"/v1/client", "/v1/other"} {
		request, err := http.NewRequestWithContext(f.ctx, http.MethodGet, f.url+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		response, err := f.http.Do(enginetest.InvalidRequest(request))
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(response.Body)
		_ = response.Body.Close()
		requireAPIError(t, response.StatusCode, body, http.StatusUnauthorized, "authentication_error", "")
		status, body := f.doInvalid(http.MethodGet, path, nil, "")
		requireAPIError(t, status, body, http.StatusNotFound, "not_found_error", "")
	}
}

func TestADeclaredControllerPathAnswers405WithItsMethodsForAnotherMethod(t *testing.T) {
	t.Parallel()
	f := newHubFixture(t, time.Hour)
	for _, test := range []struct {
		method, path string
		status       int
		kind, allow  string
	}{
		{http.MethodPatch, "/v1/instances", http.StatusMethodNotAllowed, "invalid_request_error", "GET, POST"},
		{http.MethodPut, "/v1/instances/inst_any", http.StatusMethodNotAllowed, "invalid_request_error", "GET, DELETE"},
		{http.MethodGet, "/v1/instance_requests/ireq_any/claim", http.StatusMethodNotAllowed, "invalid_request_error", "POST"},
		{http.MethodPost, "/v1/instance_requests/stream", http.StatusMethodNotAllowed, "invalid_request_error", "GET"},
		{http.MethodGet, "/v1/instances/inst_any/undeclared", http.StatusNotFound, "not_found_error", ""},
	} {
		request, err := http.NewRequestWithContext(f.ctx, test.method, f.url+test.path, nil)
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("X-Api-Key", f.admission.Token(f.principal))
		response, err := f.http.Do(enginetest.InvalidRequest(request))
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(response.Body)
		_ = response.Body.Close()
		requireAPIError(t, response.StatusCode, body, test.status, test.kind, "")
		var answer struct {
			RequestID string `json:"request_id"`
		}
		decodeJSON(t, body, &answer)
		if response.Header.Get("Allow") != test.allow || answer.RequestID == "" || response.Header.Get("Request-Id") != answer.RequestID {
			t.Errorf("%s %s answered Allow %q and request %q under Request-Id %q; want Allow %q and one request ID", test.method, test.path,
				response.Header.Get("Allow"), answer.RequestID, response.Header.Get("Request-Id"), test.allow)
		}
	}
}

func TestAMachineRouteCalledWithAnotherMethodOrPathKeepsTheMachineProtocolsAnswer(t *testing.T) {
	t.Parallel()
	f := newHubFixture(t, time.Hour)
	cli := f.persistentInstance(time.Now().Add(time.Hour)).Invalid()
	for _, test := range []struct{ method, path string }{
		{http.MethodGet, "/v1/client/ready"},
		{http.MethodDelete, "/v1/client/heartbeat"},
		{http.MethodPost, "/v1/client/events"},
		{http.MethodPut, "/v1/client/disconnect"},
		{http.MethodGet, "/v1/client/undeclared"},
		{http.MethodGet, "/v1/client/ready?beta=true"},
	} {
		response, err := cli.Request(f.ctx, test.method, test.path, nil, nil)
		requireClientError(t, response, err, protocol.ErrorNotFound)
		if response.Status != http.StatusNotFound || response.Header.Get("Allow") != "" || strings.Contains(string(response.Body), `"request_id"`) || strings.Contains(string(response.Body), `"type"`) {
			t.Errorf("%s %s = %d %s with Allow %q; want the machine protocol's 404 not_found and nothing of the developer API's answer", test.method, test.path,
				response.Status, response.Body, response.Header.Get("Allow"))
		}
	}
}
