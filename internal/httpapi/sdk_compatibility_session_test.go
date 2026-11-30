package httpapi_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestSDKCompatibilitySessionExplicitNullsReachUpdateAsClear(t *testing.T) {
	for _, body := range []string{`{"title":null}`, `{"metadata":null}`} {
		t.Run(body, func(t *testing.T) {
			service := &recordingSessionMutationService{}
			router := newSessionHTTPTestRouterWithMutationService(service)
			recorder := httptest.NewRecorder()
			request := httptest.NewRequest(http.MethodPost, "/v1/sessions/sesn_test?beta=true", strings.NewReader(body))
			request.Header.Set("Content-Type", "application/json")
			setAuthHeader(request)
			router.ServeHTTP(recorder, request)

			if recorder.Code != http.StatusOK {
				t.Fatalf("status = %d; want 200 body=%s", recorder.Code, recorder.Body.String())
			}
			if service.updateCalls != 1 {
				t.Fatalf("Update calls = %d; want 1", service.updateCalls)
			}
		})
	}
}
