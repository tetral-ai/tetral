package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/tetral-ai/tetral/internal/auth"
)

func TestAuthenticationDependencyFailureIsAnInternalError(t *testing.T) {
	recorder := httptest.NewRecorder()
	writeError(recorder, httptest.NewRequest(http.MethodPost, "/v1/oauth/token", nil), &auth.UnavailableError{})
	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf("status=%d want 500", recorder.Code)
	}
	var response errorResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if response.Error.Type != "api_error" || response.Error.Message != "internal error" {
		t.Fatalf("unsafe or misclassified dependency envelope: %#v", response.Error)
	}
}
