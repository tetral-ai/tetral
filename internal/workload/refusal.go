package workload

import (
	"encoding/json"
	"net/http"

	"github.com/tetral-ai/tetral/internal/id"
)

const drainRetryAfterSeconds = "5"

func RefuseHTTP(w http.ResponseWriter, status int, errorType, message string) {
	requestID := id.New("req_")
	body, _ := json.Marshal(struct {
		Type  string `json:"type"`
		Error struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
		RequestID string `json:"request_id"`
	}{Type: "error", Error: struct {
		Type    string `json:"type"`
		Message string `json:"message"`
	}{errorType, message}, RequestID: requestID})
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Request-Id", requestID)
	w.WriteHeader(status)
	_, _ = w.Write(append(body, '\n'))
}

func refuseWhileDraining(w http.ResponseWriter) {
	w.Header().Set("Retry-After", drainRetryAfterSeconds)
	w.Header().Set("Connection", "close")
	RefuseHTTP(w, http.StatusServiceUnavailable, "api_error", "the service is temporarily unavailable; send the request again after the time Retry-After gives")
}
