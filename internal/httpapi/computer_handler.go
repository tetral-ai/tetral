package httpapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/go-chi/chi/v5"

	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/session"
)

type computerHTTPEntry struct {
	EnvironmentID    *string                 `json:"environment_id"`
	InstanceID       *string                 `json:"instance_id"`
	WorkingDirectory *string                 `json:"working_directory"`
	Networking       *computerHTTPNetworking `json:"networking"`
	DriveExclude     []computer.DriveExclude `json:"drive_exclude"`
}

type computerHTTPNetworking struct {
	Type string `json:"type"`
}

func (e computerHTTPEntry) entry() computer.Entry {
	entry := computer.Entry{
		EnvironmentID:    e.EnvironmentID,
		InstanceID:       e.InstanceID,
		WorkingDirectory: e.WorkingDirectory,
		DriveExclude:     e.DriveExclude,
	}
	if e.Networking != nil {
		entry.Networking = &e.Networking.Type
	}
	return entry
}

func present(raw json.RawMessage) bool {
	return len(raw) > 0 && !bytes.Equal(bytes.TrimSpace(raw), []byte("null"))
}

func parseComputerEntries(raw json.RawMessage) ([]computer.Entry, error) {
	var decoded []computerHTTPEntry
	if err := decodeStrictJSON(raw, &decoded); err != nil {
		return nil, &ValidationError{Message: "computers must be a list of computer entries"}
	}
	entries := make([]computer.Entry, 0, len(decoded))
	for _, each := range decoded {
		entries = append(entries, each.entry())
	}
	return entries, nil
}

func decodeStrictJSON(raw []byte, target any) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return errors.New("unexpected trailing data")
	}
	return nil
}

func computerIdempotency(r *http.Request, body []byte) (*session.Idempotency, error) {
	values := r.Header.Values("Idempotency-Key")
	if len(values) == 0 {
		return nil, nil
	}
	key := ""
	if len(values) == 1 {
		key = strings.TrimSpace(values[0])
	}
	if key == "" || len(key) > 255 {
		return nil, &ValidationError{Message: "Idempotency-Key must be sent once and hold 1 to 255 bytes"}
	}
	principal, ok := auth.PrincipalFromContext(r.Context())
	if !ok {
		return nil, &AuthenticationError{Message: "authentication required"}
	}
	fingerprint, canonical := instance.Fingerprint(body)
	return &session.Idempotency{
		Scope:       instance.IdempotencyScope{PrincipalCredentialID: principal.Credential.ID, Route: r.Method + " " + r.URL.Path, Key: key},
		Fingerprint: fingerprint,
		Canonical:   canonical,
	}, nil
}

func (h *SessionHandler) addComputer(w http.ResponseWriter, r *http.Request) {
	if err := validateSessionBetaRoute(r); err != nil {
		writeError(w, r, err)
		return
	}
	body, err := readSessionBody(w, r)
	if err != nil {
		writeError(w, r, err)
		return
	}
	idempotency, err := computerIdempotency(r, body)
	if err != nil {
		writeError(w, r, err)
		return
	}
	if idempotency == nil {
		writeError(w, r, &ValidationError{Message: "Idempotency-Key is required"})
		return
	}
	var decoded computerHTTPEntry
	if err := decodeStrictJSON(body, &decoded); err != nil {
		writeError(w, r, &ValidationError{Message: "request body must be one computer entry"})
		return
	}
	entry := decoded.entry()
	if err := rejectComputerText(body, []computer.Entry{entry}); err != nil {
		writeError(w, r, err)
		return
	}
	ws, err := requestWorkspace(r.Context())
	if err != nil {
		writeError(w, r, err)
		return
	}
	object, err := h.service.AddComputer(r.Context(), ws, chi.URLParam(r, "session_id"), entry, *idempotency)
	if err != nil {
		writeError(w, r, err)
		return
	}
	WriteJSON(w, r, http.StatusCreated, object)
}

func (h *SessionHandler) getComputer(w http.ResponseWriter, r *http.Request) {
	if err := validateSessionBetaRoute(r); err != nil {
		writeError(w, r, err)
		return
	}
	ws, err := requestWorkspace(r.Context())
	if err != nil {
		writeError(w, r, err)
		return
	}
	object, err := h.service.GetComputer(r.Context(), ws, chi.URLParam(r, "session_id"), chi.URLParam(r, "computer_id"))
	if err != nil {
		writeError(w, r, err)
		return
	}
	WriteJSON(w, r, http.StatusOK, object)
}

func (h *SessionHandler) removeComputer(w http.ResponseWriter, r *http.Request) {
	if err := validateSessionBetaRoute(r); err != nil {
		writeError(w, r, err)
		return
	}
	ws, err := requestWorkspace(r.Context())
	if err != nil {
		writeError(w, r, err)
		return
	}
	object, err := h.service.RemoveComputer(r.Context(), ws, chi.URLParam(r, "session_id"), chi.URLParam(r, "computer_id"))
	if err != nil {
		writeError(w, r, err)
		return
	}
	if object == nil {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	WriteJSON(w, r, http.StatusAccepted, object)
}

func rejectComputerText(body []byte, entries []computer.Entry) error {
	for _, entry := range entries {
		if entry.WorkingDirectory != nil && strings.ContainsRune(*entry.WorkingDirectory, 0) {
			return &ValidationError{Message: "working_directory must be an absolute path without U+0000"}
		}
	}
	return rejectUnstorableJSONText(body)
}

func readSessionBody(w http.ResponseWriter, r *http.Request) ([]byte, error) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, sessionBodyByteCap))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			return nil, &RequestTooLargeError{Message: "request body exceeds the 1 MiB limit"}
		}
		return nil, err
	}
	return body, nil
}
