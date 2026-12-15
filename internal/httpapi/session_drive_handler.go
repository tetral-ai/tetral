package httpapi

import (
	"encoding/json"
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/tetral-ai/tetral/internal/session"
)

type sessionDriveHTTPEntry struct {
	DriveID strictSessionJSONString `json:"drive_id"`
	Access  strictSessionJSONString `json:"access"`
}

type sessionDriveAccessHTTPRequest struct {
	Access strictSessionJSONString `json:"access"`
}

func parseSessionDrives(raw json.RawMessage) ([]session.DriveBinding, error) {
	var entries []sessionDriveHTTPEntry
	if err := decodeStrictJSON(raw, &entries); err != nil {
		return nil, &ValidationError{Message: "drives must be a list of {drive_id, access} entries"}
	}
	bindings := make([]session.DriveBinding, len(entries))
	for i, entry := range entries {
		bindings[i] = session.DriveBinding{DriveID: string(entry.DriveID), Access: string(entry.Access)}
	}
	return bindings, nil
}

func (h *SessionHandler) addDrive(w http.ResponseWriter, r *http.Request) {
	body, err := readSessionBody(w, r)
	if err != nil {
		writeError(w, r, err)
		return
	}
	var entry sessionDriveHTTPEntry
	if err := decodeStrictSessionJSON(body, &entry); err != nil {
		writeError(w, r, err)
		return
	}
	ws, err := requestWorkspace(r.Context())
	if err != nil {
		writeError(w, r, err)
		return
	}
	binding, err := h.service.AddDrive(r.Context(), ws, chi.URLParam(r, "session_id"),
		session.DriveBinding{DriveID: string(entry.DriveID), Access: string(entry.Access)})
	if err != nil {
		writeError(w, r, err)
		return
	}
	WriteJSON(w, r, http.StatusCreated, binding)
}

func (h *SessionHandler) updateDrive(w http.ResponseWriter, r *http.Request) {
	body, err := readSessionBody(w, r)
	if err != nil {
		writeError(w, r, err)
		return
	}
	var request sessionDriveAccessHTTPRequest
	if err := decodeStrictSessionJSON(body, &request); err != nil {
		writeError(w, r, err)
		return
	}
	ws, err := requestWorkspace(r.Context())
	if err != nil {
		writeError(w, r, err)
		return
	}
	binding, err := h.service.UpdateDrive(r.Context(), ws, chi.URLParam(r, "session_id"), chi.URLParam(r, "drive_id"), string(request.Access))
	if err != nil {
		writeError(w, r, err)
		return
	}
	WriteJSON(w, r, http.StatusOK, binding)
}

func (h *SessionHandler) removeDrive(w http.ResponseWriter, r *http.Request) {
	ws, err := requestWorkspace(r.Context())
	if err != nil {
		writeError(w, r, err)
		return
	}
	if err := h.service.RemoveDrive(r.Context(), ws, chi.URLParam(r, "session_id"), chi.URLParam(r, "drive_id")); err != nil {
		writeError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
