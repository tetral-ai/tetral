package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/tetral-ai/tetral/internal/agent"
	"github.com/tetral-ai/tetral/internal/workspace"
)

const agentBodyByteCap = 1 << 20

type AgentHandler struct {
	service *agent.Service
}

func NewAgentHandler(service *agent.Service) *AgentHandler {
	return &AgentHandler{service: service}
}

func requestWorkspace(ctx context.Context) (workspace.ID, error) {
	return authorizeWorkspace(ctx)
}

func readStrictAgentBody(w http.ResponseWriter, r *http.Request) ([]byte, error) {
	r.Body = http.MaxBytesReader(w, r.Body, agentBodyByteCap)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			return nil, &RequestTooLargeError{Message: "request body too large"}
		}
		return nil, err
	}
	if err := rejectUnstorableJSONText(body); err != nil {
		return nil, err
	}
	return body, nil
}

func decodeStrictTrailingBytes(body []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(body))
	var first json.RawMessage
	if err := decoder.Decode(&first); err != nil {
		return err
	}
	var extra json.RawMessage
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return &ValidationError{Message: "request body must contain exactly one JSON value"}
		}
		return err
	}
	return nil
}

func (h *AgentHandler) createAgent(w http.ResponseWriter, r *http.Request) {
	body, err := readStrictAgentBody(w, r)
	if err != nil {
		writeError(w, r, err)
		return
	}
	if err := decodeStrictTrailingBytes(body); err != nil {
		var tooLarge *RequestTooLargeError
		if errors.As(err, &tooLarge) {
			writeError(w, r, tooLarge)
			return
		}
		var vErr *agent.ValidationError
		if errors.As(err, &vErr) {
			writeError(w, r, vErr)
			return
		}
		writeError(w, r, &ValidationError{Message: "invalid request body"})
		return
	}

	request, err := agent.DecodeCreateAgentRequest(body)
	if err != nil {
		writeError(w, r, err)
		return
	}

	ws, err := requestWorkspace(r.Context())
	if err != nil {
		writeError(w, r, err)
		return
	}
	result, err := h.service.Create(r.Context(), ws, request)
	if err != nil {
		writeError(w, r, err)
		return
	}

	WriteJSON(w, r, http.StatusOK, result)
}

func (h *AgentHandler) getAgent(w http.ResponseWriter, r *http.Request) {
	agentID := chi.URLParam(r, "agent_id")
	version, hasVersion, err := parseAgentGetVersion(r)
	if err != nil {
		writeError(w, r, err)
		return
	}

	ws, err := requestWorkspace(r.Context())
	if err != nil {
		writeError(w, r, err)
		return
	}
	var result *agent.Agent
	if hasVersion {
		result, err = h.service.GetVersion(r.Context(), ws, agentID, version)
	} else {
		result, err = h.service.Get(r.Context(), ws, agentID)
	}
	if err != nil {
		writeError(w, r, err)
		return
	}

	if !authorizeReadResource(w, r, ws, "agent", result.ID) {
		return
	}
	WriteJSON(w, r, http.StatusOK, result)
}

func (h *AgentHandler) listAgents(w http.ResponseWriter, r *http.Request) {
	options, err := parseAgentListOptions(r)
	if err != nil {
		writeError(w, r, err)
		return
	}

	ws, err := requestWorkspace(r.Context())
	if err != nil {
		writeError(w, r, err)
		return
	}
	result, err := h.service.List(r.Context(), ws, options)
	if err != nil {
		writeError(w, r, err)
		return
	}

	WriteJSON(w, r, http.StatusOK, result)
}

func (h *AgentHandler) updateAgent(w http.ResponseWriter, r *http.Request) {
	agentID := chi.URLParam(r, "agent_id")

	body, err := readStrictAgentBody(w, r)
	if err != nil {
		writeError(w, r, err)
		return
	}
	if err := decodeStrictTrailingBytes(body); err != nil {
		var tooLarge *RequestTooLargeError
		if errors.As(err, &tooLarge) {
			writeError(w, r, tooLarge)
			return
		}
		var vErr *agent.ValidationError
		if errors.As(err, &vErr) {
			writeError(w, r, vErr)
			return
		}
		writeError(w, r, &ValidationError{Message: "invalid request body"})
		return
	}

	var patch agent.AgentPatch
	if err := json.Unmarshal(body, &patch); err != nil {
		var vErr *agent.ValidationError
		if errors.As(err, &vErr) {
			writeError(w, r, vErr)
			return
		}
		writeError(w, r, &ValidationError{Message: "invalid request body"})
		return
	}
	if err := patch.Prevalidate(); err != nil {
		writeError(w, r, err)
		return
	}

	ws, err := requestWorkspace(r.Context())
	if err != nil {
		writeError(w, r, err)
		return
	}
	result, err := h.service.UpdatePatch(r.Context(), ws, agentID, patch)
	if err != nil {
		writeError(w, r, err)
		return
	}

	WriteJSON(w, r, http.StatusOK, result)
}

func (h *AgentHandler) archiveAgent(w http.ResponseWriter, r *http.Request) {
	ws, err := requestWorkspace(r.Context())
	if err != nil {
		writeError(w, r, err)
		return
	}
	result, err := h.service.Archive(r.Context(), ws, chi.URLParam(r, "agent_id"))
	if err != nil {
		writeError(w, r, err)
		return
	}
	WriteJSON(w, r, http.StatusOK, result)
}

func (h *AgentHandler) listAgentVersions(w http.ResponseWriter, r *http.Request) {
	options, err := parseAgentVersionListOptions(r)
	if err != nil {
		writeError(w, r, err)
		return
	}
	ws, err := requestWorkspace(r.Context())
	if err != nil {
		writeError(w, r, err)
		return
	}
	result, err := h.service.ListVersions(r.Context(), ws, chi.URLParam(r, "agent_id"), options)
	if err != nil {
		writeError(w, r, err)
		return
	}
	if !authorizeReadResource(w, r, ws, "agent", chi.URLParam(r, "agent_id")) {
		return
	}
	WriteJSON(w, r, http.StatusOK, result)
}

func parseAgentGetVersion(r *http.Request) (int, bool, error) {
	values, err := singleQueryValues(r)
	if err != nil {
		return 0, false, err
	}
	rawValues, ok := values["version"]
	if !ok {
		return 0, false, nil
	}
	version, err := strconv.ParseInt(rawValues[0], 10, 32)
	if err != nil || version <= 0 {
		return 0, false, &agent.ValidationError{Message: "version must be an integer from 1 to 2147483647"}
	}
	return int(version), true, nil
}

func parseAgentListOptions(r *http.Request) (agent.ListOptions, error) {
	values, err := singleQueryValues(r)
	if err != nil {
		return agent.ListOptions{}, err
	}
	options := agent.ListOptions{Limit: 20}
	if rawValues, ok := values["limit"]; ok {
		limit, err := strconv.Atoi(rawValues[0])
		if err != nil || limit <= 0 {
			return agent.ListOptions{}, &agent.ValidationError{Message: "limit must be a positive integer"}
		}
		if limit > 100 {
			limit = 100
		}
		options.Limit = limit
	}
	if rawValues, ok := values["page"]; ok {
		options.Page = rawValues[0]
	}
	if rawValues, ok := values["include_archived"]; ok {
		switch rawValues[0] {
		case "true":
			options.IncludeArchived = true
		case "false":
			options.IncludeArchived = false
		default:
			return agent.ListOptions{}, &agent.ValidationError{Message: "include_archived must be true or false"}
		}
	}
	if rawValues, ok := values["created_at[gte]"]; ok {
		parsed, err := time.Parse(time.RFC3339, rawValues[0])
		if err != nil {
			return agent.ListOptions{}, &agent.ValidationError{Message: "created_at[gte] must be an RFC3339 timestamp"}
		}
		parsed = parsed.UTC()
		options.CreatedAtGTE = &parsed
	}
	if rawValues, ok := values["created_at[lte]"]; ok {
		parsed, err := time.Parse(time.RFC3339, rawValues[0])
		if err != nil {
			return agent.ListOptions{}, &agent.ValidationError{Message: "created_at[lte] must be an RFC3339 timestamp"}
		}
		parsed = parsed.UTC()
		options.CreatedAtLTE = &parsed
	}
	return options, nil
}

func parseAgentVersionListOptions(r *http.Request) (agent.ListVersionsOptions, error) {
	values, err := singleQueryValues(r)
	if err != nil {
		return agent.ListVersionsOptions{}, err
	}
	options := agent.ListVersionsOptions{Limit: 20}
	if rawValues, ok := values["limit"]; ok {
		limit, err := strconv.Atoi(rawValues[0])
		if err != nil || limit <= 0 {
			return agent.ListVersionsOptions{}, &agent.ValidationError{Message: "limit must be a positive integer"}
		}
		if limit > 100 {
			limit = 100
		}
		options.Limit = limit
	}
	if rawValues, ok := values["page"]; ok {
		options.Page = rawValues[0]
	}
	return options, nil
}
