package httpapi

import (
	"encoding/base64"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/go-chi/chi/v5"

	"github.com/tetral-ai/tetral/internal/agent"
)

type modelCatalogEntry struct {
	ID             string
	DisplayName    string
	Line           string
	CreatedAt      string
	MaxTokens      int
	MaxInputTokens int
}

const modelCatalogSize = 13

func currentModelCatalog() [modelCatalogSize]modelCatalogEntry {
	return [modelCatalogSize]modelCatalogEntry{
		{ID: "openai/gpt-6.2-astra", DisplayName: "GPT-6.2 Astra", CreatedAt: "2026-11-17T00:00:00Z", MaxTokens: 128000, MaxInputTokens: 1050000},
		{ID: "openai/gpt-6.2-sol", DisplayName: "GPT-6.2 Sol", CreatedAt: "2026-11-17T00:00:00Z", MaxTokens: 128000, MaxInputTokens: 1050000},
		{ID: "openai/gpt-6-luna", DisplayName: "GPT-6 Luna", CreatedAt: "2026-09-22T00:00:00Z", MaxTokens: 128000, MaxInputTokens: 1050000},
		{ID: "anthropic/claude-opus-5-5", DisplayName: "Claude Opus 5.5", Line: "opus", CreatedAt: "2026-09-22T00:00:00Z", MaxTokens: 128000, MaxInputTokens: 1000000},
		{ID: "anthropic/claude-fable-5-2", DisplayName: "Claude Fable 5.2", Line: "fable", CreatedAt: "2026-11-09T00:00:00Z", MaxTokens: 128000, MaxInputTokens: 1000000},
		{ID: "anthropic/claude-sonnet-5-5", DisplayName: "Claude Sonnet 5.5", Line: "sonnet", CreatedAt: "2026-09-28T00:00:00Z", MaxTokens: 128000, MaxInputTokens: 1000000},
		{ID: "anthropic/claude-haiku-5-5", DisplayName: "Claude Haiku 5.5", Line: "haiku", CreatedAt: "2026-10-07T00:00:00Z", MaxTokens: 128000, MaxInputTokens: 1000000},
		{ID: "deepseek/deepseek-flash", DisplayName: "DeepSeek V4.1 Flash", CreatedAt: "2026-10-17T00:00:00Z", MaxTokens: 384000, MaxInputTokens: 1000000},
		{ID: "moonshotai/kimi-k3.1-pro", DisplayName: "Kimi K3.1 Pro", CreatedAt: "2026-10-23T00:00:00Z", MaxTokens: 131072, MaxInputTokens: 1048576},
		{ID: "moonshotai/kimi-k3.2-flash", DisplayName: "Kimi K3.2 Flash", CreatedAt: "2026-12-21T00:00:00Z", MaxTokens: 131072, MaxInputTokens: 1048576},
		{ID: "zai/glm-5.4", DisplayName: "GLM-5.4", CreatedAt: "2026-11-23T00:00:00Z", MaxTokens: 128000, MaxInputTokens: 1000000},
		{ID: "stepfun/step-5", DisplayName: "Step 5", CreatedAt: "2026-12-18T00:00:00Z", MaxTokens: 65536, MaxInputTokens: 1000000},
		{ID: "minimax/minimax-m4", DisplayName: "MiniMax M4", CreatedAt: "2026-12-03T00:00:00Z", MaxTokens: 262144, MaxInputTokens: 1000000},
	}
}

type modelInfoResponse struct {
	ID             string                   `json:"id"`
	Type           string                   `json:"type"`
	DisplayName    string                   `json:"display_name"`
	CreatedAt      string                   `json:"created_at"`
	MaxTokens      int                      `json:"max_tokens"`
	MaxInputTokens *int                     `json:"max_input_tokens"`
	Lifecycle      string                   `json:"lifecycle"`
	DeprecatedAt   *string                  `json:"deprecated_at"`
	RetiresAt      *string                  `json:"retires_at"`
	Line           *string                  `json:"line"`
	Effort         modelEffortResponse      `json:"effort"`
	Endpoints      *[]modelEndpointResponse `json:"endpoints,omitempty"`
}

type modelEffortResponse struct {
	Levels        []agent.Effort `json:"levels"`
	Default       *agent.Effort  `json:"default"`
	DefaultPolicy string         `json:"default_policy"`
}

type modelEndpointResponse struct {
	ID            string        `json:"id"`
	Label         string        `json:"label"`
	Default       bool          `json:"default"`
	DefaultEffort *agent.Effort `json:"default_effort"`
}

type modelListPage struct {
	Data     []modelInfoResponse `json:"data"`
	NextPage *string             `json:"next_page"`
}

const (
	modelPageDefaultLimit = 20
	modelPageMaxLimit     = 100
	modelPagePrefix       = "model:"
)

func listModels(w http.ResponseWriter, r *http.Request) {
	catalog := currentModelCatalog()
	query, err := singleQueryValues(r)
	if err != nil {
		writeError(w, r, err)
		return
	}
	limit, err := parseModelLimit(query)
	if err != nil {
		writeError(w, r, err)
		return
	}
	endpoints, err := included(r, "endpoints")
	if err != nil {
		writeError(w, r, err)
		return
	}
	start, err := modelPageStart(catalog[:], query.Get("page"))
	if err != nil {
		writeError(w, r, err)
		return
	}
	if _, err := requestWorkspace(r.Context()); err != nil {
		writeError(w, r, err)
		return
	}
	end := min(start+limit, len(catalog))
	page := modelListPage{Data: make([]modelInfoResponse, 0, end-start)}
	for _, entry := range catalog[start:end] {
		row := modelResponse(entry)
		if endpoints {
			listed := []modelEndpointResponse{}
			for _, endpoint := range agent.PublicEndpoints(entry.ID) {
				listed = append(listed, modelEndpointResponse{ID: endpoint.ID, Label: endpoint.Label, Default: endpoint.Default, DefaultEffort: endpoint.DefaultEffort})
			}
			row.Endpoints = &listed
		}
		page.Data = append(page.Data, row)
	}
	if end < len(catalog) {
		next := base64.RawURLEncoding.EncodeToString([]byte(modelPagePrefix + catalog[end-1].ID))
		page.NextPage = &next
	}
	WriteJSON(w, r, http.StatusOK, page)
}

func retrieveModel(w http.ResponseWriter, r *http.Request) {
	catalog := currentModelCatalog()
	id := chi.URLParam(r, "*")
	ws, err := requestWorkspace(r.Context())
	if err != nil {
		writeError(w, r, err)
		return
	}
	for _, entry := range catalog {
		if entry.ID == id {
			if !authorizeReadResource(w, r, ws, "model", entry.ID) {
				return
			}
			WriteJSON(w, r, http.StatusOK, modelResponse(entry))
			return
		}
	}
	writeError(w, r, &NotFoundError{Message: "model " + id + " not found"})
}

func modelResponse(entry modelCatalogEntry) modelInfoResponse {
	maxInputTokens := entry.MaxInputTokens
	response := modelInfoResponse{
		ID:             entry.ID,
		Type:           "model",
		DisplayName:    entry.DisplayName,
		CreatedAt:      entry.CreatedAt,
		MaxTokens:      entry.MaxTokens,
		MaxInputTokens: &maxInputTokens,
		Lifecycle:      "active",
		Effort:         modelEffort(entry.ID),
	}
	if entry.Line != "" {
		response.Line = &entry.Line
	}
	return response
}

func modelEffort(modelID string) modelEffortResponse {
	response := modelEffortResponse{Levels: []agent.Effort{}, DefaultPolicy: "endpoint"}
	for _, level := range agent.EffortLevels(modelID) {
		response.Levels = append(response.Levels, agent.Effort{Type: level})
	}
	if level, ok := agent.EngineDefaultEffort(modelID); ok {
		response.Default, response.DefaultPolicy = &agent.Effort{Type: level}, "engine"
	}
	return response
}

func parseModelLimit(values url.Values) (int, error) {
	rawValues, ok := values["limit"]
	if !ok {
		return modelPageDefaultLimit, nil
	}
	parsed, err := strconv.Atoi(rawValues[0])
	if err != nil || parsed <= 0 {
		return 0, &ValidationError{Message: "limit must be a positive integer"}
	}
	return min(parsed, modelPageMaxLimit), nil
}

func modelPageStart(catalog []modelCatalogEntry, page string) (int, error) {
	if page == "" {
		return 0, nil
	}
	decoded, err := base64.RawURLEncoding.DecodeString(page)
	after, marked := strings.CutPrefix(string(decoded), modelPagePrefix)
	if err == nil && marked {
		for index, entry := range catalog {
			if entry.ID == after {
				return index + 1, nil
			}
		}
	}
	return 0, &ValidationError{Message: "invalid page cursor"}
}
