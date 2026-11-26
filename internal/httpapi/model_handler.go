package httpapi

import (
	"net/http"
	"net/url"
	"strconv"

	"github.com/go-chi/chi/v5"
)

type modelCatalogEntry struct {
	ID             string
	DisplayName    string
	Line           string
	CreatedAt      string
	MaxTokens      int
	MaxInputTokens int
}

const modelCatalogSize = 10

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
		{ID: "zai/glm-5.3", DisplayName: "GLM-5.3", CreatedAt: "2026-08-18T00:00:00Z", MaxTokens: 128000, MaxInputTokens: 1000000},
	}
}

type modelInfoResponse struct {
	ID                    string    `json:"id"`
	Type                  string    `json:"type"`
	DisplayName           string    `json:"display_name"`
	CreatedAt             string    `json:"created_at"`
	MaxTokens             int       `json:"max_tokens"`
	MaxInputTokens        *int      `json:"max_input_tokens"`
	Capabilities          any       `json:"capabilities"`
	Lifecycle             string    `json:"lifecycle"`
	DeprecatedAt          *string   `json:"deprecated_at"`
	RetiresAt             *string   `json:"retires_at"`
	Line                  *string   `json:"line"`
	AllowedFallbackModels *[]string `json:"allowed_fallback_models,omitempty"`
}

type modelListPage struct {
	Data    []modelInfoResponse `json:"data"`
	HasMore bool                `json:"has_more"`
	FirstID *string             `json:"first_id"`
	LastID  *string             `json:"last_id"`
}

func listModels(w http.ResponseWriter, r *http.Request) {
	catalog := currentModelCatalog()
	query, beta, err := parseModelsQuery(r, "limit", "before_id", "after_id")
	if err != nil {
		writeError(w, r, err)
		return
	}
	limit, err := parseModelLimit(query)
	if err != nil {
		writeError(w, r, err)
		return
	}

	if _, err := requestWorkspace(r.Context()); err != nil {
		writeError(w, r, err)
		return
	}
	start, end, hasMore := modelCatalogPageBounds(catalog[:], query, limit)
	data := make([]modelInfoResponse, 0, end-start)
	for _, entry := range catalog[start:end] {
		data = append(data, modelResponse(entry, beta))
	}

	var firstID, lastID *string
	if len(data) > 0 {
		first := data[0].ID
		last := data[len(data)-1].ID
		firstID = &first
		lastID = &last
	}
	WriteJSON(w, r, http.StatusOK, modelListPage{
		Data:    data,
		HasMore: hasMore,
		FirstID: firstID,
		LastID:  lastID,
	})
}

func retrieveModel(w http.ResponseWriter, r *http.Request) {
	catalog := currentModelCatalog()
	_, beta, err := parseModelsQuery(r)
	if err != nil {
		writeError(w, r, err)
		return
	}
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
			WriteJSON(w, r, http.StatusOK, modelResponse(entry, beta))
			return
		}
	}
	writeError(w, r, &NotFoundError{Message: "model " + id + " not found"})
}

func modelResponse(entry modelCatalogEntry, beta bool) modelInfoResponse {
	maxInputTokens := entry.MaxInputTokens
	response := modelInfoResponse{
		ID:             entry.ID,
		Type:           "model",
		DisplayName:    entry.DisplayName,
		CreatedAt:      entry.CreatedAt,
		MaxTokens:      entry.MaxTokens,
		MaxInputTokens: &maxInputTokens,
		Capabilities:   nil,
		Lifecycle:      "active",
	}
	if entry.Line != "" {
		response.Line = &entry.Line
	}
	if beta {
		var none []string
		response.AllowedFallbackModels = &none
	}
	return response
}

func parseModelsQuery(r *http.Request, allowed ...string) (url.Values, bool, error) {
	values, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return nil, false, &ValidationError{Message: "invalid query string"}
	}
	allowedSet := map[string]struct{}{"beta": {}}
	for _, key := range allowed {
		allowedSet[key] = struct{}{}
	}
	for key, rawValues := range values {
		if _, ok := allowedSet[key]; !ok {
			return nil, false, &ValidationError{Message: "unknown query parameter " + key}
		}
		if len(rawValues) != 1 {
			return nil, false, &ValidationError{Message: "duplicate query parameter " + key}
		}
		if rawValues[0] == "" {
			return nil, false, &ValidationError{Message: "empty query parameter " + key}
		}
	}
	beta := false
	if rawValues, ok := values["beta"]; ok {
		if rawValues[0] != "true" {
			return nil, false, &ValidationError{Message: "beta must be true"}
		}
		beta = true
		values.Del("beta")
	}
	return values, beta, nil
}

func parseModelLimit(values url.Values) (int, error) {
	rawValues, ok := values["limit"]
	if !ok {
		return modelCatalogSize, nil
	}
	parsed, err := strconv.Atoi(rawValues[0])
	if err != nil || parsed <= 0 {
		return 0, &ValidationError{Message: "limit must be a positive integer"}
	}
	if parsed > 100 {
		return 100, nil
	}
	return parsed, nil
}

func modelCatalogBounds(catalog []modelCatalogEntry, values url.Values) (int, int) {
	start, end := 0, len(catalog)
	if afterID := values.Get("after_id"); afterID != "" {
		start = len(catalog)
		for index, entry := range catalog {
			if entry.ID == afterID {
				start = index + 1
				break
			}
		}
	}
	if beforeID := values.Get("before_id"); beforeID != "" {
		end = 0
		for index, entry := range catalog {
			if entry.ID == beforeID {
				end = index
				break
			}
		}
	}
	return start, end
}

func modelCatalogPageBounds(catalog []modelCatalogEntry, values url.Values, limit int) (int, int, bool) {
	start, end := modelCatalogBounds(catalog, values)
	if start > end {
		start = end
	}
	if values.Get("before_id") != "" {
		pageStart := end - limit
		if pageStart < start {
			pageStart = start
		}
		return pageStart, end, pageStart > start
	}
	pageEnd := start + limit
	if pageEnd > end {
		pageEnd = end
	}
	return start, pageEnd, pageEnd < end
}
