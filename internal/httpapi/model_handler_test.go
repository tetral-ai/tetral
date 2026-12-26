package httpapi_test

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/tetral-ai/tetral/integration/enginetest"
)

type modelListResponse struct {
	Data     []map[string]any `json:"data"`
	NextPage *string          `json:"next_page"`
}

var modelLineup = []string{
	"openai/gpt-6.2-astra",
	"openai/gpt-6.2-sol",
	"openai/gpt-6-luna",
	"anthropic/claude-opus-5-5",
	"anthropic/claude-fable-5-2",
	"anthropic/claude-sonnet-5-5",
	"anthropic/claude-haiku-5-5",
	"deepseek/deepseek-flash",
	"moonshotai/kimi-k3.1-pro",
	"moonshotai/kimi-k3.2-flash",
	"zai/glm-5.4",
	"stepfun/step-5",
	"minimax/minimax-m4",
}

func modelAnswer(t *testing.T, router http.Handler, path string, invalid bool) *httptest.ResponseRecorder {
	t.Helper()
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, path, nil)
	setAuthHeader(request)
	if invalid {
		request = enginetest.InvalidRequest(request)
	}
	router.ServeHTTP(recorder, request)
	return recorder
}

func requestModelPage(t *testing.T, router http.Handler, path string) modelListResponse {
	t.Helper()
	recorder := modelAnswer(t, router, path, false)
	if recorder.Code != http.StatusOK {
		t.Fatalf("%s status = %d; want 200 body=%s", path, recorder.Code, recorder.Body.String())
	}
	var raw map[string]json.RawMessage
	var response modelListResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &raw); err != nil {
		t.Fatalf("%s decode response: %v", path, err)
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("%s decode response: %v", path, err)
	}
	if len(raw) != 2 || raw["data"] == nil || raw["next_page"] == nil {
		t.Fatalf("%s answered %s; want data and next_page alone", path, recorder.Body.String())
	}
	return response
}

func TestModelsListServesTheWholeLineupInItsOrderOnOnePage(t *testing.T) {
	t.Parallel()
	router := newTestRouter(t)
	page := requestModelPage(t, router, "/v1/models")
	if page.NextPage != nil || len(page.Data) != len(modelLineup) {
		t.Fatalf("the default page holds %d models and next_page %v; want all %d and null", len(page.Data), page.NextPage, len(modelLineup))
	}
	lines := map[string]any{"anthropic/claude-opus-5-5": "opus", "anthropic/claude-fable-5-2": "fable", "anthropic/claude-sonnet-5-5": "sonnet", "anthropic/claude-haiku-5-5": "haiku"}
	fields := []string{"created_at", "deprecated_at", "display_name", "effort", "id", "lifecycle", "line", "max_input_tokens", "max_tokens", "retires_at", "type"}
	for i, id := range modelLineup {
		model := page.Data[i]
		names := make([]string, 0, len(model))
		for name := range model {
			names = append(names, name)
		}
		slices.Sort(names)
		if !slices.Equal(names, fields) {
			t.Fatalf("model[%d] has the fields %v; want %v", i, names, fields)
		}
		if model["id"] != id || model["type"] != "model" || model["display_name"] == "" || model["created_at"] == "" || model["lifecycle"] != "active" ||
			model["deprecated_at"] != nil || model["retires_at"] != nil || model["line"] != lines[id] || model["max_tokens"].(float64) <= 0 || model["max_input_tokens"].(float64) <= 0 {
			t.Fatalf("model[%d] = %v; want the active model %s of line %v with its limits and no dates", i, model, id, lines[id])
		}
	}
}

func TestModelsListWalksTheLineupWithNoGapAndNoRepeatAtEveryPageSize(t *testing.T) {
	t.Parallel()
	router := newTestRouter(t)
	for limit := 1; limit <= len(modelLineup)+1; limit++ {
		var walked []string
		path := "/v1/models?limit=" + strconv.Itoa(limit)
		for pages := 0; ; pages++ {
			if pages > len(modelLineup) {
				t.Fatalf("limit %d: the walk did not end", limit)
			}
			page := requestModelPage(t, router, path)
			for _, model := range page.Data {
				walked = append(walked, model["id"].(string))
			}
			if page.NextPage == nil {
				break
			}
			if len(page.Data) != limit {
				t.Fatalf("limit %d: a page before the last holds %d models", limit, len(page.Data))
			}
			path = "/v1/models?limit=" + strconv.Itoa(limit) + "&page=" + url.QueryEscape(*page.NextPage)
		}
		if !slices.Equal(walked, modelLineup) {
			t.Fatalf("limit %d walked %v; want %v", limit, walked, modelLineup)
		}
	}
	if page := requestModelPage(t, router, "/v1/models?limit=1000"); len(page.Data) != len(modelLineup) || page.NextPage != nil {
		t.Fatalf("a limit above 100 gave %d models and next_page %v; want the whole lineup", len(page.Data), page.NextPage)
	}
}

func TestModelsListRefusesAPageItDidNotGiveAndTheOldPagingNames(t *testing.T) {
	t.Parallel()
	router := newTestRouter(t)
	first := requestModelPage(t, router, "/v1/models?limit=3")
	unknown := base64.RawURLEncoding.EncodeToString([]byte("model:openai/gpt-0"))
	for path, message := range map[string]string{
		"/v1/models?page=":                                                "",
		"/v1/models?page=not-a-page":                                      "invalid page cursor",
		"/v1/models?page=" + unknown:                                      "invalid page cursor",
		"/v1/models?page=" + url.QueryEscape("openai/gpt-6-luna"):         "invalid page cursor",
		"/v1/models?page=" + *first.NextPage + "&page=" + *first.NextPage: "",
		"/v1/models?after_id=openai%2Fgpt-6.2-astra":                      "unknown query parameter after_id",
		"/v1/models?before_id=openai%2Fgpt-6.2-astra":                     "unknown query parameter before_id",
		"/v1/models?beta=true":                                            "unknown query parameter beta",
		"/v1/models?limit=0":                                              "limit must be a positive integer",
		"/v1/models?limit=-1":                                             "limit must be a positive integer",
		"/v1/models?limit=two":                                            "limit must be a positive integer",
		"/v1/models?limit=2&limit=3":                                      "",
		"/v1/models/moonshotai/kimi-k3.1-pro?beta=true":                   "unknown query parameter beta",
	} {
		if path == "/v1/models?page=" {
			if page := requestModelPage(t, router, path); len(page.Data) != len(modelLineup) {
				t.Errorf("an empty page gave %d models; want the first page", len(page.Data))
			}
			continue
		}
		recorder := modelAnswer(t, router, path, true)
		var answer struct {
			Error struct{ Type, Message string }
		}
		_ = json.Unmarshal(recorder.Body.Bytes(), &answer)
		if recorder.Code != http.StatusBadRequest || answer.Error.Type != "invalid_request_error" || !strings.Contains(answer.Error.Message, message) {
			t.Errorf("GET %s = %d %s; want 400 invalid_request_error with %q", path, recorder.Code, recorder.Body.String(), message)
		}
	}
}

func TestAModelReadByItsIDIsTheModelOfTheList(t *testing.T) {
	t.Parallel()
	router := newTestRouter(t)
	for _, listed := range requestModelPage(t, router, "/v1/models").Data {
		recorder := modelAnswer(t, router, "/v1/models/"+listed["id"].(string), false)
		var read map[string]any
		if err := json.Unmarshal(recorder.Body.Bytes(), &read); err != nil || recorder.Code != http.StatusOK {
			t.Fatalf("GET the model %v = %d %s", listed["id"], recorder.Code, recorder.Body.String())
		}
		if !reflect.DeepEqual(read, listed) {
			t.Errorf("the model read is %v; the list gave %v", read, listed)
		}
	}
}

func TestModelsRetrieveTakesTheRestOfThePathAsTheID(t *testing.T) {
	t.Parallel()
	router := newTestRouter(t)
	for _, row := range []struct {
		path, id string
		status   int
	}{
		{"/v1/models/moonshotai/kimi-k3.1-pro", "moonshotai/kimi-k3.1-pro", http.StatusOK},
		{"/v1/models/kimi-k3.1-pro", "kimi-k3.1-pro", http.StatusNotFound},
		{"/v1/models/moonshotai/kimi-k3.1-pro/extra", "moonshotai/kimi-k3.1-pro/extra", http.StatusNotFound},
		{"/v1/models/moonshotai%2Fkimi-k3", "moonshotai%2Fkimi-k3", http.StatusNotFound},
	} {
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodGet, row.path, nil)
		setAuthHeader(request)
		router.ServeHTTP(recorder, request)
		var answer struct {
			ID    string `json:"id"`
			Error struct {
				Type, Message string
			} `json:"error"`
		}
		if err := json.Unmarshal(recorder.Body.Bytes(), &answer); err != nil {
			t.Fatalf("%s: decode %s: %v", row.path, recorder.Body.String(), err)
		}
		ok := recorder.Code == row.status && answer.ID == row.id
		if row.status == http.StatusNotFound {
			ok = recorder.Code == row.status && answer.Error.Type == "not_found_error" && answer.Error.Message == "model "+row.id+" not found"
		}
		if !ok {
			t.Errorf("GET %s = %d %s; want %d for the ID %q", row.path, recorder.Code, recorder.Body.String(), row.status, row.id)
		}
	}
}
