package httpapi_test

import (
	"database/sql"
	"net/http"
	"testing"
)

func TestSDKCompatibilitySessionNullClearsSurviveServiceAndStore(t *testing.T) {
	env := newSessionIntegrationEnv(t)
	created := env.createSession(t, `{
		"agent":"agent_http_session",
		"environment_id":"env_http_session",
		"title":"before",
		"metadata":{"team":"runtime","region":"iad"},
		"vault_ids":[]
	}`)

	recorder := env.request(http.MethodPost, "/v1/sessions/"+created.ID+"?beta=true", `{"title":null,"metadata":null}`)
	assertHTTPStatus(t, recorder, http.StatusOK)
	var updated sessionIntegrationSessionResponse
	decodeSessionIntegrationJSON(t, recorder, &updated)
	if updated.Title != nil || len(updated.Metadata) != 0 {
		t.Fatalf("updated title/metadata = %v/%#v; want cleared", updated.Title, updated.Metadata)
	}

	var title sql.NullString
	var metadataJSON string
	if err := env.admin.QueryRow(`SELECT title, metadata_json FROM sessions WHERE id = $1`, created.ID).Scan(&title, &metadataJSON); err != nil {
		t.Fatalf("read stored session: %v", err)
	}
	if title.Valid || metadataJSON != `{}` {
		t.Fatalf("stored title/metadata = %+v/%s; want NULL/{}", title, metadataJSON)
	}
}
