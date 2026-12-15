package integration

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"reflect"
	"slices"
	"testing"
)

const (
	operatorKeyHeader = "X-Tetral-Operator-Key"
	workspaceHeader   = "X-Tetral-Workspace-Id"
)

func (c *engineChain) withOperatorKey() string {
	c.t.Helper()
	random := make([]byte, 32)
	if _, err := rand.Read(random); err != nil {
		c.t.Fatal(err)
	}
	key := hex.EncodeToString(random)
	c.env = append(c.env, "TETRAL_OPERATOR_API_KEY="+key)
	return key
}

func asOperator(key, workspace string) http.Header {
	header := http.Header{operatorKeyHeader: {key}}
	if workspace != "" {
		header.Set(workspaceHeader, workspace)
	}
	return header
}

func (c *engineChain) listedWorkspaces(header http.Header) map[string]string {
	c.t.Helper()
	names := map[string]string{}
	for page := ""; ; {
		target := "/v1/workspaces?limit=1"
		if page != "" {
			target += "&page=" + page
		}
		listed := objectOf(c.t, "list the workspaces", c.call(http.MethodGet, target, header, nil), http.StatusOK)
		items, _ := listed["data"].([]any)
		if len(items) > 1 {
			c.t.Fatalf("a page of one workspace lists %d", len(items))
		}
		for _, item := range items {
			ws := item.(map[string]any)
			id, _ := ws["id"].(string)
			names[id], _ = ws["name"].(string)
		}
		page, _ = listed["next_page"].(string)
		if page == "" {
			return names
		}
	}
}

func TestTheOperatorKeyKeepsTheWorkspacesActsInTheOneItsHeaderNamesAndIssuesItsFirstKeyWhichWorksThereAloneUntilDeleted(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.init()
	operatorKey := c.withOperatorKey()
	first := c.createWorkspace("first")
	c.start()
	operator := asOperator(operatorKey, "")

	created := objectOf(t, "create a workspace", c.call(http.MethodPost, "/v1/workspaces", operator, map[string]any{"name": "  the target  "}), http.StatusOK)
	target, _ := created["id"].(string)
	if created["type"] != "workspace" || created["name"] != "the target" || target == "" || target == "first" {
		t.Fatalf("the created workspace is %v; want a new workspace named %q", created, "the target")
	}
	if names := c.listedWorkspaces(operator); !reflect.DeepEqual(names, map[string]string{"first": "first", target: "the target"}) {
		t.Fatalf("the operator lists the workspaces %v; want first and the target", names)
	}
	renamed := objectOf(t, "rename the workspace", c.call(http.MethodPost, "/v1/workspaces/"+target, operator, map[string]any{"name": "renamed"}), http.StatusOK)
	if renamed["id"] != target || renamed["name"] != "renamed" || renamed["created_at"] != created["created_at"] {
		t.Fatalf("the renamed workspace is %v; want %s named renamed, created when it was", renamed, target)
	}
	if names := c.listedWorkspaces(operator); names[target] != "renamed" || len(names) != 2 {
		t.Fatalf("after the rename the operator lists the workspaces %v", names)
	}
	if got := refusal(t, c.call(http.MethodPost, "/v1/workspaces/wrkspc_unknown", operator, map[string]any{"name": "nobody"})); got != "404 not_found_error" {
		t.Fatalf("renaming an unknown workspace = %s; want 404 not_found_error", got)
	}

	inTarget := asOperator(operatorKey, target)
	if ids := idsOf(t, "the target's keys before the first", c.call(http.MethodGet, "/v1/api_keys", inTarget, nil)); len(ids) != 0 {
		t.Fatalf("the new workspace holds the keys %v; want none", ids)
	}
	agent, _ := objectOf(t, "create an Agent in the target", c.call(http.MethodPost, "/v1/agents", inTarget, map[string]any{"name": "operated", "model": anthropicModel}), http.StatusOK)["id"].(string)
	session, _ := objectOf(t, "create a Session in the target", c.call(http.MethodPost, "/v1/sessions", inTarget, map[string]any{"agent": agent, "vault_ids": []any{}}), http.StatusOK)["id"].(string)
	var sessionWorkspace string
	if err := c.admin.QueryRow(`SELECT workspace_id FROM sessions WHERE id = $1`, session).Scan(&sessionWorkspace); err != nil {
		t.Fatal(err)
	}
	if sessionWorkspace != target {
		t.Fatalf("the operator's Session belongs to %s; want %s", sessionWorkspace, target)
	}

	drive, _ := objectOf(t, "create a drive in the target", c.call(http.MethodPost, "/v1/drives", inTarget, map[string]any{}), http.StatusCreated)["id"].(string)
	written := objectOf(t, "write a file as the operator", c.callFormAs("/v1/drives/"+drive+"/files", inTarget, map[string]string{"path": "notes/a.txt"}, map[string][]byte{"file": []byte("the operator's words")}), http.StatusCreated)
	version, _ := written["version_id"].(string)
	read := objectOf(t, "read the operator's version", c.call(http.MethodGet, "/v1/drives/"+drive+"/versions/"+version, inTarget, nil), http.StatusOK)
	if want := map[string]any{"type": "service_account_actor", "service_account_id": "operator"}; !reflect.DeepEqual(read["writer"], want) {
		t.Fatalf("the operator's version was written by %v; want %v", read["writer"], want)
	}

	issued := objectOf(t, "issue the target's first key", c.call(http.MethodPost, "/v1/api_keys", inTarget, map[string]any{"name": "the first key"}), http.StatusOK)
	keyID, _ := issued["id"].(string)
	issuedKey, _ := issued["api_key"].(string)
	if keyID == "" || issuedKey == "" || issued["workspace_id"] != target || issued["name"] != "the first key" {
		t.Fatalf("the issued key's answer holds the fields id %v, workspace_id %v, name %v and an api_key %t; want a key of %s", issued["id"], issued["workspace_id"], issued["name"], issuedKey != "", target)
	}
	rows, err := c.admin.Query(`SELECT id, authority_kind, key_digest FROM api_keys WHERE workspace_id = $1`, target)
	if err != nil {
		t.Fatal(err)
	}
	var stored []string
	for rows.Next() {
		var id, kind string
		var digest []byte
		if err := rows.Scan(&id, &kind, &digest); err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256([]byte(issuedKey))
		stored = append(stored, id+" "+kind+" "+map[bool]string{true: "digest of the issued key", false: "another digest"}[bytes.Equal(digest, sum[:])])
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		t.Fatal(err)
	}
	if want := []string{keyID + " independent_key digest of the issued key"}; !slices.Equal(stored, want) {
		t.Fatalf("the target stores the keys %q; want %q", stored, want)
	}
	if holding := c.homeFilesHolding(issuedKey); len(holding) != 0 {
		t.Fatalf("the issued key is written in %q", holding)
	}
	if holding := c.homeFilesHolding(operatorKey); len(holding) != 0 {
		t.Fatalf("the operator key is written in %q", holding)
	}

	for who, header := range map[string]http.Header{"the operator": inTarget, "the issued key": apiKey(issuedKey)} {
		if ids := idsOf(t, who+" lists the target's keys", c.call(http.MethodGet, "/v1/api_keys", header, nil)); !slices.Equal(ids, []any{keyID}) {
			t.Fatalf("%s lists the target's keys %v; want %s", who, ids, keyID)
		}
	}
	if ids := idsOf(t, "the issued key lists the Agents", c.call(http.MethodGet, "/v1/agents", apiKey(issuedKey), nil)); !slices.Equal(ids, []any{agent}) {
		t.Fatalf("the issued key lists the Agents %v; want the target's %s", ids, agent)
	}
	objectOf(t, "the issued key reads the operator's Session", c.call(http.MethodGet, "/v1/sessions/"+session, apiKey(issuedKey), nil), http.StatusOK)
	elsewhere := apiKey(issuedKey)
	elsewhere.Set(workspaceHeader, "first")
	if got := refusal(t, c.call(http.MethodGet, "/v1/agents", elsewhere, nil)); got != "403 permission_error" {
		t.Fatalf("the issued key naming the first workspace = %s; want 403 permission_error", got)
	}
	if ids := idsOf(t, "the first workspace's own Agents", c.call(http.MethodGet, "/v1/agents", apiKey(first), nil)); len(ids) != 0 {
		t.Fatalf("the first workspace lists the Agents %v; want none of the target's", ids)
	}

	if deleted := c.call(http.MethodDelete, "/v1/api_keys/"+keyID, inTarget, nil); deleted.status != http.StatusNoContent {
		t.Fatalf("delete the issued key = %d %s", deleted.status, deleted.body)
	}
	if got := refusal(t, c.call(http.MethodGet, "/v1/agents", apiKey(issuedKey), nil)); got != "401 authentication_error" {
		t.Fatalf("the deleted key = %s; want 401 authentication_error", got)
	}
	if ids := idsOf(t, "the target's keys after the delete", c.call(http.MethodGet, "/v1/api_keys", inTarget, nil)); len(ids) != 0 {
		t.Fatalf("after the delete the target lists the keys %v; want none", ids)
	}

	for _, refused := range []struct {
		what, method, path string
		header             http.Header
		body               any
		want               string
	}{
		{"a tenant key listing the workspaces", http.MethodGet, "/v1/workspaces", apiKey(first), nil, "403 permission_error"},
		{"a tenant key creating a workspace", http.MethodPost, "/v1/workspaces", apiKey(first), map[string]any{"name": "by a tenant"}, "403 permission_error"},
		{"a tenant key renaming a workspace", http.MethodPost, "/v1/workspaces/first", apiKey(first), map[string]any{"name": "by a tenant"}, "403 permission_error"},
		{"the operator without a workspace header", http.MethodGet, "/v1/agents", operator, nil, "400 invalid_request_error"},
		{"the operator naming an unknown workspace", http.MethodGet, "/v1/agents", asOperator(operatorKey, "wrkspc_unknown"), nil, "404 not_found_error"},
		{"a wrong operator key", http.MethodGet, "/v1/workspaces", asOperator(operatorKey[1:]+"0", ""), nil, "401 authentication_error"},
	} {
		if got := refusal(t, c.call(refused.method, refused.path, refused.header, refused.body)); got != refused.want {
			t.Fatalf("%s = %s; want %s", refused.what, got, refused.want)
		}
	}
	for _, limit := range []string{"limit=0", "limit=-1", "limit=101", "limit=ten", "limit=1.5", "limit=", "limit=1&limit=2"} {
		if got := refusal(t, c.callMeantToBeRefused(http.MethodGet, "/v1/workspaces?"+limit, operator, nil)); got != "400 invalid_request_error" {
			t.Fatalf("the workspaces listed with %s = %s; want 400 invalid_request_error", limit, got)
		}
	}
	if ids := idsOf(t, "the workspaces listed with the largest limit", c.call(http.MethodGet, "/v1/workspaces?limit=100", operator, nil)); len(ids) != 2 {
		t.Fatalf("the workspaces listed with limit=100 = %v; want the two workspaces", ids)
	}
	if names := c.listedWorkspaces(operator); !reflect.DeepEqual(names, map[string]string{"first": "first", target: "renamed"}) {
		t.Fatalf("after the refused calls the operator lists the workspaces %v; want first and renamed", names)
	}
}

func TestWithoutAnOperatorKeyTheOperatorHeaderIsRefusedAndTheWorkspacesAreClosed(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.init()
	first := c.createWorkspace("first")
	c.start()
	guessed := asOperator("an operator key nobody configured, long enough", "")
	inFirst := asOperator("an operator key nobody configured, long enough", "first")
	for _, refused := range []struct {
		what, method, path string
		header             http.Header
		body               any
		want               string
	}{
		{"an operator header listing the workspaces", http.MethodGet, "/v1/workspaces", guessed, nil, "401 authentication_error"},
		{"an operator header creating a workspace", http.MethodPost, "/v1/workspaces", guessed, map[string]any{"name": "unwanted"}, "401 authentication_error"},
		{"an operator header naming a workspace", http.MethodGet, "/v1/agents", inFirst, nil, "401 authentication_error"},
		{"a tenant key listing the workspaces", http.MethodGet, "/v1/workspaces", apiKey(first), nil, "403 permission_error"},
		{"a tenant key renaming its workspace", http.MethodPost, "/v1/workspaces/first", apiKey(first), map[string]any{"name": "unwanted"}, "403 permission_error"},
	} {
		if got := refusal(t, c.call(refused.method, refused.path, refused.header, refused.body)); got != refused.want {
			t.Fatalf("%s = %s; want %s", refused.what, got, refused.want)
		}
	}
	var workspaces int
	if err := c.admin.QueryRow(`SELECT count(*) FROM workspaces`).Scan(&workspaces); err != nil {
		t.Fatal(err)
	}
	if workspaces != 1 {
		t.Fatalf("the Engine holds %d workspaces; want the first alone", workspaces)
	}
}
