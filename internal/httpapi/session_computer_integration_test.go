package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/session"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/workload"
	"github.com/tetral-ai/tetral/internal/workspace"
)

type computerObject struct {
	ID                string          `json:"id"`
	Kind              string          `json:"kind"`
	Isolation         string          `json:"isolation"`
	InstanceID        *string         `json:"instance_id"`
	CurrentInstanceID *string         `json:"current_instance_id"`
	WorkingDirectory  string          `json:"working_directory"`
	CWD               *string         `json:"cwd"`
	Networking        json.RawMessage `json:"networking"`
	AssociationState  string          `json:"association_state"`
	ExecutionState    string          `json:"execution_state"`
	ConnectionID      *string         `json:"connection_id"`
	BindingID         *string         `json:"binding_id"`
	Error             json.RawMessage `json:"error"`
}

type computerSession struct {
	ID        string           `json:"id"`
	Computers []computerObject `json:"computers"`
}

func (e *sessionIntegrationEnv) requestWithKey(method, path, key, body string) *httptest.ResponseRecorder {
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(method, path, strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	if key != "" {
		request.Header.Set("Idempotency-Key", key)
	}
	setAuthHeader(request)
	e.router.ServeHTTP(recorder, request)
	return recorder
}

func (e *sessionIntegrationEnv) exec(t *testing.T, query string, args ...any) {
	t.Helper()
	if _, err := e.admin.ExecContext(context.Background(), query, args...); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
}

func (e *sessionIntegrationEnv) computerRows(t *testing.T) int {
	t.Helper()
	return countSessionIntegrationRows(t, e.admin, `SELECT count(*) FROM computers WHERE workspace_id = $1`, workspace.DefaultID)
}

func seedComputerInstances(t *testing.T, env *sessionIntegrationEnv) {
	t.Helper()
	env.exec(t, `INSERT INTO instances (workspace_id,id,kind,isolation,name,registration_state) VALUES ('default','inst_mac','persistent','sandboxed','mac','active'),
		('default','inst_mini','persistent','sandboxed','mini','active'),
		('default','inst_box','persistent','permissive','box','active')`)
	env.exec(t, `INSERT INTO instances (workspace_id,id,kind,isolation,registration_state,computer_id,session_id) VALUES ('default','inst_ephemeral','ephemeral','permissive','active','comp_elsewhere','sesn_elsewhere')`)
	env.exec(t, `INSERT INTO instances (workspace_id,id,kind,isolation,name,registration_state,deregistered_at) VALUES ('default','inst_gone','persistent','sandboxed','gone','deregistered',clock_timestamp())`)
}

func errorBody(t *testing.T, recorder *httptest.ResponseRecorder) (string, string, bool) {
	t.Helper()
	var response struct {
		Error map[string]any `json:"error"`
	}
	decodeSessionIntegrationJSON(t, recorder, &response)
	_, hasCode := response.Error["code"]
	errorType, _ := response.Error["type"].(string)
	message, _ := response.Error["message"].(string)
	return errorType, message, hasCode
}

func TestSessionComputerAddRules(t *testing.T) {
	t.Parallel()
	env := newSessionIntegrationEnv(t)
	seedComputerInstances(t, env)
	created := env.createSession(t, `{"agent":"agent_http_session","vault_ids":[]}`)
	route := "/v1/sessions/" + created.ID + "/computers"
	if status := env.requestWithKey(http.MethodPost, route, "attach-mac", `{"instance_id":"inst_mac","working_directory":"/Users/me/shop"}`).Code; status != http.StatusCreated {
		t.Fatalf("first persistent computer = %d; want 201", status)
	}
	before := env.computerRows(t)

	withinTheFile := map[string]bool{"r5": true, "r6": true, "r7": true, "r8": true}
	for _, row := range []struct {
		name, key, body string
		status          int
		errorType       string
		message         string
	}{
		{"a type member", "r1", `{"type":"ephemeral","working_directory":"/w"}`, 400, "invalid_request_error", "computer entry"},
		{"unknown instance", "r5", `{"instance_id":"inst_missing","working_directory":"/w"}`, 404, "not_found_error", ""},
		{"ephemeral instance", "r6", `{"instance_id":"inst_ephemeral","working_directory":"/w"}`, 409, "instance_not_attachable_error", ""},
		{"deregistered instance", "r7", `{"instance_id":"inst_gone","working_directory":"/w"}`, 409, "instance_not_attachable_error", ""},
		{"instance already attached", "r8", `{"instance_id":"inst_mac","working_directory":"/Users/me/other"}`, 409, "computer_already_attached_error", ""},
		{"relative working_directory", "r9", `{"working_directory":"workspace"}`, 400, "invalid_request_error", "working_directory"},
		{"working_directory with U+0000", "r10", `{"working_directory":"/w\u0000x"}`, 400, "invalid_request_error", "working_directory"},
		{"persistent computer without working_directory", "r11", `{"instance_id":"inst_mini"}`, 400, "invalid_request_error", "working_directory"},
		{"networking on a computer of a permissive instance", "r12", `{"instance_id":"inst_box","working_directory":"/w","networking":{"type":"blocked"}}`, 400, "invalid_request_error", "networking"},
		{"other networking on an ephemeral computer", "r14", `{"networking":{"type":"cidr_allow_list"}}`, 400, "invalid_request_error", "networking"},
		{"other networking on a persistent computer", "r13", `{"instance_id":"inst_mini","working_directory":"/w","networking":{"type":"cidr_allow_list"}}`, 400, "invalid_request_error", "networking"},
		{"drive_exclude without drive_id", "r16", `{"drive_exclude":[{"drive_id":"","paths":["a"]}]}`, 400, "invalid_request_error", "drive_id"},
		{"drive_exclude path outside the rules", "r17", `{"drive_exclude":[{"drive_id":"drive_a","paths":["../up"]}]}`, 400, "invalid_request_error", `"../up"`},
		{"missing Idempotency-Key", "", `{}`, 400, "invalid_request_error", "Idempotency-Key"},
		{"body over 1 MiB", "r18", `{"working_directory":"/` + strings.Repeat("a", 1<<20) + `"}`, 413, "request_too_large", ""},
	} {
		send := env.outside()
		if withinTheFile[row.key] {
			send = env
		}
		recorder := send.requestWithKey(http.MethodPost, route, row.key, row.body)
		errorType, message, hasCode := errorBody(t, recorder)
		if recorder.Code != row.status || errorType != row.errorType || hasCode || !strings.Contains(message, row.message) {
			t.Errorf("%s = %d %s; want %d %s naming %q and no code", row.name, recorder.Code, recorder.Body.String(), row.status, row.errorType, row.message)
		}
	}
	if after := env.computerRows(t); after != before {
		t.Fatalf("computer rows = %d after refused entries; want %d", after, before)
	}

	blocked := env.requestWithKey(http.MethodPost, route, "attach-mini", `{"instance_id":"inst_mini","working_directory":"/w","networking":{"type":"blocked"}}`)
	assertHTTPStatus(t, blocked, http.StatusCreated)
	var mini computerObject
	decodeSessionIntegrationJSON(t, blocked, &mini)
	if mini.Kind != "persistent" || mini.Isolation != "sandboxed" || string(mini.Networking) != `{"type":"blocked"}` {
		t.Fatalf("persistent computer with blocked networking = %s; want kind persistent, sandboxed and that networking", blocked.Body.String())
	}
	before++
	permissive := env.requestWithKey(http.MethodPost, route, "attach-box", `{"instance_id":"inst_box","working_directory":"/srv/app"}`)
	assertHTTPStatus(t, permissive, http.StatusCreated)
	var box computerObject
	decodeSessionIntegrationJSON(t, permissive, &box)
	if box.Kind != "persistent" || box.Isolation != "permissive" || string(box.Networking) != "null" {
		t.Fatalf("computer of a permissive instance = %s; want kind persistent, permissive and null networking", permissive.Body.String())
	}
	before++
	sealed := env.requestWithKey(http.MethodPost, route, "add-sealed", `{"working_directory":"/srv","networking":{"type":"blocked"}}`)
	assertHTTPStatus(t, sealed, http.StatusCreated)
	var sealedEphemeral computerObject
	decodeSessionIntegrationJSON(t, sealed, &sealedEphemeral)
	if sealedEphemeral.Kind != "ephemeral" || sealedEphemeral.Isolation != "permissive" || string(sealedEphemeral.Networking) != `{"type":"blocked"}` || sealedEphemeral.WorkingDirectory != "/srv" {
		t.Fatalf("ephemeral computer with blocked networking = %s; want kind ephemeral, permissive, that networking and /srv", sealed.Body.String())
	}
	before++
	nulls := env.requestWithKey(http.MethodPost, route, "add-ephemeral-nulls", `{"instance_id":null,"networking":null}`)
	assertHTTPStatus(t, nulls, http.StatusCreated)
	var nullEphemeral computerObject
	decodeSessionIntegrationJSON(t, nulls, &nullEphemeral)
	if nullEphemeral.Kind != "ephemeral" || nullEphemeral.InstanceID != nil || string(nullEphemeral.Networking) != `{"type":"unrestricted"}` || nullEphemeral.WorkingDirectory != "/workspace" {
		t.Fatalf("ephemeral entry with null instance_id and networking = %s; want an ephemeral computer at /workspace with unrestricted networking as if both were absent", nulls.Body.String())
	}
	before++

	const body = `{"drive_exclude":[{"drive_id":"drive_unbound","paths":["datasets/"]}]}`
	first := env.requestWithKey(http.MethodPost, route, "add-ephemeral", body)
	assertHTTPStatus(t, first, http.StatusCreated)
	var added computerObject
	decodeSessionIntegrationJSON(t, first, &added)
	if added.AssociationState != "attached" || added.ExecutionState != "waiting" || added.CWD != nil || added.ConnectionID != nil || added.BindingID != nil ||
		string(added.Error) != "null" || added.WorkingDirectory != "/workspace" || added.Kind != "ephemeral" || added.Isolation != "permissive" || added.InstanceID != nil || string(added.Networking) != `{"type":"unrestricted"}` {
		t.Fatalf("new computer = %s; want an ephemeral computer, permissive, attached, waiting, at /workspace, with no instance, unrestricted networking and null cwd, connection, binding and error", first.Body.String())
	}
	replay := env.requestWithKey(http.MethodPost, route, "add-ephemeral", body)
	var replayed computerObject
	decodeSessionIntegrationJSON(t, replay, &replayed)
	if replay.Code != http.StatusCreated || replayed.ID != added.ID || env.computerRows(t) != before+1 {
		t.Fatalf("replay = %d %s with %d rows; want 201 %s and one new row", replay.Code, replay.Body.String(), env.computerRows(t), added.ID)
	}
	changed := env.requestWithKey(http.MethodPost, route, "add-ephemeral", `{}`)
	if errorType, _, _ := errorBody(t, changed); changed.Code != http.StatusConflict || errorType != "idempotency_conflict_error" {
		t.Fatalf("changed replay = %d %s; want 409 idempotency_conflict_error", changed.Code, changed.Body.String())
	}
	read := env.request(http.MethodGet, route+"/"+added.ID, "")
	if read.Code != http.StatusOK || !strings.Contains(read.Body.String(), `"id":"`+added.ID+`"`) {
		t.Fatalf("computer read = %d %s", read.Code, read.Body.String())
	}
	assertHTTPStatus(t, env.request(http.MethodGet, route+"/comp_missing", ""), http.StatusNotFound)

	for i := 0; i < 2; i++ {
		other := env.createSession(t, `{"agent":"agent_http_session","vault_ids":[]}`)
		recorder := env.requestWithKey(http.MethodPost, "/v1/sessions/"+other.ID+"/computers", "attach-mac", `{"instance_id":"inst_mac","working_directory":"/Users/me/shop"}`)
		assertHTTPStatus(t, recorder, http.StatusCreated)
	}
	if count := instanceComputerCount(t, env, "inst_mac"); count != 3 {
		t.Fatalf("inst_mac computer_count = %d; want 3", count)
	}
}

func instanceComputerCount(t *testing.T, env *sessionIntegrationEnv, instanceID string) int {
	t.Helper()
	var count int
	client := dbconnect.NewClientForTesting(env.admin)
	if err := client.WithWorkspaceReadOnlyTx(context.Background(), string(workspace.DefaultID), "test.instance_read", func(tx *dbconnect.Tx) error {
		value, err := instance.ReadInstance(context.Background(), tx, workspace.DefaultID, instanceID)
		if err != nil {
			return err
		}
		now, err := instance.Now(context.Background(), tx)
		if err != nil {
			return err
		}
		object, err := instance.ReadObject(context.Background(), tx, workspace.DefaultID, value, "", now)
		count = object.ComputerCount
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return count
}

func TestSessionCreationComputers(t *testing.T) {
	t.Parallel()
	env := newSessionIntegrationEnv(t)
	seedComputerInstances(t, env)
	twice := env.request(http.MethodPost, "/v1/sessions", `{"agent":"agent_http_session","vault_ids":[],"computers":[{},
		{"instance_id":"inst_mac","working_directory":"/a"},{"instance_id":"inst_mac","working_directory":"/b"}]}`)
	if errorType, _, _ := errorBody(t, twice); twice.Code != http.StatusConflict || errorType != "computer_already_attached_error" {
		t.Errorf("one instance in two entries = %d %s; want 409 computer_already_attached_error", twice.Code, twice.Body.String())
	}
	invalidLast := env.outside().request(http.MethodPost, "/v1/sessions", `{"agent":"agent_http_session","vault_ids":[],"computers":[{},
		{"instance_id":"inst_mac","working_directory":"/a"},{"networking":{"type":"cidr_allow_list"}}]}`)
	if errorType, _, _ := errorBody(t, invalidLast); invalidLast.Code != http.StatusBadRequest || errorType != "invalid_request_error" {
		t.Errorf("valid entries followed by an invalid one = %d %s; want 400 invalid_request_error", invalidLast.Code, invalidLast.Body.String())
	}
	withoutDirectory := env.outside().request(http.MethodPost, "/v1/sessions", `{"agent":"agent_http_session","vault_ids":[],"computers":[{"instance_id":"inst_mini"}]}`)
	if errorType, message, _ := errorBody(t, withoutDirectory); withoutDirectory.Code != http.StatusBadRequest || errorType != "invalid_request_error" || !strings.Contains(message, "working_directory") {
		t.Errorf("persistent entry without a working directory = %d %s; want 400 invalid_request_error naming working_directory", withoutDirectory.Code, withoutDirectory.Body.String())
	}
	if rows := countSessionIntegrationRows(t, env.admin, `SELECT count(*) FROM sessions WHERE workspace_id = $1`, workspace.DefaultID); rows != 0 || env.computerRows(t) != 0 {
		t.Fatalf("refused creations left %d Sessions and %d computers", rows, env.computerRows(t))
	}

	requests := func(sessionID string) int {
		var count int
		if err := env.admin.QueryRowContext(t.Context(), `SELECT count(*) FROM computer_requests WHERE session_id = $1`, sessionID).Scan(&count); err != nil {
			t.Fatal(err)
		}
		return count
	}
	for _, row := range []struct{ name, body string }{
		{"no computers", `{"agent":"agent_http_session","vault_ids":[]}`},
		{"null computers", `{"agent":"agent_http_session","vault_ids":[],"computers":null}`},
	} {
		created := env.createSession(t, row.body)
		var read computerSession
		decodeSessionIntegrationJSON(t, env.request(http.MethodGet, "/v1/sessions/"+created.ID, ""), &read)
		if len(read.Computers) != 1 || read.Computers[0].Kind != "ephemeral" || read.Computers[0].AssociationState != "attached" || read.Computers[0].ExecutionState != "waiting" ||
			read.Computers[0].InstanceID != nil || read.Computers[0].CurrentInstanceID != nil || read.Computers[0].WorkingDirectory != "/workspace" ||
			string(read.Computers[0].Networking) != `{"type":"unrestricted"}` || requests(created.ID) != 0 {
			t.Fatalf("%s: Session = %+v with %d requests; want one waiting ephemeral computer at /workspace without instance, with unrestricted networking, and no request", row.name, read, requests(created.ID))
		}
	}

	const noComputers = `{"agent":"agent_http_session","vault_ids":[],"computers":[]}`
	rowsBefore := env.computerRows(t)
	creation := env.requestWithKey(http.MethodPost, "/v1/sessions", "none-key", noComputers)
	var none, noneRead computerSession
	decodeSessionIntegrationJSON(t, creation, &none)
	decodeSessionIntegrationJSON(t, env.request(http.MethodGet, "/v1/sessions/"+none.ID, ""), &noneRead)
	if creation.Code != http.StatusOK || none.Computers == nil || len(none.Computers) != 0 || noneRead.Computers == nil || len(noneRead.Computers) != 0 ||
		env.computerRows(t) != rowsBefore || requests(none.ID) != 0 {
		t.Fatalf("an empty computer list: created %s, read %+v, %d new computer rows and %d requests; want a Session whose computers are an empty array, no row and no request",
			creation.Body.String(), noneRead, env.computerRows(t)-rowsBefore, requests(none.ID))
	}
	sessionsBefore := countSessionIntegrationRows(t, env.admin, `SELECT count(*) FROM sessions WHERE workspace_id = $1`, workspace.DefaultID)
	var repeated computerSession
	sameAgain := env.requestWithKey(http.MethodPost, "/v1/sessions", "none-key", noComputers)
	decodeSessionIntegrationJSON(t, sameAgain, &repeated)
	if sameAgain.Code != http.StatusOK || repeated.ID != none.ID || len(repeated.Computers) != 0 {
		t.Fatalf("the same creation under its key again = %d %s; want the Session %s with no computer", sameAgain.Code, sameAgain.Body.String(), none.ID)
	}
	for form, body := range map[string]string{
		"no computers member": `{"agent":"agent_http_session","vault_ids":[]}`,
		"null computers":      `{"agent":"agent_http_session","vault_ids":[],"computers":null}`,
		"one computer":        `{"agent":"agent_http_session","vault_ids":[],"computers":[{}]}`,
	} {
		other := env.requestWithKey(http.MethodPost, "/v1/sessions", "none-key", body)
		if errorType, _, _ := errorBody(t, other); other.Code != http.StatusConflict || errorType != "idempotency_conflict_error" {
			t.Errorf("the key of the creation with an empty computer list, sent with %s = %d %s; want 409 idempotency_conflict_error", form, other.Code, other.Body.String())
		}
	}
	if sessions := countSessionIntegrationRows(t, env.admin, `SELECT count(*) FROM sessions WHERE workspace_id = $1`, workspace.DefaultID); sessions != sessionsBefore || env.computerRows(t) != rowsBefore {
		t.Fatalf("the replay and the refused forms left %d new Sessions and %d new computers", sessions-sessionsBefore, env.computerRows(t)-rowsBefore)
	}
	firstAdded := env.requestWithKey(http.MethodPost, "/v1/sessions/"+none.ID+"/computers", "none-add", `{}`)
	decodeSessionIntegrationJSON(t, env.request(http.MethodGet, "/v1/sessions/"+none.ID, ""), &noneRead)
	if firstAdded.Code != http.StatusCreated || len(noneRead.Computers) != 1 || noneRead.Computers[0].Kind != "ephemeral" || noneRead.Computers[0].ExecutionState != "waiting" || env.computerRows(t) != rowsBefore+1 {
		t.Fatalf("a computer firstAdded to the Session created with none = %d %s, read %+v; want 201 and one waiting ephemeral computer", firstAdded.Code, firstAdded.Body.String(), noneRead.Computers)
	}

	nullEphemeral := env.createSession(t, `{"agent":"agent_http_session","vault_ids":[],"computers":[{"instance_id":null,"networking":null}]}`)
	var nullSession computerSession
	decodeSessionIntegrationJSON(t, env.request(http.MethodGet, "/v1/sessions/"+nullEphemeral.ID, ""), &nullSession)
	if len(nullSession.Computers) != 1 || nullSession.Computers[0].Kind != "ephemeral" || nullSession.Computers[0].InstanceID != nil ||
		string(nullSession.Computers[0].Networking) != `{"type":"unrestricted"}` || nullSession.Computers[0].WorkingDirectory != "/workspace" {
		t.Fatalf("ephemeral entry with null instance_id and networking gave %+v; want one ephemeral computer at /workspace as if both were absent", nullSession.Computers)
	}

	three := env.createSession(t, `{"agent":"agent_http_session","vault_ids":[],"computers":[{},{"working_directory":"/srv"},{}]}`)
	var threeSession computerSession
	decodeSessionIntegrationJSON(t, env.request(http.MethodGet, "/v1/sessions/"+three.ID, ""), &threeSession)
	if ids := computerIDs(threeSession.Computers); len(ids) != 3 || ids[0] == ids[1] || ids[1] == ids[2] || ids[0] == ids[2] ||
		threeSession.Computers[1].WorkingDirectory != "/srv" || requests(three.ID) != 0 {
		t.Fatalf("three ephemeral entries gave %+v with %d requests; want three distinct ephemeral computers in entry order and no request", threeSession.Computers, requests(three.ID))
	}

	userOnly := env.createSession(t, `{"agent":"agent_http_session","vault_ids":[],"computers":[{"instance_id":"inst_mini","working_directory":"/Users/me/shop"}]}`)
	var userSession computerSession
	decodeSessionIntegrationJSON(t, env.request(http.MethodGet, "/v1/sessions/"+userOnly.ID, ""), &userSession)
	if len(userSession.Computers) != 1 || userSession.Computers[0].Kind != "persistent" || userSession.Computers[0].AssociationState != "attached" ||
		userSession.Computers[0].ExecutionState != "waiting" || string(userSession.Computers[0].Networking) != `{"type":"blocked"}` || requests(userOnly.ID) != 0 {
		t.Fatalf("persistent-only Session = %+v with %d requests; want one waiting persistent computer with blocked networking and no request", userSession, requests(userOnly.ID))
	}
	addedUser := env.requestWithKey(http.MethodPost, "/v1/sessions/"+userOnly.ID+"/computers", "add-user", `{"instance_id":"inst_mac","working_directory":"/w"}`)
	assertHTTPStatus(t, addedUser, http.StatusCreated)
	var addedUserObject, addedUserRead computerObject
	decodeSessionIntegrationJSON(t, addedUser, &addedUserObject)
	decodeSessionIntegrationJSON(t, env.request(http.MethodGet, "/v1/sessions/"+userOnly.ID+"/computers/"+addedUserObject.ID, ""), &addedUserRead)
	for _, object := range []computerObject{addedUserObject, addedUserRead} {
		if object.Kind != "persistent" || object.AssociationState != "attached" || object.ExecutionState != "waiting" || string(object.Networking) != `{"type":"blocked"}` {
			t.Fatalf("added persistent computer = %+v; want an attached, waiting persistent computer with blocked networking", object)
		}
	}
	if count := requests(userOnly.ID); count != 0 {
		t.Fatalf("adding a persistent computer issued %d requests; want none", count)
	}

	one := env.createSession(t, `{"agent":"agent_http_session","vault_ids":[]}`)
	var oneSession computerSession
	decodeSessionIntegrationJSON(t, env.request(http.MethodGet, "/v1/sessions/"+one.ID, ""), &oneSession)
	later := oneSession.Computers[0]
	env.exec(t, `UPDATE computers SET execution_state='failed',error_code='cwd_not_found',error_message='the working directory does not exist' WHERE id=$1`, later.ID)
	var failed computerObject
	decodeSessionIntegrationJSON(t, env.request(http.MethodGet, "/v1/sessions/"+one.ID+"/computers/"+later.ID, ""), &failed)
	if failed.ExecutionState != "failed" || string(failed.Error) != `{"code":"cwd_not_found","message":"the working directory does not exist"}` {
		t.Fatalf("failed computer = %s %s; want failed with its error", failed.ExecutionState, failed.Error)
	}

	const body = `{"agent":"agent_http_session","vault_ids":[],"computers":[{},{"instance_id":"inst_mac","working_directory":"/Users/me/shop"}]}`
	first := env.requestWithKey(http.MethodPost, "/v1/sessions", "create-two", body)
	assertHTTPStatus(t, first, http.StatusOK)
	var created computerSession
	decodeSessionIntegrationJSON(t, first, &created)
	if len(created.Computers) != 2 || created.Computers[0].Kind != "ephemeral" || created.Computers[1].Kind != "persistent" {
		t.Fatalf("created Session = %s; want the ephemeral computer, then the persistent computer", first.Body.String())
	}
	ids := []string{created.Computers[0].ID, created.Computers[1].ID}
	machineMessages := func() int {
		var count int
		if err := env.admin.QueryRowContext(t.Context(), `SELECT count(*) FROM session_machine_messages WHERE session_id = $1`, created.ID).Scan(&count); err != nil {
			t.Fatal(err)
		}
		return count
	}
	if count := machineMessages(); count != 0 {
		t.Fatalf("Session creations wrote %d machine messages; want none", count)
	}
	var replayed computerSession
	decodeSessionIntegrationJSON(t, env.requestWithKey(http.MethodPost, "/v1/sessions", "create-two", body), &replayed)
	if replayed.ID != created.ID || len(replayed.Computers) != 2 || replayed.Computers[0].ID != ids[0] || replayed.Computers[1].ID != ids[1] {
		t.Fatalf("creation replay = %+v; want Session %s with computers %v", replayed, created.ID, ids)
	}
	added := env.requestWithKey(http.MethodPost, "/v1/sessions/"+created.ID+"/computers", "add-third", `{}`)
	assertHTTPStatus(t, added, http.StatusCreated)
	var third computerObject
	decodeSessionIntegrationJSON(t, added, &third)
	if count := machineMessages(); count != 1 {
		t.Fatalf("an addition wrote %d machine messages; want one", count)
	}
	want := append(ids, third.ID)
	var retrieved computerSession
	decodeSessionIntegrationJSON(t, env.request(http.MethodGet, "/v1/sessions/"+created.ID, ""), &retrieved)
	var listed struct {
		Data []computerSession `json:"data"`
	}
	decodeSessionIntegrationJSON(t, env.request(http.MethodGet, "/v1/sessions", ""), &listed)
	listedIndex := slices.IndexFunc(listed.Data, func(item computerSession) bool { return item.ID == created.ID })
	if listedIndex < 0 || !slices.Equal(computerIDs(retrieved.Computers), want) || !slices.Equal(computerIDs(listed.Data[listedIndex].Computers), want) {
		t.Fatalf("retrieved %v and listed computers; want %v in addition order", computerIDs(retrieved.Computers), want)
	}
}

func computerIDs(computers []computerObject) []string {
	ids := make([]string, len(computers))
	for i, object := range computers {
		ids[i] = object.ID
	}
	return ids
}

func TestSessionCreationPreparesAnOnlinePersistentComputer(t *testing.T) {
	if os.Getenv(storagetest.EnvTestDatabaseURL) == "" {
		t.Skip(storagetest.EnvTestDatabaseURL + " is not set")
	}
	_, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	runtimeDB := storagetest.OpenRuntimeRoleDBWithTracer(t, admin, nil)
	env := newSessionIntegrationEnvOn(t, runtimeDB, admin)
	seedComputerInstances(t, env)
	owner := dbconnect.NewClientForTesting(admin)
	ctx := context.Background()
	inTx := func(fn func(*dbconnect.Tx) error) {
		t.Helper()
		if err := owner.WithWorkspaceTx(ctx, string(workspace.DefaultID), "test.online_instance", fn); err != nil {
			t.Fatal(err)
		}
	}
	var connectionID string
	inTx(func(tx *dbconnect.Tx) error {
		now, err := instance.Now(ctx, tx)
		if err != nil {
			return err
		}
		credential, _, err := instance.IssueCredential(ctx, tx, workspace.DefaultID, "inst_mac", instance.CredentialActive, now, now.Add(time.Hour))
		if err != nil {
			return err
		}
		connection, err := instance.CreateConnection(ctx, tx, workspace.DefaultID, instance.NewConnection{ID: instance.NewConnectionID(), InstanceID: "inst_mac",
			CredentialID: credential.ID, HubReplica: "computer-hub-0", ConnectedAt: now, LeaseExpiresAt: now.Add(45 * time.Second)})
		if err != nil {
			return err
		}
		connectionID = connection.ID
		return instance.AcceptReady(ctx, tx, workspace.DefaultID, connection, instance.ReadyAcceptance{MessageID: "ready_1", AcceptedAt: now,
			LeaseExpiresAt: now.Add(45 * time.Second), ValidForMS: 45000, OS: "macos", Arch: "aarch64", CLIVersion: "1.0.0", Capabilities: json.RawMessage(`{"session_preparation":true,"drives":{"mount":false}}`)})
	})

	var logs bytes.Buffer
	t.Cleanup(workload.InstallTelemetry(workload.NewTelemetry(workload.TelemetryOptions{Service: "entry", Logger: workload.NewLogger(&logs, "entry", "test", "unit")})))
	phaseStarts := func() []map[string]any {
		var result []map[string]any
		decoder := json.NewDecoder(strings.NewReader(logs.String()))
		for decoder.More() {
			var record map[string]any
			if err := decoder.Decode(&record); err != nil {
				t.Fatal(err)
			}
			if record["cold_start.kind"] == "session_computer" {
				result = append(result, record)
			}
		}
		return result
	}

	response := env.request(http.MethodPost, "/v1/sessions", `{"agent":"agent_http_session","vault_ids":[],"computers":[{},{"instance_id":"inst_mac","working_directory":"/Users/me/shop","drive_exclude":[{"drive_id":"drive_team","paths":["datasets/","tmp/cache/"]}]}]}`)
	assertHTTPStatus(t, response, http.StatusOK)
	var created computerSession
	decodeSessionIntegrationJSON(t, response, &created)
	prepares := func() []string {
		rows, err := admin.QueryContext(ctx, `SELECT envelope FROM connection_instructions WHERE connection_id=$1 AND type='session.prepare' ORDER BY issue_seq`, connectionID)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = rows.Close() }()
		var envelopes []string
		for rows.Next() {
			var envelope string
			if err := rows.Scan(&envelope); err != nil {
				t.Fatal(err)
			}
			envelopes = append(envelopes, envelope)
		}
		return envelopes
	}
	var user computerObject
	for _, candidate := range created.Computers {
		if candidate.Kind == "persistent" {
			user = candidate
		}
	}
	envelopes := prepares()
	var envelope struct {
		MessageID string `json:"message_id"`
		Payload   struct {
			SessionID    string                  `json:"session_id"`
			BindingID    string                  `json:"binding_id"`
			Cwd          string                  `json:"cwd"`
			DriveExclude []computer.DriveExclude `json:"drive_exclude"`
		} `json:"payload"`
	}
	if len(envelopes) != 1 || json.Unmarshal([]byte(envelopes[0]), &envelope) != nil || envelope.Payload.SessionID != created.ID ||
		envelope.Payload.Cwd != "/Users/me/shop" || user.ExecutionState != "preparing" || user.BindingID == nil || *user.BindingID != envelope.Payload.BindingID {
		t.Fatalf("creation stored %v for computer %+v; want one session.prepare of its preparing binding", envelopes, user)
	}
	if want := []computer.DriveExclude{{DriveID: "drive_team", Paths: []string{"datasets/", "tmp/cache/"}}}; !reflect.DeepEqual(envelope.Payload.DriveExclude, want) {
		t.Fatalf("session.prepare drive_exclude = %v; want the computer's %v", envelope.Payload.DriveExclude, want)
	}
	if records := phaseStarts(); len(records) != 1 || records[0]["event"] != "cold_start.phase_started" || records[0]["cold_start.phase"] != "prepare" || records[0]["binding.id"] != envelope.Payload.BindingID {
		t.Fatalf("committed creation phase = %v", records)
	}

	other := env.createSession(t, `{"agent":"agent_http_session","vault_ids":[]}`)
	store := session.NewPostgreSQLSessionStore(dbconnect.NewClientForTesting(runtimeDB))
	refused := errors.New("abort after preparation")
	for _, transaction := range []struct {
		name string
		run  func(func(session.Transaction) error) error
	}{
		{"creation", func(fn func(session.Transaction) error) error {
			return store.WithWorkspaceTx(ctx, workspace.DefaultID, fn)
		}},
		{"addition", func(fn func(session.Transaction) error) error {
			return store.WithRuntimeMutationTx(ctx, workspace.DefaultID, other.ID, fn)
		}},
	} {
		err := transaction.run(func(tx session.Transaction) error {
			_, err := tx.AddComputers(ctx, other.ID, []computer.Checked{{Kind: computer.KindPersistent, Isolation: instance.IsolationSandboxed, InstanceID: "inst_mac", WorkingDirectory: "/tmp/work", Networking: json.RawMessage(`{"type":"unrestricted"}`), DriveExclude: []computer.DriveExclude{}}})
			if err != nil {
				return err
			}
			if len(phaseStarts()) != 1 {
				t.Fatalf("%s phase logged before commit", transaction.name)
			}
			return refused
		})
		if !errors.Is(err, refused) {
			t.Fatal(err)
		}
		if len(phaseStarts()) != 1 || len(prepares()) != 1 {
			t.Fatalf("rolled-back %s preparation was published", transaction.name)
		}
	}
	path := "/v1/sessions/" + other.ID + "/computers"
	body := `{"instance_id":"inst_mac","working_directory":"/tmp/work"}`
	addedResponse := env.requestWithKey(http.MethodPost, path, "add-online-computer", body)
	assertHTTPStatus(t, addedResponse, http.StatusCreated)
	var added computerObject
	decodeSessionIntegrationJSON(t, addedResponse, &added)
	if records := phaseStarts(); added.BindingID == nil || len(records) != 2 ||
		records[1]["event"] != "cold_start.phase_started" || records[1]["cold_start.phase"] != "prepare" ||
		records[1]["binding.id"] != *added.BindingID || records[1]["session.id"] != other.ID ||
		records[1]["computer.id"] != added.ID || records[1]["instance.id"] != "inst_mac" || records[1]["connection.id"] != connectionID {
		t.Fatalf("committed addition phase = %v for %+v", records, added)
	}
	if len(prepares()) != 2 {
		t.Fatal("addition did not commit its instruction")
	}
	replayed := env.requestWithKey(http.MethodPost, path, "add-online-computer", body)
	assertHTTPStatus(t, replayed, http.StatusCreated)
	if replayed.Body.String() != addedResponse.Body.String() || len(phaseStarts()) != 2 || len(prepares()) != 2 {
		t.Fatal("idempotent addition replay changed its response, phase count or instruction count")
	}

}

func TestComputerPrepareSizeLimit(t *testing.T) {
	t.Parallel()
	env := newSessionIntegrationEnv(t)
	paths := make([]string, 66)
	for i := range paths {
		paths[i] = drivePathOf(i, 1000)
	}
	tooLarge := `{"drive_exclude":[{"drive_id":"drive_big","paths":` + string(mustMarshal(t, paths)) + `}]}`
	refused := func(name string, recorder *httptest.ResponseRecorder) {
		t.Helper()
		if errorType, message, _ := errorBody(t, recorder); recorder.Code != http.StatusBadRequest || errorType != "invalid_request_error" ||
			message != "computer session.prepare would exceed the 65536-byte limit" {
			t.Fatalf("%s = %d %s; want 400 invalid_request_error naming the limit", name, recorder.Code, recorder.Body.String())
		}
	}
	refused("creation", env.request(http.MethodPost, "/v1/sessions", `{"agent":"agent_http_session","vault_ids":[],"computers":[`+tooLarge+`]}`))
	if sessions := countSessionIntegrationRows(t, env.admin, `SELECT count(*) FROM sessions WHERE workspace_id = $1`, workspace.DefaultID); sessions != 0 || env.computerRows(t) != 0 {
		t.Fatalf("refused creation left %d Sessions and %d computers", sessions, env.computerRows(t))
	}
	created := env.createSession(t, `{"agent":"agent_http_session","vault_ids":[]}`)
	route := "/v1/sessions/" + created.ID + "/computers"
	refused("addition", env.requestWithKey(http.MethodPost, route, "too-large", tooLarge))
	if env.computerRows(t) != 1 || countSessionIntegrationRows(t, env.admin, `SELECT count(*) FROM connection_instructions WHERE workspace_id = $1`, workspace.DefaultID) != 0 {
		t.Fatal("the refused addition wrote a computer or an instruction")
	}

	exclude := []computer.DriveExclude{{DriveID: "drive_big"}}
	for i := 0; computer.PrepareEnvelopeSize(created.ID, computer.KindEphemeral, "/workspace", exclude, nil) < computer.PrepareEnvelopeLimit-1100; i++ {
		exclude[0].Paths = append(exclude[0].Paths, drivePathOf(i, 1000))
	}
	missing := computer.PrepareEnvelopeLimit - computer.PrepareEnvelopeSize(created.ID, computer.KindEphemeral, "/workspace", exclude, nil)
	exclude[0].Paths = append(exclude[0].Paths, drivePathOf(len(exclude[0].Paths), (missing-3)/2), drivePathOf(len(exclude[0].Paths)+1, missing-3-(missing-3)/2-3))
	if size := computer.PrepareEnvelopeSize(created.ID, computer.KindEphemeral, "/workspace", exclude, nil); size != computer.PrepareEnvelopeLimit {
		t.Fatalf("built size = %d; want exactly the limit", size)
	}
	exact := `{"drive_exclude":` + string(mustMarshal(t, exclude)) + `}`
	assertHTTPStatus(t, env.requestWithKey(http.MethodPost, route, "exact", exact), http.StatusCreated)
}

func drivePathOf(i, n int) string {
	path := []byte(fmt.Sprintf("p%05d", i) + strings.Repeat("a", n-6))
	for at := 250; at < n-1; at += 251 {
		path[at] = '/'
	}
	return string(path)
}

func mustMarshal(t *testing.T, value any) []byte {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestRemovingEveryComputerLeavesTheSessionWithoutOne(t *testing.T) {
	t.Parallel()
	env := newSessionIntegrationEnv(t)
	seedComputerInstances(t, env)
	created := env.createSession(t, `{"agent":"agent_http_session","vault_ids":[],"computers":[{},{"instance_id":"inst_mac","working_directory":"/w"}]}`)
	attached := func() []computerObject {
		var read computerSession
		decodeSessionIntegrationJSON(t, env.request(http.MethodGet, "/v1/sessions/"+created.ID, ""), &read)
		return read.Computers
	}
	computers := attached()
	if len(computers) != 2 || computers[0].Kind != "ephemeral" || computers[1].Kind != "persistent" {
		t.Fatalf("created computers = %+v; want the ephemeral computer, then the persistent computer", computers)
	}
	for i, removed := range computers {
		recorder := env.request(http.MethodDelete, "/v1/sessions/"+created.ID+"/computers/"+removed.ID, "")
		if recorder.Code != http.StatusNoContent && recorder.Code != http.StatusAccepted {
			t.Fatalf("removal of the %s computer = %d %s; want it accepted", removed.Kind, recorder.Code, recorder.Body.String())
		}
		if left := attached(); len(left) != len(computers)-1-i {
			t.Fatalf("after removing the %s computer the Session has %+v; want %d computers", removed.Kind, left, len(computers)-1-i)
		}
	}
	var requests, rows int
	if err := env.admin.QueryRowContext(t.Context(), `SELECT (SELECT count(*) FROM computer_requests WHERE session_id=$1), (SELECT count(*) FROM computers WHERE session_id=$1)`, created.ID).Scan(&requests, &rows); err != nil {
		t.Fatal(err)
	}
	if requests != 0 || rows != 2 {
		t.Fatalf("the Session has %d requests and %d computer rows; want no request and no replacement computer", requests, rows)
	}
}
