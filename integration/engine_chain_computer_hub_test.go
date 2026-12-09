package integration

import (
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/protocol"
)

func objectOf(t *testing.T, what string, answer publicAnswer, want int) map[string]any {
	t.Helper()
	if answer.status != want {
		t.Fatalf("%s = %d %s; want %d", what, answer.status, answer.body, want)
	}
	return answer.json(t)
}

func idsOf(t *testing.T, what string, answer publicAnswer) []any {
	t.Helper()
	items, _ := objectOf(t, what, answer, http.StatusOK)["data"].([]any)
	ids := []any{}
	for _, item := range items {
		ids = append(ids, item.(map[string]any)["id"])
	}
	return ids
}

func refusal(t *testing.T, answer publicAnswer) string {
	t.Helper()
	var body struct {
		Error struct {
			Type string `json:"type"`
		} `json:"error"`
	}
	if err := json.Unmarshal(answer.body, &body); err != nil {
		t.Fatalf("the answer %d %s holds no error: %v", answer.status, answer.body, err)
	}
	return fmt.Sprintf("%d %s", answer.status, body.Error.Type)
}

func withIdempotencyKey(key, idempotency string) http.Header {
	header := apiKey(key)
	header.Set("Idempotency-Key", idempotency)
	return header
}

func (m *connectedMachine) resumesUnder(credential, connectionKey string) {
	m.c.t.Helper()
	m.machine.Close()
	m.served.Wait()
	m.machine.CLI.CredentialID, m.machine.CLI.Key = credential, connectionKey
	if err := m.machine.Resume(m.ctx); err != nil {
		m.c.t.Fatalf("the machine's stream, opened again under the credential %s: %v", credential, err)
	}
	m.serves()
}

func (f *followedEvents) awaitOf(kind, id string) map[string]any {
	f.c.t.Helper()
	var found map[string]any
	f.c.eventually(fmt.Sprintf("the stream gave %s of %s", kind, id), 30*time.Second, func() (bool, string) {
		frames := f.seen(kind)
		for _, frame := range frames {
			if frame["id"] == id {
				found = frame
				return true, ""
			}
		}
		return false, fmt.Sprint(frames)
	})
	return found
}

func TestAPersistentInstanceTakesARenewedCredentialOnItsStreamAndALaterUseOfTheOldOneIsRefusedAndShownToItsDeveloper(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t)
	c := v.c
	instances := c.followStream(v.key, "/v1/instances/stream")
	laptop := c.connectMachine(v.key, "laptop")
	connection, original := laptop.machine.ConnectionID, laptop.machine.CLI.CredentialID
	instancePath := "/v1/instances/" + laptop.instance
	credentialsPath := instancePath + "/credentials"
	credentials := func() map[string]string {
		t.Helper()
		listed, _ := objectOf(t, "list the credentials", c.call(http.MethodGet, credentialsPath, apiKey(v.key), nil), http.StatusOK)["data"].([]any)
		states := map[string]string{}
		for _, item := range listed {
			credential := item.(map[string]any)
			states[credential["id"].(string)] = fmt.Sprintf("%s in_use=%v", credential["state"], credential["in_use"])
		}
		return states
	}
	shown := func(instance map[string]any) []any {
		live, _ := instance["connection"].(map[string]any)
		reuse, _ := instance["last_credential_reuse"].(map[string]any)
		return []any{instance["id"], instance["kind"], instance["name"], instance["registration_state"], instance["unused"], live["id"], live["state"], live["credential_id"], reuse["credential_id"]}
	}
	read := func() []any {
		t.Helper()
		return shown(objectOf(t, "read the instance", c.call(http.MethodGet, instancePath, apiKey(v.key), nil), http.StatusOK))
	}

	if got := refusal(t, c.call(http.MethodPost, "/v1/instances", withIdempotencyKey(v.key, "instance-laptop"), map[string]any{"name": "another laptop", "credential": map[string]any{}})); got != "409 idempotency_conflict_error" {
		t.Fatalf("a second instance under the laptop's idempotency key is answered %s; want 409 idempotency_conflict_error", got)
	}
	listed, _ := objectOf(t, "list the instances", c.call(http.MethodGet, "/v1/instances", apiKey(v.key), nil), http.StatusOK)["data"].([]any)
	if len(listed) != 1 || !reflect.DeepEqual(shown(listed[0].(map[string]any)), read()) {
		t.Fatalf("the instances listed are %v; want the laptop as it reads, %v", listed, read())
	}
	if got, want := read(), []any{laptop.instance, "persistent", "laptop", "active", false, connection, "online", original, nil}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the laptop reads as %v; want %v", got, want)
	}
	if got, want := credentials(), map[string]string{original: "active in_use=true"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the laptop's credentials are %v; want %v", got, want)
	}

	created := objectOf(t, "create the Session", c.call(http.MethodPost, "/v1/sessions", apiKey(v.key), map[string]any{
		"agent": v.agent, "vault_ids": []any{},
		"computers": []any{map[string]any{"instance_id": laptop.instance, "working_directory": "/home/dev/project"}},
	}), http.StatusOK)
	session, _ := created["id"].(string)
	computers, _ := created["computers"].([]any)
	if len(computers) != 1 {
		t.Fatalf("the created Session holds computers %v; want the laptop", created["computers"])
	}
	computerPath := "/v1/sessions/" + session + "/computers/" + computers[0].(map[string]any)["id"].(string)
	binding := laptop.preparedFor(session)
	computer := func() []any {
		t.Helper()
		read := objectOf(t, "read the Session's computer", c.call(http.MethodGet, computerPath+"?beta=true", apiKey(v.key), nil), http.StatusOK)
		return []any{read["kind"], read["instance_id"], read["association_state"], read["execution_state"], read["connection_id"], read["binding_id"], read["cwd"]}
	}
	if got, want := computer(), []any{"persistent", laptop.instance, "attached", "ready", connection, binding, "/home/dev/project"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the Session's computer reads as %v; want %v", got, want)
	}
	if got := refusal(t, c.call(http.MethodPost, "/v1/sessions/"+session+"/computers", withIdempotencyKey(v.key, "the laptop again"), map[string]any{
		"instance_id": laptop.instance, "working_directory": "/home/dev/other",
	})); got != "409 computer_already_attached_error" {
		t.Fatalf("the laptop added again to its Session is answered %s; want 409 computer_already_attached_error", got)
	}

	renewal := objectOf(t, "renew the credential on the stream", c.call(http.MethodPost, credentialsPath, withIdempotencyKey(v.key, "renew"), map[string]any{}), http.StatusAccepted)
	renewed, _ := renewal["id"].(string)
	if renewal["state"] != "pending" || renewal["connection_key"] != nil || renewal["instance_id"] != laptop.instance {
		t.Fatalf("the renewal answered %v; want a pending credential of the laptop with no key", renewal)
	}
	c.eventually("the laptop is sent the renewal", 30*time.Second, func() (bool, string) {
		got := laptop.renewedWith()
		return slices.Equal(got, []string{renewed}), fmt.Sprint(got)
	})
	if got, want := credentials(), map[string]string{original: "active in_use=true", renewed: "pending in_use=false"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("with the renewal sent the credentials are %v; want %v", got, want)
	}
	if got := refusal(t, c.call(http.MethodPost, credentialsPath, withIdempotencyKey(v.key, "a third"), map[string]any{"delivery": "response"})); got != "409 credential_limit_error" {
		t.Fatalf("a third credential is answered %s; want 409 credential_limit_error", got)
	}

	fetch := protocol.Encode(protocol.CredentialRequest{ConnectionID: connection, MessageID: "cred_1", CredentialID: renewed})
	fetched, err := laptop.machine.CLI.Post(laptop.ctx, "/v1/client/credential", fetch)
	if err != nil {
		t.Fatal(err)
	}
	if fetched.Status != http.StatusOK || fetched.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("the renewal's fetch = %d with Cache-Control %q; want 200 no-store", fetched.Status, fetched.Header.Get("Cache-Control"))
	}
	issued, err := protocol.DecodeCredentialResponse(fetched.Body)
	if err != nil || issued.CredentialID != renewed || issued.ConnectionKey == "" {
		t.Fatalf("the renewal's fetch gave the credential %s with a key: %v (%v); want %s with its key", issued.CredentialID, issued.ConnectionKey != "", err, renewed)
	}
	again, err := laptop.machine.CLI.Post(laptop.ctx, "/v1/client/credential", fetch)
	if err != nil {
		t.Fatal(err)
	}
	if failure, err := again.Error(); err != nil || failure.Code != protocol.ErrorNotFound {
		t.Fatalf("the renewal fetched again = %d %s; want 404 not_found", again.Status, again.Body)
	}

	old := *laptop.machine.CLI
	laptop.resumesUnder(renewed, issued.ConnectionKey)
	if got, want := credentials(), map[string]string{original: "revoked in_use=false", renewed: "active in_use=true"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("with the stream resumed under the renewal the credentials are %v; want %v", got, want)
	}
	refused, err := old.ProtocolError(laptop.ctx, protocol.ProtocolErrorReport{ConnectionID: connection, MessageID: "perr_old",
		Error: protocol.ProtocolError{Code: string(protocol.ProtocolInvalidMessage), Message: "an event that could not be read"}})
	if err != nil {
		t.Fatal(err)
	}
	if failure, err := refused.Error(); err != nil || failure.Code != protocol.ErrorCredentialRevoked {
		t.Fatalf("a report under the replaced credential = %d %s; want 401 credential_revoked", refused.Status, refused.Body)
	}
	if got, want := shown(instances.awaitOf("credential_reused", laptop.instance)), []any{laptop.instance, "persistent", "laptop", "active", false, connection, "online", renewed, original}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the instance stream showed the reuse as %v; want %v", got, want)
	}
	if got, want := read(), []any{laptop.instance, "persistent", "laptop", "active", false, connection, "online", renewed, original}; !reflect.DeepEqual(got, want) {
		t.Fatalf("after the reuse the laptop reads as %v; want %v", got, want)
	}

	report := protocol.ProtocolErrorReport{ConnectionID: connection, MessageID: "perr_1", RequestMessageID: protocol.Some("msg_bad"),
		Error: protocol.ProtocolError{Code: string(protocol.ProtocolInvalidMessage), Message: "invalid JSON"}}
	reported, err := laptop.machine.CLI.ProtocolError(laptop.ctx, report)
	if err != nil {
		t.Fatal(err)
	}
	if ack, err := reported.Acknowledgement(); err != nil || ack != (protocol.Acknowledgement{ConnectionID: connection, MessageID: "perr_1"}) {
		t.Fatalf("the protocol error report = %d %s (%v); want its ACK", reported.Status, reported.Body, err)
	}
	copied, err := laptop.machine.CLI.ProtocolError(laptop.ctx, report)
	if err != nil || copied.Status != http.StatusOK || string(copied.Body) != string(reported.Body) {
		t.Fatalf("the protocol error report sent again = %d %s (%v); want the same ACK", copied.Status, copied.Body, err)
	}
	if stored := c.count(`SELECT count(*) FROM connection_protocol_errors WHERE connection_id=$1 AND message_id='perr_1' AND code='invalid_message' AND request_message_id='msg_bad'`, connection); stored != 1 {
		t.Fatalf("the protocol error is stored %d times; want once", stored)
	}

	spare := objectOf(t, "issue a credential in the answer", c.call(http.MethodPost, credentialsPath, withIdempotencyKey(v.key, "spare"), map[string]any{"delivery": "response"}), http.StatusCreated)
	spared, _ := spare["id"].(string)
	if key, _ := spare["connection_key"].(string); spare["state"] != "active" || key == "" {
		t.Fatalf("the credential issued in the answer is %v with a key: %v; want an active one with its key", spare["state"], key != "")
	}
	for range 2 {
		if deleted := c.call(http.MethodDelete, credentialsPath+"/"+spared, apiKey(v.key), nil); deleted.status != http.StatusNoContent {
			t.Fatalf("delete the spare credential = %d %s; want 204", deleted.status, deleted.body)
		}
	}
	if got, want := credentials(), map[string]string{original: "revoked in_use=false", renewed: "active in_use=true", spared: "revoked in_use=false"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("after the spare's deletion the credentials are %v; want %v", got, want)
	}

	laptop.disconnects()
	if got := refusal(t, c.call(http.MethodPost, credentialsPath, withIdempotencyKey(v.key, "renew offline"), map[string]any{})); got != "409 instance_offline_error" {
		t.Fatalf("a renewal of the disconnected laptop is answered %s; want 409 instance_offline_error", got)
	}
	if got, want := read(), []any{laptop.instance, "persistent", "laptop", "active", false, connection, "offline", renewed, original}; !reflect.DeepEqual(got, want) {
		t.Fatalf("after the disconnect the laptop reads as %v; want %v", got, want)
	}

	for range 2 {
		if deleted := c.call(http.MethodDelete, instancePath, apiKey(v.key), nil); deleted.status != http.StatusNoContent {
			t.Fatalf("deregister the laptop = %d %s; want 204", deleted.status, deleted.body)
		}
	}
	if got, want := read(), []any{laptop.instance, "persistent", "laptop", "deregistered", false, connection, "offline", renewed, original}; !reflect.DeepEqual(got, want) {
		t.Fatalf("after its deregistration the laptop reads as %v; want %v", got, want)
	}
	if got, want := credentials(), map[string]string{original: "revoked in_use=false", renewed: "revoked in_use=false", spared: "revoked in_use=false"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("after the deregistration the credentials are %v; want %v", got, want)
	}
	if got := refusal(t, c.call(http.MethodPost, credentialsPath, withIdempotencyKey(v.key, "after"), map[string]any{"delivery": "response"})); got != "403 instance_unavailable_error" {
		t.Fatalf("a credential of the deregistered laptop is answered %s; want 403 instance_unavailable_error", got)
	}
	if got := refusal(t, c.call(http.MethodPost, "/v1/sessions/"+session+"/computers", withIdempotencyKey(v.key, "the deregistered laptop"), map[string]any{
		"instance_id": laptop.instance, "working_directory": "/home/dev/project",
	})); got != "409 instance_not_attachable_error" {
		t.Fatalf("the deregistered laptop added to a Session is answered %s; want 409 instance_not_attachable_error", got)
	}
	if got := computer(); got[2] != "detached" {
		t.Fatalf("after the deregistration the Session's computer reads as %v; want it detached", got)
	}
}

func TestAControllerSeesAnEphemeralComputersRequestCreatedClaimedReturnedAndExpiredOnItsStreamAndTheInstanceItLeftUnused(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t, upkeepRunsEverySecond)
	c := v.c
	requests := c.followStream(v.key, "/v1/instance_requests/stream")
	instances := c.followStream(v.key, "/v1/instances/stream")
	agent := c.createAgentWithTools(v.key, "with tools", "always_allow")
	session, computers := c.createSessionOn(v.key, agent, map[string]any{})
	calls := providerAnswer{Kind: "reply", Events: []providerReplyEvent{callOf("exec_command", map[string]any{"cmd": "make", "computer_id": computers[0]})}}
	requestPath := func(id, action string) string { return "/v1/instance_requests/" + id + "/" + action }
	frame := func(kind, id string) []any {
		t.Helper()
		request := requests.awaitOf(kind, id)
		return []any{request["id"], request["state"], request["session_id"], request["computer_id"]}
	}

	v.provider.expect(providerExpectation{ID: "first", Contains: "build it", Answer: calls})
	v.provider.expect(providerExpectation{ID: "none", Contains: "No machine could be provided", Answer: textReply("No machine.")})
	c.sendMessage(v.key, session, "build it")
	asked := c.awaitInstanceRequest(v.key)
	if got, want := frame("created", asked.id), []any{asked.id, "pending", session, computers[0]}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the request stream showed the new request as %v; want %v", got, want)
	}
	if got := idsOf(t, "list the pending requests", c.call(http.MethodGet, "/v1/instance_requests?state=pending", apiKey(v.key), nil)); !reflect.DeepEqual(got, []any{asked.id}) {
		t.Fatalf("the pending requests are %v; want %s", got, asked.id)
	}
	claimed := c.claim(v.key, asked.id, "worker-1")
	if got, want := frame("claimed", asked.id), []any{asked.id, "claimed", session, computers[0]}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the request stream showed the claim as %v; want %v", got, want)
	}
	if got := refusal(t, c.call(http.MethodPost, requestPath(asked.id, "claim"), apiKey(v.key), map[string]any{"worker_id": "worker-2"})); got != "409 request_already_claimed_error" {
		t.Fatalf("another worker's claim is answered %s; want 409 request_already_claimed_error", got)
	}
	c.endInstanceRequest(v.key, asked.id, "release")
	if got, want := frame("pending", asked.id), []any{asked.id, "pending", session, computers[0]}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the request stream showed the release as %v; want %v", got, want)
	}
	if left := instances.awaitOf("unused", claimed.instance); left["unused"] != true || left["kind"] != "ephemeral" {
		t.Fatalf("the instance of the returned claim was shown as %v; want an unused ephemeral instance", left)
	}

	if _, err := c.admin.Exec(`UPDATE computer_requests SET pending_since = pending_since - interval '1 hour' WHERE id=$1`, asked.id); err != nil {
		t.Fatalf("move the request's pending start an hour back: %v", err)
	}
	if got, want := frame("expired", asked.id), []any{asked.id, "expired", session, computers[0]}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the request stream showed the expiry as %v; want %v", got, want)
	}
	v.provider.reached("none", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 1)
	if got := refusal(t, c.call(http.MethodPost, requestPath(asked.id, "claim"), apiKey(v.key), map[string]any{"worker_id": "worker-1"})); got != "409 request_not_pending_error" {
		t.Fatalf("a claim of the expired request is answered %s; want 409 request_not_pending_error", got)
	}
	if got := refusal(t, c.call(http.MethodPost, requestPath(asked.id, "release"), apiKey(v.key), nil)); got != "409 request_not_claimed_error" {
		t.Fatalf("a release of the expired request is answered %s; want 409 request_not_claimed_error", got)
	}

	v.provider.expect(providerExpectation{ID: "second", Contains: "once more", Answer: calls})
	v.provider.expect(providerExpectation{ID: "ran", Contains: "built", Answer: textReply("Built.")})
	c.sendMessage(v.key, session, "once more")
	next := c.awaitInstanceRequest(v.key)
	if got, want := frame("created", next.id), []any{next.id, "pending", session, computers[0]}; !reflect.DeepEqual(got, want) || next.id == asked.id {
		t.Fatalf("the request stream showed the second request as %v; want a new one, %v", got, want)
	}
	machine := c.claim(v.key, next.id, "worker-1")
	frame("claimed", next.id)
	sandbox := c.connectMachineAs("sandbox", machine.instance, machine.credential, machine.connectionKey)
	sandbox.ends(sandbox.nextTool(30*time.Second), 0, "built\n", "")
	v.provider.reached("ran", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 2)
	if got, want := c.results(v.key, session), []string{"error The tool call was not executed: No machine could be provided for the computer.", "ok " + built}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the results are %q; want %q", got, want)
	}

	computerPath := "/v1/sessions/" + session + "/computers/" + computers[0]
	computer := func() []any {
		t.Helper()
		read := objectOf(t, "read the Session's computer", c.call(http.MethodGet, computerPath+"?beta=true", apiKey(v.key), nil), http.StatusOK)
		return []any{read["kind"], read["current_instance_id"], read["association_state"], read["execution_state"], read["connection_id"]}
	}
	if got, want := computer(), []any{"ephemeral", machine.instance, "attached", "ready", sandbox.machine.ConnectionID}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the ephemeral computer reads as %v; want %v", got, want)
	}
	removed := objectOf(t, "remove the ephemeral computer", c.call(http.MethodDelete, computerPath, apiKey(v.key), nil), http.StatusAccepted)
	if got, want := []any{removed["association_state"], removed["execution_state"]}, []any{"detached", "closing"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the removal answered the computer %v; want %v", got, want)
	}
	if left := instances.awaitOf("unused", machine.instance); left["unused"] != true {
		t.Fatalf("the instance of the removed computer was shown as %v; want it unused", left)
	}
	if got := sandbox.closedSessions(); !reflect.DeepEqual(got, []string{session}) {
		t.Fatalf("the ephemeral machine closed the Sessions %v; want %s", got, session)
	}
	if gone := c.call(http.MethodGet, computerPath+"?beta=true", apiKey(v.key), nil); refusal(t, gone) != "404 not_found_error" {
		t.Fatalf("the closed computer reads as %d %s; want 404 not_found_error", gone.status, gone.body)
	}
	if got := c.instanceRequests(v.key); len(got) != 0 {
		t.Fatalf("at the end the pending requests are %v; want none", got)
	}
	sandbox.wasSentNoOtherTool()
}
