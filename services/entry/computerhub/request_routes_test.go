package computerhub

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/enginetest"
	"github.com/tetral-ai/tetral/internal/auth"
	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/hubflow"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/workload"
	"github.com/tetral-ai/tetral/internal/workspace"
)

const requestServerURL = "https://api.tetral.test"

type claimBody struct {
	Request   map[string]any `json:"request"`
	Bootstrap struct {
		ServerURL     string  `json:"server_url"`
		InstanceID    string  `json:"instance_id"`
		CredentialID  string  `json:"credential_id"`
		ConnectionKey *string `json:"connection_key"`
		ExpiresAt     string  `json:"expires_at"`
	} `json:"bootstrap"`
	WorkingDirectory *string         `json:"working_directory"`
	Networking       json.RawMessage `json:"networking"`
}

func (f *hubFixture) ephemeralComputer(sessionID string, current bool) *enginetest.CLI {
	f.t.Helper()
	f.sessionWithoutComputer(sessionID)
	if _, err := f.admin.ExecContext(f.ctx, `INSERT INTO computers
		(workspace_id,session_id,id,kind,isolation,working_directory,networking,drive_exclude,association_state,execution_state)
		VALUES ($1,$2,$3,'ephemeral','permissive','/workspace','{"type":"blocked"}','[]','attached','waiting')`,
		string(f.ws), sessionID, "comp_"+sessionID); err != nil {
		f.t.Fatal(err)
	}
	if !current {
		return nil
	}
	var cli *enginetest.CLI
	f.ownerTx(func(tx *dbconnect.Tx) error {
		created, err := instance.CreateEphemeralInstance(f.ctx, tx, f.ws, "comp_"+sessionID, sessionID)
		if err != nil {
			return err
		}
		now, err := instance.Now(f.ctx, tx)
		if err != nil {
			return err
		}
		credential, _, err := instance.IssueClaimCredential(f.ctx, tx, f.ws, created.ID, instance.CredentialActive, now, now.Add(f.settings.maxLifetime))
		if err != nil {
			return err
		}
		cli = f.cli(created.ID, credential.ID)
		_, err = tx.Exec(f.ctx, `UPDATE computers SET current_instance_id=$3 WHERE workspace_id=$1 AND id=$2`, string(f.ws), "comp_"+sessionID, created.ID)
		return err
	})
	return cli
}

func (f *hubFixture) ownerTx(fn func(*dbconnect.Tx) error) {
	f.t.Helper()
	if err := f.owner.WithWorkspaceTx(f.ctx, string(f.ws), "test.request_setup", fn); err != nil {
		f.t.Fatal(err)
	}
}

func (f *hubFixture) hubTx(fn func(*dbconnect.Tx) error) {
	f.t.Helper()
	if err := f.client.WithWorkspaceTx(f.ctx, string(f.ws), "test.request_writer", fn); err != nil {
		f.t.Fatal(err)
	}
}

func (f *hubFixture) ensureRequest(sessionID string) computer.Request {
	f.t.Helper()
	var request computer.Request
	f.ownerTx(func(tx *dbconnect.Tx) error {
		var err error
		request, _, err = computer.EnsureRequest(f.ctx, tx, f.ws, sessionID, "comp_"+sessionID)
		return err
	})
	return request
}

func (f *hubFixture) requestRoute(requestID, action, body string) (int, []byte) {
	f.t.Helper()
	return f.do(http.MethodPost, "/v1/instance_requests/"+requestID+"/"+action, nil, body)
}

func (f *hubFixture) claim(requestID, workerID string) claimBody {
	f.t.Helper()
	status, data := f.requestRoute(requestID, "claim", `{"worker_id":"`+workerID+`"}`)
	if status != http.StatusOK {
		f.t.Fatalf("claim of %s by %s = %d %s", requestID, workerID, status, data)
	}
	var body claimBody
	decodeJSON(f.t, data, &body)
	return body
}

func (f *hubFixture) requestObject(requestID, action string) map[string]any {
	f.t.Helper()
	status, data := f.requestRoute(requestID, action, "")
	if status != http.StatusOK {
		f.t.Fatalf("%s of %s = %d %s", action, requestID, status, data)
	}
	var object map[string]any
	decodeJSON(f.t, data, &object)
	return object
}

func (f *hubFixture) requestRow(requestID string) map[string]any {
	f.t.Helper()
	var data []byte
	if err := f.admin.QueryRowContext(f.ctx, `SELECT row_to_json(r) FROM computer_requests r WHERE id=$1`, requestID).Scan(&data); err != nil {
		f.t.Fatal(err)
	}
	var row map[string]any
	decodeJSON(f.t, data, &row)
	return row
}

func TestOneWorkerWinsTheClaimOfARequest(t *testing.T) {
	t.Parallel()
	f := newHubFixture(t, 720*time.Hour)
	for _, kind := range []string{computer.RequestNew, computer.RequestWake} {
		sessionID := "sesn_claim_" + kind
		current := f.ephemeralComputer(sessionID, kind == computer.RequestWake)
		request := f.ensureRequest(sessionID)
		if request.Kind != kind || request.State != computer.RequestPending || request.SessionID != sessionID || request.ComputerID != "comp_"+sessionID {
			t.Fatalf("recorded request %+v; want a pending %s request of comp_%s", request, kind, sessionID)
		}

		pause := f.pauseOn("UPDATE computer_requests SET state='claimed'")
		type answer struct {
			status int
			data   []byte
		}
		first, second := make(chan answer, 1), make(chan answer, 1)
		go func() {
			status, data := f.requestRoute(request.ID, "claim", `{"worker_id":"worker_a"}`)
			first <- answer{status, data}
		}()
		<-pause.reached
		go func() {
			status, data := f.requestRoute(request.ID, "claim", `{"worker_id":"worker_b"}`)
			second <- answer{status, data}
		}()
		f.awaitLockWait()
		close(pause.release)
		won, lost := <-first, <-second
		requireAPIError(t, lost.status, lost.data, http.StatusConflict, "request_already_claimed_error", "")
		if won.status != http.StatusOK {
			t.Fatalf("first claim = %d %s", won.status, won.data)
		}
		var winner claimBody
		decodeJSON(t, won.data, &winner)
		if winner.Request["state"] != computer.RequestClaimed || winner.Request["worker_id"] != "worker_a" || winner.Request["instance_id"] != winner.Bootstrap.InstanceID ||
			winner.Bootstrap.ServerURL != requestServerURL || winner.Bootstrap.ConnectionKey == nil ||
			winner.WorkingDirectory == nil || *winner.WorkingDirectory != "/workspace" || string(winner.Networking) != `{"type":"blocked"}` {
			t.Fatalf("claim result %s; want worker_a's claim with a key, server_url %s, the working directory /workspace and blocked networking", won.data, requestServerURL)
		}
		credential := f.credentialRow(winner.Bootstrap.CredentialID)
		wantState := map[string]string{computer.RequestNew: instance.CredentialActive, computer.RequestWake: instance.CredentialPending}[kind]
		if credential["state"] != wantState || credential["delivery"] != instance.DeliveryClaim || credential["instance_id"] != winner.Bootstrap.InstanceID {
			t.Fatalf("claim credential %v; want a %s claim credential of the claim's instance", credential, wantState)
		}
		claimed := f.instanceRead(winner.Bootstrap.InstanceID)
		if kind == computer.RequestNew {
			if claimed["kind"] != instance.KindEphemeral || claimed["isolation"] != instance.IsolationPermissive || claimed["computer_id"] != "comp_"+sessionID || claimed["name"] != nil || claimed["registration_state"] != "active" {
				t.Fatalf("new claim's instance %v; want an active unnamed permissive ephemeral instance of comp_%s", claimed, sessionID)
			}
		} else if winner.Bootstrap.InstanceID != current.InstanceID {
			t.Fatalf("wake claim for instance %s; want the current instance %s", winner.Bootstrap.InstanceID, current.InstanceID)
		}

		repeated := f.claim(request.ID, "worker_a")
		if repeated.Request["id"] != request.ID || repeated.Bootstrap.InstanceID != winner.Bootstrap.InstanceID ||
			repeated.Bootstrap.CredentialID != winner.Bootstrap.CredentialID || repeated.Bootstrap.ConnectionKey != nil ||
			repeated.WorkingDirectory == nil || *repeated.WorkingDirectory != "/workspace" || string(repeated.Networking) != `{"type":"blocked"}` {
			t.Fatalf("repeated claim %+v; want the same request, instance, credential, working directory and networking and connection_key null", repeated)
		}
		if released := f.requestObject(request.ID, "release"); released["state"] != computer.RequestPending || released["worker_id"] != "worker_a" {
			t.Fatalf("release = %v; want pending, keeping worker_a", released)
		}
		next := f.claim(request.ID, "worker_b")
		if next.Bootstrap.ConnectionKey == nil || *next.Bootstrap.ConnectionKey == *winner.Bootstrap.ConnectionKey || next.Bootstrap.CredentialID == winner.Bootstrap.CredentialID {
			t.Fatalf("claim after release %+v; want a new credential and key", next)
		}
		switch kind {
		case computer.RequestNew:
			if next.Bootstrap.InstanceID == winner.Bootstrap.InstanceID {
				t.Fatalf("claim after release reused instance %s; want another", next.Bootstrap.InstanceID)
			}
		case computer.RequestWake:
			revoked := f.credentialRow(winner.Bootstrap.CredentialID)
			if next.Bootstrap.InstanceID != current.InstanceID || revoked["state"] != "revoked" || revoked["revocation_cause"] != instance.CauseRequestEnded {
				t.Fatalf("claim after release for %s left the first claim's credential %v; want the same instance and it revoked with request_ended", next.Bootstrap.InstanceID, revoked)
			}
		}
	}
}

func TestRequestRoutesAnswerEveryState(t *testing.T) {
	t.Parallel()
	f := newHubFixture(t, 720*time.Hour)

	into := func(name, state string, wake bool) string {
		sessionID := "sesn_state_" + name
		f.ephemeralComputer(sessionID, wake)
		request := f.ensureRequest(sessionID)
		if state == computer.RequestPending || state == computer.RequestExpired {
			if state == computer.RequestExpired {
				f.hubTx(func(tx *dbconnect.Tx) error {
					_, err := computer.Expire(f.ctx, tx, f.ws, request.ID, time.Now().Add(time.Hour))
					return err
				})
			}
			return request.ID
		}
		claimed := f.claim(request.ID, "worker_a")
		switch state {
		case computer.RequestFulfilled:
			f.hubTx(func(tx *dbconnect.Tx) error {
				_, err := computer.FulfilRequests(f.ctx, tx, f.ws, instance.Connection{InstanceID: claimed.Bootstrap.InstanceID})
				return err
			})
		case computer.RequestFailed:
			f.requestObject(request.ID, "fail")
		}
		return request.ID
	}
	for i, row := range []struct {
		route, state string
		wake         bool
		status       int
		errorType    string
		becomes      string
	}{
		{"claim", computer.RequestFulfilled, false, http.StatusConflict, "request_not_pending_error", ""},
		{"claim", computer.RequestFailed, false, http.StatusConflict, "request_not_pending_error", ""},
		{"claim", computer.RequestExpired, false, http.StatusConflict, "request_not_pending_error", ""},
		{"release", computer.RequestPending, false, http.StatusOK, "", computer.RequestPending},
		{"release", computer.RequestFulfilled, false, http.StatusConflict, "request_not_claimed_error", ""},
		{"release", computer.RequestFailed, false, http.StatusConflict, "request_not_claimed_error", ""},
		{"release", computer.RequestExpired, false, http.StatusConflict, "request_not_claimed_error", ""},
		{"fail", computer.RequestPending, false, http.StatusConflict, "request_not_claimed_error", ""},
		{"fail", computer.RequestClaimed, false, http.StatusOK, "", computer.RequestFailed},
		{"fail", computer.RequestClaimed, true, http.StatusOK, "", computer.RequestFailed},
		{"fail", computer.RequestFulfilled, false, http.StatusConflict, "request_not_claimed_error", ""},
		{"fail", computer.RequestFailed, false, http.StatusOK, "", computer.RequestFailed},
		{"fail", computer.RequestExpired, false, http.StatusConflict, "request_not_claimed_error", ""},
	} {
		requestID := into(fmt.Sprint(i), row.state, row.wake)
		before := f.requestRow(requestID)
		body := ""
		if row.route == "claim" {
			body = `{"worker_id":"worker_b"}`
		}
		status, data := f.requestRoute(requestID, row.route, body)
		after := f.requestRow(requestID)
		if row.status != http.StatusOK {
			requireAPIError(t, status, data, row.status, row.errorType, "")
			if fmt.Sprint(after) != fmt.Sprint(before) {
				t.Fatalf("%s of a %s request changed it from %v to %v", row.route, row.state, before, after)
			}
			continue
		}
		var object map[string]any
		decodeJSON(t, data, &object)
		if status != http.StatusOK || object["id"] != requestID || object["state"] != row.becomes || after["state"] != row.becomes {
			t.Fatalf("%s of a %s request = %d %s; want 200 with the request %s", row.route, row.state, status, data, row.becomes)
		}
		if row.becomes == row.state && fmt.Sprint(after) != fmt.Sprint(before) {
			t.Fatalf("%s of a %s request changed it from %v to %v; want it unchanged", row.route, row.state, before, after)
		}
	}
}

func TestWakeClaimAtTheCredentialLimitChangesNothing(t *testing.T) {
	t.Parallel()
	f := newHubFixture(t, 720*time.Hour)
	current := f.ephemeralComputer("sesn_wake_limit", true)

	for id, state := range map[string]string{"ccred_limit_active": instance.CredentialActive, "ccred_limit_pending": instance.CredentialPending} {
		if _, err := f.admin.ExecContext(f.ctx, `INSERT INTO instance_credentials (workspace_id,instance_id,id,state,key_digest,expires_at,delivery)
			VALUES ($1,$2,$3,$4,$5,clock_timestamp()+interval '1 day','claim')`, string(f.ws), current.InstanceID, id, state, instance.GenerateKey().Digest()); err != nil {
			t.Fatal(err)
		}
	}
	request := f.ensureRequest("sesn_wake_limit")
	status, data := f.requestRoute(request.ID, "claim", `{"worker_id":"worker_a"}`)
	requireAPIError(t, status, data, http.StatusConflict, "credential_limit_error", "")
	if credentials := f.count(`SELECT count(*) FROM instance_credentials WHERE instance_id=$1`, current.InstanceID); credentials != 3 {
		t.Fatalf("instance holds %d credentials after the refused claim; want the 3 it had", credentials)
	}
	if pending := f.credentialRow("ccred_limit_pending"); pending["state"] != instance.CredentialPending || pending["revoked_at"] != nil {
		t.Fatalf("pending credential %v after the refused claim; want it still pending", pending)
	}
	if row := f.requestRow(request.ID); row["state"] != computer.RequestPending || row["worker_id"] != nil || row["claim_credential_id"] != nil {
		t.Fatalf("request %v after the refused claim; want it pending and unclaimed", row)
	}
}

func TestReturnedNewClaimRetiresItsInstance(t *testing.T) {
	t.Parallel()
	f := newHubFixture(t, 720*time.Hour)
	events := f.instanceEvents()
	f.ephemeralComputer("sesn_returned", false)
	request := f.ensureRequest("sesn_returned")
	first := f.claim(request.ID, "worker_a")
	if unused := f.instanceRead(first.Bootstrap.InstanceID)["unused"]; unused != false {
		t.Fatalf("claim instance unused = %v while claimed; want false", unused)
	}
	var revoked string
	f.hubTx(func(tx *dbconnect.Tx) error {
		_, locks, err := hubflow.LockRequest(f.ctx, tx, f.ws, request.ID)
		if err != nil {
			return err
		}
		revoked, err = hubflow.ReturnRequestToPending(f.ctx, tx, f.ws, request.ID, locks)
		return err
	})
	credential := f.credentialRow(first.Bootstrap.CredentialID)
	if revoked != first.Bootstrap.CredentialID || credential["state"] != "revoked" || credential["revocation_cause"] != instance.CauseNewClaimReturned {
		t.Fatalf("return revoked %q, leaving the claim credential %v; want it revoked with new_claim_returned", revoked, credential)
	}
	if unused := f.instanceRead(first.Bootstrap.InstanceID)["unused"]; unused != true {
		t.Fatalf("claim instance unused = %v after the return; want true", unused)
	}
	if event := events.next(t); event.name != instance.EventUnused || event.instanceID != first.Bootstrap.InstanceID {
		t.Fatalf("instance event %+v; want unused of %s", event, first.Bootstrap.InstanceID)
	}
	events.none(t)
	if row := f.requestRow(request.ID); row["state"] != computer.RequestPending || row["worker_id"] != "worker_a" || row["instance_id"] != first.Bootstrap.InstanceID {
		t.Fatalf("returned request %v; want pending with the claim's worker and instance", row)
	}
	if next := f.claim(request.ID, "worker_b"); next.Bootstrap.InstanceID == first.Bootstrap.InstanceID {
		t.Fatalf("claim after the return reused instance %s; want another", next.Bootstrap.InstanceID)
	}
}

func TestExpiredNewRequestMakesWayForTheNext(t *testing.T) {
	t.Parallel()
	f := newHubFixture(t, 720*time.Hour)
	f.ephemeralComputer("sesn_expired", false)
	request := f.ensureRequest("sesn_expired")
	f.hubTx(func(tx *dbconnect.Tx) error {
		_, err := computer.Expire(f.ctx, tx, f.ws, request.ID, time.Now().Add(time.Hour))
		return err
	})
	if state := f.requestRow(request.ID)["state"]; state != computer.RequestExpired {
		t.Fatalf("request state %v after the expiry; want expired", state)
	}
	if next := f.ensureRequest("sesn_expired"); next.ID == request.ID || next.Kind != computer.RequestNew || next.State != computer.RequestPending {
		t.Fatalf("next request %+v; want another pending new request", next)
	}
}

func TestRefusedReadyLeavesTheClaimUntilTheControllerFails(t *testing.T) {
	t.Parallel()
	f := newHubFixture(t, 720*time.Hour, withCLIVersions("2.0.0", "2.0.0"))
	refused := func(sessionID string) (string, claimBody, *testStream) {
		f.ephemeralComputer(sessionID, false)
		request := f.ensureRequest(sessionID)
		claimed := f.claim(request.ID, "worker_a")
		cli := f.cli(claimed.Bootstrap.InstanceID, claimed.Bootstrap.CredentialID)
		stream := f.open(cli)
		response, err := cli.Ready(f.ctx, readyOf(stream.connectionID, "ready_1", "1.0.0"))
		requireClientError(t, response, err, protocol.ErrorCLIUpgradeRequired)
		return request.ID, claimed, stream
	}
	waiting, _, _ := refused("sesn_refused_waiting")
	if state := f.requestRow(waiting)["state"]; state != computer.RequestClaimed {
		t.Fatalf("request state %v after a refused ready; want claimed", state)
	}

	failed, claimed, stream := refused("sesn_refused_failed")
	connection, _ := f.instanceRead(claimed.Bootstrap.InstanceID)["connection"].(map[string]any)
	if refusal, _ := connection["error"].(map[string]any); refusal["code"] != string(protocol.ErrorCLIUpgradeRequired) {
		t.Fatalf("claim instance connection %v; want the cli_upgrade_required refusal", connection)
	}
	if object := f.requestObject(failed, "fail"); object["state"] != computer.RequestFailed {
		t.Fatalf("fail = %v; want failed", object)
	}
	credential := f.credentialRow(claimed.Bootstrap.CredentialID)
	if unused := f.instanceRead(claimed.Bootstrap.InstanceID)["unused"]; unused != true || credential["state"] != "revoked" || credential["revocation_cause"] != instance.CauseRequestEnded {
		t.Fatalf("after fail: instance unused %v, claim credential %v; want unused and revoked with request_ended", unused, credential)
	}
	if end := f.connectionRow(stream.connectionID)["end_cause"]; end != instance.EndRevoked {
		t.Fatalf("claim connection end cause %v; want revoked", end)
	}
}

func TestAcceptedReadyFulfilsTheRequestOfItsInstance(t *testing.T) {
	t.Parallel()
	f := newHubFixture(t, 720*time.Hour)
	current := f.ephemeralComputer("sesn_fulfil_wake", true)
	wake := f.ensureRequest("sesn_fulfil_wake")
	other := f.ephemeralComputer("sesn_fulfil_other", true)
	otherWake := f.ensureRequest("sesn_fulfil_other")
	f.acceptReady(current, f.open(current), "ready_wake")
	if state := f.requestRow(wake.ID)["state"]; state != computer.RequestFulfilled {
		t.Fatalf("wake request state %v after its instance's ready; want fulfilled", state)
	}
	if state := f.requestRow(otherWake.ID)["state"]; state != computer.RequestPending {
		t.Fatalf("other instance's wake request became %v; want pending", state)
	}
	f.acceptReady(other, f.open(other), "ready_other")
	if state := f.requestRow(otherWake.ID)["state"]; state != computer.RequestFulfilled {
		t.Fatalf("other instance's own ready left its request %v", state)
	}
	status, data := f.requestRoute(wake.ID, "claim", `{"worker_id":"worker_a"}`)
	requireAPIError(t, status, data, http.StatusConflict, "request_not_pending_error", "")

	f.ephemeralComputer("sesn_fulfil_claimed", true)
	claimedWake := f.ensureRequest("sesn_fulfil_claimed")
	woken := f.claim(claimedWake.ID, "worker_a")
	wokenCLI := f.cli(woken.Bootstrap.InstanceID, woken.Bootstrap.CredentialID)
	f.acceptReady(wokenCLI, f.open(wokenCLI), "ready_claimed_wake")
	if state := f.requestRow(claimedWake.ID)["state"]; state != computer.RequestFulfilled {
		t.Fatalf("claimed wake request state %v after the ready under its claim's credential; want fulfilled", state)
	}

	f.ephemeralComputer("sesn_fulfil_new", false)
	created := f.ensureRequest("sesn_fulfil_new")
	claimed := f.claim(created.ID, "worker_a")
	cli := f.cli(claimed.Bootstrap.InstanceID, claimed.Bootstrap.CredentialID)
	f.acceptReady(cli, f.open(cli), "ready_new")
	var currentInstance string
	if err := f.admin.QueryRowContext(f.ctx, `SELECT current_instance_id FROM computers WHERE id='comp_sesn_fulfil_new'`).Scan(&currentInstance); err != nil {
		t.Fatal(err)
	}
	if state := f.requestRow(created.ID)["state"]; state != computer.RequestFulfilled || currentInstance != claimed.Bootstrap.InstanceID ||
		f.instanceRead(claimed.Bootstrap.InstanceID)["unused"] != false {
		t.Fatalf("new request %v, computer current instance %s; want fulfilled with the claim's instance %s current and not unused", state, currentInstance, claimed.Bootstrap.InstanceID)
	}
}

func TestOnlyUsesOfACredentialAWakeClaimReplacedAreRecorded(t *testing.T) {
	t.Parallel()
	f := newHubFixture(t, 720*time.Hour)
	events := f.instanceEvents()
	f.ephemeralComputer("sesn_reuse_new", false)
	returned := f.ensureRequest("sesn_reuse_new")
	claimed := f.claim(returned.ID, "worker_a")
	f.hubTx(func(tx *dbconnect.Tx) error {
		_, locks, err := hubflow.LockRequest(f.ctx, tx, f.ws, returned.ID)
		if err != nil {
			return err
		}
		_, err = hubflow.ReturnRequestToPending(f.ctx, tx, f.ws, returned.ID, locks)
		return err
	})
	if event := events.next(t); event.name != instance.EventUnused {
		t.Fatalf("instance event %+v; want the returned claim's unused", event)
	}
	stale := f.cli(claimed.Bootstrap.InstanceID, claimed.Bootstrap.CredentialID)
	_, response, err := stale.OpenEvents(f.ctx, stale.EventsQuery("", nil))
	requireClientError(t, response, err, protocol.ErrorCredentialRevoked)
	if reuse := f.instanceRead(claimed.Bootstrap.InstanceID)["last_credential_reuse"]; reuse != nil {
		t.Fatalf("a use of a returned claim's credential recorded %v", reuse)
	}
	events.none(t)

	current := f.ephemeralComputer("sesn_reuse_wake", true)
	wake := f.claim(f.ensureRequest("sesn_reuse_wake").ID, "worker_a")
	f.open(f.cli(current.InstanceID, wake.Bootstrap.CredentialID))
	if replaced := f.credentialRow(current.CredentialID); replaced["state"] != "revoked" || replaced["revocation_cause"] != "pending_activation" {
		t.Fatalf("instance credential %v after the wake credential's first use; want it revoked with pending_activation", replaced)
	}
	_, response, err = current.OpenEvents(f.ctx, current.EventsQuery("", nil))
	requireClientError(t, response, err, protocol.ErrorCredentialRevoked)
	reuse, _ := f.instanceRead(current.InstanceID)["last_credential_reuse"].(map[string]any)
	if reuse == nil || reuse["credential_id"] != current.CredentialID {
		t.Fatalf("last_credential_reuse = %v; want the replaced credential %s", reuse, current.CredentialID)
	}
	if event := events.next(t); event.name != "credential_reused" || event.instanceID != current.InstanceID {
		t.Fatalf("instance event %+v; want credential_reused of %s", event, current.InstanceID)
	}
	events.none(t)
}

func (f *hubFixture) instanceEvents() streamedEvents {
	f.t.Helper()
	select {
	case <-f.events.listening:
	case <-f.ctx.Done():
		f.t.Fatal("the instance event listener never listened")
	}
	return streamedEventsOf(f.t, f.openStream(f.principal))
}

func TestRequestRoutesRefuseMalformedInput(t *testing.T) {
	t.Parallel()
	f := newHubFixture(t, 720*time.Hour)
	f.ephemeralComputer("sesn_malformed", false)
	request := f.ensureRequest("sesn_malformed")
	for _, row := range []struct {
		name, method, target, body string
		status                     int
		errorType, naming          string
	}{
		{"list of claimed requests", http.MethodGet, "/v1/instance_requests?state=claimed", "", http.StatusBadRequest, "invalid_request_error", "state"},
		{"claim with an empty worker_id", http.MethodPost, "/v1/instance_requests/" + request.ID + "/claim", `{"worker_id":""}`, http.StatusBadRequest, "invalid_request_error", "worker_id"},
		{"claim of an unknown request", http.MethodPost, "/v1/instance_requests/ireq_unknown/claim", `{"worker_id":"worker_a"}`, http.StatusNotFound, "not_found_error", ""},
	} {
		status, data := f.send(row.status == http.StatusBadRequest, row.method, row.target, nil, row.body)
		requireAPIError(t, status, data, row.status, row.errorType, row.naming)
	}
}

func (f *hubFixture) otherWorkspace(id workspace.ID) *hubFixture {
	f.t.Helper()
	if _, err := storagetest.SeedWorkspace(f.ctx, f.admin, id, string(id)); err != nil {
		f.t.Fatal(err)
	}
	return &hubFixture{t: f.t, ctx: f.ctx, admin: f.admin, ws: id, url: f.url, owner: f.owner, client: f.client, admission: f.admission, http: f.http,
		settings: f.settings, principal: auth.IndependentKeyPrincipal(workspace.Workspace{ID: id}, "key_"+string(id))}
}

type requestPage struct {
	Data     []map[string]any `json:"data"`
	NextPage *string          `json:"next_page"`
}

func (f *hubFixture) listRequests(query string) requestPage {
	f.t.Helper()
	status, data := f.do(http.MethodGet, "/v1/instance_requests"+query, nil, "")
	if status != http.StatusOK {
		f.t.Fatalf("list %s = %d %s", query, status, data)
	}
	var page requestPage
	decodeJSON(f.t, data, &page)
	return page
}

func TestRequestListPagesTheWorkspacesPendingRequests(t *testing.T) {
	t.Parallel()
	a := newHubFixture(t, 720*time.Hour)
	b := a.otherWorkspace("ws_request_list_b")
	a.ephemeralComputer("sesn_list_a1", false)
	first := a.ensureRequest("sesn_list_a1")
	b.ephemeralComputer("sesn_list_b", false)
	foreign := b.ensureRequest("sesn_list_b")
	a.ephemeralComputer("sesn_list_a2", false)
	second := a.ensureRequest("sesn_list_a2")
	a.ephemeralComputer("sesn_list_claimed", false)
	a.claim(a.ensureRequest("sesn_list_claimed").ID, "worker_a")

	var listed []string
	page := a.listRequests("?state=pending&limit=1")
	for _, object := range page.Data {
		listed = append(listed, object["id"].(string))
	}
	if page.NextPage == nil {
		t.Fatalf("first page %+v; want a next page", page)
	}
	status, data := b.doInvalid(http.MethodGet, "/v1/instance_requests?limit=1&page="+url.QueryEscape(*page.NextPage), nil, "")
	requireAPIError(t, status, data, http.StatusBadRequest, "invalid_request_error", "page")
	page = a.listRequests("?state=pending&limit=1&page=" + url.QueryEscape(*page.NextPage))
	for _, object := range page.Data {
		listed = append(listed, object["id"].(string))
		if object["session_id"] != "sesn_list_a2" || object["computer_id"] != "comp_sesn_list_a2" {
			t.Fatalf("listed request %v; want the Session and computer it is for", object)
		}
	}
	if page.NextPage != nil {
		page = a.listRequests("?state=pending&limit=1&page=" + url.QueryEscape(*page.NextPage))
		if len(page.Data) != 0 || page.NextPage != nil {
			t.Fatalf("third page %+v; want nothing more", page)
		}
	}
	if fmt.Sprint(listed) != fmt.Sprint([]string{first.ID, second.ID}) {
		t.Fatalf("A listed %v; want its two pending requests %s and %s in order", listed, first.ID, second.ID)
	}
	if listedB := b.listRequests(""); len(listedB.Data) != 1 || listedB.Data[0]["id"] != foreign.ID {
		t.Fatalf("B listed %+v; want only %s", listedB, foreign.ID)
	}
	plain, withOld, withUnknown := a.listRequests(""), a.listRequests("?environment_id=env_a"), a.listRequests("?unknown=env_a")
	if fmt.Sprint(withOld) != fmt.Sprint(withUnknown) || fmt.Sprint(plain) != fmt.Sprint(withUnknown) || len(plain.Data) != 2 {
		t.Fatalf("lists without a parameter, with environment_id and with an unknown parameter = %+v, %+v, %+v; want the same two requests", plain, withOld, withUnknown)
	}
}

func TestAClaimOfAnotherWorkspacesRequestAnswersAsAnUnknownOne(t *testing.T) {
	t.Parallel()
	a := newHubFixture(t, 720*time.Hour)
	b := a.otherWorkspace("ws_request_claim_b")
	b.ephemeralComputer("sesn_claim_foreign", false)
	foreign := b.ensureRequest("sesn_claim_foreign")
	answer := func(requestID string) string {
		status, data := a.requestRoute(requestID, "claim", `{"worker_id":"worker_a"}`)
		var envelope struct {
			Error map[string]any `json:"error"`
		}
		decodeJSON(t, data, &envelope)
		return fmt.Sprint(status, envelope.Error["type"], envelope.Error["message"])
	}
	if got, unknown := answer(foreign.ID), answer("ireq_unknown"); got != unknown || got[:3] != "404" {
		t.Fatalf("claim of another Workspace's request = %s; want the unknown request's %s", got, unknown)
	}
	if claimed := b.claim(foreign.ID, "worker_b"); claimed.Request["state"] != computer.RequestClaimed {
		t.Fatalf("B's claim after A's = %+v; want claimed", claimed.Request)
	}
}

func (f *hubFixture) openRequestStream(serverURL, query string) *bufio.Reader {
	f.t.Helper()
	token := f.admission.Token(f.principal)
	request, err := http.NewRequestWithContext(f.ctx, http.MethodGet, serverURL+"/v1/instance_requests/stream"+query, nil)
	if err != nil {
		f.t.Fatal(err)
	}
	request.Header.Set("X-Api-Key", token)
	response, err := f.http.Do(request)
	if err != nil {
		f.t.Fatal(err)
	}
	f.t.Cleanup(func() { _ = response.Body.Close() })
	if response.StatusCode != http.StatusOK || response.Header.Get("Content-Type") != "text/event-stream" {
		f.t.Fatalf("request stream %s = %d %s", query, response.StatusCode, response.Header.Get("Content-Type"))
	}
	return bufio.NewReader(response.Body)
}

func TestRequestStreamCarriesItsWorkspacesEvents(t *testing.T) {
	t.Parallel()
	f := newHubFixture(t, 720*time.Hour)
	other := f.addReplica("computer-hub-test-1")
	queries := []string{"", "?environment_id=env_a", "?unknown=env_a"}
	foreign := f.otherWorkspace("ws_request_stream_other")
	var streams, foreignStreams []*bufio.Reader
	for _, query := range queries {
		streams = append(streams, f.openRequestStream(other.url, query))
		foreignStreams = append(foreignStreams, foreign.openRequestStream(other.url, query))
	}
	foreign.ephemeralComputer("sesn_stream_foreign", false)
	foreignRequest := foreign.ensureRequest("sesn_stream_foreign")
	f.ephemeralComputer("sesn_stream", false)
	request := f.ensureRequest("sesn_stream")
	f.claim(request.ID, "worker_a")
	f.requestObject(request.ID, "release")
	f.hubTx(func(tx *dbconnect.Tx) error {
		_, err := computer.Expire(f.ctx, tx, f.ws, request.ID, time.Now().Add(time.Hour))
		return err
	})
	for i, stream := range streams {
		for _, want := range []string{computer.RequestEventCreated, computer.RequestEventClaimed, computer.RequestEventPending, computer.RequestEventExpired} {
			name, data := readServerSentEvent(t, stream)
			var object map[string]any
			decodeJSON(t, []byte(data), &object)
			if name != want || object["id"] != request.ID || object["session_id"] != "sesn_stream" || object["computer_id"] != "comp_sesn_stream" {
				t.Fatalf("request stream %q event %s %s; want %s of %s", queries[i], name, data, want, request.ID)
			}
		}
	}
	foreign.claim(foreignRequest.ID, "worker_b")
	for i, foreignStream := range foreignStreams {
		for _, want := range []string{computer.RequestEventCreated, computer.RequestEventClaimed} {
			name, data := readServerSentEvent(t, foreignStream)
			var foreignObject map[string]any
			decodeJSON(t, []byte(data), &foreignObject)
			if name != want || foreignObject["id"] != foreignRequest.ID {
				t.Fatalf("other Workspace's stream %q event = %s %s; want %s of its own request", queries[i], name, data, want)
			}
		}
	}
}

func TestTerminalWakeRequestsRevokeOnlyUnusedCredentials(t *testing.T) {
	t.Parallel()
	for _, action := range []string{"fail", "expire"} {
		for _, used := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/used=%t", action, used), func(t *testing.T) {
				f := newHubFixture(t, 720*time.Hour)
				f.ephemeralComputer("sesn_wake_terminal", true)
				request := f.ensureRequest("sesn_wake_terminal")
				claim := f.claim(request.ID, "worker")
				cli := f.cli(claim.Bootstrap.InstanceID, claim.Bootstrap.CredentialID)
				if used {
					f.open(cli)
				}
				if action == "fail" {
					f.requestObject(request.ID, "fail")
				} else {
					f.requestObject(request.ID, "release")
					f.hubTx(func(tx *dbconnect.Tx) error {
						_, err := computer.Expire(f.ctx, tx, f.ws, request.ID, time.Now().Add(time.Hour))
						return err
					})
				}
				credential := f.credentialRow(claim.Bootstrap.CredentialID)
				if used {
					if credential["state"] != instance.CredentialActive || credential["revocation_cause"] != nil {
						t.Fatalf("used credential changed after request end: %v", credential)
					}
				} else {
					if credential["state"] != instance.CredentialRevoked || credential["revocation_cause"] != instance.CauseRequestEnded {
						t.Fatalf("unused credential remained activatable: %v", credential)
					}
					_, response, err := cli.OpenEvents(f.ctx, cli.EventsQuery("", nil))
					requireClientError(t, response, err, protocol.ErrorCredentialRevoked)
				}
			})
		}
	}
}

func TestRequestStreamsEndWhenTheListenerListensAgain(t *testing.T) {
	t.Parallel()
	f := newHubFixture(t, 720*time.Hour)
	before := streamedEventsOf(t, f.openRequestStream(f.url, ""))
	f.restartChannelListener(computer.RequestEventChannel)
	before.ended(t)
	after := f.openRequestStream(f.url, "")
	f.ephemeralComputer("sesn_relisten", false)
	request := f.ensureRequest("sesn_relisten")
	name, data := readServerSentEvent(t, after)
	var object map[string]any
	decodeJSON(t, []byte(data), &object)
	if name != computer.RequestEventCreated || object["id"] != request.ID {
		t.Fatalf("event on the new stream %s %s; want created of %s", name, data, request.ID)
	}
}

func TestClaimObservesTheRequestQueueWait(t *testing.T) {
	t.Parallel()
	f := newHubFixture(t, 720*time.Hour)
	f.ephemeralComputer("sesn_queue_wait", false)
	request := f.ensureRequest("sesn_queue_wait")
	if _, err := f.admin.ExecContext(f.ctx, `UPDATE computer_requests SET created_at=clock_timestamp()-interval '2 seconds' WHERE id=$1`, request.ID); err != nil {
		t.Fatal(err)
	}
	f.claim(request.ID, "worker_a")
	metrics := f.replicas[hubTestReplica].metrics
	count := metricValue(t, metrics, "computerhub_controller_requests_queue_wait_seconds_count", "")
	sum := metricValue(t, metrics, "computerhub_controller_requests_queue_wait_seconds_sum", "")
	if count != 1 || sum < 2 || sum >= 2.5 {
		t.Fatalf("queue wait observed %v times, %v seconds in all; want once, 2 seconds", count, sum)
	}
}

func TestEveryHubReadsTheSameRequestPressure(t *testing.T) {
	t.Parallel()
	f := newHubFixture(t, 720*time.Hour)
	var requests []computer.Request
	for _, sessionID := range []string{"sesn_pressure_old", "sesn_pressure_new", "sesn_pressure_claimed", "sesn_pressure_failed"} {
		f.ephemeralComputer(sessionID, false)
		requests = append(requests, f.ensureRequest(sessionID))
	}
	f.claim(requests[2].ID, "worker_a")
	f.claim(requests[3].ID, "worker_a")
	f.requestObject(requests[3].ID, "fail")
	if _, err := f.admin.ExecContext(f.ctx, `UPDATE computer_requests SET created_at=clock_timestamp()-interval '30 seconds' WHERE id=$1`, requests[0].ID); err != nil {
		t.Fatal(err)
	}
	second := dbconnect.NewClientForTesting(storagetest.OpenRuntimeRoleDBWithTracer(t, f.hubDB, nil))
	for i, database := range []*dbconnect.Client{f.client, second} {
		metrics, err := requestPressure(database)(f.ctx)
		if err != nil {
			t.Fatal(err)
		}
		values := map[string]float64{}
		for _, metric := range metrics {
			values[metric.Name] = metric.Value
		}
		if values["computerhub_controller_requests_queued"] != 2 || values["computerhub_controller_requests_in_progress"] != 1 ||
			math.Abs(values["computerhub_controller_requests_oldest_queued_seconds"]-30) > 1 {
			t.Fatalf("hub server %d read pressure %v; want two queued, the oldest 30 seconds within a second, and one in progress", i, values)
		}
	}
}

func TestControllerFailCountsOnceAtTheRequestPressurePoint(t *testing.T) {
	f := newHubFixture(t, 720*time.Hour)
	var records bytes.Buffer
	telemetry := workload.NewTelemetry(workload.TelemetryOptions{Service: ServiceName, Logger: workload.NewLogger(&records, ServiceName, "test", "unit"), SampleRatio: 1})
	t.Cleanup(workload.InstallTelemetry(telemetry))
	f.ephemeralComputer("sesn_fail_counted", false)
	request := f.ensureRequest("sesn_fail_counted")
	f.claim(request.ID, "worker_a")
	f.requestObject(request.ID, "fail")
	f.requestObject(request.ID, "fail")
	if failed := metricValue(t, f.replicas[hubTestReplica].metrics, "computerhub_controller_requests_rejected_total", "failed"); failed != 1 {
		t.Fatalf("computerhub_controller_requests_rejected_total{cause=failed} = %v; want 1", failed)
	}
	var started []map[string]any
	decoder := json.NewDecoder(&records)
	for decoder.More() {
		var record map[string]any
		if err := decoder.Decode(&record); err != nil {
			t.Fatal(err)
		}
		if record["event"] == "pressure.rejecting_started" {
			started = append(started, record)
		}
	}
	if len(started) != 1 || started[0]["pressure.point"] != "computerhub_controller_requests" || started[0]["pressure.cause"] != "failed" {
		t.Fatalf("pressure records = %v; want one rejecting_started for failed", started)
	}
}

func TestFreshClaimEndsAQuietRequestRejectionEpisode(t *testing.T) {
	f := newHubFixture(t, 720*time.Hour)
	lines := &lockedBuffer{}
	t.Cleanup(workload.InstallTelemetry(workload.NewTelemetry(workload.TelemetryOptions{
		Service: ServiceName, Logger: workload.NewLogger(lines, ServiceName, "test", "unit"),
	})))
	metrics := f.replicas[hubTestReplica].metrics
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	metrics.requests.WithClock(func() time.Time { return now })
	f.ephemeralComputer("sesn_claim_admission", false)
	request := f.ensureRequest("sesn_claim_admission")
	metrics.requestFailed(f.ctx)
	now = now.Add(59 * time.Second)
	f.claim(request.ID, "worker_a")
	countEnded := func() int {
		count := 0
		decoder := json.NewDecoder(bytes.NewBufferString(lines.String()))
		for decoder.More() {
			var record map[string]any
			if err := decoder.Decode(&record); err != nil {
				t.Fatal(err)
			}
			if record["event"] == "pressure.rejecting_ended" {
				if record["pressure.point"] != requestsPoint || record["pressure.cause"] != requestCauseFailed || record["pressure.rejected"] != float64(1) {
					t.Fatalf("episode: %v", record)
				}
				count++
			}
		}
		return count
	}
	if countEnded() != 0 {
		t.Fatal("episode ended before 60 quiet seconds")
	}
	now = now.Add(time.Second)
	f.claim(request.ID, "worker_a")
	if countEnded() != 0 {
		t.Fatal("claim replay counted as admission")
	}
	f.ephemeralComputer("sesn_claim_after_quiet", false)
	fresh := f.ensureRequest("sesn_claim_after_quiet")
	f.claim(fresh.ID, "worker_b")
	if countEnded() != 1 {
		t.Fatalf("quiet episode did not end on fresh claim: %s", lines.String())
	}
	if count := metricValue(t, metrics, "computerhub_controller_requests_queue_wait_seconds_count", ""); count != 2 {
		t.Fatalf("queue wait count = %v", count)
	}
}
