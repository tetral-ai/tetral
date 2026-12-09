package computerhub

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/enginetest"
	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/workload"
)

func (f *hubFixture) persistentComputer(cli *enginetest.CLI, sessionID string) {
	f.t.Helper()
	f.sessionWithoutComputer(sessionID)
	if _, err := f.admin.ExecContext(f.ctx, `INSERT INTO computers
		(workspace_id,session_id,id,kind,isolation,instance_id,current_instance_id,working_directory,networking,drive_exclude,association_state,execution_state)
		VALUES ($1,$2,$3,'persistent','sandboxed',$4,$4,'/Users/me/shop','{"type":"unrestricted"}','[]','attached','waiting')`,
		string(f.ws), sessionID, "comp_"+sessionID, cli.InstanceID); err != nil {
		f.t.Fatal(err)
	}
}

func (f *hubFixture) sessionWithoutComputer(sessionID string) {
	f.t.Helper()
	sessionfixture.SeedRuntimeAPISession(f.t, f.admin, string(f.ws), sessionID, "sthr_"+sessionID)
	if _, err := f.admin.ExecContext(f.ctx, `DELETE FROM computers WHERE workspace_id=$1 AND session_id=$2`, string(f.ws), sessionID); err != nil {
		f.t.Fatal(err)
	}
}

func prepareOn(t *testing.T, s *testStream) (enginetest.Event, protocol.SessionPreparePayload) {
	t.Helper()
	event := s.next()
	payload, ok := event.Envelope.Payload.(protocol.SessionPreparePayload)
	if !ok {
		t.Fatalf("event = %s; want session.prepare", event.Data)
	}
	return event, payload
}

func (f *hubFixture) report(cli *enginetest.CLI, prepare enginetest.Event, messageID string, fill func(*protocol.SessionStatus)) enginetest.Response {
	f.t.Helper()
	payload := prepare.Envelope.Payload.(protocol.SessionPreparePayload)
	status := protocol.SessionStatus{ConnectionID: prepare.Envelope.ConnectionID, MessageID: messageID, RequestMessageID: prepare.Envelope.MessageID,
		SessionID: payload.SessionID, BindingID: payload.BindingID}
	fill(&status)
	response, err := cli.Post(f.ctx, "/v1/client/session-status", protocol.Encode(status))
	if err != nil {
		f.t.Fatal(err)
	}
	return response
}

func acknowledged(t *testing.T, response enginetest.Response, messageID string) {
	t.Helper()
	ack, err := response.Acknowledgement()
	if err != nil || response.Status != http.StatusOK || ack.MessageID != messageID {
		t.Fatalf("report %s = %d %s, %v; want its ACK", messageID, response.Status, response.Body, err)
	}
}

func prepared(cwd string) func(*protocol.SessionStatus) {
	return func(s *protocol.SessionStatus) { s.Status, s.Cwd = "prepared", protocol.Some(cwd) }
}

func failed(code string) func(*protocol.SessionStatus) {
	return func(s *protocol.SessionStatus) {
		s.Status, s.Error = "failed", protocol.Some(protocol.PreparationError{Code: code, Message: "the preparation failed: " + code})
	}
}

func (f *hubFixture) sessionErrors(sessionID string) []map[string]any {
	f.t.Helper()
	rows, err := f.admin.QueryContext(f.ctx, `SELECT payload_json, processed_at IS NOT NULL FROM session_events
		WHERE session_id=$1 AND session_thread_id IS NULL AND type='session.error' ORDER BY sequence`, sessionID)
	if err != nil {
		f.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var errs []map[string]any
	for rows.Next() {
		var payload string
		var processed bool
		var event struct {
			Error map[string]any `json:"error"`
		}
		if err := rows.Scan(&payload, &processed); err != nil || json.Unmarshal([]byte(payload), &event) != nil {
			f.t.Fatalf("session.error %s: %v", payload, err)
		}
		if !processed {
			f.t.Fatalf("session.error %s is unprocessed; a Session error is written processed", payload)
		}
		errs = append(errs, event.Error)
	}
	return errs
}

func (f *hubFixture) row(query string, args ...any) map[string]any {
	f.t.Helper()
	var raw []byte
	if err := f.admin.QueryRowContext(f.ctx, `SELECT row_to_json(r)::text FROM (`+query+`) r`, args...).Scan(&raw); err != nil {
		f.t.Fatal(err)
	}
	var value map[string]any
	if err := json.Unmarshal(raw, &value); err != nil {
		f.t.Fatal(err)
	}
	return value
}

func (f *hubFixture) bindingState(bindingID string) string {
	return f.row(`SELECT state FROM computer_bindings WHERE binding_id=$1`, bindingID)["state"].(string)
}

func TestFailedPreparationIsPreparedAgain(t *testing.T) {
	t.Parallel()
	f := newHubFixture(t, 720*time.Hour)
	cli := f.persistentInstance(time.Time{})
	f.persistentComputer(cli, "sesn_again")
	stream := f.open(cli)
	f.acceptReady(cli, stream, "ready_1")
	first, firstPayload := prepareOn(t, stream)
	if firstPayload.SessionID != "sesn_again" || firstPayload.Cwd != "/Users/me/shop" || firstPayload.CreateCwd.Set ||
		len(firstPayload.Drives) != 0 || len(firstPayload.DriveExclude) != 0 {
		t.Fatalf("persistent computer session.prepare = %s", first.Data)
	}
	for i, change := range []func(*protocol.SessionStatus){
		func(s *protocol.SessionStatus) { s.ConnectionID = "conn_other" },
		func(s *protocol.SessionStatus) { s.SessionID = "sesn_other" },
		func(s *protocol.SessionStatus) { s.RequestMessageID = "msg_other" },
	} {
		before := f.row(`SELECT state,reported_at FROM computer_bindings WHERE binding_id=$1`, firstPayload.BindingID)
		response := f.report(cli, first, fmt.Sprintf("status_wrong_%d", i), func(s *protocol.SessionStatus) {
			prepared("/wrong")(s)
			change(s)
		})
		if response.Status < 400 || response.Status >= 500 {
			t.Fatalf("wrong preparation identity = %d %s; want client refusal", response.Status, response.Body)
		}
		after := f.row(`SELECT state,reported_at FROM computer_bindings WHERE binding_id=$1`, firstPayload.BindingID)
		if fmt.Sprint(before) != fmt.Sprint(after) {
			t.Fatalf("refused report changed binding: %v -> %v", before, after)
		}
		if row := f.row(`SELECT execution_state,cwd,error_code FROM computers WHERE id='comp_sesn_again'`); row["execution_state"] != "preparing" || row["cwd"] != nil || row["error_code"] != nil {
			t.Fatalf("refused report changed computer: %v", row)
		}
	}
	acknowledged(t, f.report(cli, first, "status_1", failed("cwd_not_found")), "status_1")
	failedWith := func(after, code, bindingID string) {
		t.Helper()
		row := f.row(`SELECT execution_state,error_code,binding_id FROM computers WHERE id='comp_sesn_again'`)
		if row["execution_state"] != "failed" || row["error_code"] != code || row["binding_id"] != bindingID {
			t.Fatalf("computer after %s = %v; want failed with %s on binding %s", after, row, code, bindingID)
		}
	}
	failedWith("the failure", "cwd_not_found", firstPayload.BindingID)
	for _, refused := range []func(*protocol.SessionStatus){
		func(s *protocol.SessionStatus) { s.Status = "closed" },
		func(s *protocol.SessionStatus) { prepared("/Users/me/shop")(s); s.BindingID = "bind_0000000000000000" },
	} {
		requireClientError(t, f.report(cli, first, "status_refused", refused), nil, protocol.ErrorUnknownInstruction)
	}
	if count := f.instanceRead(cli.InstanceID)["binding_count"]; count != float64(0) {
		t.Fatalf("binding_count of a failed preparation = %v; want 0", count)
	}
	errs := f.sessionErrors("sesn_again")
	if len(errs) != 1 || errs[0]["type"] != "computer_preparation_error" || errs[0]["computer_id"] != "comp_sesn_again" || errs[0]["code"] != "cwd_not_found" ||
		errs[0]["message"] != "the preparation failed: cwd_not_found" || errs[0]["retry_status"].(map[string]any)["type"] != "retrying" {
		t.Fatalf("Session errors = %v; want one computer_preparation_error", errs)
	}

	prepareAgain := func() {
		f.ownerTx(func(tx *dbconnect.Tx) error {
			issued, err := computer.PrepareAgain(f.ctx, tx, f.ws, "sesn_again", "comp_sesn_again")
			if err == nil && !issued {
				t.Fatal("PrepareAgain issued nothing")
			}
			return err
		})
	}
	prepareAgain()
	second, secondPayload := prepareOn(t, stream)
	if secondPayload.BindingID == firstPayload.BindingID || f.bindingState(firstPayload.BindingID) != computer.BindingInvalid {
		t.Fatalf("preparation again = %s, first binding %s", second.Data, f.bindingState(firstPayload.BindingID))
	}
	acknowledged(t, f.report(cli, second, "status_2", failed("cwd_not_found")), "status_2")
	failedWith("the same failure again", "cwd_not_found", secondPayload.BindingID)
	if errs := f.sessionErrors("sesn_again"); len(errs) != 1 {
		t.Fatalf("Session errors after the same failure again = %v; want still one", errs)
	}
	prepareAgain()
	changedFailure, changedPayload := prepareOn(t, stream)
	acknowledged(t, f.report(cli, changedFailure, "status_changed_failure", failed("cwd_inaccessible")), "status_changed_failure")
	failedWith("a different failure", "cwd_inaccessible", changedPayload.BindingID)
	if errs := f.sessionErrors("sesn_again"); len(errs) != 2 || errs[1]["type"] != "computer_preparation_error" || errs[1]["code"] != "cwd_inaccessible" {
		t.Fatalf("Session errors after different failure = %v; want one additional cwd_inaccessible", errs)
	}
	prepareAgain()
	third, thirdPayload := prepareOn(t, stream)
	acknowledged(t, f.report(cli, third, "status_3", prepared("/Users/me/shop")), "status_3")
	computerRow := f.row(`SELECT execution_state,cwd,error_code,last_failed_code,binding_id FROM computers WHERE id='comp_sesn_again'`)
	if computerRow["execution_state"] != "ready" || computerRow["cwd"] != "/Users/me/shop" || computerRow["error_code"] != nil ||
		computerRow["last_failed_code"] != nil || computerRow["binding_id"] != thirdPayload.BindingID {
		t.Fatalf("computer after the prepared report = %v", computerRow)
	}
	if count := f.instanceRead(cli.InstanceID)["binding_count"]; count != float64(1) {
		t.Fatalf("binding_count after the prepared report = %v; want 1", count)
	}

	events := f.count(`SELECT count(*) FROM session_events WHERE session_id='sesn_again'`)
	acknowledged(t, f.report(cli, first, "status_late_invalid", prepared("/Users/me/shop")), "status_late_invalid")
	if _, err := f.admin.ExecContext(f.ctx, `UPDATE computer_bindings SET state='closing' WHERE binding_id=$1`, thirdPayload.BindingID); err != nil {
		t.Fatal(err)
	}
	acknowledged(t, f.report(cli, third, "status_late_closing", prepared("/Users/me/elsewhere")), "status_late_closing")
	computerRow = f.row(`SELECT execution_state,cwd FROM computers WHERE id='comp_sesn_again'`)
	if f.bindingState(firstPayload.BindingID) != computer.BindingInvalid || f.bindingState(thirdPayload.BindingID) != computer.BindingClosing ||
		f.count(`SELECT count(*) FROM session_events WHERE session_id='sesn_again'`) != events ||
		computerRow["execution_state"] != "ready" || computerRow["cwd"] != "/Users/me/shop" {
		t.Fatalf("after late prepared reports for an invalid and a closing binding: computer %v; a binding, the computer or the Session's events changed", computerRow)
	}
}

func TestEphemeralPreparationFailuresWriteOneErrorPerComputer(t *testing.T) {
	t.Parallel()
	f := newHubFixture(t, 720*time.Hour)
	for _, sessionID := range []string{"sesn_path_a", "sesn_path_b"} {
		cli := f.ephemeralComputer(sessionID, true)
		stream := f.open(cli)
		f.acceptReady(cli, stream, "ready_1")
		prepare, payload := prepareOn(t, stream)
		if !payload.CreateCwd.Set || !payload.CreateCwd.Value || payload.Cwd != "/workspace" {
			t.Fatalf("ephemeral computer session.prepare = %s", prepare.Data)
		}
		acknowledged(t, f.report(cli, prepare, "status_1", failed("cwd_forbidden")), "status_1")
		if f.bindingState(payload.BindingID) != computer.BindingFailed {
			t.Fatalf("%s: a failed preparation left its binding %v", sessionID, f.bindingState(payload.BindingID))
		}
		if _, err := f.admin.ExecContext(f.ctx, `UPDATE instance_connections SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1`, stream.connectionID); err != nil {
			t.Fatal(err)
		}
		next := f.open(cli)
		f.acceptReady(cli, next, "ready_2")
		if again, repeated := prepareOn(t, next); repeated.BindingID == payload.BindingID || repeated.Cwd != payload.Cwd {
			t.Fatalf("the next connection's session.prepare = %s; want a new binding with the same cwd", again.Data)
		}
	}
	for _, sessionID := range []string{"sesn_path_a", "sesn_path_b"} {
		if errs := f.sessionErrors(sessionID); len(errs) != 1 || errs[0]["type"] != "computer_preparation_error" || errs[0]["code"] != "cwd_forbidden" || errs[0]["computer_id"] != "comp_"+sessionID {
			t.Fatalf("%s errors = %v; want one cwd_forbidden error of its computer", sessionID, errs)
		}
	}
}

func TestPreparedReportWritesEachFailureOnce(t *testing.T) {
	t.Parallel()
	f := newHubFixture(t, 720*time.Hour)
	cli := f.ephemeralComputer("sesn_failures", true)
	stream := f.open(cli)
	f.acceptReady(cli, stream, "ready_1")
	prepare, payload := prepareOn(t, stream)
	withFailures := func(s *protocol.SessionStatus) {
		prepared("/workspace")(s)
		s.DriveMountFailures = protocol.Some([]protocol.DriveMountFailure{{DriveID: "drive_a", Error: "mount a failed"}, {DriveID: "drive_b", Error: "mount b failed"}})
	}
	first := f.report(cli, prepare, "status_1", withFailures)
	acknowledged(t, first, "status_1")
	if replay := f.report(cli, prepare, "status_1", withFailures); replay.Status != http.StatusOK || string(replay.Body) != string(first.Body) {
		t.Fatalf("replay = %d %s; want the stored ACK", replay.Status, replay.Body)
	}
	errs := f.sessionErrors("sesn_failures")
	if len(errs) != 2 ||
		errs[0]["type"] != "drive_mount_error" || errs[0]["drive_id"] != "drive_a" || errs[0]["computer_id"] != "comp_sesn_failures" || errs[0]["message"] != "mount a failed" ||
		errs[0]["retry_status"].(map[string]any)["type"] != "retrying" ||
		errs[1]["type"] != "drive_mount_error" || errs[1]["drive_id"] != "drive_b" {
		t.Fatalf("Session errors = %v; want two drive_mount_error", errs)
	}
	if row := f.row(`SELECT execution_state,binding_id FROM computers WHERE id='comp_sesn_failures'`); row["execution_state"] != "ready" || row["binding_id"] != payload.BindingID {
		t.Fatalf("computer = %v; want ready on %s despite the failures", row, payload.BindingID)
	}

	if _, err := f.admin.ExecContext(f.ctx, `UPDATE instance_connections SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1`, stream.connectionID); err != nil {
		t.Fatal(err)
	}
	next := f.open(cli)
	f.acceptReady(cli, next, "ready_2")
	again, _ := prepareOn(t, next)
	acknowledged(t, f.report(cli, again, "status_2", func(s *protocol.SessionStatus) {
		prepared("/workspace")(s)
		s.DriveMountFailures = protocol.Some([]protocol.DriveMountFailure{{DriveID: "drive_a", Error: "mount a failed"}})
	}), "status_2")
	if errs = f.sessionErrors("sesn_failures"); len(errs) != 3 || errs[2]["type"] != "drive_mount_error" || errs[2]["drive_id"] != "drive_a" || errs[2]["computer_id"] != "comp_sesn_failures" {
		t.Fatalf("Session errors after the next preparation = %d, last %v; want one more drive_mount_error of drive_a", len(errs), errs[len(errs)-1])
	}
}

func TestOnlinePersistentComputerIsPreparedOnce(t *testing.T) {
	t.Parallel()
	f := newHubFixture(t, 720*time.Hour)
	cli := f.persistentInstance(time.Time{})
	stream := f.open(cli)
	f.acceptReady(cli, stream, "ready_1")
	f.persistentComputer(cli, "sesn_online")
	issue := func() bool {
		var issued *computer.Binding
		f.ownerTx(func(tx *dbconnect.Tx) error {
			var err error
			issued, err = computer.IssuePreparation(f.ctx, tx, f.ws, "sesn_online", "comp_sesn_online")
			return err
		})
		return issued != nil
	}
	if !issue() {
		t.Fatal("the addition's issuance sent no session.prepare")
	}
	prepare, payload := prepareOn(t, stream)
	acknowledged(t, f.report(cli, prepare, "status_1", prepared("/Users/me/shop")), "status_1")
	if row := f.row(`SELECT reported_at IS NOT NULL AS reported FROM connection_instructions WHERE message_id=$1`, prepare.Envelope.MessageID); row["reported"] != true {
		t.Fatalf("accepted report was not persisted on its instruction: %v", row)
	}
	if row := f.row(`SELECT first_session_report_at IS NOT NULL AS reported FROM instance_connections WHERE id=$1`, stream.connectionID); row["reported"] != true {
		t.Fatalf("accepted report was not persisted on its connection: %v", row)
	}
	acknowledged(t, f.report(cli, prepare, "status_1", prepared("/Users/me/shop")), "status_1")
	if issue() {
		t.Fatal("a prepared computer was prepared again")
	}
	computerRow := f.row(`SELECT execution_state,binding_id FROM computers WHERE id='comp_sesn_online'`)
	if prepares := f.count(`SELECT count(*) FROM connection_instructions WHERE type='session.prepare'`); prepares != 1 ||
		computerRow["execution_state"] != "ready" || computerRow["binding_id"] != payload.BindingID {
		t.Fatalf("after the prepared report: %d session.prepare instructions, computer %v; want 1 and ready on %s", prepares, computerRow, payload.BindingID)
	}
}

func TestPreparationWaitsWithoutATimeout(t *testing.T) {
	t.Parallel()
	f := newHubFixture(t, 720*time.Hour)
	var clis []*enginetest.CLI
	var prepares []enginetest.Event
	for _, sessionID := range []string{"sesn_wait_ok", "sesn_wait_fail"} {
		cli := f.persistentInstance(time.Time{})
		f.persistentComputer(cli, sessionID)
		stream := f.open(cli)
		f.acceptReady(cli, stream, "ready_1")
		prepare, _ := prepareOn(t, stream)
		clis, prepares = append(clis, cli), append(prepares, prepare)
	}
	f.clock.Advance(10 * time.Minute)
	if waiting := f.count(`SELECT count(*) FROM computer_bindings WHERE state='preparing'`); waiting != 2 {
		t.Fatalf("preparing bindings after 10 minutes = %d; want 2", waiting)
	}
	acknowledged(t, f.report(clis[0], prepares[0], "status_1", prepared("/Users/me/shop")), "status_1")
	acknowledged(t, f.report(clis[1], prepares[1], "status_1", failed("cwd_inaccessible")), "status_1")
	if ok, bad := f.row(`SELECT execution_state FROM computers WHERE id='comp_sesn_wait_ok'`), f.row(`SELECT execution_state FROM computers WHERE id='comp_sesn_wait_fail'`); ok["execution_state"] != "ready" || bad["execution_state"] != "failed" {
		t.Fatalf("computers after the late reports = %v and %v; want ready and failed", ok, bad)
	}
}

func TestSessionComputerColdStartUsesStoredTimes(t *testing.T) {
	lines := &lockedBuffer{}
	telemetry := workload.NewTelemetry(workload.TelemetryOptions{Service: ServiceName, Logger: workload.NewLogger(lines, ServiceName, "test", "unit")})
	t.Cleanup(workload.InstallTelemetry(telemetry))
	f := newHubFixture(t, 720*time.Hour)
	other := f.addReplica("computer-hub-test-1")
	f.ephemeralComputer("sesn_cold", false)
	request := f.ensureRequest("sesn_cold")
	claim := f.claim(request.ID, "worker_1")
	cli := f.cli(claim.Bootstrap.InstanceID, claim.Bootstrap.CredentialID)
	stream := f.openClientStream(other.url, cli, cli.EventsQuery("", nil), false)
	f.acceptReady(cli, stream, "ready_1")
	prepare, payload := prepareOn(t, stream)

	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, statement := range []struct {
		query string
		args  []any
	}{
		{`UPDATE computer_requests SET created_at=$2,pending_since=$2,claimed_at=$3,first_claimed_at=$3 WHERE id=$1`, []any{request.ID, base, base.Add(3 * time.Second)}},
		{`UPDATE instance_connections SET ready_accepted_at=$2 WHERE id=$1`, []any{stream.connectionID, base.Add(23 * time.Second)}},
	} {
		if _, err := f.admin.ExecContext(f.ctx, statement.query, statement.args...); err != nil {
			t.Fatal(err)
		}
	}
	at := *cli
	at.BaseURL = other.url
	acknowledged(t, f.report(&at, prepare, "status_1", prepared("/workspace")), "status_1")
	var created, reported time.Time
	if err := f.admin.QueryRowContext(f.ctx, `SELECT created_at,reported_at FROM computer_bindings WHERE binding_id=$1`, payload.BindingID).Scan(&created, &reported); err != nil {
		t.Fatal(err)
	}
	records := sessionComputerColdStarts(lines.String())
	if len(records) != 1 || records[0]["cold_start.start_kind"] != "new" || records[0]["outcome"] != "ok" || records[0]["request_ms"] != float64(3000) ||
		records[0]["instance_ms"] != float64(20000) || records[0]["prepare_ms"] != float64(reported.Sub(created).Milliseconds()) {
		t.Fatalf("cold start records = %v; want request 3000, instance 20000 and prepare %d ms", records, reported.Sub(created).Milliseconds())
	}
	samples := coldStartSamples(t, telemetry, "session_computer")
	if samples["scope total"] != 1 || samples["scope engine"] != 1 || samples["sum engine"] != reported.Sub(created).Seconds() ||
		samples["sum total"] != (23*time.Second+reported.Sub(created)).Seconds() {
		t.Fatalf("cold start samples = %v", samples)
	}

	reconnect := func(messageID string) (*testStream, enginetest.Event) {
		if _, err := f.admin.ExecContext(f.ctx, `UPDATE instance_connections SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE instance_id=$1 AND ended_at IS NULL`, cli.InstanceID); err != nil {
			t.Fatal(err)
		}
		next := f.open(cli)
		f.acceptReady(cli, next, messageID)
		event, _ := prepareOn(t, next)
		return next, event
	}

	if _, err := f.admin.ExecContext(f.ctx, `UPDATE computer_bindings SET state='failed',error_code='cwd_not_found',error_message='gone' WHERE binding_id=$1`, payload.BindingID); err != nil {
		t.Fatal(err)
	}
	f.ownerTx(func(tx *dbconnect.Tx) error {
		_, err := computer.PrepareAgain(f.ctx, tx, f.ws, "sesn_cold", "comp_sesn_cold")
		return err
	})
	again, _ := prepareOn(t, stream)
	acknowledged(t, f.report(&at, again, "status_2", prepared("/workspace")), "status_2")
	_, failing := reconnect("ready_2")
	acknowledged(t, f.report(cli, failing, "status_3", failed("cwd_not_found")), "status_3")
	records = sessionComputerColdStarts(lines.String())
	if len(records) != 3 || records[1]["cold_start.start_kind"] != "reloaded" || records[1]["outcome"] != "ok" || records[1]["request_ms"] != nil ||
		records[1]["instance_ms"] != nil || records[1]["prepare_ms"] == nil || records[2]["outcome"] != "cwd_not_found" ||
		records[2]["cold_start.start_kind"] != "reloaded" || records[2]["request_ms"] != nil || records[2]["instance_ms"] != nil || records[2]["prepare_ms"] == nil {
		t.Fatalf("cold start records = %v; want a reloaded one with prepare alone, then one ended by cwd_not_found", records)
	}
	if samples := coldStartSamples(t, telemetry, "session_computer"); samples["scope total"] != 2 || samples["phase prepare"] != 2 || samples["phase request"] != 1 {
		t.Fatalf("cold start samples = %v; want the failed one to observe nothing", samples)
	}
}

func sessionComputerColdStarts(logs string) []map[string]any {
	var records []map[string]any
	for _, record := range coldStartRecordsOf(logs) {
		if record["cold_start.kind"] == "session_computer" {
			records = append(records, record)
		}
	}
	return records
}

func TestPrepareAtTheSizeLimitFitsOneEvent(t *testing.T) {
	t.Parallel()
	f := newHubFixture(t, 720*time.Hour)
	cli := f.ephemeralComputer("sesn_limit", true)
	exclude := []computer.DriveExclude{{DriveID: "drive_limit", Paths: nil}}
	for i := 0; computer.PrepareEnvelopeSize("sesn_limit", computer.KindEphemeral, "/workspace", exclude, nil) < computer.PrepareEnvelopeLimit-600; i++ {
		exclude[0].Paths = append(exclude[0].Paths, longDrivePath(i, 500))
	}
	missing := computer.PrepareEnvelopeLimit - computer.PrepareEnvelopeSize("sesn_limit", computer.KindEphemeral, "/workspace", exclude, nil)
	exclude[0].Paths = append(exclude[0].Paths, longDrivePath(len(exclude[0].Paths), missing-3))
	if size := computer.PrepareEnvelopeSize("sesn_limit", computer.KindEphemeral, "/workspace", exclude, nil); size != computer.PrepareEnvelopeLimit {
		t.Fatalf("prepared size = %d; want exactly the limit", size)
	}
	if _, err := f.admin.ExecContext(f.ctx, `UPDATE computers SET drive_exclude=$2 WHERE id=$1`, "comp_sesn_limit", string(mustJSON(t, exclude))); err != nil {
		t.Fatal(err)
	}
	stream := f.open(cli)
	f.acceptReady(cli, stream, "ready_1")
	event, payload := prepareOn(t, stream)
	if len(event.Data) > computer.PrepareEnvelopeLimit || len(payload.DriveExclude) != 1 || len(payload.DriveExclude[0].Paths) != len(exclude[0].Paths) {
		t.Fatalf("session.prepare event of %d bytes with %d exclusions", len(event.Data), len(payload.DriveExclude))
	}
}

func longDrivePath(i, n int) string {
	path := []byte(fmt.Sprintf("p%05d", i) + strings.Repeat("a", n-6))
	for at := 250; at < n-1; at += 251 {
		path[at] = '/'
	}
	return string(path)
}

func TestSessionComputerPhasesAreVisibleBeforeThePreparationReport(t *testing.T) {
	lines := &lockedBuffer{}
	t.Cleanup(workload.InstallTelemetry(workload.NewTelemetry(workload.TelemetryOptions{
		Service: ServiceName, Logger: workload.NewLogger(lines, ServiceName, "test", "unit"),
	})))
	f := newHubFixture(t, 720*time.Hour)
	f.ephemeralComputer("sesn_live_phases", false)
	request := f.ensureRequest("sesn_live_phases")
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if _, err := f.admin.ExecContext(f.ctx, `UPDATE computer_requests SET created_at=$2 WHERE id=$1`, request.ID, base); err != nil {
		t.Fatal(err)
	}
	claim := f.claim(request.ID, "worker_1")
	var claimed time.Time
	if err := f.admin.QueryRowContext(f.ctx, `SELECT claimed_at FROM computer_requests WHERE id=$1`, request.ID).Scan(&claimed); err != nil {
		t.Fatal(err)
	}
	phases := func() []map[string]any {
		var result []map[string]any
		decoder := json.NewDecoder(strings.NewReader(lines.String()))
		for decoder.More() {
			var record map[string]any
			if err := decoder.Decode(&record); err != nil {
				t.Fatal(err)
			}
			if record["cold_start.kind"] == "session_computer" && (record["event"] == "cold_start.phase_started" || record["event"] == "cold_start.phase_completed") {
				result = append(result, record)
			}
		}
		return result
	}
	beforeReady := phases()
	if len(beforeReady) != 2 || beforeReady[0]["request_ms"] != float64(claimed.Sub(base).Milliseconds()) || beforeReady[1]["cold_start.phase"] != "instance" || beforeReady[1]["event"] != "cold_start.phase_started" {
		t.Fatalf("held instance phase = %v", beforeReady)
	}
	f.claim(request.ID, "worker_1")
	if len(phases()) != 2 {
		t.Fatal("replayed claim emitted a transition")
	}
	cli := f.cli(claim.Bootstrap.InstanceID, claim.Bootstrap.CredentialID)
	stream := f.open(cli)
	f.acceptReady(cli, stream, "ready_1")
	prepare, payload := prepareOn(t, stream)
	var accepted time.Time
	if err := f.admin.QueryRowContext(f.ctx, `SELECT ready_accepted_at FROM instance_connections WHERE id=$1`, stream.connectionID).Scan(&accepted); err != nil {
		t.Fatal(err)
	}
	held := phases()
	if len(held) != 4 || held[2]["instance_ms"] != float64(accepted.Sub(claimed).Milliseconds()) || held[3]["cold_start.phase"] != "prepare" || held[3]["event"] != "cold_start.phase_started" || held[3]["binding.id"] != payload.BindingID {
		t.Fatalf("held preparation phase = %v", held)
	}
	if len(sessionComputerColdStarts(lines.String())) != 0 {
		t.Fatal("unfinished preparation emitted completion")
	}
	f.acceptReady(cli, stream, "ready_1")
	if len(phases()) != 4 {
		t.Fatal("replayed ready emitted a transition")
	}
	acknowledged(t, f.report(cli, prepare, "status_1", failed("cwd_not_found")), "status_1")
	var created, reported time.Time
	if err := f.admin.QueryRowContext(f.ctx, `SELECT created_at,reported_at FROM computer_bindings WHERE binding_id=$1`, payload.BindingID).Scan(&created, &reported); err != nil {
		t.Fatal(err)
	}
	ended := phases()
	if len(ended) != 5 || ended[4]["prepare_ms"] != float64(reported.Sub(created).Milliseconds()) {
		t.Fatalf("ended preparation = %v", ended)
	}
	acknowledged(t, f.report(cli, prepare, "status_1", failed("cwd_not_found")), "status_1")
	if len(phases()) != 5 {
		t.Fatal("replayed report emitted a transition")
	}
	if records := sessionComputerColdStarts(lines.String()); len(records) != 1 || records[0]["outcome"] != "cwd_not_found" {
		t.Fatalf("failed summary = %v", records)
	}
}

func TestRequestCreationReportsFreshStoredTransition(t *testing.T) {
	f := newHubFixture(t, 720*time.Hour)
	f.ephemeralComputer("sesn_request_created", false)
	var request computer.Request
	for _, wantCreated := range []bool{true, false} {
		f.ownerTx(func(tx *dbconnect.Tx) error {
			got, created, err := computer.EnsureRequest(f.ctx, tx, f.ws, "sesn_request_created", "comp_sesn_request_created")
			if err != nil {
				return err
			}
			if created != wantCreated || got.CreatedAt.IsZero() {
				t.Fatalf("creation facts = %v/%v", created, got.CreatedAt)
			}
			if request.ID != "" && request.ID != got.ID {
				t.Fatal("existing request changed")
			}
			request = got
			return nil
		})
	}
	lines := &lockedBuffer{}
	t.Cleanup(workload.InstallTelemetry(workload.NewTelemetry(workload.TelemetryOptions{Service: ServiceName, Logger: workload.NewLogger(lines, ServiceName, "test", "unit")})))
	computer.RecordRequestPhase(f.ctx, request, "request", time.Time{})
	var record map[string]any
	if err := json.Unmarshal([]byte(lines.String()), &record); err != nil {
		t.Fatal(err)
	}
	if record["event"] != "cold_start.phase_started" || record["cold_start.phase"] != "request" || record["session.id"] != request.SessionID || record["computer.id"] != request.ComputerID {
		t.Fatalf("request start = %v", record)
	}
}
