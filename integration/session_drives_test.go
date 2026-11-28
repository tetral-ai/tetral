package integration

import (
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/enginetest"
	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/drive"
	"github.com/tetral-ai/tetral/internal/kubernetes"
	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/queue"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	agentruntimev1 "github.com/tetral-ai/tetral/services/agent-runtime/gen/tetral/agent_runtime/v1"
	bridgev1 "github.com/tetral-ai/tetral/services/bridge/gen/tetral/bridge/v1"
	tetralcleanup "github.com/tetral-ai/tetral/services/cleanup"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
)

func (f *machineTools) createDrive() string {
	f.t.Helper()
	status, body := f.developer(http.MethodPost, "/v1/drives", `{}`)
	var object struct {
		ID string `json:"id"`
	}
	if status != http.StatusCreated || json.Unmarshal(body, &object) != nil || object.ID == "" {
		f.t.Fatalf("POST /v1/drives = %d %s", status, body)
	}
	return object.ID
}

func (f *machineTools) requireAnswer(method, path, body string, status int, errorType string) {
	f.t.Helper()
	got, response := f.developer(method, path, body)
	if got != status || !strings.Contains(string(response), `"type":"`+errorType+`"`) {
		f.t.Fatalf("%s %s = %d %s; want %d %s", method, path, got, response, status, errorType)
	}
}

func driveBody(driveID, access string) string {
	return `{"drive_id":` + quoteJSON(driveID) + `,"access":` + quoteJSON(access) + `}`
}

func (s *toolSession) bind(driveID, access string) {
	s.f.t.Helper()
	before := s.configGeneration()
	status, body := s.f.developer(http.MethodPost, "/v1/sessions/"+s.id+"/drives", driveBody(driveID, access))
	requireBindingBody(s.f.t, status, body, http.StatusCreated, driveID, access)
	s.takeConfigAfter(before)
}

func (s *toolSession) rebind(driveID, access string) {
	s.f.t.Helper()
	before := s.configGeneration()
	status, body := s.f.developer(http.MethodPost, "/v1/sessions/"+s.id+"/drives/"+driveID, `{"access":`+quoteJSON(access)+`}`)
	requireBindingBody(s.f.t, status, body, http.StatusOK, driveID, access)
	s.takeConfigAfter(before)
}

func (s *toolSession) unbind(driveID string) {
	s.f.t.Helper()
	before := s.configGeneration()
	if status, body := s.f.developer(http.MethodDelete, "/v1/sessions/"+s.id+"/drives/"+driveID, ""); status != http.StatusNoContent {
		s.f.t.Fatalf("DELETE drive %s = %d %s; want 204", driveID, status, body)
	}
	s.takeConfigAfter(before)
}

func requireBindingBody(t testing.TB, status int, body []byte, want int, driveID, access string) {
	t.Helper()
	var object map[string]any
	if status != want || json.Unmarshal(body, &object) != nil || !reflect.DeepEqual(object, map[string]any{"drive_id": driveID, "access": access}) {
		t.Fatalf("binding answer = %d %s; want %d with exactly {drive_id: %s, access: %s}", status, body, want, driveID, access)
	}
}

func (f *machineTools) sessionDrives(sessionID string) []protocol.DriveBinding {
	f.t.Helper()
	status, body := f.developer(http.MethodGet, "/v1/sessions/"+sessionID, "")
	return decodeSessionDrives(f.t, status, body)
}

func decodeSessionDrives(t testing.TB, status int, body []byte) []protocol.DriveBinding {
	t.Helper()
	var object struct {
		Drives []struct {
			DriveID string `json:"drive_id"`
			Access  string `json:"access"`
		} `json:"drives"`
	}
	if status != http.StatusOK || json.Unmarshal(body, &object) != nil || object.Drives == nil {
		t.Fatalf("Session object = %d %s; want one with drives", status, body)
	}
	drives := []protocol.DriveBinding{}
	for _, d := range object.Drives {
		drives = append(drives, protocol.DriveBinding{DriveID: d.DriveID, Access: d.Access})
	}
	return drives
}

func sorted(drives ...protocol.DriveBinding) []protocol.DriveBinding {
	sort.Slice(drives, func(i, j int) bool { return drives[i].DriveID < drives[j].DriveID })
	return drives
}

func rw(driveID string) protocol.DriveBinding {
	return protocol.DriveBinding{DriveID: driveID, Access: "read_write"}
}

func ro(driveID string) protocol.DriveBinding {
	return protocol.DriveBinding{DriveID: driveID, Access: "read_only"}
}

func (f *machineTools) drivesSent(sessionID string) int {
	f.t.Helper()
	return f.count(`SELECT count(*) FROM connection_instructions WHERE type='session.drives'
		AND convert_from(envelope,'UTF8')::jsonb#>>'{payload,session_id}'=$1`, sessionID)
}

func (f *machineTools) driveSet(bindingID string) []protocol.DriveBinding {
	f.t.Helper()
	var drives []protocol.DriveBinding
	f.ownerTx(func(tx *dbconnect.Tx) error {
		var err error
		drives, err = drive.BindingDriveSet(f.ctx, tx, f.ws, bindingID)
		return err
	})
	return drives
}

func (f *machineTools) bindingOf(computerID string) string {
	f.t.Helper()
	return f.computerRow(computerID)["binding_id"].(string)
}

func (s *toolSession) running() {
	s.f.t.Helper()
	s.f.exec(`UPDATE session_runtime_status SET status='running' WHERE workspace_id=$1 AND session_id=$2`, string(s.f.ws), s.id)
}

func (st *cliStream) drivesInstruction(bindingID string, drives []protocol.DriveBinding) enginetest.Event {
	st.f.t.Helper()
	event := st.next()
	payload, ok := event.Envelope.Payload.(protocol.SessionDrivesPayload)
	if !ok || payload.BindingID != bindingID || !reflect.DeepEqual(payload.Drives, drives) {
		st.f.t.Fatalf("event = %s; want session.drives to %s with %v", event.Data, bindingID, drives)
	}
	return event
}

func (st *cliStream) nextPrepare(drives []protocol.DriveBinding) enginetest.Event {
	st.f.t.Helper()
	event := st.next()
	payload, ok := event.Envelope.Payload.(protocol.SessionPreparePayload)
	if !ok || !reflect.DeepEqual(payload.Drives, drives) {
		st.f.t.Fatalf("event = %s; want session.prepare with %v", event.Data, drives)
	}
	return event
}

func (st *cliStream) appliedReport(event enginetest.Event, messageID string) protocol.SessionStatus {
	payload := event.Envelope.Payload.(protocol.SessionDrivesPayload)
	return protocol.SessionStatus{ConnectionID: st.connectionID, MessageID: messageID, RequestMessageID: event.Envelope.MessageID,
		SessionID: payload.SessionID, BindingID: payload.BindingID, Status: "applied"}
}

func (st *cliStream) applied(event enginetest.Event, messageID string) {
	st.f.t.Helper()
	report := st.appliedReport(event, messageID)
	st.held(enginetest.CaseApplied, event, protocol.Encode(report))
	st.post(report)
}

func (st *cliStream) refusedReport(report protocol.SessionStatus) {
	st.f.t.Helper()
	response, err := st.cli.Post(st.f.ctx, "/v1/client/session-status", protocol.Encode(report))
	if err != nil {
		st.f.t.Fatal(err)
	}
	if failure, err := response.Error(); response.Status != http.StatusConflict || err != nil || failure.Code != protocol.ErrorUnknownInstruction {
		st.f.t.Fatalf("report = %d %s; want 409 unknown_instruction", response.Status, response.Body)
	}
}

func (s *toolSession) padPrepare(computerID string, drives []protocol.DriveBinding, size int) {
	s.f.t.Helper()
	exclude := []computer.DriveExclude{}
	if size > 0 {
		paths := make([]string, 65)
		for i := range paths {
			paths[i] = paddingPath(i, 1000)
		}
		exclude = []computer.DriveExclude{{DriveID: "drive_padding", Paths: paths}}
		over := computer.PrepareEnvelopeSize(s.id, computer.KindUser, "/Users/me/shop", exclude, nil, drives) - size
		paths[64] = paddingPath(64, 1000-over)
		if got := computer.PrepareEnvelopeSize(s.id, computer.KindUser, "/Users/me/shop", exclude, nil, drives); got != size {
			s.f.t.Fatalf("padded session.prepare is %d bytes; want %d", got, size)
		}
	}
	raw, err := json.Marshal(exclude)
	if err != nil {
		s.f.t.Fatal(err)
	}
	s.f.exec(`UPDATE computers SET drive_exclude=$2 WHERE id=$1`, computerID, string(raw))
}

func paddingPath(i, n int) string {
	path := []byte(strings.Repeat("a", n))
	path[0], path[1] = byte('a'+i%26), byte('a'+i/26)
	for at := 200; at < n-1; at += 200 {
		path[at] = '/'
	}
	return string(path)
}

func TestSessionDriveRoutesAnswerTheirTable(t *testing.T) {
	f := newMachineTools(t)
	s := f.session()
	s.idle()
	team, notes, deleted := f.createDrive(), f.createDrive(), f.createDrive()
	if status, body := f.developer(http.MethodDelete, "/v1/drives/"+deleted, ""); status != http.StatusNoContent {
		t.Fatalf("deleting a drive = %d %s; want 204", status, body)
	}

	create := func(send func(method, path, body string) (int, []byte), drives string) (int, []byte) {
		return send(http.MethodPost, "/v1/sessions", `{"agent":"agent_`+s.id+`","vault_ids":[],"computers":[{"environment_id":"env_`+s.id+`"}],"drives":`+drives+`}`)
	}
	sessions, drives := f.count(`SELECT count(*) FROM sessions`), f.count(`SELECT count(*) FROM drives`)
	for _, row := range []struct {
		name, drives string
		send         func(method, path, body string) (int, []byte)
		status       int
		errorType    string
	}{
		{"a drive listed twice", "[" + driveBody(team, "read_only") + "," + driveBody(team, "read_write") + "]", f.developer, http.StatusBadRequest, "invalid_request_error"},
		{"another access", "[" + driveBody(team, "write") + "]", f.developerOutside, http.StatusBadRequest, "invalid_request_error"},
		{"no access", `[{"drive_id":` + quoteJSON(team) + `}]`, f.developerOutside, http.StatusBadRequest, "invalid_request_error"},
		{"a drive that does not exist", "[" + driveBody("drive_missing", "read_only") + "]", f.developer, http.StatusNotFound, "not_found_error"},
		{"a deleted drive", "[" + driveBody(deleted, "read_only") + "]", f.developer, http.StatusNotFound, "not_found_error"},
	} {
		if status, body := create(row.send, row.drives); status != row.status || !strings.Contains(string(body), `"type":"`+row.errorType+`"`) {
			t.Fatalf("creation with %s = %d %s; want %d %s", row.name, status, body, row.status, row.errorType)
		}
	}
	if f.count(`SELECT count(*) FROM sessions`) != sessions || f.count(`SELECT count(*) FROM drives`) != drives {
		t.Fatal("a refused creation left a Session or created a drive")
	}
	status, body := f.developer(http.MethodPost, "/v1/sessions", `{"agent":"agent_`+s.id+`","vault_ids":[],"computers":[{"environment_id":"env_`+s.id+`"}]}`)
	if got := decodeSessionDrives(t, status, body); len(got) != 0 || f.count(`SELECT count(*) FROM drives`) != drives {
		t.Fatalf("a Session created without drives binds %v; want none, and no drive created for it", got)
	}
	docs, specs := f.createDrive(), f.createDrive()
	status, body = create(f.developer, "["+driveBody(specs, "read_write")+","+driveBody(docs, "read_only")+"]")
	if got, want := decodeSessionDrives(t, status, body), sorted(rw(specs), ro(docs)); !reflect.DeepEqual(got, want) {
		t.Fatalf("created Session drives = %v; want %v", got, want)
	}

	s.running()
	f.requireAnswer(http.MethodPost, "/v1/sessions/"+s.id+"/drives", driveBody(team, "read_write"), http.StatusConflict, "invalid_request_error")
	s.idle()
	computerID, stream := s.preparedUserComputer("routes")
	bindingID := f.bindingOf(computerID)
	s.bind(team, "read_write")
	stream.drivesInstruction(bindingID, []protocol.DriveBinding{rw(team)})
	for _, access := range []string{"read_write", "read_only"} {
		f.requireAnswer(http.MethodPost, "/v1/sessions/"+s.id+"/drives", driveBody(team, access), http.StatusConflict, "invalid_request_error")
	}
	s.rebind(team, "read_write")
	stream.quiet(300 * time.Millisecond)
	s.rebind(team, "read_only")
	stream.drivesInstruction(bindingID, []protocol.DriveBinding{ro(team)})
	f.requireAnswer(http.MethodPost, "/v1/sessions/"+s.id+"/drives/"+notes, `{"access":"read_only"}`, http.StatusNotFound, "not_found_error")
	f.requireAnswer(http.MethodDelete, "/v1/sessions/"+s.id+"/drives/"+notes, "", http.StatusNotFound, "not_found_error")
	f.requireAnswer(http.MethodDelete, "/v1/drives/"+team, "", http.StatusConflict, "invalid_request_error")
	s.unbind(team)
	stream.drivesInstruction(bindingID, []protocol.DriveBinding{})
	s.bind(team, "read_write")
	stream.drivesInstruction(bindingID, []protocol.DriveBinding{rw(team)})
	s.unbind(team)
	applied := stream.drivesInstruction(bindingID, []protocol.DriveBinding{})
	if status, body := f.developer(http.MethodDelete, "/v1/drives/"+team, ""); status != http.StatusNoContent {
		t.Fatalf("deleting the unbound drive = %d %s; want 204", status, body)
	}
	if got := f.sessionDrives(s.id); len(got) != 0 {
		t.Fatalf("Session drives after removing the last one = %v; want none", got)
	}
	stream.applied(applied, "applied_routes")

	sent := f.drivesSent(s.id)
	s.padPrepare(computerID, []protocol.DriveBinding{}, 65536-20)
	f.requireAnswer(http.MethodPost, "/v1/sessions/"+s.id+"/drives", driveBody(notes, "read_only"), http.StatusBadRequest, "invalid_request_error")
	s.padPrepare(computerID, []protocol.DriveBinding{ro(notes)}, 65536)
	s.bind(notes, "read_only")
	s.padPrepare(computerID, nil, 0)
	stream.drivesInstruction(bindingID, []protocol.DriveBinding{ro(notes)})
	s.unbind(notes)
	stream.drivesInstruction(bindingID, []protocol.DriveBinding{})
	logs := f.createDrive()
	s.padPrepare(computerID, []protocol.DriveBinding{ro(logs)}, 65536)
	if got := f.driveSet(bindingID); !reflect.DeepEqual(got, []protocol.DriveBinding{ro(notes)}) {
		t.Fatalf("binding drive set = %v; want the unapplied %s", got, notes)
	}
	f.requireAnswer(http.MethodPost, "/v1/sessions/"+s.id+"/drives", driveBody(logs, "read_only"), http.StatusBadRequest, "invalid_request_error")
	if f.count(`SELECT count(*) FROM session_drive_bindings WHERE session_id=$1`, s.id) != 0 || f.drivesSent(s.id) != sent+2 {
		t.Fatal("a refused addition stored a binding or sent session.drives")
	}
	stream.quiet(300 * time.Millisecond)
}

func TestADriveChangeDuringTheFirstPreparationKeepsTheNextPrepareWithinItsLimit(t *testing.T) {
	f := newMachineTools(t)
	s := f.session()
	s.idle()
	first, second := f.createDrive(), f.createDrive()
	s.bind(first, "read_only")
	cli := f.userInstance("first-preparation")
	stream := f.connect(cli, everyTool)
	computerID := s.userComputer(cli)
	f.ownerTx(func(tx *dbconnect.Tx) error {
		_, err := computer.IssuePreparation(f.ctx, tx, f.ws, s.id, computerID)
		return err
	})
	prepare := stream.nextPrepare([]protocol.DriveBinding{ro(first)})
	s.unbind(first)

	both := sorted(ro(first), ro(second))
	s.padPrepare(computerID, both, 65537)
	f.requireAnswer(http.MethodPost, "/v1/sessions/"+s.id+"/drives", driveBody(second, "read_only"), http.StatusBadRequest, "invalid_request_error")
	if got := f.sessionDrives(s.id); len(got) != 0 {
		t.Fatalf("Session drives after the refused change = %v; want none", got)
	}
	s.padPrepare(computerID, both, 65536)
	s.bind(second, "read_only")

	stream.report(prepare, "")
	stream.drivesInstruction(prepare.Envelope.Payload.(protocol.SessionPreparePayload).BindingID, []protocol.DriveBinding{ro(second)})
	f.exec(`UPDATE instance_connections SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1`, stream.connectionID)
	stream.close()
	next := f.connect(cli, everyTool)
	if event := next.nextPrepare(both); len(event.Data) > computer.PrepareEnvelopeLimit {
		t.Fatalf("the new connection's session.prepare is %d bytes", len(event.Data))
	}
}

func TestADriveBoundOnlyByADeletedSessionIsCleanedUp(t *testing.T) {
	f := newMachineTools(t)
	s := f.session()
	s.idle()
	team := f.createDrive()
	s.bind(team, "read_write")
	if status, body := f.developer(http.MethodDelete, "/v1/sessions/"+s.id, ""); status != http.StatusOK {
		t.Fatalf("DELETE of the Session = %d %s; want 200", status, body)
	}
	if status, body := f.developer(http.MethodDelete, "/v1/drives/"+team, ""); status != http.StatusNoContent {
		t.Fatalf("DELETE of a drive bound only by a deleted Session = %d %s; want 204", status, body)
	}
	runner := dbconnect.NewClientForTesting(f.workloads.OpenWorkload(t, "cleanup", nil))
	if err := tetralcleanup.RunDrives(f.ctx, runner, f.blobs, nil); err != nil {
		t.Fatalf("drive cleanup: %v", err)
	}
	if drives, bindings := f.count(`SELECT count(*) FROM drives WHERE drive_id=$1`, team),
		f.count(`SELECT count(*) FROM session_drive_bindings WHERE drive_id=$1`, team); drives != 0 || bindings != 0 {
		t.Fatalf("after the drive cleanup: %d drive rows, %d bindings; want none", drives, bindings)
	}
}

func TestDriveChangesReachEachPreparedBinding(t *testing.T) {
	f := newMachineTools(t)
	s := f.session()
	s.idle()
	team, notes := f.createDrive(), f.createDrive()
	s.bind(team, "read_write")
	s.bind(notes, "read_write")
	both := sorted(rw(team), rw(notes))
	first, firstStream := s.preparedUserComputer("first")
	second, secondStream := s.preparedUserComputer("second")
	thirdCLI := f.userInstance("third")
	thirdStream := f.connect(thirdCLI, everyTool)
	third := s.userComputer(thirdCLI)
	f.ownerTx(func(tx *dbconnect.Tx) error {
		_, err := computer.IssuePreparation(f.ctx, tx, f.ws, s.id, third)
		return err
	})
	outstanding := thirdStream.nextPrepare(both)
	closing, closingStream := s.preparedUserComputer("closing")
	s.requireRemoved(closing, http.StatusAccepted, "closing")
	closingStream.closeInstruction(s.id)

	s.unbind(team)
	left := []protocol.DriveBinding{rw(notes)}
	firstDrives := firstStream.drivesInstruction(f.bindingOf(first), left)
	secondDrives := secondStream.drivesInstruction(f.bindingOf(second), left)
	thirdStream.quiet(300 * time.Millisecond)
	closingStream.quiet(300 * time.Millisecond)
	if got := f.driveSet(f.bindingOf(first)); !reflect.DeepEqual(got, both) {
		t.Fatalf("drive set before the applied report = %v; want %v", got, both)
	}
	firstStream.applied(firstDrives, "applied_first")
	if got := f.driveSet(f.bindingOf(first)); !reflect.DeepEqual(got, left) {
		t.Fatalf("drive set after the applied report = %v; want %v", got, left)
	}

	thirdStream.report(outstanding, "")
	thirdStream.drivesInstruction(f.bindingOf(third), left)
	thirdStream.quiet(300 * time.Millisecond)
	if sent := f.drivesSent(s.id); sent != 3 {
		t.Fatalf("%d session.drives sent; want one per binding", sent)
	}

	response, err := secondStream.cli.Post(f.ctx, "/v1/client/protocol-error", protocol.Encode(protocol.ProtocolErrorReport{ConnectionID: secondStream.connectionID,
		MessageID: "protocol_error_second", RequestMessageID: protocol.Some(secondDrives.Envelope.MessageID),
		Error: protocol.ProtocolError{Code: string(protocol.ProtocolInvalidMessage), Message: "unreadable"}}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := response.Acknowledgement(); err != nil {
		t.Fatalf("protocol-error report = %d %s, %v", response.Status, response.Body, err)
	}
	if got := f.driveSet(f.bindingOf(second)); !reflect.DeepEqual(got, both) ||
		f.count(`SELECT count(*) FROM connection_instructions WHERE message_id=$1 AND reported_at IS NULL`, secondDrives.Envelope.MessageID) != 1 {
		t.Fatalf("a protocol-error report changed the binding: drive set %v", got)
	}

	s.unbind(notes)
	none := []protocol.DriveBinding{}
	empty := firstStream.drivesInstruction(f.bindingOf(first), none)
	secondStream.drivesInstruction(f.bindingOf(second), none)
	thirdStream.drivesInstruction(f.bindingOf(third), none)
	if got := f.driveSet(f.bindingOf(first)); !reflect.DeepEqual(got, left) {
		t.Fatalf("drive set before the empty send's applied report = %v; want %v", got, left)
	}
	firstStream.applied(empty, "applied_empty")
	if got := f.driveSet(f.bindingOf(first)); len(got) != 0 {
		t.Fatalf("drive set after the empty send's applied report = %v; want empty", got)
	}

	s.bind(team, "read_write")
	firstStream.drivesInstruction(f.bindingOf(first), []protocol.DriveBinding{rw(team)})
	s.bind(notes, "read_write")
	firstStream.drivesInstruction(f.bindingOf(first), both)
	s.unbind(team)
	s.rebind(notes, "read_only")
	s.running()
	use, _ := s.admitted(first, "ls")
	firstStream.drivesInstruction(f.bindingOf(first), left)
	firstStream.drivesInstruction(f.bindingOf(first), []protocol.DriveBinding{ro(notes)})
	if _, sent := firstStream.execute(); sent.ToolUseEventID != use {
		t.Fatalf("tool.execute for %s; want the call %s admitted after both changes", sent.ToolUseEventID, use)
	}
}

func TestAnOfflineMachineIsPreparedWithItsLastDriveSet(t *testing.T) {
	f := newMachineTools(t)
	s := f.session()
	s.idle()
	team, notes := f.createDrive(), f.createDrive()
	s.bind(team, "read_write")
	s.bind(notes, "read_write")
	old := sorted(rw(team), rw(notes))
	computerID, stream := s.preparedUserComputer("laptop")
	ended := f.bindingOf(computerID)
	stream.expire()
	s.unbind(team)
	s.rebind(notes, "read_only")
	if sent := f.drivesSent(s.id); sent != 0 {
		t.Fatalf("%d session.drives sent to an offline machine; want none", sent)
	}

	next := stream.reopen()
	next.ready(nil)
	failed := next.nextPrepare(old)
	if again := failed.Envelope.Payload.(protocol.SessionPreparePayload).BindingID; again == ended ||
		f.count(`SELECT count(*) FROM connection_instructions WHERE type='session.close'`) != 0 {
		t.Fatalf("the next connection got binding %s after %s; want a new binding and no session.close for the ended one", again, ended)
	}
	next.report(failed, "cwd_not_found")
	s.running()
	use, _ := s.admitted(computerID, "make")
	again := next.nextPrepare(old)
	next.report(again, "")
	bindingID := again.Envelope.Payload.(protocol.SessionPreparePayload).BindingID
	drives := next.drivesInstruction(bindingID, []protocol.DriveBinding{ro(notes)})
	if _, sent := next.execute(); sent.ToolUseEventID != use {
		t.Fatalf("tool.execute for %s; want the waiting call %s", sent.ToolUseEventID, use)
	}
	wrong := next.appliedReport(drives, "applied_failed_binding")
	wrong.BindingID = failed.Envelope.Payload.(protocol.SessionPreparePayload).BindingID
	next.refusedReport(wrong)
	if got := f.driveSet(bindingID); !reflect.DeepEqual(got, old) {
		t.Fatalf("drive set before the applied report = %v; want the old %v", got, old)
	}
	next.applied(drives, "applied_laptop")
	if got := f.driveSet(bindingID); !reflect.DeepEqual(got, []protocol.DriveBinding{ro(notes)}) {
		t.Fatalf("drive set after the applied report = %v; want %s read_only", got, notes)
	}
	if sent := f.drivesSent(s.id); sent != 1 {
		t.Fatalf("%d session.drives sent; want exactly one", sent)
	}

	freshCLI := f.userInstance("fresh")
	fresh := f.connect(freshCLI, everyTool)
	freshComputer := s.userComputer(freshCLI)
	s.admitted(freshComputer, "make")
	fresh.report(fresh.nextPrepare([]protocol.DriveBinding{ro(notes)}), "cwd_not_found")
	s.idle()
	s.rebind(notes, "read_write")
	next.drivesInstruction(bindingID, []protocol.DriveBinding{rw(notes)})
	s.running()
	s.admitted(freshComputer, "make")
	fresh.nextPrepare([]protocol.DriveBinding{rw(notes)})

	next.expire()
	last := next.reopen()
	last.ready(nil)
	last.nextPrepare([]protocol.DriveBinding{rw(notes)})
}

func TestAppliedReportsWriteTheirErrorsOnce(t *testing.T) {
	f := newMachineTools(t)
	s := f.session()
	s.idle()
	team, notes := f.createDrive(), f.createDrive()
	s.bind(team, "read_write")
	s.bind(notes, "read_write")
	computerID, stream := s.preparedUserComputer("desk")
	bindingID := f.bindingOf(computerID)
	s.unbind(team)
	removal := stream.drivesInstruction(bindingID, []protocol.DriveBinding{rw(notes)})

	prepare := stream.appliedReport(removal, "applied_prepare")
	prepare.RequestMessageID = f.row(`SELECT prepare_message_id FROM computer_bindings WHERE binding_id=$1`, bindingID)["prepare_message_id"].(string)
	stream.refusedReport(prepare)

	report := stream.appliedReport(removal, "applied_desk")
	report.DriveMountFailures = protocol.Some([]protocol.DriveMountFailure{{DriveID: notes, Error: "the mount failed"}})
	report.LostChanges = protocol.Some([]protocol.LostChange{{RequestMessageID: removal.Envelope.MessageID, DriveID: team, Paths: []string{"plan.md"}, PathsTotal: 1}})
	stream.post(report)
	stream.post(report)
	second := report
	second.MessageID = "applied_desk_again"
	stream.post(second)
	lost := func(err map[string]any, driveID, path string) bool {
		paths, _ := err["paths"].([]any)
		retry, _ := err["retry_status"].(map[string]any)
		return err["type"] == "drive_changes_lost_error" && err["drive_id"] == driveID && err["computer_id"] == computerID &&
			len(paths) == 1 && paths[0] == path && err["paths_total"] == float64(1) && retry["type"] == "terminal"
	}
	errs := s.f.sessionErrors(s.id)
	if len(errs) != 2 || errs[0]["type"] != "drive_mount_error" || errs[0]["drive_id"] != notes || errs[0]["computer_id"] != computerID ||
		!lost(errs[1], team, "plan.md") ||
		errs[1]["message"] != "1 changes to drive "+team+" could not be confirmed saved before the drive's binding changed on computer "+computerID+"." {
		t.Fatalf("session errors = %v; want one mount error and one lost-changes error", errs)
	}

	s.rebind(notes, "read_only")
	change := stream.drivesInstruction(bindingID, []protocol.DriveBinding{ro(notes)})
	stream.expire()
	next := stream.reopen()
	if errs := s.f.sessionErrors(s.id); len(errs) != 2 {
		t.Fatalf("session errors before the ready = %v; want none for the unreported instruction", errs)
	}
	next.ready([]protocol.LostChange{
		{RequestMessageID: change.Envelope.MessageID, DriveID: notes, Paths: []string{"draft.md"}, PathsTotal: 1},
		{RequestMessageID: removal.Envelope.MessageID, DriveID: team, Paths: []string{"plan.md"}, PathsTotal: 1},
	})
	errs = s.f.sessionErrors(s.id)
	if len(errs) != 3 || !lost(errs[2], notes, "draft.md") {
		t.Fatalf("session errors after the ready = %v; want one more lost-changes error, for %s", errs, notes)
	}
}

func TestAChangeAfterADriveChangeWaitsUntilItsConfigIsDelivered(t *testing.T) {
	f := newMachineTools(t)
	s := f.session()
	s.idle()
	team := f.createDrive()
	status, body := f.developer(http.MethodPost, "/v1/sessions/"+s.id+"/drives", driveBody(team, "read_only"))
	requireBindingBody(t, status, body, http.StatusCreated, team, "read_only")
	const pending = `"message":"session has pending runtime config update"`
	title := `{"title":"named after the drive"}`
	access := `{"access":"read_write"}`
	for _, request := range []struct{ path, body string }{{"/v1/sessions/" + s.id, title}, {"/v1/sessions/" + s.id + "/drives/" + team, access}} {
		got, answer := f.developer(http.MethodPost, request.path, request.body)
		if got != http.StatusConflict || !strings.Contains(string(answer), `"type":"invalid_request_error"`) || !strings.Contains(string(answer), pending) {
			t.Fatalf("POST %s while the drive change's config job is pending = %d %s; want 409 invalid_request_error %s", request.path, got, answer, pending)
		}
	}
	if drives := f.sessionDrives(s.id); !reflect.DeepEqual(drives, []protocol.DriveBinding{{DriveID: team, Access: "read_only"}}) {
		t.Fatalf("drives after the refused change = %v; want team read_only", drives)
	}
	s.takeConfigAfter(1)
	if got, answer := f.developer(http.MethodPost, "/v1/sessions/"+s.id, title); got != http.StatusOK || !strings.Contains(string(answer), `"title":"named after the drive"`) {
		t.Fatalf("POST /v1/sessions/%s after the config job's delivery = %d %s; want 200 with the title", s.id, got, answer)
	}
	s.rebind(team, "read_write")
}

func TestTheConfigJobOfAnUnboundSessionCompletesWithNoRequestAndNoBinding(t *testing.T) {
	f := newMachineTools(t)
	const sessionID, threadID = "sesn_machine_unbound", "sthr_machine_unbound"
	sessionfixture.SeedBridgeAPISession(t, f.admin, string(f.ws), sessionID, threadID)
	team := f.createDrive()
	status, body := f.developer(http.MethodPost, "/v1/sessions/"+sessionID+"/drives", driveBody(team, "read_only"))
	requireBindingBody(t, status, body, http.StatusCreated, team, "read_only")
	runtimePod := &recordingRuntimeCommandSender{result: jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAccepted}}
	f.deliverThrough(sessionID, queue.FormatRuntimeConfigUpdateDedupeKey(f.ws, sessionID, "2"), runtimePod)
	if len(runtimePod.requests) != 0 {
		t.Fatalf("Runtime requests of the unbound Session's config job = %#v; want none", runtimePod.requests)
	}
	if bindings := f.count(`SELECT count(*) FROM session_runtime_bindings WHERE session_id=$1`, sessionID); bindings != 0 {
		t.Fatalf("the config job left %d bindings; want none", bindings)
	}
	if got, answer := f.developer(http.MethodPost, "/v1/sessions/"+sessionID+"/drives/"+team, `{"access":"read_write"}`); got != http.StatusOK {
		t.Fatalf("a drive change after the completed config job = %d %s; want 200", got, answer)
	}
}

func TestEachChangeReachesTheColdLoadAndTheHotUpdateAsOneText(t *testing.T) {
	f := newMachineTools(t, withRescheduleBudgets(5, 4))
	s := f.session()
	computerID, _ := s.preparedUserComputer("laptop")
	s.idle()
	keys := []string{"generation", "model", "system", "drives", "tools", "mcpServers", "agents", "inlineAgents"}
	reached := func(change string, holds func(config map[string]any) bool) {
		t.Helper()
		generation := s.configGeneration()
		runtimePod := &recordingRuntimeCommandSender{result: jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAccepted}}
		f.deliverThrough(s.id, queue.FormatRuntimeConfigUpdateDedupeKey(f.ws, s.id, strconv.FormatInt(generation, 10)), runtimePod)
		var applied []*agentruntimev1.ApplyRuntimeConfigRequest
		for _, request := range runtimePod.requests {
			if config, ok := request.(*agentruntimev1.ApplyRuntimeConfigRequest); ok {
				applied = append(applied, config)
			}
		}
		cold, err := f.runtime.Bridge.LoadContext(f.ctx, &bridgev1.LoadContextRequest{Scope: s.scope})
		if err != nil || len(applied) != 1 {
			t.Fatalf("after %s: %d ApplyRuntimeConfig, cold load %v", change, len(applied), err)
		}
		hot := applied[0].GetSessionConfig()
		if hot.GetContentJson() != cold.GetRuntimeConfigJson() || hot.GetGeneration() != generation {
			t.Fatalf("after %s the hot text of generation %d is\n%s\nand the cold one\n%s\nwant one text of generation %d", change, hot.GetGeneration(), hot.GetContentJson(), cold.GetRuntimeConfigJson(), generation)
		}
		var config map[string]any
		decoder := json.NewDecoder(strings.NewReader(hot.GetContentJson()))
		decoder.UseNumber()
		if err := decoder.Decode(&config); err != nil || len(config) != len(keys) || config["generation"] != json.Number(strconv.FormatInt(generation, 10)) || !holds(config) {
			t.Fatalf("after %s the config is %s; want the eight keys, generation %d and the change", change, hot.GetContentJson(), generation)
		}
		for _, key := range keys {
			if _, ok := config[key]; !ok {
				t.Fatalf("after %s the config lacks %s", change, key)
			}
		}
		if !strings.Contains(cold.GetMachineTableJson(), `"computerId":"`+computerID+`"`) || cold.GetRetryBudgets().GetProviderReschedule() != 5 || cold.GetRetryBudgets().GetCompactionReschedule() != 4 {
			t.Fatalf("after %s the cold load holds the machine table %s and the budgets %v; want the computer's row and 5 and 4", change, cold.GetMachineTableJson(), cold.GetRetryBudgets())
		}
	}
	update := func(body string) {
		t.Helper()
		if got, answer := f.developer(http.MethodPost, "/v1/sessions/"+s.id, body); got != http.StatusOK {
			t.Fatalf("the Session update %s = %d %s", body, got, answer)
		}
	}
	tools := `{"agent":{"tools":[{"type":"tetral_agent_toolset","default_config":{"enabled":false}}]}}`
	before := s.configGeneration()
	update(tools)
	if s.configGeneration() != before+1 {
		t.Fatalf("the tools update moved the generation from %d to %d; want one more", before, s.configGeneration())
	}
	reached("the tools update", func(config map[string]any) bool {
		return strings.Contains(fmt.Sprint(config["tools"]), "enabled:false")
	})
	largeNumber := `{"agent":{"tools":[{"type":"tetral_agent_toolset","default_config":{"enabled":false}},{"type":"custom","name":"measure","description":"Measure a value.","input_schema":{"type":"object","properties":{"n":{"type":"number","maximum":1e400}}}}]}}`
	update(largeNumber)
	reached("a custom tool whose schema holds 1e400", func(config map[string]any) bool {
		return strings.Contains(fmt.Sprint(config["tools"]), "maximum:1e400")
	})
	before++
	team := f.createDrive()
	status, body := f.developer(http.MethodPost, "/v1/sessions/"+s.id+"/drives", driveBody(team, "read_only"))
	requireBindingBody(t, status, body, http.StatusCreated, team, "read_only")
	if s.configGeneration() != before+2 {
		t.Fatalf("the drive binding moved the generation to %d; want %d", s.configGeneration(), before+2)
	}
	reached("the drive binding", func(config map[string]any) bool {
		return fmt.Sprint(config["drives"]) == fmt.Sprintf("[map[access:read_only drive_id:%s]]", team)
	})
	if got, answer := f.developer(http.MethodDelete, "/v1/sessions/"+s.id+"/drives/"+team, ""); got != http.StatusOK && got != http.StatusNoContent {
		t.Fatalf("the removal of the drive binding = %d %s", got, answer)
	}
	if s.configGeneration() != before+3 {
		t.Fatalf("the removal moved the generation to %d; want %d", s.configGeneration(), before+3)
	}
	reached("the removal of the drive binding", func(config map[string]any) bool { return fmt.Sprint(config["drives"]) == "[]" })
	jobs := f.count(`SELECT count(*) FROM queue_jobs WHERE kind='runtime_config_update' AND payload_json::jsonb->>'session_id'=$1`, s.id)
	update(largeNumber)
	if s.configGeneration() != before+3 || f.count(`SELECT count(*) FROM queue_jobs WHERE kind='runtime_config_update' AND payload_json::jsonb->>'session_id'=$1`, s.id) != jobs {
		t.Fatalf("the update that changes nothing moved the generation to %d or queued a job", s.configGeneration())
	}
}

func TestTheConfigJobOfASessionArchivedAndReleasedAfterItsChangeCompletesWithNoRequest(t *testing.T) {
	f := newMachineTools(t)
	s := f.session()
	s.idle()
	team := f.createDrive()
	status, body := f.developer(http.MethodPost, "/v1/sessions/"+s.id+"/drives", driveBody(team, "read_only"))
	requireBindingBody(t, status, body, http.StatusCreated, team, "read_only")
	if got, answer := f.developer(http.MethodPost, "/v1/sessions/"+s.id+"/archive", ""); got != http.StatusOK {
		t.Fatalf("the archive = %d %s", got, answer)
	}
	store := fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(f.workloads.OpenWorkload(t, "job_runner", nil)), f.admin, 9090)
	store.TargetResolver = jobrunner.KubernetesRuntimeTargetResolver{GetPod: fixtureConfirmedMissingRuntimePod, Snapshot: func() kubernetes.BindingVisibilitySnapshot {
		return kubernetes.NewBindingVisibilitySnapshotForTest(true, nil)
	}}
	if run := jobrunner.NewRuntimePodLossRepair(store, nil, nil).RepairRun(f.ctx); run.Err() != nil || run.Repaired != 1 {
		t.Fatalf("the repair that releases the archived Session = %+v, %v", run, run.Err())
	}
	if bindings := f.count(`SELECT count(*) FROM session_runtime_bindings WHERE session_id=$1`, s.id); bindings != 0 {
		t.Fatalf("the archived Session keeps %d bindings; want it released", bindings)
	}
	runtimePod := &recordingRuntimeCommandSender{result: jobrunner.RuntimeDeliveryResult{Status: jobrunner.RuntimeDeliveryAccepted}}
	f.deliverThrough(s.id, queue.FormatRuntimeConfigUpdateDedupeKey(f.ws, s.id, strconv.FormatInt(s.configGeneration(), 10)), runtimePod)
	if len(runtimePod.requests) != 0 || f.count(`SELECT count(*) FROM session_runtime_bindings WHERE session_id=$1`, s.id) != 0 {
		t.Fatalf("the config job of the released Session sent %#v; want no request and no binding", runtimePod.requests)
	}
}
