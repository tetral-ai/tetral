package integration

import (
	"encoding/hex"
	"errors"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/enginetest"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
)

func withHubProcesses(t *testing.T) machineToolsOption {
	t.Helper()
	binary := builtCommand(t, "./services/computer-hub/cmd/tetral-computer-hub")
	return func(f *machineTools) { f.hubBinary = binary }
}

func hubCommandEnvironment(addresses []string, principalPublicKey, replica string) map[string]string {
	env := map[string]string{
		"TETRAL_COMPUTER_HUB_HTTP_ADDR":                 addresses[0],
		"TETRAL_COMPUTER_HUB_METRICS_ADDR":              addresses[1],
		"TETRAL_HTTP_TRANSPORT":                         "plaintext",
		"TETRAL_AUTH_INTERNAL_PRINCIPAL_PUBLIC_KEY_B64": principalPublicKey,
		"TETRAL_COMPUTER_HUB_PAGE_TOKEN_KEY":            hex.EncodeToString(make([]byte, 32)),
		"TETRAL_COMPUTER_HUB_REPLICA":                   replica,
		"TETRAL_COMPUTER_HUB_SERVER_URL":                "https://api.tetral.test",
		"TETRAL_COMPUTER_HUB_STREAM_DRAIN_WINDOW":       "1s",
	}
	maps.Copy(env, commandBlobEnvironment())
	return env
}

func (f *machineTools) startHubProcess(replica string) string {
	f.t.Helper()
	addresses, release := publicReserveAddresses(f.t.(*testing.T), 2)
	release()
	env := hubCommandEnvironment(addresses, f.signer.PublicKeyBase64(), replica)
	maps.Copy(env, map[string]string{
		"TETRAL_DATABASE_URL":             storagetest.RuntimeDatabaseURL(f.t, f.hubPool),
		"TETRAL_DATABASE_TLS_CA_PATH":     filepath.Join(os.Getenv(envIsolatedTLSPGCerts), "ca.pem"),
		"TETRAL_DATABASE_TLS_SERVER_NAME": "postgres.transport.test",
		"TETRAL_DEPLOYMENT_ENVIRONMENT":   "test",
		"TETRAL_SERVICE_VERSION":          "process-fixture",
	})
	process := startCommand(f.t, replica, f.hubBinary, env)
	f.hubProcesses = append(f.hubProcesses, process)
	url := "http://" + addresses[0]
	process.ready(f.t, url+"/ready")
	return url
}

func TestComputerHubProcessesKeepAConnectionThroughAKilledReplica(t *testing.T) {
	isolatedTLSPostgreSQLRoot(t, "computer_hub_process_assertion=resumed_after_kill", isolatedTLSRootBudget, func(t *testing.T) {
		f := newMachineTools(t, withHubProcesses(t))
		on := func(hub int, cli *enginetest.CLI) *enginetest.CLI {
			at := *cli
			at.BaseURL = f.hubs[hub]
			return &at
		}
		online := func(when string, cli *enginetest.CLI, connectionID string) {
			t.Helper()
			status, body := f.controllerOn(1, http.MethodGet, "/v1/instances/"+cli.InstanceID, "")
			if status != http.StatusOK || !strings.Contains(string(body), `"id":"`+connectionID+`"`) || !strings.Contains(string(body), `"state":"online"`) {
				t.Fatalf("instance %s = %d %s; want connection %s online", when, status, body, connectionID)
			}
		}
		beat := func(cli *enginetest.CLI, connectionID string, seq int64) {
			t.Helper()
			response, err := cli.Heartbeat(f.ctx, protocol.Heartbeat{ConnectionID: connectionID, MessageID: "beat_" + connectionID + "_" + string(rune('0'+seq)),
				RequestMessageID: instance.HeartbeatMessageID(connectionID, seq), HeartbeatSeq: seq})
			if _, ackErr := response.Grant(); err != nil || ackErr != nil {
				t.Fatalf("heartbeat %d of %s = %d %s, %v; want its grant", seq, connectionID, response.Status, response.Body, errors.Join(err, ackErr))
			}
		}

		s := f.session()
		s.idle()
		team := f.createDrive()
		s.bind(team, "read_write")
		moved := s.preparedWithDrives("moved", everyTool, []protocol.DriveBinding{rw(team)})
		kept := f.connect(on(1, f.userInstance("kept")), everyTool)
		s.running()
		across, _ := s.admitted(moved.computerID, "sleep 60")
		first := moved.stream.executeOf(across)
		before := f.row(`SELECT lease_expires_at::text AS lease, hub_replica FROM instance_connections WHERE id=$1`, moved.stream.connectionID)
		lost := f.session()
		lostComputer, lostStream := lost.preparedUserComputer("removed")
		lost.idle()
		lost.requireRemoved(lostComputer, http.StatusAccepted, "closing")
		lostClose, lostPayload := lostStream.closeInstruction(lost.id)

		f.hubProcesses[0].kill(t)
		for _, stream := range []*cliStream{moved.stream, lostStream} {
			for ended := false; !ended; {
				select {
				case _, open := <-stream.events:
					ended = !open
				case <-time.After(10 * time.Second):
					t.Fatal("a stream on the killed process did not end")
				}
			}
		}
		cli := on(1, moved.stream.cli)
		online("after the kill", cli, moved.stream.connectionID)
		meanwhile, _ := s.admitted(moved.computerID, "ls")
		beat(kept.cli, kept.connectionID, 1)
		kept.quiet(300 * time.Millisecond)

		resumed := f.resume(1, cli, moved.stream.connectionID)
		if connected := resumed.connected.Envelope.Payload.(protocol.ConnectedPayload); !connected.Resumed {
			t.Fatalf("connected = %s; want resumed", resumed.connected.Data)
		}
		after := f.row(`SELECT lease_expires_at::text AS lease, hub_replica FROM instance_connections WHERE id=$1`, moved.stream.connectionID)
		if after["lease"] != before["lease"] || before["hub_replica"] != "computer-hub-0" || after["hub_replica"] != "computer-hub-1" {
			t.Fatalf("connection %v after %v; want the same lease, moved from computer-hub-0 to computer-hub-1", after, before)
		}
		online("after the resume", cli, moved.stream.connectionID)
		if again := resumed.executeOf(across); again.Envelope.MessageID != first.Envelope.MessageID {
			t.Fatalf("first instruction after the resume = %s; want %s written again", again.Data, first.Envelope.MessageID)
		}
		second := resumed.executeOf(meanwhile)
		beat(cli, moved.stream.connectionID, 1)
		online("after the heartbeat", cli, moved.stream.connectionID)

		resumed.finish(first, "report_across")
		resumed.finish(second, "report_meanwhile")
		for _, use := range []string{across, meanwhile} {
			if state, record := s.settlement(use); state != "terminal_unconsumed" || record["settlement"] != "report" || record["phase"] != "terminal" {
				t.Fatalf("call %s = %s %v; want settled by its terminal report", use, state, record)
			}
		}

		seq := f.apiCommit(team, "v3.txt")
		later, _ := s.admitted(moved.computerID, "cat v3.txt")
		resumed.driveChanged(team, seq)
		resumed.executeOf(later)
		kept.quiet(300 * time.Millisecond)

		f.exec(`UPDATE instance_connections SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1`, lostStream.connectionID)
		next := f.openStream(on(1, lostStream.cli), lostStream.cli.EventsQuery("", nil))
		if row := f.computerRow(lostComputer); row["execution_state"] != "unknown" || row["binding_id"] != nil {
			t.Fatalf("removed computer after its connection ended = %v; want unknown with no binding", row)
		}
		if errs := f.sessionErrors(lost.id); len(errs) != 0 {
			t.Fatalf("errors before the next ready = %v; want none", errs)
		}
		entries := []protocol.LostChange{{RequestMessageID: lostClose.Envelope.MessageID, DriveID: "drv_lost", Paths: []string{"notes/a.md"}, PathsTotal: 1}}
		next.ready(entries)
		late, latePayload := next.closeInstruction(lost.id)
		if latePayload.BindingID == lostPayload.BindingID {
			t.Fatal("the late close reuses the lost close's binding")
		}
		lostError := "1 changes to drive drv_lost could not be confirmed saved before computer " + lostComputer + " was removed."
		if errs := f.sessionErrors(lost.id); len(errs) != 1 || errs[0]["type"] != "drive_changes_lost_error" || errs[0]["message"] != lostError {
			t.Fatalf("errors after the ready = %v; want the entry's error", errs)
		}
		next.closed(late, "status_late_closed", nil)
		lost.requireRemoved(lostComputer, http.StatusNoContent, "")
		next.expire()
		next.reopen().ready(entries)
		if errs := f.sessionErrors(lost.id); len(errs) != 1 {
			t.Fatalf("errors after a second ready = %v; want none added", errs)
		}

		f.hubProcesses[1].terminate(t, 20*time.Second)
		t.Log("computer_hub_process_assertion=resumed_after_kill")
	})
}
