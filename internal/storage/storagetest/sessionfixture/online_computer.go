package sessionfixture

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"testing"
)

type PersistentComputer struct {
	ComputerID   string
	InstanceID   string
	ConnectionID string
	BindingID    string
}

const userComputerCapabilities = `{"session_preparation":true,"drives":{"mount":false},"tool_execution":{"schema_version":1,
	"tools":["exec_command","edit","view_image"],"controls":["stdin","cancel"],"sandbox_policy_versions":[1],"network_modes":["disabled","direct"],
	"limits":{"metadata_json_bytes":65536,"tool_input_json_bytes":4194304,"execute_sse_json_bytes":4259840,"stdin_utf8_bytes":32768,
	"stdin_sse_json_bytes":262144,"default_message_json_bytes":65536,"helper_result_json_bytes":262144,"drive_sync_json_bytes":65536,
	"ordinary_tool_status_json_bytes":327680,"drive_sync_report_json_bytes":131072,"view_image_decoded_bytes":10485760,
	"media_tool_status_json_bytes":14680064}}}`

func SeedPersistentComputer(t testing.TB, db *sql.DB, workspaceID, sessionID, name, preparation string) PersistentComputer {
	t.Helper()
	digest := sha256.Sum256([]byte(workspaceID + " " + sessionID + " " + name))
	hexed := hex.EncodeToString(digest[:])
	computer := PersistentComputer{ComputerID: "comp_" + hexed[:16], InstanceID: "inst_" + hexed[:16], ConnectionID: "conn_" + hexed[:32], BindingID: "bind_" + hexed[:16]}
	credential := "icred_" + hexed[:16]
	var cwd sql.NullString
	execution := "preparing"
	if preparation == "prepared" {
		cwd, execution = sql.NullString{String: "/home/dev/project", Valid: true}, "ready"
	}
	statements := []struct {
		query string
		args  []any
	}{
		{`INSERT INTO instances (workspace_id, id, kind, isolation, name, registration_state) VALUES ($1, $2, 'persistent', 'sandboxed', $3, 'active')`,
			[]any{workspaceID, computer.InstanceID, name + " of " + sessionID}},
		{`INSERT INTO instance_credentials (workspace_id, instance_id, id, state, key_digest, expires_at, delivery)
		  VALUES ($1, $2, $3, 'active', $4, clock_timestamp() + interval '1 hour', 'response')`,
			[]any{workspaceID, computer.InstanceID, credential, digest[:]}},
		{`INSERT INTO instance_connections (workspace_id, instance_id, id, credential_id, hub_replica, connected_at, lease_expires_at, stream_count,
		    ready_message_id, ready_fingerprint, ready_accepted_at, ready_valid_for_ms, os, arch, cli_version, capabilities)
		  VALUES ($1, $2, $3, $4, 'hub-1', clock_timestamp(), clock_timestamp() + interval '1 hour', 1,
		    $5, $6, clock_timestamp(), 45000, 'linux', 'x86_64', '1.0.0', $7)`,
			[]any{workspaceID, computer.InstanceID, computer.ConnectionID, credential, "msg_ready_" + hexed[:16], digest[:], userComputerCapabilities}},
		{`INSERT INTO computers (workspace_id, session_id, id, kind, isolation, instance_id, current_instance_id, working_directory, cwd, networking, drive_exclude,
		    association_state, execution_state, connection_id, binding_id)
		  VALUES ($1, $2, $3, 'persistent', 'sandboxed', $4, $4, '/home/dev/project', $5, '{"type":"blocked"}', '[]', 'attached', $6, $7, $8)`,
			[]any{workspaceID, sessionID, computer.ComputerID, computer.InstanceID, cwd, execution, computer.ConnectionID, computer.BindingID}},
		{`INSERT INTO computer_bindings (workspace_id, session_id, computer_id, binding_id, instance_id, connection_id, kind, state, prepare_message_id, cwd)
		  VALUES ($1, $2, $3, $4, $5, $6, 'prepare', $7, $8, $9)`,
			[]any{workspaceID, sessionID, computer.ComputerID, computer.BindingID, computer.InstanceID, computer.ConnectionID, preparation, "msg_prepare_" + hexed[:16], cwd}},
	}
	for _, statement := range statements {
		if _, err := db.ExecContext(context.Background(), statement.query, statement.args...); err != nil {
			t.Fatalf("seed the persistent computer %s with %q: %v", name, statement.query, err)
		}
	}
	return computer
}
