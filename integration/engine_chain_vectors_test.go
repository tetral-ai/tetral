package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"regexp"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/testvector"
	"github.com/tetral-ai/tetral/internal/workspace"
)

var generatedID = regexp.MustCompile(`\b(process_runtime|runtime|comp|rin|bind|sesn|thread|evt|sevt|agent|inst)_[0-9A-Za-z]{8,}\b`)

func numberIDs(value []byte, counted map[string]string) []byte {
	return generatedID.ReplaceAllFunc(value, func(found []byte) []byte {
		id := string(found)
		if _, ok := counted[id]; !ok {
			prefix := generatedID.FindStringSubmatch(id)[1]
			counted[id] = fmt.Sprintf("%s_%016x", prefix, len(counted)+1)
		}
		return []byte(counted[id])
	})
}

type publicComputer struct {
	ID               string                  `json:"id"`
	Kind             string                  `json:"kind"`
	Isolation        string                  `json:"isolation"`
	WorkingDirectory string                  `json:"working_directory"`
	Networking       json.RawMessage         `json:"networking"`
	DriveExclude     []computer.DriveExclude `json:"drive_exclude"`
}

type machineTableVector struct {
	Table    json.RawMessage   `json:"table"`
	Messages []json.RawMessage `json:"messages"`
}

func TestEachSessionsMachineTableCarriesItsOwnComputersFacts(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.init()
	key := c.createWorkspace("first")
	c.start()
	agent := c.createAgent(key, "agent")
	header := apiKey(key)
	header.Set("Idempotency-Key", "a-laptop")
	device := c.call(http.MethodPost, "/v1/instances", header, map[string]any{"name": "laptop", "credential": map[string]any{}})
	if device.status != http.StatusCreated && device.status != http.StatusOK {
		t.Fatalf("create the instance: %d %s", device.status, device.body)
	}
	credential, _ := device.json(t)["credential"].(map[string]any)
	laptop, _ := credential["instance_id"].(string)
	create := func(computers []any) []publicComputer {
		t.Helper()
		answer := c.call(http.MethodPost, "/v1/sessions", apiKey(key), map[string]any{"agent": agent, "vault_ids": []any{}, "computers": computers})
		var created struct {
			ID        string           `json:"id"`
			Computers []publicComputer `json:"computers"`
		}
		if answer.status != http.StatusOK || json.Unmarshal(answer.body, &created) != nil {
			t.Fatalf("create = %d %s", answer.status, answer.body)
		}
		return append([]publicComputer{{ID: created.ID}}, created.Computers...)
	}
	first := create([]any{
		map[string]any{"instance_id": laptop, "working_directory": "/Users/me/one", "drive_exclude": []any{map[string]any{"drive_id": "drive_team", "paths": []any{"datasets/", "tmp/"}}}},
		map[string]any{},
	})
	second := create([]any{map[string]any{"instance_id": laptop, "working_directory": "/Users/me/two", "networking": map[string]any{"type": "unrestricted"}}})
	firstID, secondID := first[0].ID, second[0].ID

	header = apiKey(key)
	header.Set("Idempotency-Key", "add-ephemeral")
	answer := c.call(http.MethodPost, "/v1/sessions/"+secondID+"/computers", header, map[string]any{"working_directory": "/srv"})
	var added publicComputer
	if answer.status != http.StatusCreated || json.Unmarshal(answer.body, &added) != nil {
		t.Fatalf("add = %d %s", answer.status, answer.body)
	}
	if answer := c.call(http.MethodDelete, "/v1/sessions/"+secondID+"/computers/"+added.ID, apiKey(key), nil); answer.status != http.StatusNoContent {
		t.Fatalf("remove = %d %s", answer.status, answer.body)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	opened, err := dbconnect.OpenDSN(ctx, c.databaseURL, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = opened.Client.Close() }()
	owner := c.workspaceOf(firstID)
	vector := map[string]machineTableVector{}
	for _, sessionID := range []string{firstID, secondID} {
		var table []computer.RuntimeRow
		if err := opened.Client.WithWorkspaceTx(ctx, owner, "test.machine_table", func(tx *dbconnect.Tx) error {
			var err error
			table, err = computer.ReadRuntimeTable(ctx, tx, workspace.ID(owner), sessionID)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		tableJSON, err := json.Marshal(table)
		if err != nil {
			t.Fatal(err)
		}
		one := machineTableVector{Table: tableJSON, Messages: []json.RawMessage{}}
		rows, err := c.admin.Query(`SELECT payload_json FROM session_machine_messages WHERE session_id=$1 ORDER BY created_at, runtime_input_id`, sessionID)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var payload string
			if err := rows.Scan(&payload); err != nil {
				t.Fatal(err)
			}
			one.Messages = append(one.Messages, json.RawMessage(payload))
		}
		if err := rows.Close(); err != nil {
			t.Fatal(err)
		}
		vector[sessionID] = one
	}

	rowsOf := func(raw json.RawMessage) []map[string]json.RawMessage {
		var rows []map[string]json.RawMessage
		if err := json.Unmarshal(raw, &rows); err != nil {
			t.Fatal(err)
		}
		return rows
	}
	for _, objects := range [][]publicComputer{first, second} {
		rows := rowsOf(vector[objects[0].ID].Table)
		if len(rows) != len(objects)-1 {
			t.Fatalf("table of %s = %s; want one row per public computer %v", objects[0].ID, vector[objects[0].ID].Table, objects[1:])
		}
		for i, object := range objects[1:] {
			row := rows[i]
			_, repositories := row["repositories"]
			networking, hasNetworking := row["networking"]
			var rowExclude []computer.RuntimeDriveExclude
			if err := json.Unmarshal(row["driveExclude"], &rowExclude); err != nil {
				t.Fatal(err)
			}
			exclude := []computer.DriveExclude{}
			for _, one := range rowExclude {
				exclude = append(exclude, computer.DriveExclude(one))
			}
			if object.DriveExclude == nil {
				object.DriveExclude = []computer.DriveExclude{}
			}
			if string(row["computerId"]) != `"`+object.ID+`"` || string(row["kind"]) != `"`+object.Kind+`"` || string(row["isolation"]) != `"`+object.Isolation+`"` ||
				string(row["workingDirectory"]) != `"`+object.WorkingDirectory+`"` || !reflect.DeepEqual(exclude, object.DriveExclude) || repositories ||
				!hasNetworking || !bytes.Equal(networking, object.Networking) {
				t.Fatalf("row %v disagrees with the public computer %+v", row, object)
			}
		}
	}
	messages := vector[secondID].Messages
	if len(vector[firstID].Messages) != 0 || len(messages) != 2 {
		t.Fatalf("machine messages %v and %v; want none for the creations and the added and removed messages of %s", vector[firstID].Messages, messages, added.ID)
	}
	for i, change := range []string{computer.ChangeAdded, computer.ChangeRemoved} {
		var message struct {
			Change string                     `json:"change"`
			Row    map[string]json.RawMessage `json:"row"`
		}
		if err := json.Unmarshal(messages[i], &message); err != nil {
			t.Fatal(err)
		}
		_, repositories := message.Row["repositories"]
		if message.Change != change || string(message.Row["computerId"]) != `"`+added.ID+`"` || string(message.Row["kind"]) != `"ephemeral"` || string(message.Row["isolation"]) != `"permissive"` ||
			string(message.Row["workingDirectory"]) != `"/srv"` || string(message.Row["networking"]) != `{"type":"unrestricted"}` || repositories {
			t.Fatalf("message %d = %s; want %s of the ephemeral computer %s at /srv with unrestricted networking and no repositories", i, messages[i], change, added.ID)
		}
	}

	encoded, err := json.Marshal([]any{map[string]machineTableVector{"default": vector[firstID]}, map[string]machineTableVector{"unrestricted": vector[secondID]}})
	if err != nil {
		t.Fatal(err)
	}
	var ordered []map[string]machineTableVector
	if err := json.Unmarshal(numberIDs(encoded, map[string]string{}), &ordered); err != nil {
		t.Fatal(err)
	}
	stable, err := json.Marshal(map[string]machineTableVector{"default": ordered[0]["default"], "unrestricted": ordered[1]["unrestricted"]})
	if err != nil {
		t.Fatal(err)
	}
	testvector.PinJSON(t, "services/agent-runtime/testdata/machine-table/two-sessions-one-device.json", stable)
}
