package integration

import (
	"bytes"
	"encoding/json"
	"net/http"
	"reflect"
	"testing"

	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/testvector"
)

type publicComputer struct {
	ID               string                  `json:"id"`
	Kind             string                  `json:"kind"`
	WorkingDirectory string                  `json:"working_directory"`
	Networking       json.RawMessage         `json:"networking"`
	DriveExclude     []computer.DriveExclude `json:"drive_exclude"`
}

type machineTableVector struct {
	Table    json.RawMessage   `json:"table"`
	Messages []json.RawMessage `json:"messages"`
}

func TestEachSessionsMachineTableCarriesItsOwnComputersFacts(t *testing.T) {
	f := newMachineTools(t)
	agent := "agent_" + f.session().id
	laptop := f.userInstance("laptop")
	create := func(computers string) []publicComputer {
		t.Helper()
		status, body := f.developer(http.MethodPost, "/v1/sessions", `{"agent":"`+agent+`","vault_ids":[],"computers":`+computers+`}`)
		var created struct {
			ID        string           `json:"id"`
			Computers []publicComputer `json:"computers"`
		}
		if status != http.StatusOK || json.Unmarshal(body, &created) != nil {
			t.Fatalf("create = %d %s", status, body)
		}
		return append([]publicComputer{{ID: created.ID}}, created.Computers...)
	}
	first := create(`[{"type":"user","instance_id":"` + laptop.InstanceID + `","working_directory":"/Users/me/one","drive_exclude":[{"drive_id":"drive_team","paths":["datasets/","tmp/"]}]},{"type":"cloud"}]`)
	second := create(`[{"type":"user","instance_id":"` + laptop.InstanceID + `","working_directory":"/Users/me/two","networking":{"type":"unrestricted"}}]`)
	firstID, secondID := first[0].ID, second[0].ID

	status, body := f.developerSend(f.ctx, http.MethodPost, "/v1/sessions/"+secondID+"/computers", `{"type":"cloud","working_directory":"/srv"}`, "add-cloud")
	var added publicComputer
	if status != http.StatusCreated || json.Unmarshal(body, &added) != nil {
		t.Fatalf("add = %d %s", status, body)
	}
	if status, body := f.developer(http.MethodDelete, "/v1/sessions/"+secondID+"/computers/"+added.ID, ""); status != http.StatusNoContent {
		t.Fatalf("remove = %d %s", status, body)
	}

	vector := map[string]machineTableVector{}
	for _, sessionID := range []string{firstID, secondID} {
		var table []computer.RuntimeRow
		f.ownerTx(func(tx *dbconnect.Tx) error {
			var err error
			table, err = computer.ReadRuntimeTable(f.ctx, tx, f.ws, sessionID)
			return err
		})
		tableJSON, err := json.Marshal(table)
		if err != nil {
			t.Fatal(err)
		}
		one := machineTableVector{Table: tableJSON, Messages: []json.RawMessage{}}
		rows, err := f.admin.QueryContext(f.ctx, `SELECT payload_json FROM session_machine_messages WHERE session_id=$1 ORDER BY created_at, runtime_input_id`, sessionID)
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
			if string(row["computerId"]) != `"`+object.ID+`"` || string(row["kind"]) != `"`+object.Kind+`"` ||
				string(row["workingDirectory"]) != `"`+object.WorkingDirectory+`"` || !reflect.DeepEqual(exclude, object.DriveExclude) || repositories ||
				hasNetworking != (object.Kind == computer.KindUser) || (hasNetworking && !bytes.Equal(networking, object.Networking)) ||
				(!hasNetworking && string(object.Networking) != "null") {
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
		_, hasNetworking := message.Row["networking"]
		_, repositories := message.Row["repositories"]
		if message.Change != change || string(message.Row["computerId"]) != `"`+added.ID+`"` || string(message.Row["workingDirectory"]) != `"/srv"` || hasNetworking || repositories {
			t.Fatalf("message %d = %s; want %s of the cloud computer %s without networking or repositories", i, messages[i], change, added.ID)
		}
	}

	stable, err := json.Marshal(map[string]machineTableVector{"default": vector[firstID], "unrestricted": vector[secondID]})
	if err != nil {
		t.Fatal(err)
	}
	testvector.PinJSON(t, "services/agent-runtime/testdata/machine-table/two-sessions-one-device.json", stable)
}
