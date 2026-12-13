package storage_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/tetral-ai/tetral/database"
)

const contractFile = "../../database/postgresql.json"

func TestTheContractNamesEveryConstraintOfAFreshSchemaWithItsDefinition(t *testing.T) {
	t.Parallel()
	db := migratedCatalogDatabase(t)
	rows, err := db.QueryContext(t.Context(), `
		SELECT c.relname, k.conname, pg_get_constraintdef(k.oid)
		  FROM pg_constraint k
		  JOIN pg_class c ON c.oid = k.conrelid
		  JOIN pg_namespace n ON n.oid = c.relnamespace
		 WHERE n.nspname = current_schema() AND c.relkind = 'r' AND k.contype IN ('p', 'u', 'f', 'c', 'x')
		 ORDER BY c.relname, k.conname`)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var fresh []database.Constraint
	for rows.Next() {
		var constraint database.Constraint
		if err := rows.Scan(&constraint.Table, &constraint.Name, &constraint.Definition); err != nil {
			t.Fatal(err)
		}
		fresh = append(fresh, constraint)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(fresh) < 100 {
		t.Fatalf("a fresh schema shows %d constraints, too few to be the whole of it", len(fresh))
	}
	if os.Getenv("TETRAL_UPDATE_CONTRACT") == "1" {
		rewriteContractConstraints(t, fresh)
		return
	}
	contract, err := database.LoadPostgreSQL()
	if err != nil {
		t.Fatal(err)
	}
	if reflect.DeepEqual(contract.Constraints, fresh) {
		return
	}
	for index := range max(len(fresh), len(contract.Constraints)) {
		var named, found database.Constraint
		if index < len(contract.Constraints) {
			named = contract.Constraints[index]
		}
		if index < len(fresh) {
			found = fresh[index]
		}
		if named != found {
			t.Fatalf("the contract names %d constraints and a fresh schema holds %d; the first difference is at %d: the contract has %+v and the schema %+v; rewrite the list with TETRAL_UPDATE_CONTRACT=1 if the schema is meant to change", len(contract.Constraints), len(fresh), index, named, found)
		}
	}
}

func rewriteContractConstraints(t *testing.T, fresh []database.Constraint) {
	t.Helper()
	path, err := filepath.Abs(contractFile)
	if err != nil {
		t.Fatal(err)
	}
	stored, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var whole struct {
		Version                   json.RawMessage       `json:"version"`
		WorkspaceTables           json.RawMessage       `json:"workspace_tables"`
		AppendOnlyWorkspaceTables json.RawMessage       `json:"append_only_workspace_tables"`
		GlobalTables              json.RawMessage       `json:"global_tables"`
		SpecialPolicies           json.RawMessage       `json:"special_policies"`
		Constraints               []database.Constraint `json:"constraints"`
	}
	decoder := json.NewDecoder(bytes.NewReader(stored))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&whole); err != nil {
		t.Fatal(err)
	}
	whole.Constraints = fresh
	var written bytes.Buffer
	encoder := json.NewEncoder(&written)
	encoder.SetEscapeHTML(false)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(whole); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, written.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Logf("wrote %d constraints to %s", len(fresh), path)
}
