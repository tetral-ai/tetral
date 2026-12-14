package storage_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/tetral-ai/tetral/database"
	"github.com/tetral-ai/tetral/internal/storage"
)

const contractFile = "../../database/postgresql.json"

func TestTheContractNamesEveryColumnAndConstraintOfAFreshSchemaWithItsDefinition(t *testing.T) {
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
	var constraints []database.Constraint
	for rows.Next() {
		var constraint database.Constraint
		if err := rows.Scan(&constraint.Table, &constraint.Name, &constraint.Definition); err != nil {
			t.Fatal(err)
		}
		constraints = append(constraints, constraint)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	columns, err := storage.CatalogColumns(t.Context(), db)
	if err != nil {
		t.Fatal(err)
	}
	if len(constraints) < 100 || len(columns) < 500 {
		t.Fatalf("a fresh schema shows %d constraints and %d columns, too few to be the whole of it", len(constraints), len(columns))
	}
	if os.Getenv("TETRAL_UPDATE_CONTRACT") == "1" {
		rewriteContract(t, columns, constraints)
		return
	}
	contract, err := database.LoadPostgreSQL()
	if err != nil {
		t.Fatal(err)
	}
	if index, named, found := firstDifference(contract.Columns, columns); index >= 0 {
		t.Fatalf("the contract names %d columns and a fresh schema holds %d; the first difference is at %d: the contract has %s and the schema %s; rewrite the lists with TETRAL_UPDATE_CONTRACT=1 if the schema is meant to change", len(contract.Columns), len(columns), index, named, found)
	}
	if index, named, found := firstDifference(contract.Constraints, constraints); index >= 0 {
		t.Fatalf("the contract names %d constraints and a fresh schema holds %d; the first difference is at %d: the contract has %s and the schema %s; rewrite the lists with TETRAL_UPDATE_CONTRACT=1 if the schema is meant to change", len(contract.Constraints), len(constraints), index, named, found)
	}
}

func firstDifference[T comparable](named, found []T) (int, string, string) {
	for index := range max(len(named), len(found)) {
		var left, right T
		if index < len(named) {
			left = named[index]
		}
		if index < len(found) {
			right = found[index]
		}
		if left != right {
			return index, fmt.Sprintf("%+v", left), fmt.Sprintf("%+v", right)
		}
	}
	return -1, "", ""
}

func rewriteContract(t *testing.T, columns []database.Column, constraints []database.Constraint) {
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
		Columns                   []database.Column     `json:"columns"`
		Constraints               []database.Constraint `json:"constraints"`
	}
	decoder := json.NewDecoder(bytes.NewReader(stored))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&whole); err != nil {
		t.Fatal(err)
	}
	whole.Columns, whole.Constraints = columns, constraints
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
	t.Logf("wrote %d columns and %d constraints to %s", len(columns), len(constraints), path)
}
