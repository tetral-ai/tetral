package database

import (
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
)

//go:embed postgresql.json
var postgresqlJSON []byte

func PostgreSQLContractDigest() string {
	digest := sha256.Sum256(postgresqlJSON)
	return hex.EncodeToString(digest[:])
}

type PostgreSQL struct {
	Version                   int          `json:"version"`
	WorkspaceTables           []string     `json:"workspace_tables"`
	AppendOnlyWorkspaceTables []string     `json:"append_only_workspace_tables"`
	GlobalTables              []string     `json:"global_tables"`
	SpecialPolicies           []Policy     `json:"special_policies"`
	Columns                   []Column     `json:"columns"`
	Constraints               []Constraint `json:"constraints"`
}

type Column struct {
	Table     string `json:"table"`
	Name      string `json:"name"`
	Type      string `json:"type"`
	NotNull   bool   `json:"not_null"`
	Default   string `json:"default,omitempty"`
	Identity  string `json:"identity,omitempty"`
	Generated string `json:"generated,omitempty"`
}

func (c Column) FilledByTheDatabase() bool {
	return !c.NotNull || c.Default != "" || c.Identity != "" || c.Generated != ""
}

type Constraint struct {
	Table      string `json:"table"`
	Name       string `json:"name"`
	Definition string `json:"definition"`
}

type Policy struct {
	Table   string `json:"table"`
	Name    string `json:"name"`
	Command string `json:"command"`
	Using   string `json:"using"`
	Check   string `json:"check"`
}

func LoadPostgreSQL() (PostgreSQL, error) {
	var contract PostgreSQL
	if err := json.Unmarshal(postgresqlJSON, &contract); err != nil {
		return PostgreSQL{}, fmt.Errorf("decode PostgreSQL contract: %w", err)
	}
	if contract.Version != 1 || len(contract.AppendOnlyWorkspaceTables) == 0 || len(contract.WorkspaceTables) == 0 {
		return PostgreSQL{}, fmt.Errorf("invalid PostgreSQL contract")
	}
	if duplicate(contract.WorkspaceTables) || duplicate(contract.AppendOnlyWorkspaceTables) || duplicate(contract.GlobalTables) {
		return PostgreSQL{}, fmt.Errorf("PostgreSQL contract contains duplicate tables")
	}
	tables := map[string]string{}
	for _, table := range contract.WorkspaceTables {
		tables[table] = "workspace"
	}
	for _, table := range contract.AppendOnlyWorkspaceTables {
		if previous := tables[table]; previous != "" || table == "" {
			return PostgreSQL{}, fmt.Errorf("PostgreSQL contract table %q has multiple ownership classes", table)
		}
		tables[table] = "append-only workspace"
	}
	for _, table := range contract.GlobalTables {
		if previous := tables[table]; previous != "" {
			return PostgreSQL{}, fmt.Errorf("PostgreSQL contract table %q has multiple ownership classes", table)
		}
		tables[table] = "global"
	}
	policies := map[string]bool{}
	for _, policy := range contract.SpecialPolicies {
		if tables[policy.Table] == "" || policy.Name == "" || policy.Command == "" {
			return PostgreSQL{}, fmt.Errorf("PostgreSQL contract contains an invalid special policy")
		}
		key := policy.Table + "\x00" + policy.Name
		if policies[key] {
			return PostgreSQL{}, fmt.Errorf("PostgreSQL contract contains duplicate policy %q", policy.Name)
		}
		policies[key] = true
	}
	columns := map[string]bool{}
	for _, column := range contract.Columns {
		key := column.Table + "\x00" + column.Name
		if tables[column.Table] == "" || column.Name == "" || column.Type == "" || columns[key] {
			return PostgreSQL{}, fmt.Errorf("PostgreSQL contract contains an invalid or repeated column %q", column.Name)
		}
		columns[key] = true
	}
	constraints := map[string]bool{}
	for _, constraint := range contract.Constraints {
		key := constraint.Table + "\x00" + constraint.Name
		if tables[constraint.Table] == "" || constraint.Name == "" || constraint.Definition == "" || constraints[key] {
			return PostgreSQL{}, fmt.Errorf("PostgreSQL contract contains an invalid or repeated constraint %q", constraint.Name)
		}
		constraints[key] = true
	}
	return contract, nil
}

func duplicate(values []string) bool {
	copyValues := append([]string(nil), values...)
	sort.Strings(copyValues)
	for index := 1; index < len(copyValues); index++ {
		if copyValues[index] == copyValues[index-1] {
			return true
		}
	}
	return false
}
