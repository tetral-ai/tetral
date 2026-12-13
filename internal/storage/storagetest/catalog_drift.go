package storagetest

import (
	"database/sql"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/tetral-ai/tetral/database"
)

type CatalogDrift struct {
	Name      string
	statement string
}

const driftRuntimeRole = "{runtime role}"

func RLSCatalogDrifts(t testing.TB) []CatalogDrift {
	t.Helper()
	contract, err := database.LoadPostgreSQL()
	if err != nil {
		t.Fatal(err)
	}
	drifts := []CatalogDrift{
		{"rls_disabled", `ALTER TABLE sessions DISABLE ROW LEVEL SECURITY`},
		{"force_disabled", `ALTER TABLE sessions NO FORCE ROW LEVEL SECURITY`},
		{"workspace_expression_broadened", `DROP POLICY workspace_isolation ON sessions; CREATE POLICY workspace_isolation ON sessions USING (true) WITH CHECK (true)`},
		{"append_only_policy_missing", `DROP POLICY workspace_select ON session_message_parts`},
		{"extra_permissive_policy", `CREATE POLICY accidental_access ON sessions USING (true)`},
		{"policy_bound_to_the_runtime_role", `DROP POLICY workspace_isolation ON sessions;
			CREATE POLICY workspace_isolation ON sessions TO ` + driftRuntimeRole + `
			USING (workspace_id = current_setting('tetral.workspace_id', true))
			WITH CHECK (workspace_id = current_setting('tetral.workspace_id', true))`},
	}
	for _, policy := range contract.SpecialPolicies {
		name, table := pgx.Identifier{policy.Name}.Sanitize(), pgx.Identifier{policy.Table}.Sanitize()
		drifts = append(drifts, CatalogDrift{
			Name:      "special_policy_broadened_" + policy.Table + "_" + policy.Name,
			statement: "DROP POLICY " + name + " ON " + table + "; CREATE POLICY " + name + " ON " + table + " FOR ALL USING (true) WITH CHECK (true)",
		})
	}
	return drifts
}

func (drift CatalogDrift) Apply(t testing.TB, runtime, admin *sql.DB) {
	t.Helper()
	var role string
	if err := runtime.QueryRow(`SELECT current_user`).Scan(&role); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(strings.ReplaceAll(drift.statement, driftRuntimeRole, pgx.Identifier{role}.Sanitize())); err != nil {
		t.Fatalf("apply %s: %v", drift.Name, err)
	}
}
