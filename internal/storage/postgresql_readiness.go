package storage

import (
	"context"
	"database/sql"
	"strings"

	"github.com/tetral-ai/tetral/database"
)

type rlsCatalogQueryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

type catalogPolicy struct {
	table      string
	name       string
	command    string
	using      string
	check      string
	permissive bool
	public     bool
}

func verifyPostgreSQLContract(ctx context.Context, queryer rlsCatalogQueryer, later bool) *SchemaMigrationError {
	contract, err := database.LoadPostgreSQL()
	if err != nil {
		return newSchemaMigrationError(SchemaErrorRLSDrift, 1, err)
	}
	if err := verifyPostgreSQLRLSContract(ctx, queryer, contract, later); err != nil {
		return err
	}
	if err := verifyPostgreSQLColumns(ctx, queryer, contract, later); err != nil {
		return err
	}
	return verifyPostgreSQLConstraints(ctx, queryer, contract, later)
}

const catalogColumnsQuery = `
	SELECT c.relname, a.attname, format_type(a.atttypid, a.atttypmod), a.attnotnull,
	       COALESCE(pg_get_expr(d.adbin, d.adrelid), ''), a.attidentity::text, a.attgenerated::text
	  FROM pg_attribute a
	  JOIN pg_class c ON c.oid = a.attrelid
	  JOIN pg_namespace n ON n.oid = c.relnamespace
	  LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
	 WHERE n.nspname = current_schema() AND c.relkind = 'r' AND a.attnum > 0 AND NOT a.attisdropped
	 ORDER BY c.relname, a.attname`

func CatalogColumns(ctx context.Context, queryer rlsCatalogQueryer) ([]database.Column, error) {
	rows, err := queryer.QueryContext(ctx, catalogColumnsQuery)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var columns []database.Column
	for rows.Next() {
		var column database.Column
		if err := rows.Scan(&column.Table, &column.Name, &column.Type, &column.NotNull, &column.Default, &column.Identity, &column.Generated); err != nil {
			return nil, err
		}
		columns = append(columns, column)
	}
	return columns, rows.Err()
}

func verifyPostgreSQLColumns(ctx context.Context, queryer rlsCatalogQueryer, contract database.PostgreSQL, later bool) *SchemaMigrationError {
	actual, err := CatalogColumns(ctx, queryer)
	if err != nil {
		return queryFailure(SchemaErrorColumnDrift, 1, err)
	}
	required := make(map[string]database.Column, len(contract.Columns))
	for _, column := range contract.Columns {
		required[policyKey(column.Table, column.Name)] = column
	}
	known := contractTables(contract)
	found := 0
	for _, column := range actual {
		if !known[column.Table] {
			continue
		}
		want, named := required[policyKey(column.Table, column.Name)]
		switch {
		case named && column == want:
			found++
		case !named && later && column.FilledByTheDatabase():
		default:
			return newSchemaMigrationError(SchemaErrorColumnDrift, 1, nil)
		}
	}
	if found != len(required) {
		return newSchemaMigrationError(SchemaErrorColumnDrift, 1, nil)
	}
	return nil
}

func verifyPostgreSQLConstraints(ctx context.Context, queryer rlsCatalogQueryer, contract database.PostgreSQL, later bool) *SchemaMigrationError {
	rows, err := queryer.QueryContext(ctx, `
		SELECT c.relname, k.conname, k.convalidated, pg_get_constraintdef(k.oid)
		  FROM pg_constraint k
		  JOIN pg_class c ON c.oid = k.conrelid
		  JOIN pg_namespace n ON n.oid = c.relnamespace
		 WHERE n.nspname = current_schema()
		   AND c.relkind = 'r'
		   AND k.contype IN ('p', 'u', 'f', 'c', 'x')
		 ORDER BY c.relname, k.conname`)
	if err != nil {
		return queryFailure(SchemaErrorConstraintDrift, 1, err)
	}
	required := make(map[string]string, len(contract.Constraints))
	for _, constraint := range contract.Constraints {
		required[policyKey(constraint.Table, constraint.Name)] = normalizePolicyExpression(constraint.Definition)
	}
	known := contractTables(contract)
	found := 0
	for rows.Next() {
		var table, name, definition string
		var validated bool
		if err := rows.Scan(&table, &name, &validated, &definition); err != nil {
			_ = rows.Close()
			return newSchemaMigrationError(SchemaErrorConstraintDrift, 1, err)
		}
		want, named := required[policyKey(table, name)]
		switch {
		case named && validated && normalizePolicyExpression(definition) == want:
			found++
		case !named && later:
		case !named && !known[table]:
		default:
			_ = rows.Close()
			return newSchemaMigrationError(SchemaErrorConstraintDrift, 1, nil)
		}
	}
	if err := rows.Close(); err != nil {
		return queryFailure(SchemaErrorConstraintDrift, 1, err)
	}
	if found != len(required) {
		return newSchemaMigrationError(SchemaErrorConstraintDrift, 1, nil)
	}
	return nil
}

func contractTables(contract database.PostgreSQL) map[string]bool {
	known := stringSet(contract.WorkspaceTables)
	for _, table := range contract.AppendOnlyWorkspaceTables {
		known[table] = true
	}
	for _, table := range contract.GlobalTables {
		known[table] = true
	}
	return known
}

func verifyPostgreSQLRLSContract(ctx context.Context, queryer rlsCatalogQueryer, contract database.PostgreSQL, later bool) *SchemaMigrationError {
	known := contractTables(contract)
	expectedWorkspace := stringSet(contract.WorkspaceTables)
	for _, table := range contract.AppendOnlyWorkspaceTables {
		expectedWorkspace[table] = true
	}
	expectedGlobal := stringSet(contract.GlobalTables)

	tableRows, err := queryer.QueryContext(ctx, `
		SELECT c.relname,
		       EXISTS (
		         SELECT 1 FROM pg_attribute a
		          WHERE a.attrelid = c.oid AND a.attname = 'workspace_id' AND NOT a.attisdropped
		       ) AS has_workspace_id,
		       c.relrowsecurity,
		       c.relforcerowsecurity
		  FROM pg_class c
		  JOIN pg_namespace n ON n.oid = c.relnamespace
		 WHERE n.nspname = current_schema()
		   AND c.relkind = 'r'
		 ORDER BY c.relname`)
	if err != nil {
		return queryFailure(SchemaErrorRLSDrift, 1, err)
	}
	actualWorkspace := map[string]bool{}
	actualGlobal := map[string]bool{}
	for tableRows.Next() {
		var name string
		var hasWorkspaceID, enabled, forced bool
		if err := tableRows.Scan(&name, &hasWorkspaceID, &enabled, &forced); err != nil {
			_ = tableRows.Close()
			return newSchemaMigrationError(SchemaErrorRLSDrift, 1, err)
		}
		if hasWorkspaceID && (!enabled || !forced) {
			_ = tableRows.Close()
			return newSchemaMigrationError(SchemaErrorRLSDrift, 1, nil)
		}
		switch {
		case later && !known[name]:
		case hasWorkspaceID:
			actualWorkspace[name] = true
		default:
			actualGlobal[name] = true
		}
	}
	if err := tableRows.Close(); err != nil {
		return queryFailure(SchemaErrorRLSDrift, 1, err)
	}
	if !equalStringSets(actualWorkspace, expectedWorkspace) || !equalStringSets(actualGlobal, expectedGlobal) {
		return newSchemaMigrationError(SchemaErrorRLSDrift, 1, nil)
	}

	policyRows, err := queryer.QueryContext(ctx, `
		SELECT c.relname,
		       p.polname,
		       p.polpermissive,
		       p.polroles = ARRAY[0::oid] AS public_only,
		       CASE p.polcmd WHEN '*' THEN 'ALL' WHEN 'r' THEN 'SELECT' WHEN 'a' THEN 'INSERT' WHEN 'w' THEN 'UPDATE' WHEN 'd' THEN 'DELETE' ELSE '?' END,
		       COALESCE(pg_get_expr(p.polqual, p.polrelid), ''),
		       COALESCE(pg_get_expr(p.polwithcheck, p.polrelid), '')
		  FROM pg_policy p
		  JOIN pg_class c ON c.oid = p.polrelid
		  JOIN pg_namespace n ON n.oid = c.relnamespace
		 WHERE n.nspname = current_schema()
		 ORDER BY c.relname, p.polname`)
	if err != nil {
		return queryFailure(SchemaErrorRLSDrift, 1, err)
	}
	actualPolicies := map[string]catalogPolicy{}
	for policyRows.Next() {
		var policy catalogPolicy
		if err := policyRows.Scan(&policy.table, &policy.name, &policy.permissive, &policy.public, &policy.command, &policy.using, &policy.check); err != nil {
			_ = policyRows.Close()
			return newSchemaMigrationError(SchemaErrorRLSDrift, 1, err)
		}
		if later && !known[policy.table] {
			continue
		}
		actualPolicies[policyKey(policy.table, policy.name)] = policy
	}
	if err := policyRows.Close(); err != nil {
		return queryFailure(SchemaErrorRLSDrift, 1, err)
	}
	expectedPolicies := expectedRLSPolicies(contract)
	if len(actualPolicies) != len(expectedPolicies) {
		return newSchemaMigrationError(SchemaErrorRLSDrift, 1, nil)
	}
	for key, expected := range expectedPolicies {
		actual, ok := actualPolicies[key]
		if !ok || !actual.permissive || !actual.public || actual.command != expected.command || normalizePolicyExpression(actual.using) != normalizePolicyExpression(expected.using) || normalizePolicyExpression(actual.check) != normalizePolicyExpression(expected.check) {
			return newSchemaMigrationError(SchemaErrorRLSDrift, 1, nil)
		}
	}
	return nil
}

func expectedRLSPolicies(contract database.PostgreSQL) map[string]catalogPolicy {
	policies := map[string]catalogPolicy{}
	workspaceExpression := "(workspace_id = current_setting('tetral.workspace_id'::text, true))"
	for _, table := range contract.WorkspaceTables {
		policy := catalogPolicy{table: table, name: "workspace_isolation", command: "ALL", using: workspaceExpression, check: workspaceExpression, permissive: true, public: true}
		policies[policyKey(table, policy.name)] = policy
	}
	for _, appendOnly := range contract.AppendOnlyWorkspaceTables {
		policies[policyKey(appendOnly, "workspace_select")] = catalogPolicy{table: appendOnly, name: "workspace_select", command: "SELECT", using: workspaceExpression, permissive: true, public: true}
		policies[policyKey(appendOnly, "workspace_insert")] = catalogPolicy{table: appendOnly, name: "workspace_insert", command: "INSERT", check: workspaceExpression, permissive: true, public: true}
	}
	for _, declared := range contract.SpecialPolicies {
		policy := catalogPolicy{table: declared.Table, name: declared.Name, command: declared.Command, using: declared.Using, check: declared.Check, permissive: true, public: true}
		policies[policyKey(policy.table, policy.name)] = policy
	}
	return policies
}

func policyKey(table, name string) string { return table + "\x00" + name }

func normalizePolicyExpression(value string) string { return strings.Join(strings.Fields(value), "") }

func stringSet(values []string) map[string]bool {
	set := make(map[string]bool, len(values))
	for _, value := range values {
		set[value] = true
	}
	return set
}

func equalStringSets(left, right map[string]bool) bool {
	if len(left) != len(right) {
		return false
	}
	for value := range left {
		if !right[value] {
			return false
		}
	}
	return true
}
