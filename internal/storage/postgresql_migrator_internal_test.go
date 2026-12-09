package storage

import (
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/tetral-ai/tetral/internal/schemaidentity"
)

func TestPostgreSQLMigrationChecksumsMatchExactOrderedPayloads(t *testing.T) {
	t.Parallel()
	registry := postgresqlMigrationRegistry()
	identities := schemaidentity.History()
	if len(registry) != len(identities) {
		t.Fatalf("executable migrations = %d, shared identities = %d", len(registry), len(identities))
	}
	if err := validatePostgreSQLMigrationRegistry(registry); err != nil {
		t.Fatal(err)
	}
	for i, migration := range registry {
		if migration.version != identities[i].Version || migration.checksum != identities[i].Checksum || len(migration.steps) == 0 {
			t.Fatalf("migration %d must bind the shared identity to executable DDL", i)
		}
		if got := checksumPostgreSQLSchemaSteps(migration.steps); got != migration.checksum {
			t.Fatalf("version %d payload checksum = %q, declared = %q", migration.version, got, migration.checksum)
		}
	}
}

func TestValidatePostgreSQLMigrationRegistryRejectsMalformedLocalRegistry(t *testing.T) {
	t.Parallel()
	validStep := postgresqlSchemaStep{name: "one", ddl: "SELECT 1"}
	validChecksum := checksumPostgreSQLSchemaSteps([]postgresqlSchemaStep{validStep})
	tests := []struct {
		name       string
		migrations []postgresqlMigration
		kind       SchemaErrorKind
	}{
		{name: "empty", kind: SchemaErrorMalformed},
		{name: "starts after one", migrations: []postgresqlMigration{{version: 2, checksum: validChecksum, steps: []postgresqlSchemaStep{validStep}}}, kind: SchemaErrorGap},
		{name: "gap", migrations: []postgresqlMigration{{version: 1, checksum: validChecksum, steps: []postgresqlSchemaStep{validStep}}, {version: 3, checksum: validChecksum, steps: []postgresqlSchemaStep{validStep}}}, kind: SchemaErrorGap},
		{name: "duplicate", migrations: []postgresqlMigration{{version: 1, checksum: validChecksum, steps: []postgresqlSchemaStep{validStep}}, {version: 1, checksum: validChecksum, steps: []postgresqlSchemaStep{validStep}}}, kind: SchemaErrorDuplicate},
		{name: "payload drift", migrations: []postgresqlMigration{{version: 1, checksum: strings.Repeat("0", 64), steps: []postgresqlSchemaStep{validStep}}}, kind: SchemaErrorChecksumDrift},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := validatePostgreSQLMigrationRegistry(test.migrations)
			if err == nil || err.Kind != test.kind {
				t.Fatalf("validatePostgreSQLMigrationRegistry() = %#v, want kind %q", err, test.kind)
			}
		})
	}
}

func TestSchemaMigrationErrorDoesNotExposeDriverCause(t *testing.T) {
	t.Parallel()
	const secret = "postgres://schema-user:do-not-leak@db.internal/tetral"
	err := newSchemaMigrationError(SchemaErrorApply, 1, errors.New(secret))
	if strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), "postgres://") {
		t.Fatalf("schema error exposed driver cause: %q", err.Error())
	}
	if errors.Is(err, err.cause) {
		t.Fatal("schema error must not unwrap to its private driver cause")
	}
	// A failed read names the database's refusal by its SQLSTATE alone; only
	// a syntax or access refusal is a fault of the schema.
	for i, row := range []struct {
		cause error
		kind  SchemaErrorKind
		text  string
	}{
		{&pgconn.PgError{Code: "53300", Message: secret}, SchemaErrorUnreachable, "postgresql database could not be reached (SQLSTATE 53300)"},
		{errors.New(secret), SchemaErrorUnreachable, "postgresql database could not be reached"},
		{&pgconn.PgError{Code: "42501", Message: secret}, SchemaErrorMalformed, "postgresql schema history is malformed"},
	} {
		if err := queryFailure(SchemaErrorMalformed, 0, row.cause); err.Kind != row.kind || err.Error() != row.text {
			t.Errorf("read failure %d = %s %q; want %s %q", i, err.Kind, err.Error(), row.kind, row.text)
		}
	}
}
