# internal/schemaidentity

Package schemaidentity owns PostgreSQL version identities shared by migration,
readiness and release code. It has no database, driver or DDL dependencies.

## Design notes

### `postgresql.go`

#### `History`

History returns a detached, ordered copy of the registered schema identities,
currently the single fresh-install baseline. Storage pins its registry to
PostgreSQLSchemaVersionOneChecksum and verifies its DDL checksum; release
metadata and the Gateway schema mirror check consume this list.
