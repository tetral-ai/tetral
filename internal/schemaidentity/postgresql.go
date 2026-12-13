package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "f96d1fa5146250b24f79ecdacf34f2813da17be2dc0f0016c07b0e616aa9ce17"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
