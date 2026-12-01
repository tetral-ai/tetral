package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "b3bd38d3a5075e2db003b0721385b7b36f0e0b867a4ac312e84f7f8eb8e50a61"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
