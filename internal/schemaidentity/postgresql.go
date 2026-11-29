package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "03664c1b82bda0a4bdf47ed0f6ff7ceaaaa7ce61824ba3ab0f5febb48709d492"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
