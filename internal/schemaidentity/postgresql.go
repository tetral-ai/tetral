package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "423ae968acc724cd1a5dee423e171a918ff8a7b8c0ba2dfa29208380fbc5dbee"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
