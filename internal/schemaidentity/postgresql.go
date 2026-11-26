package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "a44abf9c4e1ee010fb8d901ede8d0a8ee7e76dd0e1f5e884be45486ce97acb25"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
