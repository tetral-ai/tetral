package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "3895afc9256f7c98b135903dd3d9fbffcd0d910e823146e4a77ff6ce47547387"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
