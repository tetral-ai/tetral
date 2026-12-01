package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "48af0f074d64838f022b9f41130499eec9f803096a3d3e63ee9ebd2b7786e969"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
