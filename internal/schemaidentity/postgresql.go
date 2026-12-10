package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "8b2efb23edee213de2f5ba5358b990c173ca26442922401b85c3d4ad86498eba"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
