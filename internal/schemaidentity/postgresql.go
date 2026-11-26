package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "a5e02eed6ae8c1b99dc322e6d90b2490c0ef6bb4f10d01081e166660a432600e"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
