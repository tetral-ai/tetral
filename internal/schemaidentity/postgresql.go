package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "8ac2ab2b978c244f5f9dc707d2470235884ca46b001dc3986cc2c424099eac0b"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
