package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "e697ef690e78c646adf8f0b077be9f65656f03b4b2ea50ac14f7aa40a8613e0e"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
