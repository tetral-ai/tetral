package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "282d8311704dd102597828e6ed1096508fe28cf9b7be21be631cccbeca3dc237"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
