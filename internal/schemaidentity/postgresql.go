package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "cf8cae109e620f2f3d28fd4d902419a5e3dee516bdad244521ff54e08a5c729f"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
