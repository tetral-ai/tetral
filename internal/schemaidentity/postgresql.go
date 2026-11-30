package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "7eb4fb837248c910940f301f188b6b777d1d9094d2aa1a065edb8f585f7179d2"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
