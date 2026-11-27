package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "7433f38cf468742a8605343523887676c1924cc871d60c5e53cb6813287a0ec7"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
