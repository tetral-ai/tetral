package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "4be88e63ed7ff1a3f62025bb2fd60cd55ee34f07310aacbc3a61641563765148"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
