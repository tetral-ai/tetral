package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "49a8351304145aa8087a0a574b32c362df7a009e93de2c951ce2fd0610b7a7e1"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
