package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "0191bbeb2fb2bf15436dcf9c127d49be76dbded12cc843df2c390f261f38f88d"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
