package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "adaef29ce3eb6260895dde33ee164084db0c4be76cf9f0046e169c313bfa7792"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
