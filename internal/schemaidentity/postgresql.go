package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "1044fc02feddb8c40d14904ad9abd4026bb0f013eebfc4dc6b50be9f284abdc7"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
