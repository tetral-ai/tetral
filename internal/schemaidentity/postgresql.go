package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "adaef29ce3eb6260895dde33ee164084db0c4be76cf9f0046e169c313bfa7792"
	PostgreSQLSchemaVersionTwoChecksum = "10c81a7fe4109962620b9d8a350035afa47e9c075b63ae3d54b6afa10c28899a"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{
		{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum},
		{Version: 2, Checksum: PostgreSQLSchemaVersionTwoChecksum},
	}
}
