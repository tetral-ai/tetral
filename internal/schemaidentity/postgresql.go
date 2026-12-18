package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "adaef29ce3eb6260895dde33ee164084db0c4be76cf9f0046e169c313bfa7792"
	PostgreSQLSchemaVersionTwoChecksum = "0d92b48e76d038d79d04ee0a9c7c40aefabc6a9cb2f35006f5bd6a5adac6e716"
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
