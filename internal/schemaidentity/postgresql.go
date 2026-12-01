package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "5ba29ad7627e37b897c1c0c15d9b1745a2e5ef80d0bb100115333e1e7c9ba43e"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
