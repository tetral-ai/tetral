package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "bdbe7be9defdf70e9916cb3a30c60f2ae54e5b98dfc21f3dc5ca9b2fcca27093"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
