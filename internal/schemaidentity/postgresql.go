package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "eb6577a44a71562716b540f04c497f66bc2f2ae4b09d5747d2d8f3bc50a79406"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
