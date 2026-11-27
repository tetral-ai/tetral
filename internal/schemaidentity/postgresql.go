package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "38f4e2ffa354f437ecbc843749bd92111dbb8f4f686dfb58cb625f6122b184f9"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
