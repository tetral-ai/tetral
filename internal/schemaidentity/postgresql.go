package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "fbf73f3345c32d7bb9f16e199e9834565c498a466d53d2b3521b34916edfcfca"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
