package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "dbf0f2ca818ae3488eeee75cca960c3f2b5f14900b51576383c656b246aa7e41"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
