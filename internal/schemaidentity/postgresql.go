package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "c98d4a1fd7a5c36b8cd8a5bba99dc50f4a8100ee07de184fc0a3433e761d49c5"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
