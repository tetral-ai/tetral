package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "3451192e589b00b030ff7bf91daca59a16a06fa66d49dc66321bac23d9b865d2"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
