package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "28e3aa282781f82174f248c804e6be4cd334eaac968cc5008f1339ebf31190f5"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
