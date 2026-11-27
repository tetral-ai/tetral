package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "e6be72935a081b27ec2ff228ff77cca443076c49892bf77a4ee9657af7a9172a"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
