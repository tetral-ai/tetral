package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "97bb02c67ffe1cb4dabdbd9296aed7367b39ec224fc725c730b60599b166e046"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
