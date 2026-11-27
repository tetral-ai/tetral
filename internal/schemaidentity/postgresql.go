package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "6d1ada8d412740e5791615e29d7ea3865e3f17823b42f382c2d3b6ec963edf13"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
