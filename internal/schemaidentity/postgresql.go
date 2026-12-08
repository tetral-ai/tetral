package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "7af4a5e46d444e5ba9b6d55e5d60c2c13586a4535a48bb76e685d47eedd36e4e"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
