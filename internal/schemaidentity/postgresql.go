package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "6338fec0102ac22a4258e5e2b8818002aab70f6f15aeceaef1b3170337633d3a"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
