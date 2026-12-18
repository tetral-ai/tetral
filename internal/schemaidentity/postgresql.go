package schemaidentity

const (
	PostgreSQLSchemaVersionOneChecksum = "be2aaf23989eddbca121580fec178dc0bcad906188fdebb56f2fd5037bc062ad"
)

type Identity struct {
	Version  int64
	Checksum string
}

func History() []Identity {
	return []Identity{{Version: 1, Checksum: PostgreSQLSchemaVersionOneChecksum}}
}
