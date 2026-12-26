package storage

import (
	"testing"

	"github.com/tetral-ai/tetral/internal/schemaidentity"
)

func TestCurrentSchemaIdentity(t *testing.T) {
	t.Parallel()
	for _, version := range []struct {
		number int64
		steps  []postgresqlSchemaStep
		pinned string
	}{
		{1, postgresqlBaselineSteps(), schemaidentity.PostgreSQLSchemaVersionOneChecksum},
		{2, postgresqlVersionTwoSteps(), schemaidentity.PostgreSQLSchemaVersionTwoChecksum},
		{3, postgresqlVersionThreeSteps(), schemaidentity.PostgreSQLSchemaVersionThreeChecksum},
	} {
		if actual := checksumPostgreSQLSchemaSteps(version.steps); actual != version.pinned {
			t.Errorf("schema version %d checksum: %s", version.number, actual)
		}
	}
}
