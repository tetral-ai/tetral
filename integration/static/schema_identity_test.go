package static

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"testing"

	"github.com/tetral-ai/tetral/internal/schemaidentity"
)

var (
	gatewaySchemaChecksum = regexp.MustCompile(`(?s)export const (\w+) =\s*"([0-9a-f]{64})";`)
	gatewaySchemaRegistry = regexp.MustCompile(`(?s)const PostgreSQLSchemaRegistry = \[(.*?)\] as const;`)
	gatewaySchemaEntry    = regexp.MustCompile(`\w+`)
)

func TestTheGatewayHoldsTheSchemaHistoryThatTheDatabasesOwnerPins(t *testing.T) {
	root := finalArchitectureEngineRoot(t)
	body, err := os.ReadFile(filepath.Join(root, "services/gateway/packages/schema/src/verify.ts")) //nolint:gosec
	if err != nil {
		t.Fatal(err)
	}
	named := map[string]string{}
	for _, match := range gatewaySchemaChecksum.FindAllStringSubmatch(string(body), -1) {
		named[match[1]] = match[2]
	}
	registry := gatewaySchemaRegistry.FindStringSubmatch(string(body))
	if registry == nil {
		t.Fatal("the Gateway's schema verification holds no registry of schema versions")
	}
	var held []string
	for _, entry := range gatewaySchemaEntry.FindAllString(registry[1], -1) {
		checksum, known := named[entry]
		if !known {
			t.Fatalf("the Gateway's registry names %s, which is no checksum of its file", entry)
		}
		held = append(held, checksum)
	}
	var pinned []string
	for index, identity := range schemaidentity.History() {
		if identity.Version != int64(index)+1 {
			t.Fatalf("the schema history holds version %d at place %d", identity.Version, index+1)
		}
		pinned = append(pinned, identity.Checksum)
	}
	if !slices.Equal(held, pinned) {
		t.Fatalf("the Gateway holds the schema checksums %v; the database's owner pins %v", held, pinned)
	}
}
