package vault

import (
	"encoding/json"
	"net/netip"
	"os"
	"testing"
)

func TestThePublicDestinationRuleAnswersTheVectorsItSharesWithTheGateway(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile("testdata/public-destinations.json")
	if err != nil {
		t.Fatal(err)
	}
	var vectors []struct {
		Address string `json:"address"`
		Public  bool   `json:"public"`
	}
	if err := json.Unmarshal(raw, &vectors); err != nil {
		t.Fatal(err)
	}
	if len(vectors) < 50 {
		t.Fatalf("the vectors hold %d addresses; want the whole list", len(vectors))
	}
	for _, vector := range vectors {
		parsed, _ := netip.ParseAddr(vector.Address)
		if got := isPublicCredentialDestination(parsed); got != vector.Public {
			t.Errorf("%q is public = %v; want %v", vector.Address, got, vector.Public)
		}
	}
}
