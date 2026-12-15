package enginetest

import (
	"encoding/json"
	"os"
	"testing"
)

func TestEverySandboxPolicyTheRuntimeSendsIsValidUnderTheToolExecutionSchema(t *testing.T) {
	body, err := os.ReadFile("../../services/agent-runtime/assets/sandbox-policies.json")
	if err != nil {
		t.Fatal(err)
	}
	var rows []struct {
		Row    string          `json:"row"`
		Policy json.RawMessage `json:"policy"`
	}
	if err := json.Unmarshal(body, &rows); err != nil {
		t.Fatal(err)
	}
	if len(rows) == 0 {
		t.Fatal("the Runtime's file lists no sandbox policy")
	}
	for _, row := range rows {
		if err := validate(definition{toolFile, "SandboxPolicy"}, row.Policy); err != nil {
			t.Errorf("the policy of %s is refused by the schema: %v", row.Row, err)
		}
	}
}
