package eventstream

import (
	"testing"

	"github.com/tetral-ai/tetral/internal/httpapi/httpapitest"
)

func TestStreamRoutesArePublicOperationsTheAuthorizationTableKnows(t *testing.T) {
	t.Parallel()
	if err := httpapitest.PublicRouteCoverage(NewRouter(nil, nil)); err != nil {
		t.Fatal(err)
	}
}
