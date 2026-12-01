package workload

import (
	"testing"
)

func TestOperationMetricsRejectServiceOutsideWorkloadDomain(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("a service outside the closed workload domain constructed a registry")
		}
	}()
	NewOperationMetrics("another-service")
}
