package tetralsandbox

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	apiclient "github.com/daytonaio/daytona/libs/api-client-go"
	"github.com/daytonaio/daytona/libs/sdk-go/pkg/daytona"
	daytonaerrors "github.com/daytonaio/daytona/libs/sdk-go/pkg/errors"
	"github.com/daytonaio/daytona/libs/sdk-go/pkg/options"
	"github.com/daytonaio/daytona/libs/sdk-go/pkg/types"

	"github.com/tetral-ai/tetral/internal/sandbox"
	sandboxdriver "github.com/tetral-ai/tetral/internal/sandbox/driver"
	"github.com/tetral-ai/tetral/internal/workload/workloadtest"
	"github.com/tetral-ai/tetral/internal/workspace"
)

const daytonaDiskCapacityResponse = `Total disk limit exceeded. Maximum allowed: 30GiB.
Consider archiving your unused Sandboxes to free up available storage.
To increase concurrency limits, upgrade your organization's Tier by visiting https://app.daytona.io/dashboard/limits.`

func TestDaytonaAdapterExposesCreateCapacityAsProvedNotStarted(t *testing.T) {
	sdkClient := &scriptedDaytonaLifecycleClient{createErrors: []error{
		daytonaerrors.NewDaytonaValidationError(daytonaDiskCapacityResponse, nil),
	}}
	lifecycle := sandboxdriver.NewDaytonaLifecycleProviderForClient(sdkClient, time.Minute)
	var logs bytes.Buffer
	adapter := &DaytonaAdapter{Lifecycle: lifecycle, Logger: workloadtest.Logger(t, &logs, ServiceName, "")}
	outcome := adapter.Activate(context.Background(), ActivationRequest{
		Kind: ActivationCreate,
		Setup: sandbox.SandboxSetup{
			WorkspaceID: workspace.ID("ws_capacity_boundary"), SessionID: "sesn_capacity_boundary",
			SandboxID: "sbox_capacity_boundary", LifecycleOperationID: "sop_capacity_boundary",
			EnvironmentID: "env_capacity_boundary", ProviderArtifactRef: "artifact_capacity_boundary",
			Network: sandbox.NetworkSetup{Type: "unrestricted"},
		},
	})
	if outcome.EffectBoundary != ProviderProvedNotStarted || outcome.Disposition != ProviderRetryable ||
		outcome.ErrorKind != "quota_exceeded" || outcome.SafeMessage != "sandbox provider capacity is unavailable" ||
		outcome.ProviderStatusCode != 400 {
		t.Fatalf("Daytona capacity outcome = %+v; want proved-not-started retryable quota", outcome)
	}
	for _, want := range []string{
		`"provider.name":"daytona"`, `"provider.status_code":400`, `"error.code":"quota_exceeded"`,
		`"error.message_safe":"sandbox provider operation failed"`,
		`"error.message":"sandbox provider capacity is unavailable"`,
		`"provider.failure_detail":"sandbox provider capacity is unavailable"`,
	} {
		if !strings.Contains(logs.String(), want) {
			t.Fatalf("provider completion log missing %s: %s", want, logs.String())
		}
	}
	if strings.Contains(logs.String(), daytonaDiskCapacityResponse) || strings.Contains(logs.String(), "30GiB") {
		t.Fatalf("provider completion log exposed Daytona capacity response: %s", logs.String())
	}
}

type scriptedDaytonaLifecycleClient struct {
	createErrors []error
	createCalls  int
	created      *daytona.Sandbox
}

func (c *scriptedDaytonaLifecycleClient) Create(_ context.Context, raw any, _ ...func(*options.CreateSandbox)) (*daytona.Sandbox, error) {
	c.createCalls++
	if len(c.createErrors) > 0 {
		err := c.createErrors[0]
		c.createErrors = c.createErrors[1:]
		if err != nil {
			return nil, err
		}
	}
	params, ok := raw.(types.SnapshotParams)
	if !ok {
		return nil, errors.New("unexpected Daytona Create parameters")
	}
	c.created = &daytona.Sandbox{
		ID: "provider_capacity_recovered", Name: params.Name, Labels: params.Labels,
		State: apiclient.SANDBOXSTATE_STARTED,
	}
	return c.created, nil
}

func (c *scriptedDaytonaLifecycleClient) Get(_ context.Context, identity string) (*daytona.Sandbox, error) {
	if c.created != nil && (identity == c.created.ID || identity == c.created.Name) {
		return c.created, nil
	}
	return nil, daytonaerrors.NewDaytonaNotFoundError("sandbox not found", nil)
}
