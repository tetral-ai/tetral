package tetralapi

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestPrepareStartupDatabaseVerifiesSchemaAndRuntimeRole(t *testing.T) {
	events := []string{}
	runtimeClient := &recordingRuntimeStartupClient{events: &events}
	_, err := PrepareStartupDatabase(context.Background(), func(context.Context) (StartupDatabase, error) {
		return StartupDatabase{RuntimeClient: runtimeClient}, nil
	})
	if err != nil {
		t.Fatalf("PrepareStartupDatabase: %v", err)
	}
	if strings.Join(events, ",") != "schema_verify,role_verify" {
		t.Fatalf("startup events = %v", events)
	}
}

func TestPrepareStartupDatabaseFailuresStopBeforeNextStep(t *testing.T) {
	verifyErr := errors.New("verify failed")
	for _, test := range []struct {
		name            string
		schemaVerifyErr error
		roleVerifyErr   error
		wantEvents      string
	}{
		{name: "verify schema", schemaVerifyErr: verifyErr, wantEvents: "schema_verify,runtime_close"},
		{name: "verify role", roleVerifyErr: verifyErr, wantEvents: "schema_verify,role_verify,runtime_close"},
	} {
		t.Run(test.name, func(t *testing.T) {
			events := []string{}
			_, err := PrepareStartupDatabase(context.Background(), func(context.Context) (StartupDatabase, error) {
				return StartupDatabase{
					RuntimeClient: &recordingRuntimeStartupClient{events: &events, schemaVerifyErr: test.schemaVerifyErr, roleVerifyErr: test.roleVerifyErr},
				}, nil
			})
			if err == nil {
				t.Fatal("PrepareStartupDatabase returned nil error")
			}
			if strings.Join(events, ",") != test.wantEvents {
				t.Fatalf("startup events = %v; want %s", events, test.wantEvents)
			}
		})
	}
}

func TestPrepareStartupDatabaseRejectsNilReadinessClient(t *testing.T) {
	_, err := PrepareStartupDatabase(context.Background(), func(context.Context) (StartupDatabase, error) {
		return StartupDatabase{}, nil
	})
	if err == nil {
		t.Fatal("PrepareStartupDatabase returned nil error for nil readiness client")
	}
	if !strings.Contains(err.Error(), "runtime database client is required") {
		t.Fatalf("PrepareStartupDatabase error = %q; want nil-client message", err.Error())
	}
}

func TestBuildProductionApplicationValidatesPublicAPIConfigBeforeOpeningDatabase(t *testing.T) {
	openCalled := false
	_, err := BuildProductionApplication(context.Background(), ProductionConfig{
		VaultKey: "short",
		DataDir:  t.TempDir(),
		Open: func(context.Context) (StartupDatabase, error) {
			openCalled = true
			return StartupDatabase{}, nil
		},
	})
	if err == nil {
		t.Fatal("BuildProductionApplication returned nil error for invalid public API config")
	}
	if openCalled {
		t.Fatal("BuildProductionApplication opened the database before validating public API config")
	}
}

type recordingRuntimeStartupClient struct {
	events          *[]string
	schemaVerifyErr error
	roleVerifyErr   error
}

func (c *recordingRuntimeStartupClient) VerifySchema(context.Context) error {
	*c.events = append(*c.events, "schema_verify")
	return c.schemaVerifyErr
}

func (c *recordingRuntimeStartupClient) VerifyRuntimeRole(context.Context) error {
	*c.events = append(*c.events, "role_verify")
	return c.roleVerifyErr
}

func (c *recordingRuntimeStartupClient) Close() error {
	*c.events = append(*c.events, "runtime_close")
	return nil
}
