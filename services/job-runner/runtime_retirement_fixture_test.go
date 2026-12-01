package jobrunner

import (
	"bytes"
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	internalgrpcauth "github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/roletoken"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/workload/workloadtest"
)

func fixtureRuntimeDeliveryStore(client *dbconnect.Client) *PostgreSQLRuntimeDeliveryStore {
	return NewPostgreSQLRuntimeDeliveryStore(client, ProcessTargetResolver{})
}

func runtimeRetirementStore(t *testing.T, runtime *sql.DB, logs *bytes.Buffer) *PostgreSQLRuntimeDeliveryStore {
	t.Helper()
	store := fixtureRuntimeDeliveryStore(dbconnect.NewClientForTesting(runtime))
	store.Clock = func() time.Time { return time.Date(2026, 1, 1, 0, 5, 0, 0, time.UTC) }
	if logs != nil {
		store.Logger = workloadtest.Logger(t, logs, ServiceNameJobRunner, "")
	}
	return store
}

func retireBoundRuntimes(ctx context.Context, store *PostgreSQLRuntimeDeliveryStore) (int, error) {
	silent := runtimecontrol.DefaultAuthority()
	silent.Freshness = time.Nanosecond
	current, err := runtimecontrol.OverdueProcesses(ctx, store.Client, silent)
	if err != nil {
		return 0, err
	}
	sessions := 0
	for _, identity := range current {
		var bound int
		if err := store.Client.QueryRow(ctx, "test.runtime_process_bindings", `SELECT count(*) FROM public.tetral_runtime_process_bindings($1,$2)`, identity.RuntimeID, identity.ID).Scan(&bound); err != nil {
			return sessions, err
		}
		if bound == 0 {
			continue
		}
		retired, retirement, err := runtimecontrol.RetireOverdueProcess(ctx, store.Client, identity, silent)
		if err != nil {
			return sessions, err
		}
		if retired {
			sessions += retirement.Sessions
		}
	}
	return sessions, nil
}

func registerRuntimeForTest(t *testing.T, admin *sql.DB, runtimeID string) {
	t.Helper()
	identity := runtimecontrol.ProcessIdentity{RuntimeID: runtimeID, ID: "process_" + runtimeID}
	client := dbconnect.NewClientForTesting(admin)
	registered, err := runtimecontrol.RegisterProcess(context.Background(), client, identity, runtimecontrol.Registration{Address: "127.0.0.1:1", Capacity: 64})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := runtimecontrol.ReportProcess(context.Background(), client, identity, registered.RegistrationReceipt, runtimecontrol.ProcessAccepting, runtimecontrol.DefaultAuthority()); err != nil {
		t.Fatal(err)
	}
}

type credentialEnv map[string]string

func (e credentialEnv) Getenv(name string) string { return e[name] }

func testJobRunnerCredentials(t testing.TB) internalgrpcauth.RoleCredentials {
	t.Helper()
	_, private, err := roletoken.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	token, err := roletoken.Sign(private, roletoken.RoleJobRunner)
	if err != nil {
		t.Fatal(err)
	}
	credentials, err := internalgrpcauth.CredentialsFromEnv(credentialEnv{roletoken.EnvToken: token})
	if err != nil {
		t.Fatal(err)
	}
	return credentials
}

func retireBindingRuntime(ctx context.Context, client *dbconnect.Client, binding runtimecontrol.Binding, authority runtimecontrol.Authority) (bool, error) {
	authority.Freshness = time.Nanosecond
	retired, _, err := runtimecontrol.RetireOverdueProcess(ctx, client, binding.Process(), authority)
	return retired, err
}
