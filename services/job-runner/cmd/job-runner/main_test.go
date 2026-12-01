package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/roletoken"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/workload"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
)

func validJobRunnerSchemaEnv(t *testing.T) jobRunnerEnvMap {
	t.Helper()
	_, private, err := roletoken.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	token, err := roletoken.Sign(private, roletoken.RoleJobRunner)
	if err != nil {
		t.Fatal(err)
	}
	return jobRunnerEnvMap{
		jobrunner.EnvQueueGRPCAddress: "127.0.0.1:9",
		jobrunner.EnvDatabaseURL:      "postgres://runtime@127.0.0.1/tetral",
		roletoken.EnvToken:            token,
	}
}

func stubJobRunnerDatabase(t *testing.T) {
	t.Helper()
	client := dbconnect.NewClientForTesting(storagetest.NewPostgreSQLDB(t))
	previousOpen, previousVerify, previousListen := openDatabase, verifySchema, listenTCP
	openDatabase = func(context.Context, string, string) (dbconnect.OpenResult, error) {
		return dbconnect.OpenResult{Client: client}, nil
	}
	verifySchema = func(context.Context, *dbconnect.Client) error { return nil }
	listenTCP = func(string, string) (net.Listener, error) { return net.Listen("tcp", "127.0.0.1:0") }
	t.Cleanup(func() { openDatabase, verifySchema, listenTCP = previousOpen, previousVerify, previousListen })
}

func TestJobRunnerBlobStoreFailureEndsTheColdStartInItsDependenciesPhase(t *testing.T) {
	stubJobRunnerDatabase(t)
	t.Setenv(blob.EnvDirectory, t.TempDir())
	previousBlob := openBlobStore
	openBlobStore = func(context.Context, *blob.Config) (blob.OwnedBlobStore, error) {
		return nil, errors.New("blob store unavailable")
	}
	t.Cleanup(func() { openBlobStore = previousBlob })

	stderr, finish := captureStderr(t)
	err := run(context.Background(), validJobRunnerSchemaEnv(t))
	finish()
	if err == nil || !strings.Contains(err.Error(), "blob store unavailable") {
		t.Fatalf("run error = %v; want the blob store failure", err)
	}
	var started []string
	var outcome any
	for _, line := range strings.Split(strings.TrimSpace(stderr.String()), "\n") {
		var record map[string]any
		if json.Unmarshal([]byte(line), &record) != nil || record["cold_start.kind"] != "service" {
			continue
		}
		switch record["event"] {
		case "cold_start.phase_started":
			started = append(started, fmt.Sprint(record["cold_start.phase"]))
		case "cold_start.completed":
			outcome = record["outcome"]
		}
	}
	if !slices.Equal(started, []string{"config", "dependencies"}) || outcome == nil || outcome == "ok" {
		t.Fatalf("cold start phases started %v, outcome %v; want a failure in the dependencies phase:\n%s", started, outcome, stderr.String())
	}
}

func TestJobRunnerCommandRefusesToStartWithoutItsRoleToken(t *testing.T) {
	stubJobRunnerDatabase(t)
	env := validJobRunnerSchemaEnv(t)
	delete(env, roletoken.EnvToken)
	_, finish := captureStderr(t)
	err := run(context.Background(), env)
	finish()
	if err == nil || !strings.Contains(err.Error(), roletoken.EnvToken+" is required") {
		t.Fatalf("run error = %v; want %s required", err, roletoken.EnvToken)
	}
}

func TestJobRunnerCommandBuildsItsRunnerWithItsProcessLogger(t *testing.T) {
	stubJobRunnerDatabase(t)
	t.Setenv(blob.EnvDirectory, t.TempDir())
	previousRunner, previousWorkload := newRunner, runWorkload
	t.Cleanup(func() { newRunner, runWorkload = previousRunner, previousWorkload })
	var loggers []bool
	newRunner = func(dependencies jobrunner.RunnerDependencies) (*jobrunner.JobRunner, *jobrunner.PostgreSQLRuntimeDeliveryStore) {
		loggers = append(loggers, dependencies.Logger != nil && dependencies.Logger == slog.Default())
		return jobrunner.NewRunner(dependencies)
	}
	stopped := errors.New("workload stopped")
	runWorkload = func(context.Context, workload.Config) error { return stopped }

	_, finish := captureStderr(t)
	err := run(context.Background(), validJobRunnerSchemaEnv(t))
	finish()
	if !errors.Is(err, stopped) || !slices.Equal(loggers, []bool{true}) {
		t.Fatalf("run = %v with NewRunner given the process logger %v; want one call with it", err, loggers)
	}
}

type jobRunnerEnvMap map[string]string

func (m jobRunnerEnvMap) Getenv(key string) string { return m[key] }

func captureStderr(t *testing.T) (*bytes.Buffer, func()) {
	t.Helper()
	previous := os.Stderr
	readEnd, writeEnd, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	os.Stderr = writeEnd
	var buffer bytes.Buffer
	done := make(chan struct{})
	go func() {
		_, _ = buffer.ReadFrom(readEnd)
		close(done)
	}()
	finish := func() {
		_ = writeEnd.Close()
		os.Stderr = previous
		<-done
		_ = readEnd.Close()
	}
	t.Cleanup(func() {
		if os.Stderr == writeEnd {
			finish()
		}
	})
	return &buffer, finish
}
