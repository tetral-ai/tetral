package integration

import (
	"context"
	"time"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
)

type retirementRun struct {
	Repaired int
	err      error
}

func (r retirementRun) Err() error { return r.err }

func loseRuntime(ctx context.Context, store *jobrunner.PostgreSQLRuntimeDeliveryStore, runtimeID string) retirementRun {
	silent := runtimecontrol.DefaultAuthority()
	silent.Freshness = time.Nanosecond
	current, err := runtimecontrol.OverdueProcesses(ctx, store.Client, silent)
	if err != nil {
		return retirementRun{err: err}
	}
	var run retirementRun
	for _, identity := range current {
		if identity.RuntimeID != runtimeID {
			continue
		}
		retired, retirement, err := runtimecontrol.RetireOverdueProcess(ctx, store.Client, identity, silent)
		if err != nil {
			return retirementRun{err: err}
		}
		if retired {
			run.Repaired += retirement.Sessions
		}
	}
	return run
}

func observeRuntimes(ctx context.Context, store *jobrunner.PostgreSQLRuntimeDeliveryStore) int {
	return (&jobrunner.RuntimeObserver{Client: store.Client}).Observe(ctx)
}
