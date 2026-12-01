package integration

import (
	"context"
	"database/sql"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	jobrunner "github.com/tetral-ai/tetral/services/job-runner"
)

func runRuntimePodLostRepairTransaction(ctx context.Context, runtime *sql.DB, sessionID string, binding runtimecontrol.Binding, now time.Time) (int, error) {
	store := jobrunner.NewPostgreSQLRuntimeDeliveryStore(dbconnect.NewClientForTesting(runtime), jobrunner.ProcessTargetResolver{})
	return 0, repairLostBindingThroughProduction(ctx, store, "default", sessionID, binding, now)
}
