package vault_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/quota"
	"github.com/tetral-ai/tetral/internal/vault"
	"github.com/tetral-ai/tetral/internal/workspace"
)

func TestOfManyVaultsCreatedAtOnceAWorkspaceKeepsExactlyItsLimitAndTheRestAreRefusedWithNothingStored(t *testing.T) {
	t.Parallel()
	runtime, admin, _ := newPGVaultEnv(t)
	const limited, other = workspace.ID("ws_limited"), workspace.ID("ws_other")
	seedVaultWorkspace(t, admin, limited, "limited")
	seedVaultWorkspace(t, admin, other, "other")
	store := vault.NewPostgreSQLVaultStore(dbconnect.NewClientForTesting(runtime))
	const limit, askers = 3, 12
	ctx := quota.WithLimits(context.Background(), quota.Limits{quota.Vaults.Name: limit})
	held := func(ws workspace.ID) int {
		t.Helper()
		var n int
		if err := admin.QueryRowContext(context.Background(), `SELECT count(*) FROM vaults WHERE workspace_id=$1 AND archived_at IS NULL`, string(ws)).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	createdAtOnce := func(ws workspace.ID) (made []string, refused int) {
		t.Helper()
		var all sync.WaitGroup
		var mu sync.Mutex
		for asker := range askers {
			all.Go(func() {
				created, err := store.Create(ctx, ws, vault.CreateVaultRequest{DisplayName: fmt.Sprintf("vault %d", asker)})
				var exceeded *quota.ExceededError
				mu.Lock()
				defer mu.Unlock()
				switch {
				case err == nil:
					made = append(made, created.ID)
				case errors.As(err, &exceeded) && exceeded.Limit == limit && exceeded.Kind == "vaults":
					refused++
				default:
					t.Errorf("a create at the limit failed with %v; want it made or refused for the limit", err)
				}
			})
		}
		all.Wait()
		return made, refused
	}
	made, refused := createdAtOnce(limited)
	if len(made) != limit || refused != askers-limit || held(limited) != limit {
		t.Fatalf("of %d vaults created at once %d were made and %d refused, and the workspace holds %d; want %d made, %d refused and %d held", askers, len(made), refused, held(limited), limit, askers-limit, limit)
	}
	if _, err := store.Create(ctx, other, vault.CreateVaultRequest{DisplayName: "of the other workspace"}); err != nil || held(other) != 1 {
		t.Fatalf("with the first workspace at its limit the other's vault: %v, and it holds %d; want it made", err, held(other))
	}
	if _, err := store.Archive(ctx, limited, made[0]); err != nil {
		t.Fatalf("archive one vault: %v", err)
	}
	again, refusedAgain := createdAtOnce(limited)
	if len(again) != 1 || refusedAgain != askers-1 || held(limited) != limit {
		t.Fatalf("after one vault was archived %d of %d were made and the workspace holds %d; want one made and %d held", len(again), askers, held(limited), limit)
	}
	if _, err := store.Create(context.Background(), limited, vault.CreateVaultRequest{DisplayName: "made by the engine itself"}); err != nil || held(limited) != limit+1 {
		t.Fatalf("a create that carries no limit: %v, and the workspace holds %d; want it made beside the %d", err, held(limited), limit)
	}
}
