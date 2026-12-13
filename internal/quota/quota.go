package quota

import (
	"context"
	"fmt"
	"strconv"

	"github.com/tetral-ai/tetral/internal/workload"
	"github.com/tetral-ai/tetral/internal/workspace"
)

type Kind struct {
	Name    string
	Setting string
	Default int
	table   string
	live    string
}

var (
	Sessions  = Kind{"sessions", "TETRAL_WORKSPACE_MAX_SESSIONS", 100_000, "sessions", "lifecycle_state NOT IN ('archived', 'deleted')"}
	Agents    = Kind{"agents", "TETRAL_WORKSPACE_MAX_AGENTS", 10_000, "agents", "archived_at IS NULL"}
	Vaults    = Kind{"vaults", "TETRAL_WORKSPACE_MAX_VAULTS", 100_000, "vaults", "archived_at IS NULL"}
	APIKeys   = Kind{"API keys", "TETRAL_WORKSPACE_MAX_API_KEYS", 1_000, "api_keys", "revoked_at IS NULL AND (expires_at IS NULL OR expires_at > clock_timestamp())"}
	Instances = Kind{"instances", "TETRAL_WORKSPACE_MAX_INSTANCES", 1_000, "instances", "kind = 'persistent' AND registration_state = 'active'"}
	Kinds     = []Kind{Sessions, Agents, Vaults, APIKeys, Instances}
)

const maxLimit = 10_000_000

type Limits map[string]int

func LimitsFromEnv(getenv func(string) string) (Limits, error) {
	limits := Limits{}
	for _, kind := range Kinds {
		limits[kind.Name] = kind.Default
		if raw := getenv(kind.Setting); raw != "" {
			value, err := strconv.Atoi(raw)
			if err != nil || value < 1 || value > maxLimit {
				return nil, workload.NewConfigError(kind.Setting + " must be a whole number from 1 to " + strconv.Itoa(maxLimit))
			}
			limits[kind.Name] = value
		}
	}
	return limits, nil
}

type ExceededError struct {
	Kind  string
	Limit int
}

func (e *ExceededError) Error() string {
	return fmt.Sprintf("the workspace holds its limit of %d %s; archive or delete one to make room", e.Limit, e.Kind)
}

type limitsKey struct{}

func WithLimits(ctx context.Context, limits Limits) context.Context {
	if limits == nil {
		return ctx
	}
	return context.WithValue(ctx, limitsKey{}, limits)
}

type Result interface {
	RowsAffected() (int64, error)
}

func Admit[R Result](ctx context.Context, exec func(context.Context, string, ...any) (R, error), ws workspace.ID, kind Kind) error {
	limits, _ := ctx.Value(limitsKey{}).(Limits)
	limit, limited := limits[kind.Name]
	if !limited {
		return nil
	}
	if _, err := exec(ctx, `SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended($1, 0))`, "tetral.quota:"+kind.table+":"+string(ws)); err != nil {
		return err
	}
	room, err := exec(ctx, `SELECT 1 WHERE (SELECT count(*) FROM (SELECT 1 FROM `+kind.table+` WHERE workspace_id = $1 AND `+kind.live+` LIMIT $2) held) < $2`, string(ws), limit)
	if err != nil {
		return err
	}
	if rows, err := room.RowsAffected(); err != nil || rows == 0 {
		if err != nil {
			return err
		}
		return &ExceededError{Kind: kind.Name, Limit: limit}
	}
	return nil
}
