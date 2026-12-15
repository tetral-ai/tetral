package upkeepstore

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/hubflow"
	"github.com/tetral-ai/tetral/internal/incharge"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/workspace"
)

const (
	computerPhaseBudget   = 45 * time.Second
	computerPhasePageSize = 256

	RequestCauseClaimExpired   = "claim_expired"
	RequestCausePendingExpired = "pending_expired"
)

var cleanupActor = instance.Actor{CredentialKind: "engine", CredentialID: runtimecontrol.AgentControllerName}

type ComputerPhase struct {
	Database      incharge.Database
	ClaimTimeout  incharge.Limit
	PendingExpiry incharge.Limit
	Logger        *slog.Logger
}

type ComputerResult struct {
	ConnectionsEnded int
	ClaimsExpired    int
	PendingExpired   int
}

type dueRow struct{ workspaceID, id string }

func (p ComputerPhase) Run(ctx context.Context) (ComputerResult, error) {
	ctx, cancel := context.WithTimeout(ctx, computerPhaseBudget)
	defer cancel()
	var result ComputerResult
	var now time.Time
	var claimTimeout, pendingExpiry time.Duration
	if err := p.Database.WithTx(ctx, "upkeep.computer_phase_clock", func(tx *dbconnect.Tx) error {
		var err error
		if claimTimeout, err = p.ClaimTimeout.Tx(ctx, tx); err != nil {
			return err
		}
		if pendingExpiry, err = p.PendingExpiry.Tx(ctx, tx); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now)
	}); err != nil {
		return result, fmt.Errorf("read the computer phase clock: %w", err)
	}
	err := p.endExpiredConnections(ctx, now, &result)
	err = errors.Join(err, p.timeOutRequests(ctx, now.Add(-claimTimeout), now.Add(-pendingExpiry), &result))
	if result.ClaimsExpired > 0 || result.PendingExpired > 0 {
		p.logger().InfoContext(ctx, "controller_requests.expired",
			slog.String("operation", "upkeep.computers"),
			slog.String("component", runtimecontrol.AgentControllerName),
			slog.Int("controller_requests.claim_expired", result.ClaimsExpired),
			slog.Int("controller_requests.pending_expired", result.PendingExpired))
	}
	return result, err
}

func (p ComputerPhase) endExpiredConnections(ctx context.Context, cutoff time.Time, result *ComputerResult) error {
	return p.pages(ctx, "upkeep.discover_expired_connections",
		`SELECT workspace_id, connection_id FROM public.tetral_cleanup_expired_connections($1, $2)`, []any{cutoff},
		func(row dueRow) error {
			ended := false
			err := p.Database.WithWorkspaceTx(ctx, row.workspaceID, "upkeep.end_expired_connection", func(tx *dbconnect.Tx) error {
				var err error
				ended, err = hubflow.EndExpiredConnection(ctx, tx, workspace.ID(row.workspaceID), row.id)
				return err
			})
			if err == nil && ended {
				result.ConnectionsEnded++
			}
			return err
		})
}

func (p ComputerPhase) timeOutRequests(ctx context.Context, claimedBefore, pendingBefore time.Time, result *ComputerResult) error {
	return p.pages(ctx, "upkeep.discover_due_requests",
		`SELECT workspace_id, request_id FROM public.tetral_cleanup_due_requests($1, $2, $3)`, []any{claimedBefore, pendingBefore},
		func(row dueRow) error {
			var (
				returned           bool
				revoked, revokedOf string
				ended              computer.Ended
			)
			err := p.Database.WithWorkspaceTx(ctx, row.workspaceID, "upkeep.time_out_request", func(tx *dbconnect.Tx) error {
				ws := workspace.ID(row.workspaceID)
				_, locks, err := hubflow.LockRequest(ctx, tx, ws, row.id)
				if err != nil {
					return err
				}
				if revoked, returned, err = hubflow.ReturnTimedOutClaim(ctx, tx, ws, row.id, claimedBefore, locks); err != nil {
					return err
				}
				if !returned {
					if ended, err = computer.Expire(ctx, tx, ws, row.id, pendingBefore); err != nil {
						return err
					}
					revoked = ended.Revoked
				}
				if revoked == "" {
					return nil
				}
				credential, err := instance.ReadCredential(ctx, tx, ws, revoked)
				revokedOf = credential.InstanceID
				return err
			})
			if err != nil {
				return err
			}
			switch {
			case returned:
				result.ClaimsExpired++
			case !ended.At.IsZero():
				result.PendingExpired++
				computer.RecordRequestEnded(ctx, ended)
			}
			if revoked != "" {
				instance.AuditCredentialOperation(ctx, p.logger(), cleanupActor, revokedOf, revoked, instance.AuditRevoke)
			}
			return nil
		})
}

func (p ComputerPhase) pages(ctx context.Context, operation, query string, args []any, handle func(dueRow) error) error {
	for ctx.Err() == nil {
		var page []dueRow
		err := p.Database.WithReadOnlyTx(ctx, operation, func(tx *dbconnect.Tx) error {
			page = page[:0]
			rows, err := tx.Query(ctx, query, append(args, computerPhasePageSize)...)
			if err != nil {
				return err
			}
			defer func() { _ = rows.Close() }()
			for rows.Next() {
				var row dueRow
				if err := rows.Scan(&row.workspaceID, &row.id); err != nil {
					return err
				}
				page = append(page, row)
			}
			return rows.Err()
		})
		if err != nil {
			return err
		}
		var errs []error
		for _, row := range page {
			if ctx.Err() != nil {
				break
			}
			errs = append(errs, handle(row))
		}
		if err := errors.Join(errs...); err != nil || len(page) < computerPhasePageSize {
			return err
		}
	}
	return ctx.Err()
}

func (p ComputerPhase) logger() *slog.Logger {
	if p.Logger != nil {
		return p.Logger
	}
	return slog.Default()
}
