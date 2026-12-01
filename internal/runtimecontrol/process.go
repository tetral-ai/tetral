package runtimecontrol

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"database/sql"
	"encoding/base64"
	"net"
	"strings"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/dbnotify"
)

const (
	ProcessStarting  = "starting"
	ProcessAccepting = "accepting"
	ProcessDraining  = "draining"
	MaxCapacity      = 100000
)

type Process struct {
	RuntimeID           string
	ID                  string
	RegistrationOrder   int64
	RegistrationReceipt string
	Address             string
	Capacity            int
	Phase               string
	Current             bool
	RetiredAt           sql.NullTime
}

type ReportedProcess struct {
	Process
	ReportedAt time.Time
}

type ProcessIdentity struct{ RuntimeID, ID string }

type Registration struct {
	Address  string
	Capacity int
}

func LifecycleError(code codes.Code, reason, message string) error {
	result := status.New(code, message)
	detailed, err := result.WithDetails(&errdetails.ErrorInfo{Reason: reason, Domain: "tetral.runtime"})
	if err != nil {
		return result.Err()
	}
	return detailed.Err()
}

func ValidateProcessIdentity(identity ProcessIdentity) error {
	for _, value := range []string{identity.RuntimeID, identity.ID} {
		if value == "" || len(value) > 128 || strings.TrimSpace(value) != value || strings.ContainsAny(value, "\x00\r\n\t ") {
			return status.Error(codes.InvalidArgument, "runtime process identity is malformed")
		}
	}
	return nil
}

func ValidateRegistration(registration Registration) error {
	host, port, err := net.SplitHostPort(registration.Address)
	if err != nil || host == "" || port == "" || len(registration.Address) > 256 || registration.Capacity <= 0 || registration.Capacity > MaxCapacity {
		return status.Error(codes.InvalidArgument, "runtime registration is malformed")
	}
	return nil
}

func processStale() error {
	return LifecycleError(codes.FailedPrecondition, "RUNTIME_PROCESS_STALE", "runtime process is stale")
}

func processLivenessMissing() error {
	return status.Error(codes.Internal, "runtime process liveness is missing")
}

const processColumns = `runtime_id,runtime_process_id,registration_order,registration_receipt,address,capacity,phase,is_current,retired_at`

func scanProcess(row interface{ Scan(...any) error }) (Process, error) {
	var process Process
	err := row.Scan(&process.RuntimeID, &process.ID, &process.RegistrationOrder, &process.RegistrationReceipt, &process.Address, &process.Capacity, &process.Phase, &process.Current, &process.RetiredAt)
	return process, err
}

func readProcessTx(ctx context.Context, tx *dbconnect.Tx, identity ProcessIdentity, lock string) (Process, bool, error) {
	process, err := scanProcess(tx.QueryRow(ctx, `SELECT `+processColumns+` FROM runtime_processes WHERE runtime_id=$1 AND runtime_process_id=$2 `+lock, identity.RuntimeID, identity.ID))
	if dbconnect.IsNoRows(err) {
		return Process{}, false, nil
	}
	return process, err == nil, err
}

func LockProcessTx(ctx context.Context, tx *dbconnect.Tx, identity ProcessIdentity) (Process, error) {
	if err := ValidateProcessIdentity(identity); err != nil {
		return Process{}, err
	}
	process, found, err := readProcessTx(ctx, tx, identity, "FOR SHARE")
	if err == nil && !found {
		return Process{}, processStale()
	}
	return process, err
}

func (p Process) MayWrite() bool {
	return p.Current && !p.RetiredAt.Valid && p.Phase != ProcessStarting
}

func overdue(freshness time.Duration, reportedAt sql.NullTime, now time.Time) bool {
	return !reportedAt.Valid || now.After(reportedAt.Time.Add(freshness))
}

func databaseNowTx(ctx context.Context, tx *dbconnect.Tx) (time.Time, error) {
	var now time.Time
	err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now)
	return now, err
}

func processOverdueTx(ctx context.Context, tx *dbconnect.Tx, identity ProcessIdentity, freshness time.Duration, now time.Time) (bool, error) {
	var current bool
	var reportedAt sql.NullTime
	err := tx.QueryRow(ctx, `SELECT process.is_current AND process.retired_at IS NULL, live.reported_at
	  FROM runtime_processes process JOIN runtime_process_liveness live USING (runtime_id, runtime_process_id)
	 WHERE process.runtime_id=$1 AND process.runtime_process_id=$2`, identity.RuntimeID, identity.ID).Scan(&current, &reportedAt)
	if dbconnect.IsNoRows(err) {
		return false, nil
	}
	return current && overdue(freshness, reportedAt, now), err
}

func lockLivenessTx(ctx context.Context, tx *dbconnect.Tx, identity ProcessIdentity, lock string) (sql.NullTime, error) {
	var reportedAt sql.NullTime
	err := tx.QueryRow(ctx, `SELECT reported_at FROM runtime_process_liveness WHERE runtime_id=$1 AND runtime_process_id=$2 `+lock, identity.RuntimeID, identity.ID).Scan(&reportedAt)
	if dbconnect.IsNoRows(err) {
		return sql.NullTime{}, processLivenessMissing()
	}
	return reportedAt, err
}

type ProcessStanding int

const (
	ProcessInTime ProcessStanding = iota
	ProcessNotWriting
	ProcessOverdue
)

func ProcessStandingTx(ctx context.Context, tx *dbconnect.Tx, identity ProcessIdentity, authority Authority) (Process, ProcessStanding, error) {
	freshness, err := authority.Freshness.Tx(ctx, tx)
	if err != nil {
		return Process{}, ProcessNotWriting, err
	}
	process, err := LockProcessTx(ctx, tx, identity)
	if err != nil {
		return Process{}, ProcessNotWriting, err
	}
	if !process.MayWrite() {
		return process, ProcessNotWriting, nil
	}
	reportedAt, err := lockLivenessTx(ctx, tx, identity, "")
	if err != nil {
		return Process{}, ProcessNotWriting, err
	}
	now, err := databaseNowTx(ctx, tx)
	if err != nil {
		return Process{}, ProcessNotWriting, err
	}
	if !overdue(freshness, reportedAt, now) {
		return process, ProcessInTime, nil
	}
	return process, ProcessOverdue, nil
}

func RetireThenRefuse(identity ProcessIdentity, authority Authority, refusal error) error {
	return dbconnect.RollbackThenRefuse(func(ctx context.Context, client *dbconnect.Client) error {
		_, _, err := RetireOverdueProcess(ctx, client, identity, authority)
		return err
	}, refusal)
}

func RequireCurrentProcessTx(ctx context.Context, tx *dbconnect.Tx, identity ProcessIdentity, authority Authority) (Process, error) {
	process, standing, err := ProcessStandingTx(ctx, tx, identity, authority)
	switch {
	case err != nil:
		return Process{}, err
	case standing == ProcessInTime:
		return process, nil
	case standing == ProcessOverdue:
		return Process{}, RetireThenRefuse(identity, authority, ScopeSupersededError(processStale()))
	default:
		return Process{}, ScopeSupersededError(processStale())
	}
}

func RegisterProcess(ctx context.Context, client *dbconnect.Client, identity ProcessIdentity, registration Registration) (Process, error) {
	if err := ValidateProcessIdentity(identity); err != nil {
		return Process{}, err
	}
	if err := ValidateRegistration(registration); err != nil {
		return Process{}, err
	}
	if client == nil {
		return Process{}, status.Error(codes.Unavailable, "runtime registry is unavailable")
	}
	var result Process
	err := client.WithTx(ctx, "runtimecontrol.register_process", nil, func(tx *dbconnect.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO runtime_identities(runtime_id) VALUES($1) ON CONFLICT DO NOTHING`, identity.RuntimeID); err != nil {
			return err
		}
		var order int64
		if err := tx.QueryRow(ctx, `SELECT next_registration_order FROM runtime_identities WHERE runtime_id=$1 FOR UPDATE`, identity.RuntimeID).Scan(&order); err != nil {
			return err
		}
		existing, found, err := readProcessTx(ctx, tx, identity, "FOR UPDATE")
		if err != nil {
			return err
		}
		if found {
			if existing.RetiredAt.Valid || existing.Phase == ProcessDraining || existing.Address != registration.Address || existing.Capacity != registration.Capacity {
				return processStale()
			}
			result = existing
			return nil
		}
		var receipt [32]byte
		if _, err := rand.Read(receipt[:]); err != nil {
			return status.Error(codes.Unavailable, "runtime registration receipt is unavailable")
		}
		if err := tx.QueryRow(ctx, `UPDATE runtime_identities SET next_registration_order=next_registration_order+1 WHERE runtime_id=$1 RETURNING next_registration_order`, identity.RuntimeID).Scan(&order); err != nil {
			return err
		}
		result = Process{RuntimeID: identity.RuntimeID, ID: identity.ID, RegistrationOrder: order, RegistrationReceipt: base64.RawURLEncoding.EncodeToString(receipt[:]), Address: registration.Address, Capacity: registration.Capacity, Phase: ProcessStarting}
		if _, err := tx.Exec(ctx, `INSERT INTO runtime_processes(runtime_id,runtime_process_id,registration_order,registration_receipt,address,capacity) VALUES($1,$2,$3,$4,$5,$6)`, result.RuntimeID, result.ID, result.RegistrationOrder, result.RegistrationReceipt, result.Address, result.Capacity); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO runtime_process_liveness(runtime_id,runtime_process_id) VALUES($1,$2)`, result.RuntimeID, result.ID)
		return err
	})
	return result, err
}

func ReportProcess(ctx context.Context, client *dbconnect.Client, identity ProcessIdentity, receipt, phase string, authority Authority) (ReportedProcess, bool, error) {
	if err := ValidateProcessIdentity(identity); err != nil {
		return ReportedProcess{}, false, err
	}
	if receipt == "" || (phase != ProcessAccepting && phase != ProcessDraining) {
		return ReportedProcess{}, false, status.Error(codes.InvalidArgument, "runtime process report is malformed")
	}
	if client == nil {
		return ReportedProcess{}, false, status.Error(codes.Unavailable, "runtime registry is unavailable")
	}
	if reported, renewed, err := renewInTimeProcess(ctx, client, identity, receipt, phase, authority); err != nil || renewed {
		return reported, false, err
	}
	var result ReportedProcess
	var promoted bool
	err := client.WithTx(ctx, "runtimecontrol.report_process", nil, func(tx *dbconnect.Tx) error {
		freshness, err := authority.Freshness.Tx(ctx, tx)
		if err != nil {
			return err
		}
		var lastPromoted int64
		err = tx.QueryRow(ctx, `SELECT last_promoted_order FROM runtime_identities WHERE runtime_id=$1 FOR UPDATE`, identity.RuntimeID).Scan(&lastPromoted)
		if dbconnect.IsNoRows(err) {
			return processStale()
		}
		if err != nil {
			return err
		}
		now, err := databaseNowTx(ctx, tx)
		if err != nil {
			return err
		}
		retiring, err := processOverdueTx(ctx, tx, identity, freshness, now)
		if err != nil {
			return err
		}
		if retiring {
			if err := lockBoundSessionsTx(ctx, tx, identity); err != nil {
				return err
			}
		}
		process, found, err := readProcessTx(ctx, tx, identity, "FOR UPDATE")
		if err != nil {
			return err
		}
		if !found || process.RetiredAt.Valid {
			return processStale()
		}
		if subtle.ConstantTimeCompare([]byte(receipt), []byte(process.RegistrationReceipt)) != 1 {
			return status.Error(codes.PermissionDenied, "runtime registration receipt does not match")
		}
		reportedAt, err := lockLivenessTx(ctx, tx, identity, "FOR UPDATE")
		if err != nil {
			return err
		}
		if process.Current && overdue(freshness, reportedAt, now) {
			if _, err := RetireProcessTx(ctx, tx, identity, authority, now); err != nil {
				return err
			}
			return dbconnect.CommitThenRefuse(processStale())
		}
		if process.Phase == ProcessDraining && phase != ProcessDraining {
			return processStale()
		}
		if !process.Current && phase == ProcessAccepting {
			if process.Phase != ProcessStarting || process.RegistrationOrder <= lastPromoted {
				return processStale()
			}
			currentIDs, err := currentProcessIDsTx(ctx, tx, identity.RuntimeID)
			if err != nil {
				return err
			}
			for _, id := range currentIDs {
				if err := lockBoundSessionsTx(ctx, tx, ProcessIdentity{RuntimeID: identity.RuntimeID, ID: id}); err != nil {
					return err
				}
			}
			rows, err := tx.Query(ctx, `SELECT runtime_process_id FROM runtime_processes WHERE runtime_id=$1 AND is_current FOR UPDATE`, identity.RuntimeID)
			if err != nil {
				return err
			}
			var previous []string
			for rows.Next() {
				var id string
				if err := rows.Scan(&id); err != nil {
					_ = rows.Close()
					return err
				}
				previous = append(previous, id)
			}
			err = rows.Err()
			if closeErr := rows.Close(); err == nil {
				err = closeErr
			}
			if err != nil {
				return err
			}
			for _, id := range previous {
				if _, err := RetireProcessTx(ctx, tx, ProcessIdentity{RuntimeID: identity.RuntimeID, ID: id}, authority, now); err != nil {
					return err
				}
			}
			if _, err := tx.Exec(ctx, `UPDATE runtime_identities SET last_promoted_order=$2 WHERE runtime_id=$1`, identity.RuntimeID, process.RegistrationOrder); err != nil {
				return err
			}
			promoted = true
			process.Current = true
		}
		if _, err := tx.Exec(ctx, `UPDATE runtime_processes SET phase=$3,is_current=$4 WHERE runtime_id=$1 AND runtime_process_id=$2`, identity.RuntimeID, identity.ID, phase, process.Current); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, `UPDATE runtime_process_liveness SET reported_at=$3 WHERE runtime_id=$1 AND runtime_process_id=$2 RETURNING reported_at`, identity.RuntimeID, identity.ID, now).Scan(&result.ReportedAt); err != nil {
			return err
		}
		if promoted {
			if err := dbnotify.NotifyDeliveryTx(ctx, tx); err != nil {
				return err
			}
		}
		result.Process, _, err = readProcessTx(ctx, tx, identity, "")
		return err
	})
	return result, promoted, err
}

func renewInTimeProcess(ctx context.Context, client *dbconnect.Client, identity ProcessIdentity, receipt, phase string, authority Authority) (ReportedProcess, bool, error) {
	var result ReportedProcess
	renewed := false
	err := client.WithTx(ctx, "runtimecontrol.renew_process", nil, func(tx *dbconnect.Tx) error {
		freshness, err := authority.Freshness.Tx(ctx, tx)
		if err != nil {
			return err
		}
		process, found, err := readProcessTx(ctx, tx, identity, "FOR SHARE")
		if err != nil || !found || process.RetiredAt.Valid || !process.Current || process.Phase != phase {
			return err
		}
		if subtle.ConstantTimeCompare([]byte(receipt), []byte(process.RegistrationReceipt)) != 1 {
			return status.Error(codes.PermissionDenied, "runtime registration receipt does not match")
		}
		err = tx.QueryRow(ctx, `UPDATE runtime_process_liveness SET reported_at=clock_timestamp()
		  WHERE runtime_id=$1 AND runtime_process_id=$2 AND reported_at + make_interval(secs => $3) >= clock_timestamp()
		  RETURNING reported_at`, identity.RuntimeID, identity.ID, freshness.Seconds()).Scan(&result.ReportedAt)
		if dbconnect.IsNoRows(err) {
			return nil
		}
		if err != nil {
			return err
		}
		result.Process, renewed = process, true
		return nil
	})
	return result, renewed, err
}

func currentProcessIDsTx(ctx context.Context, tx *dbconnect.Tx, runtimeID string) ([]string, error) {
	rows, err := tx.Query(ctx, `SELECT runtime_process_id FROM runtime_processes WHERE runtime_id=$1 AND is_current ORDER BY runtime_process_id`, runtimeID)
	if err != nil {
		return nil, err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			return nil, err
		}
		ids = append(ids, id)
	}
	err = rows.Err()
	if closeErr := rows.Close(); err == nil {
		err = closeErr
	}
	return ids, err
}
