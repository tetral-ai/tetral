package computer

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/workspace"
)

type IdempotencyRecord struct {
	Fingerprint [sha256.Size]byte
	SessionID   string
	ComputerID  string
}

func FindIdempotencyRecord(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, scope instance.IdempotencyScope) (IdempotencyRecord, bool, error) {
	var record IdempotencyRecord
	var fingerprint []byte
	var computerID sql.NullString
	err := tx.QueryRow(ctx, `SELECT fingerprint,session_id,computer_id FROM computer_idempotency_records
		WHERE workspace_id=$1 AND principal_credential_id=$2 AND route=$3 AND idempotency_key=$4`,
		string(ws), scope.PrincipalCredentialID, scope.Route, []byte(scope.Key)).Scan(&fingerprint, &record.SessionID, &computerID)
	if errors.Is(err, sql.ErrNoRows) {
		return IdempotencyRecord{}, false, nil
	}
	if err != nil {
		return IdempotencyRecord{}, false, err
	}
	copy(record.Fingerprint[:], fingerprint)
	record.ComputerID = computerID.String
	return record, true, nil
}

func SaveIdempotencyRecord(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, scope instance.IdempotencyScope, record IdempotencyRecord) error {
	var computerID any
	if record.ComputerID != "" {
		computerID = record.ComputerID
	}
	_, err := tx.Exec(ctx, `INSERT INTO computer_idempotency_records
		(workspace_id,principal_credential_id,route,idempotency_key,fingerprint,session_id,computer_id)
		VALUES ($1,$2,$3,$4,$5,$6,$7)`,
		string(ws), scope.PrincipalCredentialID, scope.Route, []byte(scope.Key), record.Fingerprint[:], record.SessionID, computerID)
	return err
}

func IsIdempotencyRace(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == "computer_idempotency_records_pkey"
}
