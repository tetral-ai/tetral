package computer

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/workspace"
)

type Removal struct {
	Attached       bool
	ExecutionState string
}

func ReadRemoval(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sessionID, computerID string) (Removal, error) {
	var association, execution string
	err := tx.QueryRow(ctx, `SELECT association_state,execution_state FROM computers WHERE workspace_id=$1 AND session_id=$2 AND id=$3`,
		string(ws), sessionID, computerID).Scan(&association, &execution)
	if errors.Is(err, sql.ErrNoRows) {
		return Removal{}, ErrNotFound
	}
	return Removal{Attached: association == Attached, ExecutionState: execution}, err
}

func DetachAll(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sessionID string, now time.Time) error {
	rows, err := tx.Query(ctx, `SELECT id FROM computers WHERE workspace_id=$1 AND session_id=$2 AND association_state='attached'
		ORDER BY storage_sequence`, string(ws), sessionID)
	if err != nil {
		return err
	}
	var ids []string
	for rows.Next() {
		var computerID string
		if err := rows.Scan(&computerID); err != nil {
			_ = rows.Close()
			return err
		}
		ids = append(ids, computerID)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	_ = rows.Close()
	for _, computerID := range ids {
		if _, err := Detach(ctx, tx, ws, sessionID, computerID, false, now); err != nil {
			return err
		}
	}
	return nil
}

func Detach(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, sessionID, computerID string, machineMessage bool, now time.Time) (string, error) {
	var association, execution string
	var currentInstanceID, connectionID, bindingID sql.NullString
	if err := tx.QueryRow(ctx, `SELECT association_state,execution_state,current_instance_id,connection_id,binding_id FROM computers
		WHERE workspace_id=$1 AND session_id=$2 AND id=$3 FOR UPDATE`, string(ws), sessionID, computerID).
		Scan(&association, &execution, &currentInstanceID, &connectionID, &bindingID); err != nil {
		return "", err
	}
	if association == Detached {
		return execution, nil
	}
	if _, err := tx.Exec(ctx, `UPDATE computers SET association_state='detached',detached_at=$4 WHERE workspace_id=$1 AND session_id=$2 AND id=$3`,
		string(ws), sessionID, computerID, now); err != nil {
		return "", err
	}
	if machineMessage {
		if err := WriteMachineMessageTx(ctx, tx, ws, sessionID, computerID, ChangeRemoved, now); err != nil {
			return "", err
		}
	}
	closeID, err := issueClose(ctx, tx, ws, sessionID, computerID, currentInstanceID, connectionID, bindingID)
	if err != nil {
		return "", err
	}
	state := Closing
	if closeID == "" {
		state = Unknown
		var bound bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM computer_bindings WHERE workspace_id=$1 AND computer_id=$2)`,
			string(ws), computerID).Scan(&bound); err != nil {
			return "", err
		}
		if !bound {
			state = Closed
		}
		if _, err := tx.Exec(ctx, `UPDATE computers SET execution_state=$4 WHERE workspace_id=$1 AND session_id=$2 AND id=$3`,
			string(ws), sessionID, computerID, state); err != nil {
			return "", err
		}
	}
	if currentInstanceID.Valid {
		if err := RefreshUnused(ctx, tx, ws, currentInstanceID.String); err != nil {
			return "", err
		}
	}
	return state, nil
}

func IssueLateCloses(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, connection instance.Connection) error {
	rows, err := tx.Query(ctx, `SELECT session_id,id FROM computers WHERE workspace_id=$1 AND current_instance_id=$2
		AND association_state='detached' AND execution_state='unknown' ORDER BY id FOR UPDATE`, string(ws), connection.InstanceID)
	if err != nil {
		return err
	}
	var computers [][2]string
	for rows.Next() {
		var computer [2]string
		if err := rows.Scan(&computer[0], &computer[1]); err != nil {
			_ = rows.Close()
			return err
		}
		computers = append(computers, computer)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	_ = rows.Close()
	for _, computer := range computers {
		bindingID := id.New("bind_")
		messageID, err := instance.IssueInstruction(ctx, tx, ws, connection, protocol.SessionClosePayload{SessionID: computer[0], BindingID: bindingID}, "")
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO computer_bindings (workspace_id,session_id,computer_id,binding_id,instance_id,connection_id,kind,state,close_message_id)
			VALUES ($1,$2,$3,$4,$5,$6,'late_close','closing',$7)`, string(ws), computer[0], computer[1], bindingID, connection.InstanceID, connection.ID, messageID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE computers SET connection_id=$4,binding_id=$5 WHERE workspace_id=$1 AND session_id=$2 AND id=$3`,
			string(ws), computer[0], computer[1], connection.ID, bindingID); err != nil {
			return err
		}
	}
	return nil
}
