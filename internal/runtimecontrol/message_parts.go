package runtimecontrol

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

type AssistantMessageHeader struct {
	MessageID          string
	Sequence           int64
	NextPartIndex      int64
	ReasoningPartCount int64
	ReasoningBytes     int64
}

type AssistantPart struct {
	Value          map[string]any
	ReasoningBytes int64
}

type ReasoningBudget struct {
	Parts int64
	Bytes int64
}

type AssistantPartsAppend struct {
	Scope           *agentcontrollerv1.RuntimeScope
	ModelRequestID  string
	Header          *AssistantMessageHeader
	Parts           []AssistantPart
	ReasoningBudget *ReasoningBudget
	Now             time.Time
}

type encodedAssistantPart struct {
	kind            string
	modelToolCallID string
	dataJSON        string
}

func LockAssistantMessageHeaderTx(ctx context.Context, tx *dbconnect.Tx, scope *agentcontrollerv1.RuntimeScope, modelRequestID string) (AssistantMessageHeader, bool, error) {
	var header AssistantMessageHeader
	err := tx.QueryRow(ctx,
		`SELECT message_id, sequence, next_part_index, reasoning_part_count, reasoning_bytes
		   FROM session_messages
		  WHERE workspace_id = $1
		    AND session_id = $2
		    AND session_thread_id = $3
		    AND model_request_id = $4
		    AND kind = 'assistant'
		  FOR UPDATE`,
		scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), modelRequestID,
	).Scan(&header.MessageID, &header.Sequence, &header.NextPartIndex, &header.ReasoningPartCount, &header.ReasoningBytes)
	if dbconnect.IsNoRows(err) {
		return AssistantMessageHeader{}, false, nil
	}
	if err != nil {
		return AssistantMessageHeader{}, false, err
	}
	if header.NextPartIndex <= 0 || header.ReasoningPartCount < 0 ||
		header.ReasoningBytes < 0 || header.ReasoningPartCount > header.NextPartIndex {
		return AssistantMessageHeader{}, false, status.Error(codes.FailedPrecondition, "durable assistant context is invalid")
	}
	return header, true, nil
}

func AppendAssistantMessagePartsTx(ctx context.Context, tx *dbconnect.Tx, request AssistantPartsAppend) (AssistantMessageHeader, error) {
	if request.Scope == nil || request.ModelRequestID == "" || (request.Header == nil && len(request.Parts) == 0) {
		return AssistantMessageHeader{}, status.Error(codes.InvalidArgument, "assistant context append is incomplete")
	}
	if len(request.Parts) == 0 {
		return *request.Header, nil
	}
	encoded, reasoningParts, reasoningBytes, err := encodeAssistantParts(request.Parts)
	if err != nil {
		return AssistantMessageHeader{}, err
	}
	var header AssistantMessageHeader
	if request.Header != nil {
		header = *request.Header
	}
	nextPartIndex, ok := checkedAdd(header.NextPartIndex, int64(len(encoded)))
	if !ok {
		return AssistantMessageHeader{}, status.Error(codes.FailedPrecondition, "durable assistant context is invalid")
	}
	totalReasoningParts, okParts := checkedAdd(header.ReasoningPartCount, reasoningParts)
	totalReasoningBytes, okBytes := checkedAdd(header.ReasoningBytes, reasoningBytes)
	if !okParts || !okBytes {
		return AssistantMessageHeader{}, status.Error(codes.InvalidArgument, "stable reasoning exceeds per-request budget")
	}
	if budget := request.ReasoningBudget; budget != nil && (totalReasoningParts > budget.Parts || totalReasoningBytes > budget.Bytes) {
		return AssistantMessageHeader{}, status.Error(codes.InvalidArgument, "stable reasoning exceeds per-request budget")
	}
	scope := request.Scope
	firstIndex := header.NextPartIndex
	if request.Header == nil {
		if err := tx.QueryRow(ctx,
			`SELECT COALESCE(MAX(sequence), 0) + 1
			   FROM session_messages
			  WHERE workspace_id = $1 AND session_id = $2 AND session_thread_id = $3`,
			scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(),
		).Scan(&header.Sequence); err != nil {
			return AssistantMessageHeader{}, err
		}
		header.MessageID = id.New("msg_")
		if _, err := tx.Exec(ctx,
			`INSERT INTO session_messages (
				workspace_id, session_id, session_thread_id, message_id, sequence, kind,
				next_part_index, reasoning_part_count, reasoning_bytes,
				model_request_id, created_at, updated_at
			) VALUES ($1, $2, $3, $4, $5, 'assistant', $6, $7, $8, $9, $10, $10)`,
			scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(),
			header.MessageID, header.Sequence, nextPartIndex, totalReasoningParts, totalReasoningBytes,
			request.ModelRequestID, request.Now,
		); err != nil {
			return AssistantMessageHeader{}, err
		}
	} else {
		result, err := tx.Exec(ctx,
			`UPDATE session_messages
			    SET next_part_index = $5,
			        reasoning_part_count = $6,
			        reasoning_bytes = $7,
			        updated_at = $8
			  WHERE workspace_id = $1
			    AND session_id = $2
			    AND session_thread_id = $3
			    AND message_id = $4
			    AND next_part_index = $9`,
			scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), header.MessageID,
			nextPartIndex, totalReasoningParts, totalReasoningBytes, request.Now, header.NextPartIndex,
		)
		if err != nil {
			return AssistantMessageHeader{}, err
		}
		if !RowsAffected(result) {
			return AssistantMessageHeader{}, status.Error(codes.FailedPrecondition, "assistant append lost its durable context")
		}
	}
	values := make([]string, 0, len(encoded))
	args := []any{scope.GetWorkspaceId(), scope.GetSessionId(), scope.GetSessionThreadId(), header.MessageID}
	for offset, part := range encoded {
		base := len(args)
		values = append(values, fmt.Sprintf("($1, $2, $3, $4, $%d, $%d, $%d, $%d)", base+1, base+2, base+3, base+4))
		var modelToolCallID any
		if part.modelToolCallID != "" {
			modelToolCallID = part.modelToolCallID
		}
		args = append(args, firstIndex+int64(offset), part.kind, modelToolCallID, part.dataJSON)
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO session_message_parts (
			workspace_id, session_id, session_thread_id, message_id,
			part_index, part_kind, model_tool_call_id, data_json
		) VALUES `+strings.Join(values, ", "),
		args...,
	); err != nil {
		return AssistantMessageHeader{}, err
	}
	header.NextPartIndex = nextPartIndex
	header.ReasoningPartCount = totalReasoningParts
	header.ReasoningBytes = totalReasoningBytes
	return header, nil
}

func encodeAssistantParts(parts []AssistantPart) ([]encodedAssistantPart, int64, int64, error) {
	encoded := make([]encodedAssistantPart, 0, len(parts))
	identities := make(map[[2]string]struct{}, len(parts))
	var reasoningParts, reasoningBytes int64
	for _, part := range parts {
		kind, _ := part.Value["type"].(string)
		modelToolCallID, _ := part.Value["modelToolCallId"].(string)
		switch kind {
		case "text", "reasoning":
			if _, present := part.Value["modelToolCallId"]; present {
				return nil, 0, 0, status.Error(codes.InvalidArgument, "runtime context part is invalid")
			}
		case "tool_call", "tool_result":
			if modelToolCallID == "" {
				return nil, 0, 0, status.Error(codes.InvalidArgument, "runtime context part is invalid")
			}
			identity := [2]string{kind, modelToolCallID}
			if _, duplicate := identities[identity]; duplicate {
				return nil, 0, 0, status.Error(codes.InvalidArgument, "assistant context delta repeats a Tool identity")
			}
			identities[identity] = struct{}{}
		default:
			return nil, 0, 0, status.Error(codes.InvalidArgument, "runtime context part is invalid")
		}
		if kind == "reasoning" {
			if part.ReasoningBytes < 0 {
				return nil, 0, 0, status.Error(codes.InvalidArgument, "stable reasoning exceeds per-request budget")
			}
			var ok bool
			reasoningParts++
			if reasoningBytes, ok = checkedAdd(reasoningBytes, part.ReasoningBytes); !ok {
				return nil, 0, 0, status.Error(codes.InvalidArgument, "stable reasoning exceeds per-request budget")
			}
		} else if part.ReasoningBytes != 0 {
			return nil, 0, 0, status.Error(codes.InvalidArgument, "runtime context part is invalid")
		}
		dataJSON, err := StoredJSON(part.Value)
		if err != nil {
			return nil, 0, 0, status.Error(codes.InvalidArgument, "runtime context part is invalid")
		}
		encoded = append(encoded, encodedAssistantPart{kind: kind, modelToolCallID: modelToolCallID, dataJSON: dataJSON})
	}
	return encoded, reasoningParts, reasoningBytes, nil
}

func checkedAdd(left int64, right int64) (int64, bool) {
	if right < 0 || left > math.MaxInt64-right {
		return 0, false
	}
	return left + right, true
}

const StoredMessageContentSQL = `CASE
	WHEN stored_parts.part_count = m.next_part_index
	 AND stored_parts.first_index = 0
	 AND stored_parts.last_index = m.next_part_index - 1 THEN stored_parts.assembled
END`

const StoredMessagePartsJoinSQL = `CROSS JOIN LATERAL (
	SELECT count(*) AS part_count,
	       min(part.part_index) AS first_index,
	       max(part.part_index) AS last_index,
	       '{"parts":[' || string_agg(part.data_json, ',' ORDER BY part.part_index) || ']}' AS assembled
	  FROM session_message_parts part
	 WHERE part.workspace_id = m.workspace_id
	   AND part.message_id = m.message_id
) stored_parts`

func StoredMessageContentJSON(content sql.NullString) (string, error) {
	if !content.Valid {
		return "", status.Error(codes.FailedPrecondition, "durable context entry is malformed")
	}
	return content.String, nil
}
