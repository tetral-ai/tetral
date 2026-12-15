package runtimeapistore

import (
	"context"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/sessionrpc"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

const localMcpToolsPageReserveBytes = 4096

func (s *PostgreSQLStore) ListLocalMcpTools(ctx context.Context, request *agentcontrollerv1.ListLocalMcpToolsRequest) (*agentcontrollerv1.ListLocalMcpToolsResponse, error) {
	scope := request.GetScope()
	lists := make([]*agentcontrollerv1.LocalMcpToolList, 0)
	var next *agentcontrollerv1.LocalMcpToolListPosition
	after := request.GetAfter()
	err := s.withScopeReadOnlyTx(ctx, scope, "runtimeapi.list_local_mcp_tools", func(tx *dbconnect.Tx) error {
		lists, next = lists[:0], nil
		if err := verifyRuntimeScopeReadOnlyTx(ctx, tx, scope); err != nil {
			return err
		}
		rows, err := tx.Query(ctx,
			`SELECT c.id, l.server, l.server_info_json, l.tools_json, l.error_json, l.reported_at
			   FROM computers c
			   JOIN instance_mcp_tool_lists l ON l.workspace_id = c.workspace_id AND l.instance_id = c.current_instance_id
			  WHERE c.workspace_id = $1 AND c.session_id = $2 AND c.association_state = 'attached' AND l.server = ANY($3)
			    AND (NOT $4::boolean OR (c.id, l.server) > ($5::text, $6::text))
			  ORDER BY c.id, l.server`,
			scope.GetWorkspaceId(), scope.GetSessionId(), request.GetServers(), after != nil, after.GetComputerId(), after.GetServer(),
		)
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()
		size := 0
		for rows.Next() {
			var list agentcontrollerv1.LocalMcpToolList
			var serverInfo, tools, listError string
			var reportedAt time.Time
			if err := rows.Scan(&list.ComputerId, &list.Server, &serverInfo, &tools, &listError, &reportedAt); err != nil {
				return err
			}
			list.ServerInfoJson = presentJSON(serverInfo)
			list.ToolsJson = &tools
			list.ErrorJson = presentJSON(listError)
			list.ReportedAt = reportedAt.UTC().Format(time.RFC3339Nano)
			weight := protowire.SizeTag(1) + protowire.SizeBytes(proto.Size(&list))
			if len(lists) > 0 && size+weight > sessionrpc.MaxRuntimeCommandGRPCMessageBytes-localMcpToolsPageReserveBytes {
				last := lists[len(lists)-1]
				next = &agentcontrollerv1.LocalMcpToolListPosition{ComputerId: last.ComputerId, Server: last.Server}
				return nil
			}
			size += weight
			lists = append(lists, &list)
		}
		return rows.Err()
	})
	if runtimecontrol.IsScopeSupersededError(err) {
		return &agentcontrollerv1.ListLocalMcpToolsResponse{Outcome: &agentcontrollerv1.ListLocalMcpToolsResponse_Stale{Stale: &agentcontrollerv1.LocalMcpToolsStale{}}}, nil
	}
	if err != nil {
		return nil, runtimeAPIContextError(ctx, err)
	}
	return &agentcontrollerv1.ListLocalMcpToolsResponse{Outcome: &agentcontrollerv1.ListLocalMcpToolsResponse_Listed{Listed: &agentcontrollerv1.LocalMcpToolsListed{Lists: lists, Next: next}}}, nil
}

func presentJSON(text string) *string {
	if text == "null" {
		return nil
	}
	return &text
}
