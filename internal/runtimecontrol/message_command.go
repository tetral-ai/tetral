package runtimecontrol

import (
	"encoding/json"
	"math/bits"

	"github.com/tetral-ai/tetral/internal/sessionrpc"
)

const (
	widestRuntimeIDBytes       = 128
	widestTargetRuntimeIDBytes = 253
	widestBindingGeneration    = 0xffffffff
	emptyMessagesCommandJSON   = len(`{"messages":[]}`)
)

var RuntimeCommandDeliveryBytes = sessionrpc.MaxRuntimeCommandGRPCMessageBytes

type MessageCommandShape struct {
	WorkspaceIDBytes      int
	SessionIDBytes        int
	SessionThreadIDBytes  int
	BindingIDBytes        int
	BindingGeneration     int64
	TargetRuntimeIDBytes  int
	RuntimeProcessIDBytes int
	RuntimeInputIDBytes   int
	InputOrder            int64
	MessagesJSONBytes     int
}

func WidestUnboundMessageCommand(workspaceID, sessionID, sessionThreadID string, inputOrder int64) MessageCommandShape {
	return MessageCommandShape{
		WorkspaceIDBytes:      len(workspaceID),
		SessionIDBytes:        len(sessionID),
		SessionThreadIDBytes:  len(sessionThreadID),
		BindingIDBytes:        widestRuntimeIDBytes,
		BindingGeneration:     widestBindingGeneration,
		TargetRuntimeIDBytes:  widestTargetRuntimeIDBytes,
		RuntimeProcessIDBytes: widestRuntimeIDBytes,
		RuntimeInputIDBytes:   widestRuntimeIDBytes,
		InputOrder:            inputOrder,
	}
}

func (shape MessageCommandShape) EncodedBytes() int {
	return protoStringField(shape.WorkspaceIDBytes) +
		protoStringField(shape.SessionIDBytes) +
		protoStringField(shape.SessionThreadIDBytes) +
		protoStringField(shape.BindingIDBytes) +
		protoInt64Field(shape.BindingGeneration) +
		protoStringField(shape.TargetRuntimeIDBytes) +
		protoStringField(shape.RuntimeInputIDBytes) +
		protoInt64Field(shape.InputOrder) +
		1 + protoVarintBytes(uint64(shape.MessagesJSONBytes)) + shape.MessagesJSONBytes +
		protoStringField(shape.RuntimeProcessIDBytes)
}

func (shape MessageCommandShape) FitsOneDelivery() bool {
	return shape.EncodedBytes() <= RuntimeCommandDeliveryBytes
}

func protoStringField(length int) int {
	if length == 0 {
		return 0
	}
	return 1 + protoVarintBytes(uint64(length)) + length
}

func protoInt64Field(value int64) int {
	if value == 0 {
		return 0
	}
	return 1 + protoVarintBytes(uint64(value))
}

func protoVarintBytes(value uint64) int {
	return (bits.Len64(value|1) + 6) / 7
}

func MessageDraftsJSON(items []json.RawMessage) ([]json.RawMessage, error) {
	drafts := make([]json.RawMessage, 0, len(items))
	for _, item := range items {
		draft, err := UserMessageDraftJSON(item)
		if err != nil {
			return nil, err
		}
		drafts = append(drafts, json.RawMessage(draft))
	}
	return drafts, nil
}

func MessagesCommandJSON(items []json.RawMessage) (string, error) {
	drafts, err := MessageDraftsJSON(items)
	if err != nil {
		return "", err
	}
	return MarshalDataJSON(map[string]any{"messages": drafts})
}

func MessageRowEnds(workspaceID, sessionID, sessionThreadID string, items []json.RawMessage, sequences []int64, maxItems int) ([]int, error) {
	drafts, err := MessageDraftsJSON(items)
	if err != nil {
		return nil, err
	}
	var ends []int
	count, draftBytes := 0, 0
	for index, draft := range drafts {
		if count > 0 {
			candidate := WidestUnboundMessageCommand(workspaceID, sessionID, sessionThreadID, sequences[index])
			candidate.MessagesJSONBytes = emptyMessagesCommandJSON + draftBytes + count + len(draft)
			if index%maxItems == 0 || !candidate.FitsOneDelivery() {
				ends = append(ends, index)
				count, draftBytes = 0, 0
			}
		}
		count++
		draftBytes += len(draft)
	}
	if count > 0 {
		ends = append(ends, len(items))
	}
	return ends, nil
}

func CountRowEnds(items int, maxItems int) []int {
	var ends []int
	for end := maxItems; end < items; end += maxItems {
		ends = append(ends, end)
	}
	if items > 0 {
		ends = append(ends, items)
	}
	return ends
}
