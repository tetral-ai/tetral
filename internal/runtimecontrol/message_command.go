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
	widestInputOrder           = 1<<53 - 1
	emptyMessagesCommandJSON   = len(`{"messages":[]}`)
	emptyInputContentJSON      = len(`[]`)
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
	StoredContentBytes    int64
}

func WidestUnboundMessageCommand(workspaceID, sessionID, sessionThreadID string) MessageCommandShape {
	return MessageCommandShape{
		WorkspaceIDBytes:      len(workspaceID),
		SessionIDBytes:        len(sessionID),
		SessionThreadIDBytes:  len(sessionThreadID),
		BindingIDBytes:        widestRuntimeIDBytes,
		BindingGeneration:     widestBindingGeneration,
		TargetRuntimeIDBytes:  widestTargetRuntimeIDBytes,
		RuntimeProcessIDBytes: widestRuntimeIDBytes,
		RuntimeInputIDBytes:   widestRuntimeIDBytes,
		InputOrder:            widestInputOrder,
	}
}

func WidestAdmittedMessageCommand(workspaceID, sessionID string) MessageCommandShape {
	shape := WidestUnboundMessageCommand(workspaceID, sessionID, "")
	shape.SessionThreadIDBytes = widestRuntimeIDBytes
	return shape
}

func (shape MessageCommandShape) addressBytes() int {
	return protoStringField(shape.WorkspaceIDBytes) +
		protoStringField(shape.SessionIDBytes) +
		protoStringField(shape.SessionThreadIDBytes) +
		protoStringField(shape.BindingIDBytes) +
		protoInt64Field(shape.BindingGeneration) +
		protoStringField(shape.TargetRuntimeIDBytes) +
		protoStringField(shape.RuntimeInputIDBytes) +
		protoInt64Field(shape.InputOrder) +
		protoStringField(shape.RuntimeProcessIDBytes)
}

func (shape MessageCommandShape) EncodedBytes() int {
	return shape.addressBytes() +
		1 + protoVarintBytes(uint64(shape.MessagesJSONBytes)) + shape.MessagesJSONBytes +
		protoInt64Field(shape.StoredContentBytes)
}

func (shape MessageCommandShape) FitsOneDelivery() bool {
	return shape.EncodedBytes() <= RuntimeCommandDeliveryBytes
}

func AdmittedMessageFitsOneDelivery(workspaceID, sessionID string, item json.RawMessage) (bool, error) {
	draft, err := UserMessageDraftJSON(item)
	if err != nil {
		return false, err
	}
	stored, err := StoredJSON(item)
	if err != nil {
		return false, err
	}
	shape := WidestAdmittedMessageCommand(workspaceID, sessionID)
	shape.MessagesJSONBytes = emptyMessagesCommandJSON + len(draft)
	shape.StoredContentBytes = int64(emptyInputContentJSON + len(stored))
	return shape.FitsOneDelivery(), nil
}

func AdmittedCustomToolResultFitsOneDelivery(workspaceID, sessionID, customToolUseEventID string, contentJSONBytes int, isError bool) bool {
	encoded := WidestAdmittedMessageCommand(workspaceID, sessionID).addressBytes() +
		protoStringField(len(customToolUseEventID)) +
		protoStringField(contentJSONBytes)
	if isError {
		encoded += 2
	}
	return encoded <= RuntimeCommandDeliveryBytes
}

func AdmittedAgentMailFitsOneDelivery(workspaceID, sessionID, deliveryID string, contentJSONBytes int) bool {
	encoded := WidestAdmittedMessageCommand(workspaceID, sessionID).addressBytes() +
		protoStringField(len(deliveryID)) +
		protoStringField(contentJSONBytes)
	return encoded <= RuntimeCommandDeliveryBytes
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

func MessageRowEnds(workspaceID, sessionID, sessionThreadID string, items []json.RawMessage, maxItems int) ([]int, error) {
	drafts, err := MessageDraftsJSON(items)
	if err != nil {
		return nil, err
	}
	var ends []int
	count, draftBytes, storedBytes := 0, 0, 0
	for index, draft := range drafts {
		stored, err := StoredJSON(items[index])
		if err != nil {
			return nil, err
		}
		if count > 0 {
			candidate := WidestUnboundMessageCommand(workspaceID, sessionID, sessionThreadID)
			candidate.MessagesJSONBytes = emptyMessagesCommandJSON + draftBytes + count + len(draft)
			candidate.StoredContentBytes = int64(emptyInputContentJSON + storedBytes + count + len(stored))
			if index%maxItems == 0 || !candidate.FitsOneDelivery() {
				ends = append(ends, index)
				count, draftBytes, storedBytes = 0, 0, 0
			}
		}
		count++
		draftBytes += len(draft)
		storedBytes += len(stored)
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
