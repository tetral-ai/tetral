package runtimecontrol

import (
	"encoding/json"
	"errors"
	"strings"

	"github.com/tetral-ai/tetral/internal/protocol"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

type ScriptDriveSyncEntry struct {
	ComputerID string          `json:"computer_id"`
	Entry      json.RawMessage `json:"entry"`
}

type ScriptDriveSync struct {
	Committed      int64                  `json:"committed"`
	Deleted        int64                  `json:"deleted"`
	Unmounted      []ScriptDriveSyncEntry `json:"unmounted,omitempty"`
	Rejected       []ScriptDriveSyncEntry `json:"rejected,omitempty"`
	NotSynced      []ScriptDriveSyncEntry `json:"not_synced,omitempty"`
	UnmountedTotal *int64                 `json:"unmounted_total,omitempty"`
	RejectedTotal  *int64                 `json:"rejected_total,omitempty"`
	NotSyncedTotal *int64                 `json:"not_synced_total,omitempty"`
}

func (s *ScriptDriveSync) Wire() *agentcontrollerv1.ScriptDriveSync {
	if s == nil {
		return nil
	}
	entries := func(list []ScriptDriveSyncEntry) []*agentcontrollerv1.ScriptDriveSyncEntry {
		wire := make([]*agentcontrollerv1.ScriptDriveSyncEntry, 0, len(list))
		for _, entry := range list {
			wire = append(wire, &agentcontrollerv1.ScriptDriveSyncEntry{ComputerId: entry.ComputerID, EntryJson: string(entry.Entry)})
		}
		return wire
	}
	return &agentcontrollerv1.ScriptDriveSync{
		Committed: s.Committed, Deleted: s.Deleted,
		Unmounted: entries(s.Unmounted), Rejected: entries(s.Rejected), NotSynced: entries(s.NotSynced),
		UnmountedTotal: s.UnmountedTotal, RejectedTotal: s.RejectedTotal, NotSyncedTotal: s.NotSyncedTotal,
	}
}

func ScriptDriveSyncFromWire(wire *agentcontrollerv1.ScriptDriveSync) *ScriptDriveSync {
	if wire == nil {
		return nil
	}
	entries := func(list []*agentcontrollerv1.ScriptDriveSyncEntry) []ScriptDriveSyncEntry {
		kept := make([]ScriptDriveSyncEntry, 0, len(list))
		for _, entry := range list {
			kept = append(kept, ScriptDriveSyncEntry{ComputerID: entry.GetComputerId(), Entry: json.RawMessage(entry.GetEntryJson())})
		}
		return kept
	}
	return &ScriptDriveSync{
		Committed: wire.GetCommitted(), Deleted: wire.GetDeleted(),
		Unmounted: entries(wire.GetUnmounted()), Rejected: entries(wire.GetRejected()), NotSynced: entries(wire.GetNotSynced()),
		UnmountedTotal: wire.UnmountedTotal, RejectedTotal: wire.RejectedTotal, NotSyncedTotal: wire.NotSyncedTotal,
	}
}

func scriptDriveSyncOfCall(value any, computerID string) (*ScriptDriveSync, error) {
	object, ok := value.(map[string]any)
	if !ok {
		return nil, nil
	}
	sync := &ScriptDriveSync{}
	var err error
	if sync.Committed, err = integerOf(object["committed"]); err != nil {
		return nil, err
	}
	if sync.Deleted, err = integerOf(object["deleted"]); err != nil {
		return nil, err
	}
	entries := func(name string) ([]ScriptDriveSyncEntry, error) {
		list, _ := object[name].([]any)
		kept := make([]ScriptDriveSyncEntry, 0, len(list))
		for _, entry := range list {
			encoded, err := MarshalDataJSON(entry)
			if err != nil {
				return nil, err
			}
			kept = append(kept, ScriptDriveSyncEntry{ComputerID: computerID, Entry: json.RawMessage(encoded)})
		}
		return kept, nil
	}
	total := func(name string) *int64 {
		count, err := integerOf(object[name])
		if err != nil {
			return nil
		}
		return &count
	}
	if sync.Unmounted, err = entries("unmounted"); err != nil {
		return nil, err
	}
	if sync.Rejected, err = entries("rejected"); err != nil {
		return nil, err
	}
	if sync.NotSynced, err = entries("not_synced"); err != nil {
		return nil, err
	}
	sync.RejectedTotal, sync.NotSyncedTotal = total("rejected_total"), total("not_synced_total")
	return sync, nil
}

const scriptDriveSyncListedEntries = 100

func ScriptDriveSyncBlock(sessionID string, sync *ScriptDriveSync) (string, error) {
	invalid := errors.New("script drive sync is invalid")
	if sync == nil || sync.Committed < 0 || sync.Deleted < 0 ||
		len(sync.Unmounted) > scriptDriveSyncListedEntries || len(sync.Rejected) > scriptDriveSyncListedEntries ||
		len(sync.NotSynced) > scriptDriveSyncListedEntries {
		return "", invalid
	}
	lines := driveSyncLines{}
	total := func(count *int64, listed int) (protocol.Optional[int64], bool) {
		if count == nil {
			return protocol.Optional[int64]{}, true
		}
		return protocol.Optional[int64]{Set: true, Value: *count}, *count > int64(listed)
	}
	var fits bool
	if lines.UnmountedTotal, fits = total(sync.UnmountedTotal, len(sync.Unmounted)); !fits {
		return "", invalid
	}
	if lines.RejectedTotal, fits = total(sync.RejectedTotal, len(sync.Rejected)); !fits {
		return "", invalid
	}
	if lines.NotSyncedTotal, fits = total(sync.NotSyncedTotal, len(sync.NotSynced)); !fits {
		return "", invalid
	}
	one := func(list string, entry ScriptDriveSyncEntry) (protocol.DriveSyncOutcome, error) {
		if entry.ComputerID == "" || strings.ContainsAny(entry.ComputerID, "\n\r") || !json.Valid(entry.Entry) {
			return protocol.DriveSyncOutcome{}, invalid
		}
		lists := map[string]json.RawMessage{
			"committed": json.RawMessage("0"), "deleted": json.RawMessage("0"),
			"rejected": json.RawMessage("[]"), "not_synced": json.RawMessage("[]"),
		}
		lists[list] = json.RawMessage("[" + string(entry.Entry) + "]")
		encoded, err := json.Marshal(lists)
		if err != nil {
			return protocol.DriveSyncOutcome{}, invalid
		}
		outcome, err := protocol.DecodeDriveSyncOutcome(encoded)
		if err != nil {
			return protocol.DriveSyncOutcome{}, invalid
		}
		return outcome, nil
	}
	for _, entry := range sync.Unmounted {
		outcome, err := one("unmounted", entry)
		if err != nil {
			return "", err
		}
		lines.Unmounted = append(lines.Unmounted, "["+entry.ComputerID+"] "+driveMountFailureLine(outcome.Unmounted.Value[0]))
	}
	for _, entry := range sync.Rejected {
		outcome, err := one("rejected", entry)
		if err != nil {
			return "", err
		}
		lines.Rejected = append(lines.Rejected, "["+entry.ComputerID+"] "+driveRejectionLine(sessionID, outcome.Rejected[0]))
	}
	for _, entry := range sync.NotSynced {
		outcome, err := one("not_synced", entry)
		if err != nil {
			return "", err
		}
		lines.NotSynced = append(lines.NotSynced, "["+entry.ComputerID+"] "+driveNotSyncedLine(outcome.NotSynced[0]))
	}
	return driveSyncBlockText("Drive sync of this script's tool calls", sync.Committed, sync.Deleted, lines), nil
}

type RenderedMCPResult struct {
	Result ToolResult
	Script ScriptCallResult
}

func RenderMCPResult(resultJSON string) (RenderedMCPResult, error) {
	invalid := errors.New("stored MCP result is invalid")
	decoder := json.NewDecoder(strings.NewReader(resultJSON))
	decoder.UseNumber()
	var result map[string]any
	if err := decoder.Decode(&result); err != nil || result == nil {
		return RenderedMCPResult{}, invalid
	}
	isError := result["isError"] == true
	rendered := RenderedMCPResult{
		Result: ToolResult{IsError: isError},
		Script: ScriptCallResult{Data: json.RawMessage(resultJSON), IsError: isError},
	}
	media := func(block map[string]any) (*ResultMedia, error) {
		attachmentID, _ := block["attachment_ref"].(string)
		mediaType, _ := block["mimeType"].(string)
		size, err := integerOf(block["size_bytes"])
		if attachmentID == "" || mediaType == "" || err != nil {
			return nil, invalid
		}
		return &ResultMedia{AttachmentID: attachmentID, MediaType: mediaType, SizeBytes: size}, nil
	}
	content, _ := result["content"].([]any)
	for _, value := range content {
		block, ok := value.(map[string]any)
		if !ok {
			return RenderedMCPResult{}, invalid
		}
		item, err := mcpResultItem(block, media)
		if err != nil {
			return RenderedMCPResult{}, err
		}
		rendered.Result.Items = append(rendered.Result.Items, item)
	}
	if structured, held := result["structuredContent"]; held && len(rendered.Result.Items) == 0 {
		encoded, err := MarshalDataJSON(structured)
		if err != nil {
			return RenderedMCPResult{}, invalid
		}
		rendered.Result.Items = append(rendered.Result.Items, ResultItem{Text: encoded})
	}
	if len(rendered.Result.Items) == 0 {
		rendered.Result.Items = []ResultItem{{Text: ""}}
	}
	return rendered, nil
}

func mcpResultItem(block map[string]any, media func(map[string]any) (*ResultMedia, error)) (ResultItem, error) {
	switch block["type"] {
	case "text":
		text, _ := block["text"].(string)
		return ResultItem{Text: text}, nil
	case "image":
		stored, err := media(block)
		return ResultItem{Media: stored}, err
	case "resource":
		resource, _ := block["resource"].(map[string]any)
		if _, held := resource["attachment_ref"]; held {
			stored, err := media(resource)
			return ResultItem{Media: stored}, err
		}
		if text, ok := resource["text"].(string); ok {
			return ResultItem{Text: text}, nil
		}
	}
	encoded, err := MarshalDataJSON(block)
	return ResultItem{Text: encoded}, err
}
