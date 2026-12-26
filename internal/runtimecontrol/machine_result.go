package runtimecontrol

import (
	"bytes"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/tetral-ai/tetral/internal/protocol"
)

const (
	MachineToolExecCommand = "exec_command"
	MachineToolWriteStdin  = "write_stdin"
	MachineToolEdit        = "edit"
	MachineToolViewImage   = "view_image"

	MessageToolResultInvalid = "The tool returned an invalid result."

	MachineResultSuccess     = "success"
	MachineResultError       = "error"
	MachineResultRejected    = "rejected"
	MachineResultNotExecuted = "not_executed"
	MachineResultUnknown     = "unknown"

	defaultOutputTokens = 10000
	bytesPerToken       = 4
)

var machineInternalFields = map[string][]string{
	MachineToolExecCommand: {"task_id", "binding_id", "connection_id", "request_message_id", "report_seq", "payload_path"},
	MachineToolWriteStdin:  {"task_id", "binding_id", "connection_id", "request_message_id", "report_seq", "payload_path"},
	MachineToolEdit: {"task_id", "binding_id", "connection_id", "request_message_id", "report_seq", "payload_path",
		"absolute_internal_temp_path", "raw_bytes"},
	MachineToolViewImage: {"task_id", "binding_id", "connection_id", "request_message_id", "report_seq", "payload_path",
		"absolute_internal_temp_path", "raw_bytes"},
}

type MachineResultSource struct {
	Tool           string
	InputJSON      string
	Record         string
	CallCreatedAt  time.Time
	ComputerID     string
	SessionID      string
	ModelSessionID int64
}

type RenderedMachineResult struct {
	Result        ToolResult
	Outcome       string
	BytesRejected bool
	Script        *ScriptCallResult
	DriveSync     *ScriptDriveSync
}

type machineSettlement struct {
	Settlement string
	Phase      string
	Message    string
	ReportedAt time.Time
	Envelope   map[string]any
	ReplyError map[string]any
}

func MachineSettlementRunning(record string) bool {
	var settled struct {
		Settlement string `json:"settlement"`
		Phase      string `json:"phase"`
	}
	return json.Unmarshal([]byte(record), &settled) == nil && settled.Settlement == "report" && settled.Phase == "running"
}

func RenderMachineResult(source MachineResultSource) (RenderedMachineResult, error) {
	decoder := json.NewDecoder(strings.NewReader(source.Record))
	decoder.UseNumber()
	var record map[string]any
	if err := decoder.Decode(&record); err != nil || record == nil {
		return RenderedMachineResult{}, errors.New("machine tool settlement record is invalid")
	}
	if source.Tool == MachineToolViewImage && holdsField(record, "data_base64") {
		return RenderedMachineResult{Result: ErrorToolResult(MessageToolResultInvalid), Outcome: MachineResultError, BytesRejected: true}, nil
	}
	internal := make(map[string]struct{}, len(machineInternalFields[source.Tool]))
	for _, name := range machineInternalFields[source.Tool] {
		internal[normalizedFieldName(name)] = struct{}{}
	}
	settled := machineSettlement{}
	settled.Settlement, _ = record["settlement"].(string)
	settled.Phase, _ = record["phase"].(string)
	settled.Message, _ = record["message"].(string)
	if reported, ok := record["reported_at"].(string); ok {
		settled.ReportedAt, _ = time.Parse(time.RFC3339Nano, reported)
	}
	if envelope, ok := record["result"].(map[string]any); ok {
		settled.Envelope, _ = withoutFields(envelope, internal).(map[string]any)
	}
	settled.ReplyError, _ = record["error"].(map[string]any)

	switch settled.Settlement {
	case "not_executed":
		return RenderedMachineResult{Result: ErrorToolResult("The tool call was not executed: " + settled.Message), Outcome: MachineResultNotExecuted}, nil
	case "rejected":
		return RenderedMachineResult{Result: ErrorToolResult("The tool call was not executed: " + settled.Message), Outcome: MachineResultRejected}, nil
	case "unknown_outcome":
		return RenderedMachineResult{Result: ErrorToolResult(outcomeUnknownMessage(settled.Message)), Outcome: MachineResultUnknown}, nil
	case "reply":
		if settled.Envelope == nil {
			if settled.ReplyError == nil {
				return RenderedMachineResult{}, errors.New("machine tool reply holds neither a result nor an error")
			}
			message, _ := settled.ReplyError["message"].(string)
			return RenderedMachineResult{Result: ErrorToolResult("The tool call was not executed: " + message), Outcome: MachineResultNotExecuted}, nil
		}
	case "report":
	default:
		return RenderedMachineResult{}, errors.New("machine tool settlement record is invalid")
	}
	if settled.Envelope == nil {
		return RenderedMachineResult{}, errors.New("machine tool settlement holds no result")
	}
	return renderEnvelope(source, settled)
}

func renderEnvelope(source MachineResultSource, settled machineSettlement) (RenderedMachineResult, error) {
	envelope := settled.Envelope
	statusValue, _ := envelope["status"].(string)
	result, _ := envelope["result"].(map[string]any)
	outcome := MachineResultSuccess
	switch statusValue {
	case "error":
		outcome = MachineResultError
	case "success", "running":
	default:
		return RenderedMachineResult{}, errors.New("machine tool result status is invalid")
	}
	block, hasBlock, err := driveSyncBlock(envelope["drive_sync"], source.ComputerID, source.SessionID)
	if err != nil {
		return RenderedMachineResult{}, err
	}
	rendered := RenderedMachineResult{Outcome: outcome, Result: ToolResult{IsError: statusValue == "error"}}
	if rendered.DriveSync, err = scriptDriveSyncOfCall(envelope["drive_sync"], source.ComputerID); err != nil {
		return RenderedMachineResult{}, err
	}
	data := map[string]any{}
	var text string
	var media *ResultMedia
	switch source.Tool {
	case MachineToolExecCommand, MachineToolWriteStdin:
		seconds := settled.ReportedAt.Sub(source.CallCreatedAt).Seconds()
		if seconds < 0 || settled.ReportedAt.IsZero() {
			seconds = 0
		}
		rendering := commandRendering{
			Seconds: seconds, Status: statusValue, Result: result, ToolError: envelope["error"],
			ReplyError: settled.ReplyError, ModelSessionID: source.ModelSessionID, Budget: outputBudget(source.InputJSON),
		}
		text, data = commandLines(rendering), commandData(rendering)
		if settled.ReplyError != nil {
			rendered.Result.IsError = true
			rendered.Outcome = MachineResultError
		}
	case MachineToolEdit:
		if statusValue == "error" {
			text, data["error"] = toolErrorLine(envelope["error"]), envelope["error"]
			break
		}
		var input struct {
			Path string `json:"path"`
		}
		_ = json.Unmarshal([]byte(source.InputJSON), &input)
		text = "Edited " + input.Path + "\nReplacements: " + integerText(result["replacements"]) + "\nBytes written: " + integerText(result["bytes_written"])
		data["replacements"], data["bytes_written"] = result["replacements"], result["bytes_written"]
	case MachineToolViewImage:
		if statusValue == "error" {
			text, data["error"] = toolErrorLine(envelope["error"]), envelope["error"]
			break
		}
		attachment, _ := result["attachment"].(map[string]any)
		attachmentID, _ := attachment["attachment_id"].(string)
		mediaType, _ := attachment["media_type"].(string)
		size, sizeErr := integerOf(attachment["size_bytes"])
		if attachmentID == "" || mediaType == "" || sizeErr != nil {
			return RenderedMachineResult{Result: ErrorToolResult(MessageToolResultInvalid), Outcome: MachineResultError, BytesRejected: true}, nil
		}
		media = &ResultMedia{AttachmentID: attachmentID, MediaType: mediaType, SizeBytes: size}
		data["type"], data["attachment_ref"], data["size_bytes"], data["mimeType"] = "image", attachmentID, size, mediaType
	default:
		return RenderedMachineResult{}, errors.New("machine tool is unknown")
	}
	switch {
	case media != nil:
		rendered.Result.Items = []ResultItem{{Media: media}}
		if hasBlock {
			rendered.Result.Items = append(rendered.Result.Items, ResultItem{Text: block})
		}
	case hasBlock:
		rendered.Result.Items = []ResultItem{{Text: endedLine(text) + "\n" + block}}
	default:
		rendered.Result.Items = []ResultItem{{Text: text}}
	}
	if hasBlock {
		data["drive_sync"] = block
	}
	encoded, err := MarshalDataJSON(data)
	if err != nil {
		return RenderedMachineResult{}, err
	}
	rendered.Script = &ScriptCallResult{Data: json.RawMessage(encoded), IsError: rendered.Result.IsError}
	return rendered, nil
}

func commandData(r commandRendering) map[string]any {
	stdout := streamText(r.Result["stdout"])
	stderr := streamText(r.Result["stderr"])
	originalTokens := tokenCount(int64(len(stdout))) + tokenCount(int64(len(stderr)))
	stdout, stderr, cut := cutOutputs(stdout, stderr, r.Budget)
	data := map[string]any{"wall_time_seconds": r.Seconds, "stdout": stdout, "stderr": stderr}
	if exitCode, err := integerOf(r.Result["exit_code"]); err == nil {
		data["exit_code"] = exitCode
	}
	if signal, ok := r.Result["signal"].(string); ok {
		data["signal"] = signal
	}
	if r.Result["timed_out"] == true {
		data["timed_out"] = true
	}
	if r.Result["cancelled"] == true {
		data["cancelled"] = true
	}
	if r.Status == "running" {
		data["session_id"] = r.ModelSessionID
	}
	if cut {
		data["original_token_count"] = originalTokens
	}
	toolError, inner := r.ToolError.(map[string]any)
	switch {
	case r.Status == "error" && inner && r.ReplyError != nil && toolError["kind"] != r.ReplyError["code"]:
		message, _ := r.ReplyError["message"].(string)
		data["error"] = map[string]any{"kind": r.ReplyError["code"], "message": message + " " + toolErrorLine(toolError)}
	case r.Status == "error" && inner:
		data["error"] = toolError
	case r.ReplyError != nil:
		data["error"] = map[string]any{"kind": r.ReplyError["code"], "message": r.ReplyError["message"]}
	}
	return data
}

func RenderCommandEnd(modelSessionID int64, terminalStatus string, terminalResultJSON string, computerID string, sessionID string) (string, error) {
	sessionText := strconv.FormatInt(modelSessionID, 10)
	if terminalStatus == "unknown_outcome" {
		return "Process with session ID " + sessionText + " ended with an unknown outcome because its machine connection ended.", nil
	}
	decoder := json.NewDecoder(strings.NewReader(terminalResultJSON))
	decoder.UseNumber()
	var stored map[string]any
	if err := decoder.Decode(&stored); err != nil || stored == nil {
		return "", errors.New("background command result is invalid")
	}
	internal := make(map[string]struct{})
	for _, name := range machineInternalFields[MachineToolExecCommand] {
		internal[normalizedFieldName(name)] = struct{}{}
	}
	envelope, _ := withoutFields(stored, internal).(map[string]any)
	statusValue, _ := envelope["status"].(string)
	result, _ := envelope["result"].(map[string]any)
	if statusValue != "success" && statusValue != "error" {
		return "", errors.New("background command result is not terminal")
	}
	duration, _ := integerOf(result["duration_ms"])
	text := "Process with session ID " + sessionText + " has ended.\n" + commandLines(commandRendering{
		Seconds: float64(duration) / 1000, Status: statusValue, Result: result, ToolError: envelope["error"],
		Budget: defaultOutputTokens * bytesPerToken,
	})
	block, hasBlock, err := driveSyncBlock(envelope["drive_sync"], computerID, sessionID)
	if err != nil {
		return "", err
	}
	if hasBlock {
		text = endedLine(text) + "\n" + block
	}
	return text, nil
}

type commandRendering struct {
	Seconds        float64
	Status         string
	Result         map[string]any
	ToolError      any
	ReplyError     map[string]any
	ModelSessionID int64
	Budget         int
}

func commandLines(r commandRendering) string {
	stdout := streamText(r.Result["stdout"])
	stderr := streamText(r.Result["stderr"])
	originalTokens := tokenCount(int64(len(stdout))) + tokenCount(int64(len(stderr)))
	stdout, stderr, cut := cutOutputs(stdout, stderr, r.Budget)
	lines := []string{"Wall time: " + strconv.FormatFloat(r.Seconds, 'f', 4, 64) + " seconds"}
	if exitCode, err := integerOf(r.Result["exit_code"]); err == nil {
		lines = append(lines, "Process exited with code "+strconv.FormatInt(exitCode, 10))
	}
	if signal, ok := r.Result["signal"].(string); ok {
		lines = append(lines, "Process ended by signal "+signal)
	}
	if r.Result["timed_out"] == true {
		lines = append(lines, "Process timed out and was ended")
	}
	if r.Result["cancelled"] == true {
		lines = append(lines, "Process was cancelled")
	}
	if r.Status == "running" {
		lines = append(lines, "Process running with session ID "+strconv.FormatInt(r.ModelSessionID, 10))
	}
	if cut {
		lines = append(lines, "Original token count: "+strconv.FormatInt(originalTokens, 10))
	}
	innerKind := ""
	if r.Status == "error" {
		if toolError, ok := r.ToolError.(map[string]any); ok {
			innerKind, _ = toolError["kind"].(string)
		}
		lines = append(lines, toolErrorLine(r.ToolError))
	}
	if r.ReplyError != nil {
		code, _ := r.ReplyError["code"].(string)
		if innerKind == "" || innerKind != code {
			message, _ := r.ReplyError["message"].(string)
			lines = append(lines, "Error: "+message)
		}
	}
	lines = append(lines, "Stdout:")
	text := strings.Join(lines, "\n") + "\n" + stdout
	if stderr != "" {
		text = endedLine(text) + "Stderr:\n" + stderr
	}
	return text
}

func toolErrorLine(value any) string {
	toolError, _ := value.(map[string]any)
	kind, _ := toolError["kind"].(string)
	message, _ := toolError["message"].(string)
	line := "Error " + kind + ": " + message
	if path, ok := toolError["path"].(string); ok {
		line += "; path " + path
	}
	if detail, ok := toolError["detail"]; ok && detail != nil {
		if encoded, err := MarshalDataJSON(detail); err == nil {
			line += "; detail " + encoded
		}
	}
	return line
}

func endedLine(text string) string {
	if text == "" || strings.HasSuffix(text, "\n") {
		return text
	}
	return text + "\n"
}

func streamText(value any) string {
	stream, _ := value.(map[string]any)
	text, _ := stream["text"].(string)
	return text
}

func outputBudget(inputJSON string) int {
	var input struct {
		MaxOutputTokens *int64 `json:"max_output_tokens"`
	}
	if json.Unmarshal([]byte(inputJSON), &input) != nil || input.MaxOutputTokens == nil || *input.MaxOutputTokens < 0 {
		return defaultOutputTokens * bytesPerToken
	}
	if *input.MaxOutputTokens > int64(RuntimeToolOutputJSONMaxBytes) {
		return RuntimeToolOutputJSONMaxBytes * bytesPerToken
	}
	return int(*input.MaxOutputTokens) * bytesPerToken
}

func tokenCount(byteCount int64) int64 {
	whole := byteCount / bytesPerToken
	if byteCount%bytesPerToken > 0 {
		whole++
	}
	return whole
}

func cutOutputs(stdout, stderr string, budget int) (string, string, bool) {
	if len(stdout)+len(stderr) <= budget {
		return stdout, stderr, false
	}
	half := budget / 2
	stdoutShare, stderrShare := half, budget-half
	if len(stdout) < stdoutShare {
		stderrShare += stdoutShare - len(stdout)
		stdoutShare = len(stdout)
	} else if len(stderr) < stderrShare {
		stdoutShare += stderrShare - len(stderr)
		stderrShare = len(stderr)
	}
	return headAndTail(stdout, stdoutShare), headAndTail(stderr, stderrShare), true
}

func headAndTail(text string, share int) string {
	if len(text) <= share {
		return text
	}
	head := share / 2
	for head > 0 && !utf8.RuneStart(text[head]) {
		head--
	}
	tail := len(text) - (share - share/2)
	for tail < len(text) && !utf8.RuneStart(text[tail]) {
		tail++
	}
	return text[:head] + truncationMarker(int64(tail-head)) + text[tail:]
}

func integerOf(value any) (int64, error) {
	switch typed := value.(type) {
	case json.Number:
		return typed.Int64()
	case float64:
		if typed != float64(int64(typed)) {
			return 0, errors.New("not an integer")
		}
		return int64(typed), nil
	case int64:
		return typed, nil
	}
	return 0, errors.New("not an integer")
}

func integerText(value any) string {
	integer, err := integerOf(value)
	if err != nil {
		return "0"
	}
	return strconv.FormatInt(integer, 10)
}

func normalizedFieldName(name string) string {
	var normalized bytes.Buffer
	for index := 0; index < len(name); index++ {
		character := name[index]
		switch {
		case character >= 'A' && character <= 'Z':
			normalized.WriteByte(character + 'a' - 'A')
		case (character >= 'a' && character <= 'z') || (character >= '0' && character <= '9'):
			normalized.WriteByte(character)
		}
	}
	return normalized.String()
}

func holdsField(value any, name string) bool {
	wanted := normalizedFieldName(name)
	switch typed := value.(type) {
	case map[string]any:
		for key, member := range typed {
			if normalizedFieldName(key) == wanted || holdsField(member, name) {
				return true
			}
		}
	case []any:
		for _, member := range typed {
			if holdsField(member, name) {
				return true
			}
		}
	}
	return false
}

func withoutFields(value any, internal map[string]struct{}) any {
	switch typed := value.(type) {
	case map[string]any:
		kept := make(map[string]any, len(typed))
		for key, member := range typed {
			if _, forbidden := internal[normalizedFieldName(key)]; forbidden {
				continue
			}
			kept[key] = withoutFields(member, internal)
		}
		return kept
	case []any:
		kept := make([]any, 0, len(typed))
		for _, member := range typed {
			kept = append(kept, withoutFields(member, internal))
		}
		return kept
	}
	return value
}

func driveSyncBlock(value any, computerID string, sessionID string) (string, bool, error) {
	if value == nil {
		return "", false, nil
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return "", false, err
	}
	outcome, err := protocol.DecodeDriveSyncOutcome(encoded)
	if err != nil {
		return "", false, err
	}
	return DriveSyncBlock("Drive sync on computer "+computerID, sessionID, outcome), true, nil
}
