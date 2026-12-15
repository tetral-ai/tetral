package runtimecontrol

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/tetral-ai/tetral/internal/protocol"
	protocolfiles "github.com/tetral-ai/tetral/protocol"
)

var callDeclaredAt = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

const (
	renderedComputer = "comp_1"
	renderedSession  = "sesn_this"
	execInput        = `{"cmd":"make","computer_id":"comp_1"}`
)

func quotedJSON(t *testing.T, text string) string {
	t.Helper()
	encoded, err := json.Marshal(text)
	if err != nil {
		t.Fatal(err)
	}
	return string(encoded)
}

func commandResult(t *testing.T, head, stdout, stderr string) string {
	t.Helper()
	return `{"task_id":"task_inner",` + head + `"stdout":{"text":` + quotedJSON(t, stdout) + `,"truncated":false},"stderr":{"text":` + quotedJSON(t, stderr) + `,"truncated":false},"duration_ms":12}`
}

func envelopeOf(tool, status, toolError, result, more string) string {
	return `{"schema_version":1,"tool":"` + tool + `","status":"` + status + `","truncated":false,"error":` + toolError + `,"result":` + result + more + `}`
}

func reportOf(phase, envelope string) string {
	return `{"settlement":"report","phase":"` + phase + `","result":` + envelope + `,"reported_at":"2026-01-02T03:04:06.5Z"}`
}

func replyOf(envelope, replyError string) string {
	return `{"settlement":"reply","result":` + envelope + `,"error":` + replyError + `,"reported_at":"2026-01-02T03:04:06.5Z"}`
}

func rendered(t *testing.T, tool, input, record string, modelSession int64) RenderedMachineResult {
	t.Helper()
	result, err := RenderMachineResult(MachineResultSource{
		Tool: tool, InputJSON: input, Record: record, CallCreatedAt: callDeclaredAt,
		ComputerID: renderedComputer, SessionID: renderedSession, ModelSessionID: modelSession,
	})
	if err != nil {
		t.Fatalf("the settlement %s is not rendered: %v", record, err)
	}
	return result
}

func oneText(t *testing.T, result RenderedMachineResult) string {
	t.Helper()
	if len(result.Result.Items) != 1 || result.Result.Items[0].Media != nil {
		t.Fatalf("the result holds %d items %+v; want one text", len(result.Result.Items), result.Result.Items)
	}
	return result.Result.Items[0].Text
}

func mustSettle(t *testing.T, record string, err error) string {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	return record
}

func TestEachSettlementOfAMachineCallIsRenderedAsTheResultItsKindGives(t *testing.T) {
	t.Parallel()
	ended := commandResult(t, `"exit_code":0,"signal":null,"timed_out":false,`, "done\n", "")
	running := commandResult(t, `"exit_code":null,"signal":null,"timed_out":false,`, "up\n", "")
	rows := []struct {
		name, tool, input, record string
		session                   int64
		text                      string
		isError                   bool
		outcome                   string
	}{
		{name: "a final report of a command", tool: MachineToolExecCommand, input: execInput,
			record: reportOf("terminal", envelopeOf("exec_command", "success", "null", ended, "")),
			text:   "Wall time: 1.5000 seconds\nProcess exited with code 0\nStdout:\ndone\n", outcome: MachineResultSuccess},
		{name: "a final report of an edit that found no match", tool: MachineToolEdit, input: `{"path":"a.txt","old_string":"x","new_string":"y"}`,
			record: reportOf("terminal", envelopeOf("edit", "error", `{"kind":"match_not_found","message":"old_string was not found"}`, "{}", "")),
			text:   "Error match_not_found: old_string was not found", isError: true, outcome: MachineResultError},
		{name: "a first report of a command that runs on", tool: MachineToolExecCommand, input: execInput, session: 1000,
			record: reportOf("running", envelopeOf("exec_command", "running", "null", running, "")),
			text:   "Wall time: 1.5000 seconds\nProcess running with session ID 1000\nStdout:\nup\n", outcome: MachineResultSuccess},
		{name: "a reply to a write whose command runs on", tool: MachineToolWriteStdin, input: `{"session_id":1000,"chars":"y\n"}`, session: 1000,
			record: replyOf(envelopeOf("stdin", "running", "null", running, ""), "null"),
			text:   "Wall time: 1.5000 seconds\nProcess running with session ID 1000\nStdout:\nup\n", outcome: MachineResultSuccess},
		{name: "a reply to a write whose command ended", tool: MachineToolWriteStdin, input: `{"session_id":1000,"chars":"y\n"}`, session: 1000,
			record: replyOf(envelopeOf("stdin", "success", "null", ended, ""), "null"),
			text:   "Wall time: 1.5000 seconds\nProcess exited with code 0\nStdout:\ndone\n", outcome: MachineResultSuccess},
		{name: "a reply that holds an error and no result", tool: MachineToolWriteStdin, input: `{"session_id":1000,"chars":"y\n"}`, session: 1000,
			record: replyOf("null", `{"code":"stdin_closed","message":"the command has closed its input"}`),
			text:   "The tool call was not executed: the command has closed its input", isError: true, outcome: MachineResultNotExecuted},
		{name: "a reply of a write taken in part", tool: MachineToolWriteStdin, input: `{"session_id":1000,"chars":"yes\n"}`, session: 1000,
			record: replyOf(envelopeOf("stdin", "success", "null", ended, ""), `{"code":"stdin_closed","message":"the command closed its input after 2 bytes"}`),
			text:   "Wall time: 1.5000 seconds\nProcess exited with code 0\nError: the command closed its input after 2 bytes\nStdout:\ndone\n", isError: true, outcome: MachineResultError},
		{name: "an outcome nobody knows, stored at the end of a connection", tool: MachineToolExecCommand, input: execInput,
			record: `{"settlement":"unknown_outcome","message":"computer offline, result unknown"}`,
			text:   "computer offline, result unknown: the call may have run; check effects before retrying.", isError: true, outcome: MachineResultUnknown},
		{name: "an outcome nobody knows, stored when the turn ended", tool: MachineToolExecCommand, input: execInput,
			record: `{"settlement":"unknown_outcome","message":"Tool execution outcome is unknown because the turn ended."}`,
			text:   "Tool execution outcome is unknown because the turn ended: the call may have run; check effects before retrying.", isError: true, outcome: MachineResultUnknown},
		{name: "an outcome nobody knows, stored at an interrupt", tool: MachineToolEdit, input: `{"path":"a.txt","old_string":"x","new_string":"y"}`,
			record: `{"settlement":"unknown_outcome","message":"Tool execution outcome is unknown because the Thread was interrupted."}`,
			text:   "Tool execution outcome is unknown because the Thread was interrupted: the call may have run; check effects before retrying.", isError: true, outcome: MachineResultUnknown},
	}
	for _, code := range []protocol.RejectionCode{
		protocol.RejectionInvalidInput, protocol.RejectionTaskConflict, protocol.RejectionUnsupportedPolicy, protocol.RejectionSandboxUnavailable,
		protocol.RejectionBindingUnavailable, protocol.RejectionResourceExhausted,
	} {
		rows = append(rows, struct {
			name, tool, input, record string
			session                   int64
			text                      string
			isError                   bool
			outcome                   string
		}{name: "a rejection by the machine with " + string(code), tool: MachineToolExecCommand, input: execInput,
			record: `{"settlement":"rejected","code":"` + string(code) + `","message":"the machine cannot take the command"}`,
			text:   "The tool call was not executed: the machine cannot take the command", isError: true, outcome: MachineResultRejected})
	}
	for _, own := range []struct{ code, message, text string }{
		{CodeComputerOffline, MessageComputerOffline, "The tool call was not executed: computer offline"},
		{CodeMachineNotProvided, MessageMachineNotProvided, "The tool call was not executed: No machine could be provided for the computer."},
		{CodeMachineNotStarted, MessageMachineNotStarted, "The tool call was not executed: The computer's machine could not be started."},
		{CodeConnectionEnded, MessageConnectionEnded, "The tool call was not executed: The command's machine connection has ended; the command cannot be controlled."},
		{CodeCancelledBeforeStart, MessageCancelledBeforeStart, "The tool call was not executed: Tool execution was cancelled before it started."},
		{CodeCapabilityMissing, MessageToolMissing, "The tool call was not executed: The computer's CLI does not provide this tool."},
		{CodeCapabilityMissing, MessagePolicyUnenforceable, "The tool call was not executed: The computer's CLI cannot enforce this call's sandbox policy."},
		{"cwd_not_found", "The working directory /home/dev/gone does not exist.", "The tool call was not executed: The working directory /home/dev/gone does not exist."},
	} {
		record, err := NotExecutedSettlement(own.code, own.message)
		rows = append(rows, struct {
			name, tool, input, record string
			session                   int64
			text                      string
			isError                   bool
			outcome                   string
		}{name: "a call the engine did not run: " + own.message, tool: MachineToolExecCommand, input: execInput,
			record: mustSettle(t, record, err), text: own.text, isError: true, outcome: MachineResultNotExecuted})
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			result := rendered(t, row.tool, row.input, row.record, row.session)
			if text := oneText(t, result); text != row.text || result.Result.IsError != row.isError || result.Outcome != row.outcome || result.BytesRejected {
				t.Fatalf("rendered %q, error=%t, outcome %s, bytes rejected=%t\nwant     %q, error=%t, outcome %s", text, result.Result.IsError, result.Outcome, result.BytesRejected, row.text, row.isError, row.outcome)
			}
			for _, held := range []string{"task_inner", "invalid_input", "task_conflict", "unsupported_policy", "sandbox_unavailable", "binding_unavailable", "resource_exhausted", "settlement", "reported_at"} {
				if strings.Contains(result.Result.Items[0].Text, held) {
					t.Fatalf("the result %q holds %q of its record", result.Result.Items[0].Text, held)
				}
			}
		})
	}
}

func TestTheTextOfEachToolsResultIsItsLinesInTheirOrder(t *testing.T) {
	t.Parallel()
	result := func(head, stdout, stderr string) string { return commandResult(t, head, stdout, stderr) }
	edit := `{"path":"src/a.txt","old_string":"x","new_string":"y"}`
	rows := []struct {
		name, tool, input, record string
		session                   int64
		text                      string
		isError                   bool
	}{
		{name: "a command that left with 0 and wrote to its output", tool: MachineToolExecCommand, input: execInput,
			record: reportOf("terminal", envelopeOf("exec_command", "success", "null", result(`"exit_code":0,"signal":null,"timed_out":false,`, "built\n", ""), "")),
			text:   "Wall time: 1.5000 seconds\nProcess exited with code 0\nStdout:\nbuilt\n"},
		{name: "a command that left with 1 and wrote to both streams", tool: MachineToolExecCommand, input: execInput,
			record: reportOf("terminal", envelopeOf("exec_command", "success", "null", result(`"exit_code":1,"signal":null,"timed_out":false,`, "half", "boom\n"), "")),
			text:   "Wall time: 1.5000 seconds\nProcess exited with code 1\nStdout:\nhalf\nStderr:\nboom\n"},
		{name: "a command that runs on", tool: MachineToolExecCommand, input: execInput, session: 1001,
			record: reportOf("running", envelopeOf("exec_command", "running", "null", result(`"exit_code":null,"signal":null,"timed_out":false,`, "up\n", ""), "")),
			text:   "Wall time: 1.5000 seconds\nProcess running with session ID 1001\nStdout:\nup\n"},
		{name: "a command that a signal ended", tool: MachineToolExecCommand, input: execInput,
			record: reportOf("terminal", envelopeOf("exec_command", "success", "null", result(`"exit_code":null,"signal":"SIGSEGV","timed_out":false,`, "", ""), "")),
			text:   "Wall time: 1.5000 seconds\nProcess ended by signal SIGSEGV\nStdout:\n"},
		{name: "a command that ran out of time", tool: MachineToolExecCommand, input: execInput,
			record: reportOf("terminal", envelopeOf("exec_command", "success", "null", result(`"exit_code":null,"signal":"SIGKILL","timed_out":true,`, "slow\n", ""), "")),
			text:   "Wall time: 1.5000 seconds\nProcess ended by signal SIGKILL\nProcess timed out and was ended\nStdout:\nslow\n"},
		{name: "a command that was cancelled", tool: MachineToolExecCommand, input: execInput,
			record: reportOf("terminal", envelopeOf("exec_command", "success", "null", result(`"exit_code":null,"signal":"SIGTERM","timed_out":false,"cancelled":true,`, "", ""), "")),
			text:   "Wall time: 1.5000 seconds\nProcess ended by signal SIGTERM\nProcess was cancelled\nStdout:\n"},
		{name: "a command whose directory is not there", tool: MachineToolExecCommand, input: execInput,
			record: reportOf("terminal", envelopeOf("exec_command", "error", `{"kind":"cwd_not_found","message":"the working directory does not exist","path":"/home/dev/gone"}`, "{}", "")),
			text:   "Wall time: 1.5000 seconds\nError cwd_not_found: the working directory does not exist; path /home/dev/gone\nStdout:\n", isError: true},
		{name: "a command whose output is cut", tool: MachineToolExecCommand, input: `{"cmd":"make","computer_id":"comp_1","max_output_tokens":4}`,
			record: reportOf("terminal", envelopeOf("exec_command", "success", "null", result(`"exit_code":0,"signal":null,"timed_out":false,`, strings.Repeat("0123456789", 4), ""), "")),
			text:   "Wall time: 1.5000 seconds\nProcess exited with code 0\nOriginal token count: 10\nStdout:\n01234567…6 tokens truncated…23456789"},
		{name: "a write taken in part, told by the result and by the reply", tool: MachineToolWriteStdin, input: `{"session_id":1000,"chars":"yes\n"}`, session: 1000,
			record: replyOf(envelopeOf("stdin", "error", `{"kind":"stdin_closed","message":"partial write"}`, result(`"exit_code":0,"signal":null,"timed_out":false,"written_bytes":2,`, "done\n", ""), ""), `{"code":"stdin_closed","message":"partial write"}`),
			text:   "Wall time: 1.5000 seconds\nProcess exited with code 0\nError stdin_closed: partial write\nStdout:\ndone\n", isError: true},
		{name: "a write whose reply's error is another than its result's", tool: MachineToolWriteStdin, input: `{"session_id":1000,"chars":"yes\n"}`, session: 1000,
			record: replyOf(envelopeOf("stdin", "error", `{"kind":"output_lost","message":"the output could not be read"}`, result(`"exit_code":null,"signal":null,"timed_out":false,`, "", ""), ""), `{"code":"stdin_closed","message":"partial write"}`),
			text:   "Wall time: 1.5000 seconds\nError output_lost: the output could not be read\nError: partial write\nStdout:\n", isError: true},
		{name: "an edit", tool: MachineToolEdit, input: edit,
			record: reportOf("terminal", envelopeOf("edit", "success", "null", `{"replacements":2,"bytes_written":14}`, "")),
			text:   "Edited src/a.txt\nReplacements: 2\nBytes written: 14"},
		{name: "an edit whose text is there twice", tool: MachineToolEdit, input: edit,
			record: reportOf("terminal", envelopeOf("edit", "error", `{"kind":"match_ambiguous","message":"old_string matches 2 spans; set replace_all or add context","detail":{"matches":2}}`, "{}", "")),
			text:   `Error match_ambiguous: old_string matches 2 spans; set replace_all or add context; detail {"matches":2}`, isError: true},
		{name: "an image of a format the tool does not read", tool: MachineToolViewImage, input: `{"path":"a.bmp","computer_id":"comp_1"}`,
			record: reportOf("terminal", envelopeOf("view_image", "error", `{"kind":"unsupported_format","message":"the file is not an image the tool reads","path":"a.bmp"}`, "{}", "")),
			text:   "Error unsupported_format: the file is not an image the tool reads; path a.bmp", isError: true},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			result := rendered(t, row.tool, row.input, row.record, row.session)
			if text := oneText(t, result); text != row.text || result.Result.IsError != row.isError {
				t.Fatalf("rendered\n%q, error=%t\nwant\n%q, error=%t", text, result.Result.IsError, row.text, row.isError)
			}
		})
	}

	t.Run("an image with what its drives saved", func(t *testing.T) {
		sync := `,"drive_sync":{"committed":1,"deleted":0,"rejected":[],"not_synced":[]}`
		result := rendered(t, MachineToolViewImage, `{"path":"a.png","computer_id":"comp_1"}`,
			reportOf("terminal", envelopeOf("view_image", "success", "null", `{"attachment":{"attachment_id":"att_1","media_type":"image/png","size_bytes":2048}}`, sync)), 0)
		want := []ResultItem{
			{Media: &ResultMedia{AttachmentID: "att_1", MediaType: "image/png", SizeBytes: 2048}},
			{Text: "Drive sync on computer comp_1: saved 1 written and 0 deleted files to the drives"},
		}
		if !reflect.DeepEqual(result.Result.Items, want) || result.Result.IsError || result.BytesRejected {
			t.Fatalf("rendered %+v, error=%t; want the image and then the block %+v", result.Result.Items, result.Result.IsError, want)
		}
	})
	t.Run("the end of a command that ran on", func(t *testing.T) {
		text, err := RenderCommandEnd(1000, "completed", envelopeOf("exec_command", "success", "null", result(`"exit_code":0,"signal":null,"timed_out":false,`, "bye\n", "late"), ""), renderedComputer, renderedSession)
		if want := "Process with session ID 1000 has ended.\nWall time: 0.0120 seconds\nProcess exited with code 0\nStdout:\nbye\nStderr:\nlate"; err != nil || text != want {
			t.Fatalf("the end is told as %q (%v); want %q", text, err, want)
		}
	})
	t.Run("the end of a command whose machine was lost", func(t *testing.T) {
		text, err := RenderCommandEnd(1002, "unknown_outcome", `{"settlement":"unknown_outcome","message":"computer offline, result unknown"}`, renderedComputer, renderedSession)
		if want := "Process with session ID 1002 ended with an unknown outcome because its machine connection ended."; err != nil || text != want {
			t.Fatalf("the end is told as %q (%v); want %q", text, err, want)
		}
	})
}

func TestTheOutputOfACommandIsCutToItsBudgetOnCharacterBoundariesAndItsDriveSyncBlockIsNot(t *testing.T) {
	t.Parallel()
	render := func(t *testing.T, input, stdout, stderr, more string) string {
		t.Helper()
		record := reportOf("terminal", envelopeOf("exec_command", "success", "null", commandResult(t, `"exit_code":0,"signal":null,"timed_out":false,`, stdout, stderr), more))
		return oneText(t, rendered(t, MachineToolExecCommand, input, record, 0))
	}
	budget := func(tokens string) string {
		return `{"cmd":"make","computer_id":"comp_1","max_output_tokens":` + tokens + `}`
	}
	head := "Wall time: 1.5000 seconds\nProcess exited with code 0\n"
	a, b := strings.Repeat("a", 500), strings.Repeat("b", 500)
	rows := []struct{ name, input, stdout, stderr, want string }{
		{"both streams fit", budget("100"), a[:200], b[:200], head + "Stdout:\n" + a[:200] + "\nStderr:\n" + b[:200]},
		{"the first needs less than its half", budget("100"), a[:100], b,
			head + "Original token count: 150\nStdout:\n" + a[:100] + "\nStderr:\n" + b[:150] + "…50 tokens truncated…" + b[:150]},
		{"the second needs less than its half", budget("100"), a, b[:40],
			head + "Original token count: 135\nStdout:\n" + a[:180] + "…35 tokens truncated…" + a[:180] + "\nStderr:\n" + b[:40]},
		{"both need more than their half", budget("100"), a, b,
			head + "Original token count: 250\nStdout:\n" + a[:100] + "…75 tokens truncated…" + a[:100] + "\nStderr:\n" + b[:100] + "…75 tokens truncated…" + b[:100]},
		{"a character of several bytes stands at each cut", budget("4"), "x" + strings.Repeat("é", 30) + "y", "",
			head + "Original token count: 16\nStdout:\nxééé…12 tokens truncated…éééy"},
		{"a call that gives no budget", execInput, strings.Repeat("0123456789", 5000), "",
			head + "Original token count: 12500\nStdout:\n" + strings.Repeat("0123456789", 2000) + "…2500 tokens truncated…" + strings.Repeat("0123456789", 2000)},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			text := render(t, row.input, row.stdout, row.stderr, "")
			if text != row.want {
				t.Fatalf("rendered %d bytes\n%.400q\nwant %d bytes\n%.400q", len(text), text, len(row.want), row.want)
			}
			if !utf8.ValidString(text) {
				t.Fatal("the cut split a character")
			}
		})
	}
	t.Run("a budget of one token leaves the drive sync block whole", func(t *testing.T) {
		sync := `,"drive_sync":{"committed":0,"deleted":0,"rejected":[{"path":"/drives/a/report.md","change":"write","reason":"limit","rule":"files of at most 1 MiB"}],"not_synced":[]}`
		text := render(t, budget("1"), "0123456789", "", sync)
		want := head + "Original token count: 3\nStdout:\n01…2 tokens truncated…89\n\n" +
			"Drive sync on computer comp_1: saved 0 written and 0 deleted files to the drives\n" +
			"Not saved; each path again holds the drive's version, or no file where the drive has none:\n" +
			"/drives/a/report.md: exceeds a drive limit: files of at most 1 MiB"
		if text != want {
			t.Fatalf("rendered\n%q\nwant\n%q", text, want)
		}
	})
}

func TestADriveSyncBlockHoldsItsSectionsInOrderWithOneLineForEachEntryAndNoHeadingForAnAbsentList(t *testing.T) {
	t.Parallel()
	block := func(t *testing.T, sync string) string {
		t.Helper()
		outcome, err := protocol.DecodeDriveSyncOutcome([]byte(sync))
		if err != nil {
			t.Fatalf("the drive sync %s is refused: %v", sync, err)
		}
		return DriveSyncBlock("Drive sync on computer "+renderedComputer, renderedSession, outcome)
	}
	t.Run("every section", func(t *testing.T) {
		got := block(t, `{"committed":4,"deleted":1,
			"rejected":[
				{"path":"/drives/a/report.md","change":"write","reason":"conflict","current_version_id":"ver_9","current_writer":{"type":"session_actor","session_id":"sesn_this","computer_id":"comp_2"}},
				{"path":"/drives/a/old.md","change":"delete","reason":"conflict"},
				{"path":"/drives/a/.git/config","change":"write","reason":"path_rule","rule":"no .git directories"}],
			"rejected_total":150,
			"not_synced":[
				{"path":"/drives/a/vendor","reason":"git_repository"},{"path":"/drives/a/link","reason":"symlink"},{"path":"/drives/a/pipe","reason":"special_file"},
				{"path":"/drives/a/big.bin","reason":"uploading"},{"path":"/drives/a/failed.bin","reason":"upload_pending"}],
			"downloading":[{"path":"/drives/a/data.csv","downloaded_bytes":10,"size_bytes":100}],"downloading_total":3,
			"unmounted":[{"drive_id":"drv_broken","error":"the drive's store refused the mount"}]}`)
		want := strings.Join([]string{
			"Drive sync on computer comp_1: saved 4 written and 1 deleted files to the drives",
			"Drives that failed to mount; $TETRAL_DRIVES/<drive_id> is missing on the computer until a later command there mounts it:",
			"drv_broken: the drive's store refused the mount",
			"Not saved; each path again holds the drive's version, or no file where the drive has none:",
			"/drives/a/report.md: the drive changed first and holds version ver_9 by this session on computer comp_2; your change is lost. Read the file again and redo it if it still applies.",
			"/drives/a/old.md: the drive changed first; the file was not deleted.",
			"/drives/a/.git/config: breaks a drive path rule: no .git directories",
			"... and 147 more",
			"Not synced to the drives:",
			"/drives/a/vendor: Git repository; it stays on the computer",
			"/drives/a/link: symbolic link; it stays on the computer",
			"/drives/a/pipe: special file; it stays on the computer",
			"/drives/a/big.bin: still uploading; it is saved when its upload ends, and a later drive sync report tells you if the drive rejects it",
			"/drives/a/failed.bin: upload failed; the change stays on the computer until it is tried again",
			"Still downloading; a command reading these files waits until they arrive:",
			"/drives/a/data.csv: 10 of 100 bytes",
			"... and 2 more",
		}, "\n")
		if got != want {
			t.Fatalf("the block is\n%s\nwant\n%s", got, want)
		}
	})
	t.Run("every kind of writer", func(t *testing.T) {
		rejected := func(path, change, writer string) string {
			return `{"path":"` + path + `","change":"` + change + `","reason":"conflict","current_version_id":"ver_1","current_writer":` + writer + `}`
		}
		got := block(t, `{"committed":0,"deleted":0,"not_synced":[],"rejected":[`+strings.Join([]string{
			rejected("/d/own", "write", `{"type":"session_actor","session_id":"sesn_this","computer_id":"comp_1"}`),
			rejected("/d/other", "delete", `{"type":"session_actor","session_id":"sesn_other","computer_id":"comp_7"}`),
			rejected("/d/key", "write", `{"type":"api_actor","api_key_id":"key_1"}`),
			rejected("/d/user", "delete", `{"type":"user_actor","user_id":"user_1"}`),
			rejected("/d/service", "write", `{"type":"service_account_actor","service_account_id":"svc_1"}`),
		}, ",")+`]}`)
		lost := "; your change is lost. Read the file again and redo it if it still applies."
		want := strings.Join([]string{
			"Drive sync on computer comp_1: saved 0 written and 0 deleted files to the drives",
			"Not saved; each path again holds the drive's version, or no file where the drive has none:",
			"/d/own: the drive changed first and holds version ver_1 by this session on computer comp_1" + lost,
			"/d/other: the drive changed first and holds version ver_1 by session sesn_other on computer comp_7; the file was not deleted.",
			"/d/key: the drive changed first and holds version ver_1 by API key key_1" + lost,
			"/d/user: the drive changed first and holds version ver_1 by user user_1; the file was not deleted.",
			"/d/service: the drive changed first and holds version ver_1 by service account svc_1" + lost,
		}, "\n")
		if got != want {
			t.Fatalf("the block is\n%s\nwant\n%s", got, want)
		}
	})
	t.Run("a count alone", func(t *testing.T) {
		got := block(t, `{"committed":0,"deleted":0,"rejected":[],"not_synced":[],"not_synced_total":7}`)
		if want := "Drive sync on computer comp_1: saved 0 written and 0 deleted files to the drives\nNot synced to the drives:\n... and 7 more"; got != want {
			t.Fatalf("the block is\n%s\nwant\n%s", got, want)
		}
	})
	t.Run("every drive sync of the contract's fixtures", func(t *testing.T) {
		body, err := protocolfiles.Files.ReadFile("tool-execution-v1.fixtures.json")
		if err != nil {
			t.Fatal(err)
		}
		var fixtures []struct {
			Name  string `json:"name"`
			Valid bool   `json:"valid"`
			Value struct {
				DriveSync json.RawMessage `json:"drive_sync"`
				Result    struct {
					DriveSync json.RawMessage `json:"drive_sync"`
				} `json:"result"`
			} `json:"value"`
		}
		if err := json.Unmarshal(body, &fixtures); err != nil {
			t.Fatal(err)
		}
		headings := map[string]string{
			"unmounted": "Drives that failed to mount;", "rejected": "Not saved;", "not_synced": "Not synced to the drives:", "downloading": "Still downloading;",
		}
		shown := 0
		for _, fixture := range fixtures {
			sync := fixture.Value.DriveSync
			if len(sync) == 0 {
				sync = fixture.Value.Result.DriveSync
			}
			if !fixture.Valid || len(sync) == 0 {
				continue
			}
			shown++
			got := block(t, string(sync))
			var lists map[string]json.RawMessage
			if err := json.Unmarshal(sync, &lists); err != nil {
				t.Fatal(err)
			}
			lines := strings.Split(got, "\n")
			for list, heading := range headings {
				var entries []struct {
					Path    string `json:"path"`
					DriveID string `json:"drive_id"`
				}
				if raw, ok := lists[list]; ok {
					if err := json.Unmarshal(raw, &entries); err != nil {
						t.Fatal(err)
					}
				}
				_, counted := lists[list+"_total"]
				headed := 0
				for _, line := range lines {
					if strings.HasPrefix(line, heading) {
						headed++
					}
				}
				if present := len(entries) > 0 || counted; (present && headed != 1) || (!present && headed != 0) {
					t.Errorf("the fixture %s, whose list %s holds %d entries, shows its heading %d times in\n%s", fixture.Name, list, len(entries), headed, got)
				}
				for _, entry := range entries {
					starts := 0
					for _, line := range lines {
						if strings.HasPrefix(line, entry.Path+entry.DriveID+": ") {
							starts++
						}
					}
					if starts != 1 {
						t.Errorf("the fixture %s shows its entry %s%s on %d lines of\n%s", fixture.Name, entry.Path, entry.DriveID, starts, got)
					}
				}
			}
		}
		if shown != 4 {
			t.Fatalf("%d fixtures of the contract hold a drive sync; this test knows of 4", shown)
		}
	})
}

func TestNoFieldOfTheEnginesOwnReachesAResultAndAnImagesBytesInItsRecordRefuseIt(t *testing.T) {
	t.Parallel()
	t.Run("the engine's own fields, at any depth and in any spelling, leave a result's text and its other fields stay", func(t *testing.T) {
		detail := `{"matches":2,"task_id":"task_secret","Task-ID":"task_secret","nested":{"binding_id":"bind_secret","kept":"this stays",` +
			`"list":[{"connection_id":"conn_secret","REQUEST_MESSAGE_ID":"msg_secret","line":7},{"report_seq":9,"payloadPath":"/tmp/secret","absolute_internal_temp_path":"/tmp/secret","Raw-Bytes":"c2VjcmV0"}]}}`
		record := reportOf("terminal", envelopeOf("edit", "error", `{"kind":"match_ambiguous","message":"old_string matches 2 spans","detail":`+detail+`}`, "{}", ""))
		text := oneText(t, rendered(t, MachineToolEdit, `{"path":"a.txt","old_string":"x","new_string":"y"}`, record, 0))
		if want := `Error match_ambiguous: old_string matches 2 spans; detail {"matches":2,"nested":{"kept":"this stays","list":[{"line":7},{}]}}`; text != want {
			t.Fatalf("rendered\n%s\nwant\n%s", text, want)
		}
	})
	t.Run("a command keeps the fields that are an edit's alone, and what its output says is no field", func(t *testing.T) {
		detail := `{"raw_bytes":"kept for a command","absolute_internal_temp_path":"kept too","task_id":"task_secret"}`
		record := reportOf("terminal", envelopeOf("exec_command", "error", `{"kind":"spawn_failed","message":"the command did not start","detail":`+detail+`}`,
			commandResult(t, `"exit_code":null,"signal":null,"timed_out":false,`, `{"task_id":"printed by the command","data_base64":"cHJpbnRlZA=="}`+"\n", ""), ""))
		text := oneText(t, rendered(t, MachineToolExecCommand, execInput, record, 0))
		want := "Wall time: 1.5000 seconds\n" + `Error spawn_failed: the command did not start; detail {"absolute_internal_temp_path":"kept too","raw_bytes":"kept for a command"}` +
			"\nStdout:\n" + `{"task_id":"printed by the command","data_base64":"cHJpbnRlZA=="}` + "\n"
		if text != want {
			t.Fatalf("rendered\n%s\nwant\n%s", text, want)
		}
	})
	image := `{"attachment":{"attachment_id":"att_1","media_type":"image/png","size_bytes":2048}`
	for name, result := range map[string]string{
		"beside the reference":       image + `,"data_base64":"aW1hZ2U="}`,
		"inside the reference":       `{"attachment":{"attachment_id":"att_1","media_type":"image/png","size_bytes":2048,"data_base64":"aW1hZ2U="}}`,
		"in a list":                  image + `,"previews":[{"scale":1},{"scale":2,"data_base64":"aW1hZ2U="}]}`,
		"spelled with a hyphen":      image + `,"Data-BASE64":"aW1hZ2U="}`,
		"spelled in capitals":        image + `,"DATA_BASE64":"aW1hZ2U="}`,
		"spelled without a divider":  image + `,"dataBase64":"aW1hZ2U="}`,
		"deep under another field":   image + `,"meta":{"a":{"b":[{"c":{"data_base64":"aW1hZ2U="}}]}}}`,
		"with no reference to store": `{"width":10,"height":10}`,
	} {
		t.Run("an image's record with its bytes "+name, func(t *testing.T) {
			record := reportOf("terminal", envelopeOf("view_image", "success", "null", result, ""))
			got := rendered(t, MachineToolViewImage, `{"path":"a.png","computer_id":"comp_1"}`, record, 0)
			if text := oneText(t, got); text != "The tool returned an invalid result." || !got.Result.IsError || !got.BytesRejected || got.Outcome != MachineResultError {
				t.Fatalf("rendered %q, error=%t, bytes rejected=%t, outcome %s; want the invalid result, refused for its bytes", text, got.Result.IsError, got.BytesRejected, got.Outcome)
			}
		})
	}
	t.Run("an image's record with its bytes in the envelope beside the result", func(t *testing.T) {
		record := `{"settlement":"report","phase":"terminal","Data_Base64":"aW1hZ2U=","result":` + envelopeOf("view_image", "success", "null", image+"}", "") + `,"reported_at":"2026-01-02T03:04:06.5Z"}`
		got := rendered(t, MachineToolViewImage, `{"path":"a.png","computer_id":"comp_1"}`, record, 0)
		if text := oneText(t, got); text != "The tool returned an invalid result." || !got.BytesRejected {
			t.Fatalf("rendered %q, bytes rejected=%t; want the invalid result", text, got.BytesRejected)
		}
	})
}
