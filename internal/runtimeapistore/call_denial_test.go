package runtimeapistore

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func (h *heldThread) suppliesItsResult(toolUse string, output *string, isError bool) (*agentcontrollerv1.SettleToolResultResponse, error) {
	return h.store.SettleToolResult(h.caller, &agentcontrollerv1.SettleToolResultRequest{Scope: h.scope,
		Settlement: &agentcontrollerv1.RuntimeToolSettlement{ToolUseEventId: toolUse, OutputJson: output, IsError: isError}})
}

func TestAClientsDenialIsWrittenAsItsResultWholeAndTheSameWordsSuppliedByTheRuntimeAsAnErrorAreRefused(t *testing.T) {
	t.Parallel()
	const words = "do not fetch https://example.com/page"
	h := newEngineBench(t).threadOf("denial")
	h.startRun(h.say("fetch it"))
	uses := h.askedWith(
		commandOn(h.laptop.ComputerID, "toolu_denied", "curl https://example.com/page", "ask"),
		declared{Model: "toolu_ran", Tool: "list_agents", Input: `{}`, Permission: "allow", Route: "child_list"},
	)
	denied, ran := uses[0], uses[1]
	h.rest("requires_action", denied)
	h.answer(denied, "deny", words)
	h.startRun(h.delivered("tool_confirmation"))
	was := h.rowsOf(ran)

	for name, supplied := range map[string]struct {
		output  string
		isError bool
	}{
		"an error with the words of the client's denial": {`"` + words + `"`, true},
		"an error of the denial's type with the words":   {`[{"type":"text","text":"{\"error\":{\"type\":\"tool_denied\",\"message\":\"` + words + `\"}}"}]`, true},
	} {
		if answer, err := h.suppliesItsResult(ran, new(supplied.output), supplied.isError); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("the Runtime's result of %s was answered %v, %v; want InvalidArgument", name, answer, err)
		}
		if now := h.rowsOf(ran); now.Record || now.Parts != 0 || len(now.Results) != 0 || now.Call != was.Call {
			t.Fatalf("after the refused result of %s the call is %+v; want it as it was, %+v", name, now, was)
		}
	}

	written, err := h.suppliesItsResult(denied, nil, false)
	if err != nil || written.GetCommitted() == nil {
		t.Fatalf("the result of the denied call was answered %v, %v; want it written", written, err)
	}
	if event, part := h.storedResult(denied); !strings.Contains(event, `"text":"`+words+`"`) || !strings.Contains(part, words) || !strings.Contains(event, `"is_error":true`) {
		t.Fatalf("the result of the denied call is stored as the event %s and the part %s; want the error with the words %q whole", event, part, words)
	}
	if rows := h.rowsOf(denied); rows.Call != "resolved deny" || !slices.Equal(rows.Results, []string{"error text:" + words}) {
		t.Fatalf("the denied call is %+v; want it resolved with the one result of its denial", rows)
	}
	over := strings.Repeat("x", runtimecontrol.RuntimeToolOutputJSONMaxBytes+1)
	fit := over[:262129] + "…8 tokens truncated…" + over[:262130]
	taken, err := h.suppliesItsResult(ran, new(`"`+over+`"`), false)
	if err != nil {
		t.Fatalf("a result of the Runtime's own of one byte more than a stored result may be: %v; want it written", err)
	}
	if answered := taken.GetCommitted().GetResult().GetOutputJson(); answered != `"`+fit+`"` {
		t.Fatalf("the result of one byte more than a stored result may be is answered as %d bytes, %.40q to %.40q; want its head and its tail around the mark of what was cut, %d bytes",
			len(answered), answered, answered[max(len(answered)-40, 0):], len(fit)+2)
	}
	if rows := h.rowsOf(ran); rows.Call != "resolved allow" || !slices.Equal(rows.Results, []string{"ok text:" + fit}) {
		t.Fatalf("the call whose result was one byte more than a stored result may be is %.200q; want it resolved with the one result cut to fit", fmt.Sprint(rows))
	}
}
