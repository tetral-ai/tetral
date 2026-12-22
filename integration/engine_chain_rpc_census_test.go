package integration

import (
	"slices"
	"testing"

	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/roletoken"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
	"github.com/tetral-ai/tetral/services/agent-controller/runtimeapi"
)

const (
	inTheStormOfMessages  = "the storm of messages"
	inTheScriptsOfAThread = "the scripts of a thread"
	inTheEndOfASession    = "the end of a Session"
	inTheLifeOfARuntime   = "the life of a Runtime"
	inTheSummaryOfAThread = "the summary of a thread"
	inTheReviewOfACommand = "the review of a command"
	inTheInputToACommand  = "the input to a running command"
	inTheWorkOfAChild     = "the work of a child"
	inANoticeToTheModel   = "a notice to the model"
	inTheCallOfAnMcpTool  = "the call of a remote MCP tool"
	readsOnly             = "reads only"
)

var placesOfTheLosses = []string{inTheStormOfMessages, inTheScriptsOfAThread, inTheEndOfASession, inTheLifeOfARuntime, inTheSummaryOfAThread,
	inTheReviewOfACommand, inTheInputToACommand, inTheWorkOfAChild, inANoticeToTheModel}

var placesOfTheGatewaysLosses = []string{inTheCallOfAnMcpTool}

type censusEntry struct {
	method, writes, stopped string
}

var agentControllerCensus = []censusEntry{
	{"RegisterRuntimeProcess", "the Runtime process, its identity and liveness", inTheLifeOfARuntime},
	{"ReportRuntimeProcess", "the phase and liveness of the Runtime process", inTheLifeOfARuntime},
	{"ReleaseRuntimeBinding", "the hand-over of a Session by a stopping Runtime", inTheLifeOfARuntime},
	{"LoadContext", "the close of the thread's scripts still running at the load", inTheScriptsOfAThread},
	{"ReadInputContent", "", readsOnly},
	{"RefreshRuntimeBindingToken", "", readsOnly},
	{"CommitInputs", "the commit of the inputs a run took and their events", inTheStormOfMessages},
	{"CommitTaskNotificationResult", "the entry of a command's end", inTheStormOfMessages},
	{"WriteEvent", "an event and its projection", inTheStormOfMessages},
	{"SettleToolResult", "a call's result", inTheStormOfMessages},
	{"WriteRequestEnd", "the end of a model request and its usage", inTheStormOfMessages},
	{"FinishIdle", "the idle of a thread and a sub-agent's completion mail", inTheStormOfMessages},
	{"CreateSubagentThread", "a sub-agent's thread", inTheStormOfMessages},
	{"EnsureApprovalReviewerTrunk", "the reviewer trunk of a Session", inTheReviewOfACommand},
	{"EnsureApprovalReviewerSidecar", "a temporary reviewer thread", inTheReviewOfACommand},
	{"AdmitApprovalReviewInput", "a review's input to its reviewer", inTheStormOfMessages},
	{"ListChildThreads", "", readsOnly},
	{"DeliverInterAgentMail", "mail between agents", inTheStormOfMessages},
	{"ReadAgentMail", "", readsOnly},
	{"AdmitChildInterrupt", "the interrupt or close of a child", inTheStormOfMessages},
	{"AwaitChildInterrupt", "", readsOnly},
	{"CloseApprovalReviewer", "the close of a reviewer thread", inTheReviewOfACommand},
	{"MarkChildThreadActive", "the resume of a child", inTheWorkOfAChild},
	{"AdmitToolCall", "a machine call, its task and its instruction", inTheStormOfMessages},
	{"AdmitToolControl", "an input to a running command", inTheInputToACommand},
	{"CancelToolCall", "the cancel of a reviewer's running command", inTheReviewOfACommand},
	{"AwaitToolCall", "", readsOnly},
	{"SettleMachineCallResult", "a machine call's result", inTheStormOfMessages},
	{"CloseOutApprovalReviewerCall", "the result of a reviewer thread's call", inTheReviewOfACommand},
	{"SettleSubAgentCall", "the result of a sub-agent call from the rows it left", inTheWorkOfAChild},
	{"ResolveAttachment", "", readsOnly},
	{"ClaimMcpToolResult", "the claim of an MCP call's result", inTheCallOfAnMcpTool},
	{"CommitMcpToolResult", "an MCP call's result", inTheCallOfAnMcpTool},
	{"RelinquishMcpToolResult", "the release of an MCP call's claim", inTheCallOfAnMcpTool},
	{"CommitRuntimeTermination", "the end of a Session that failed for good", inTheEndOfASession},
	{"StoreThreadPrompt", "a thread's prompt", inTheStormOfMessages},
	{"AppendRuntimeNotification", "a notice and the commit of its input", inANoticeToTheModel},
	{"ReadDriveSettings", "", readsOnly},
	{"CheckRuntimeBindings", "", readsOnly},
	{"StoreSummary", "a thread's summary", inTheSummaryOfAThread},
	{"CommitCompaction", "the compaction of a thread's entries", inTheSummaryOfAThread},
	{"VoidSummary", "the void of a summary", inTheSummaryOfAThread},
	{"RecordModelRequestSpans", "the spans of a summary's model request", inTheSummaryOfAThread},
	{"ListLocalMcpTools", "", readsOnly},
	{"ReadMcpToolResult", "", readsOnly},
	{"SettleLostScript", "the results of a script lost with its link to the Script Host", inTheScriptsOfAThread},
	{"SettleScriptCompletion", "the end of a script that the Runtime watched", inTheScriptsOfAThread},
	{"ReadRunningScripts", "", readsOnly},
}

func agentControllerMethods() protoreflect.MethodDescriptors {
	return agentcontrollerv1.File_tetral_agent_controller_v1_agent_controller_proto.Services().ByName("AgentControllerService").Methods()
}

func stoppedIn(where string) []string {
	var methods []string
	for _, entry := range agentControllerCensus {
		if entry.stopped == where {
			methods = append(methods, entry.method)
		}
	}
	return methods
}

func TestEveryAgentControllerMethodIsCountedOnceWithWhatItWritesAndWhereTheLossOfItsCallerAroundTheWriteIsProven(t *testing.T) {
	t.Parallel()
	methods := agentControllerMethods()
	var served, counted []string
	for at := range methods.Len() {
		served = append(served, string(methods.Get(at).Name()))
	}
	stops := placesOfTheLosses
	for _, entry := range agentControllerCensus {
		counted = append(counted, entry.method)
		method := methods.ByName(protoreflect.Name(entry.method))
		if method == nil {
			continue
		}
		full := "/" + string(method.Parent().FullName()) + "/" + entry.method
		runtime := runtimeapi.MethodAuthorizer(auth.Identity{Role: roletoken.RoleRuntime}, full) == nil
		gateway := runtimeapi.MethodAuthorizer(auth.Identity{Role: roletoken.RoleGateway}, full) == nil
		switch {
		case runtime == gateway:
			t.Errorf("%s may be called by the Runtime %t and by the Gateway %t; want one caller", entry.method, runtime, gateway)
		case entry.writes == "" && entry.stopped != readsOnly:
			t.Errorf("%s writes nothing and is counted as %q; want %q", entry.method, entry.stopped, readsOnly)
		case entry.writes != "" && entry.stopped == readsOnly:
			t.Errorf("%s writes %s and is counted as reading only", entry.method, entry.writes)
		case entry.writes != "" && slices.Contains(stops, entry.stopped) && !runtime:
			t.Errorf("%s is stopped in %s, whose relay holds only the Runtime's calls; its caller is the Gateway", entry.method, entry.stopped)
		case entry.writes != "" && slices.Contains(placesOfTheGatewaysLosses, entry.stopped) && !gateway:
			t.Errorf("%s is stopped in %s, whose relay holds only the Gateway's calls; its caller is the Runtime", entry.method, entry.stopped)
		case entry.writes != "" && !slices.Contains(stops, entry.stopped) && !slices.Contains(placesOfTheGatewaysLosses, entry.stopped):
			t.Errorf("%s writes %s and is not stopped anywhere: %q", entry.method, entry.writes, entry.stopped)
		}
	}
	for method, row := range heldRows {
		described := methods.ByName(protoreflect.Name(method))
		if described == nil {
			t.Errorf("the row held by %s is read for a method the Agent Controller does not serve", method)
			continue
		}
		for _, key := range row.keys {
			if !hasPath(described.Input(), key) {
				t.Errorf("the row held by %s is read by %s, which its request %s does not have", method, key, described.Input().FullName())
			}
		}
	}
	slices.Sort(served)
	slices.Sort(counted)
	if !slices.Equal(served, counted) {
		t.Errorf("the census counts %v; the Agent Controller serves %v", counted, served)
	}
}
