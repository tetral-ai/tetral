package runtimeapistore

import (
	"reflect"
	"testing"

	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"

	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
)

const (
	openSandbox                 = `{"schema_version":1,"filesystem":{"rules":[{"path":"/","access":"read_write"}]},"network":{"mode":"direct"}}`
	capabilitiesOfAContainerCLI = `{"session_preparation":true,"drives":{"mount":false},"tool_execution":{"schema_version":1,
	"tools":["exec_command","edit","view_image"],"controls":["stdin","cancel"],"sandbox_policy_versions":[1],"network_modes":["direct"],"isolation":"container_permissive",
	"limits":{"metadata_json_bytes":65536,"tool_input_json_bytes":4194304,"execute_sse_json_bytes":4259840,"stdin_utf8_bytes":32768,
	"stdin_sse_json_bytes":262144,"default_message_json_bytes":65536,"helper_result_json_bytes":262144,"drive_sync_json_bytes":65536,
	"ordinary_tool_status_json_bytes":327680,"drive_sync_report_json_bytes":131072,"view_image_decoded_bytes":10485760,
	"media_tool_status_json_bytes":14680064}}}`
	sandboxOfTheProjectOnTheNetwork = `{"schema_version":1,"filesystem":{"rules":[{"path":"/","access":"read"},{"path":"/home/dev/project","access":"read_write"}]},"network":{"mode":"direct"}}`
	policyNotEnforced               = "error text:The tool call was not executed: The computer's CLI cannot enforce this call's sandbox policy."
)

func (h *heldThread) containerThatIsOnline() string {
	h.t.Helper()
	box := sessionfixture.SeedPersistentComputer(h.t, h.admin, "default", h.session, "box", "prepared")
	for _, statement := range []struct {
		query string
		args  []any
	}{
		{`UPDATE instances SET isolation = 'permissive' WHERE id = $1`, []any{box.InstanceID}},
		{`UPDATE computers SET isolation = 'permissive', networking = NULL WHERE id = $1`, []any{box.ComputerID}},
		{`UPDATE instance_connections SET capabilities = $2 WHERE id = $1`, []any{box.ConnectionID, capabilitiesOfAContainerCLI}},
	} {
		changed, err := h.admin.ExecContext(h.ctx, statement.query, statement.args...)
		if err != nil {
			h.t.Fatalf("make the box of %s a container: %v", h.session, err)
		}
		if rows, err := changed.RowsAffected(); err != nil || rows != 1 {
			h.t.Fatalf("%s changed %d rows: %v; want one", statement.query, rows, err)
		}
	}
	return box.ComputerID
}

func TestAContainerCLIIsSentACommandUnderTheOpenPolicyAndNoneUnderAReviewersOrAConfiningOne(t *testing.T) {
	t.Parallel()
	bench := newEngineBench(t)
	h := bench.threadOf("container_cli")
	box := h.containerThatIsOnline()
	h.startRun(h.say("build it"))

	review := h.review("review_1").opens().asks()
	read := review.declare(readOnlyCommand("toolu_read", "git status"))
	review.admitted(readOnlyCommandFor(read, box, "git status"))
	if sent := review.instructions(read); len(sent) != 1 || sent[0].State != "ended" || sent[0].Binding != "" {
		t.Fatalf("the reviewer's read-only command for a container has the instructions %+v; want one that ended under no binding", sent)
	}
	if settled, err := review.settles(read); err != nil || settled.GetSettled() == nil {
		t.Fatalf("the result of the reviewer's command: %v, %v", settled, err)
	}
	if results := review.rowsOf(read).Results; !reflect.DeepEqual(results, []string{policyNotEnforced}) {
		t.Fatalf("the reviewer's read-only command for a container has the results %q; want the one that its CLI cannot enforce the policy", results)
	}

	uses := h.askedWith(commandOn(box, "toolu_confined", "make test", "allow"), commandOn(box, "toolu_open", "make", "allow"))
	confined, open := uses[0], uses[1]
	h.admitted(&agentcontrollerv1.AdmitToolCallRequest{ToolUseEventId: confined, ComputerId: box, Tool: "exec_command",
		InputJson: `{"cmd":"make test","cwd":"/home/dev/project","on_wait_expiry":"detach"}`, SandboxPolicyJson: sandboxOfTheProjectOnTheNetwork})
	if sent := h.instructions(confined); len(sent) != 1 || sent[0].State != "ended" || sent[0].Binding != "" {
		t.Fatalf("the command under a policy that confines its files alone has, for a container, the instructions %+v; want one that ended under no binding", sent)
	}
	if settled, err := h.settles(confined); err != nil || settled.GetSettled() == nil {
		t.Fatalf("the result of the confined command: %v, %v", settled, err)
	}
	if results := h.rowsOf(confined).Results; !reflect.DeepEqual(results, []string{policyNotEnforced}) {
		t.Fatalf("the command under a policy that confines its files alone has, for a container, the results %q; want the one that its CLI cannot enforce the policy", results)
	}
	h.admitted(&agentcontrollerv1.AdmitToolCallRequest{ToolUseEventId: open, ComputerId: box, Tool: "exec_command",
		InputJson: `{"cmd":"make","cwd":"/home/dev/project","on_wait_expiry":"detach"}`, SandboxPolicyJson: openSandbox})
	if sent := h.instructions(open); len(sent) != 1 || sent[0].State != "ready" || sent[0].Binding == "" || h.instanceRequests() != 0 {
		t.Fatalf("the command under the open policy for a container has the instructions %+v and the Session %d instance requests; want one ready to be sent under the container's binding and no request", sent, h.instanceRequests())
	}
}
