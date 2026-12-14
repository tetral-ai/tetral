package integration

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/launcher"
	"github.com/tetral-ai/tetral/internal/roletoken"
)

func (c *engineChain) stopsTheLaunchersGateway() {
	c.t.Helper()
	pid := c.pid("gateway")
	gone := append([]int{pid}, childrenOf(pid)...)
	c.loses("gateway")
	if err := syscall.Kill(pid, syscall.SIGTERM); err != nil {
		c.t.Fatalf("stop the gateway: %v", err)
	}
	c.eventually("the gateway and the processes it started end", time.Minute, func() (bool, string) {
		for _, each := range gone {
			if anyThreadRuns(each) {
				return false, fmt.Sprint(each)
			}
		}
		return true, ""
	})
}

func (c *engineChain) launchGatewayBehind(controller *relay) *runtimeProcess {
	c.t.Helper()
	home := launcher.Home{Dir: c.home}
	stored, err := home.ReadSettings()
	if err != nil {
		c.t.Fatal(err)
	}
	secrets, err := home.ReadSecrets()
	if err != nil {
		c.t.Fatal(err)
	}
	token, err := roletoken.Sign(secrets.RolePrivateKey, roletoken.RoleGateway)
	if err != nil {
		c.t.Fatal(err)
	}
	bun, err := exec.LookPath("bun")
	if err != nil {
		c.t.Fatal(err)
	}
	name := "gateway-12"
	log, err := os.OpenFile(filepath.Join(c.home, "logs", name+".log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600) //nolint:gosec
	if err != nil {
		c.t.Fatal(err)
	}
	cmd := exec.Command(bun, filepath.Join(c.bin, "gateway.js")) //nolint:gosec
	cmd.Env = append([]string{
		"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME"), "TETRAL_DEPLOYMENT_ENVIRONMENT=local", "TETRAL_SERVICE_VERSION=dev",
		"TETRAL_DATABASE_URL=" + stored.DatabaseURL, roletoken.EnvPublicKey + "=" + secrets.RolePublicKey, roletoken.EnvToken + "=" + token,
		"TETRAL_BLOB_DIRECTORY=" + filepath.Join(c.home, "objects"),
		"TETRAL_GATEWAY_HTTP_ADDR=" + c.address(13), "TETRAL_PROVIDER_GATEWAY_GRPC_ADDR=" + c.address(12), "TETRAL_MCP_CONNECTOR_GRPC_ADDR=" + c.address(14),
		"TETRAL_AGENT_CONTROLLER_GRPC_ADDR=" + controller.address,
		"TETRAL_RUNTIME_BINDING_TOKEN_HMAC_KEY=" + secrets.BindingTokenKey, "ENGINE_VAULT_KEY=" + secrets.VaultKey,
	}, c.env...)
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Start(); err != nil {
		c.t.Fatal(err)
	}
	c.faults.started(name, cmd.Process.Pid)
	p := &runtimeProcess{c: c, cmd: cmd, id: "gateway", name: name, grpc: c.address(14), http: c.address(13), ended: make(chan struct{})}
	go func() {
		p.failed = cmd.Wait() != nil
		close(p.ended)
	}()
	c.t.Cleanup(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-p.ended:
		case <-time.After(30 * time.Second):
			_ = cmd.Process.Kill()
			<-p.ended
		}
		_ = log.Close()
	})
	p.awaitReady()
	return p
}

func TestALossOfTheGatewayHeldAtEachWriteOfARemoteMCPCallStopsOnItsSideOfTheWriteAndTheNextGatewayServesTheSession(t *testing.T) {
	t.Parallel()
	eachHeldLoss(t, inTheCallOfAnMcpTool, func(t *testing.T, book *targetedLossBook, target *targetedLoss) {
		v := newConversation(t)
		c := v.c
		controller := newRelay(t, c.address(10))
		c.stopsTheLaunchersGateway()
		gateway := c.launchGatewayBehind(controller)
		mcp, session := v.remoteMcpSession("with a lost gateway", []any{mcpToolset(remoteMcpGitHub, "always_allow")}, remoteMcpGitHub)
		mcp.setTools(remoteMcpGitHub, "", []mcpTool{
			{Name: "get_issue", Description: "Reads an issue.", InputSchema: map[string]any{"type": "object"}},
			{Name: "list_issues", Description: "Lists the issues.", InputSchema: map[string]any{"type": "object"}},
		})
		mcp.script(remoteMcpGitHub, mcpResult{ID: "again", Tool: "list_issues", Answer: mcpTextResult("Issue two.")})
		v.answers(session, "first of the call")

		relinquished := target.method == "RelinquishMcpToolResult"
		drained := target.signal == syscall.SIGTERM
		sent, result := []string{}, "agent.mcp_tool_result error The tool did not answer: the call may have run; check effects before retrying."
		input := "{}"
		switch {
		case relinquished:
			input = `{pad: "a".repeat(65530)}`
			if drained {
				result = "agent.mcp_tool_result error Invalid input: arguments is larger than the limit of 65536 bytes."
			}
		case target.method == "CommitMcpToolResult":
			mcp.script(remoteMcpGitHub, mcpResult{ID: "lost", Tool: "get_issue", Answer: mcpTextResult("Issue one.")})
			sent = []string{"get_issue map[]"}
			if target.point == beforeItsAnswer || drained {
				result = "agent.mcp_tool_result ok Issue one."
			}
		}
		code := scriptAttempts + `await attempt("lost", () => tools.github.get_issue(` + input + `));
text(said.join("\n"));`
		v.provider.expect(providerExpectation{ID: "runs", Contains: "read it", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{scriptOf(code)}}})
		v.provider.expect(providerExpectation{ID: "answers", Contains: "Output:", Answer: textReply("Read.")})
		l := c.targetedLosses(controller, book, func(id string) bool { return id == session })
		held := l.only(target.method, target.point, target.signal)
		c.losesAt(l, held, func() { c.sendMessage(v.key, session, "read it") }, func() *runtimeProcess { return gateway }, false)
		c.launchGatewayBehind(controller)
		v.provider.reached("answers", "finished", 60*time.Second)
		c.awaitRest(v.key, session)
		if got := mcp.received(remoteMcpGitHub); !reflect.DeepEqual(got, sent) {
			t.Fatalf("the server received the calls %q around the loss at %s; want %q", got, target, sent)
		}
		if got := c.mcpResults(v.key, session); !reflect.DeepEqual(got, []string{result}) {
			t.Fatalf("the call lost at %s holds the results %q; want %q", target, got, []string{result})
		}

		again := scriptAttempts + `await attempt("again", () => tools.github.list_issues({}));
text(said.join("\n"));`
		v.provider.expect(providerExpectation{ID: "runs again", Contains: "list them", Answer: providerAnswer{Kind: "reply", Events: []providerReplyEvent{scriptOf(again)}}})
		v.provider.expect(providerExpectation{ID: "answers again", Contains: "Issue two.", Answer: textReply("Listed.")})
		c.sendMessage(v.key, session, "list them")
		v.provider.reached("answers again", "finished", 60*time.Second)
		c.awaitRest(v.key, session)
		if got, want := mcp.received(remoteMcpGitHub), append(sent, "list_issues map[]"); !reflect.DeepEqual(got, want) {
			t.Fatalf("the server received the calls %q after the loss at %s; want %q, the next Gateway sending the next call once", got, target, want)
		}
		if got, want := c.mcpResults(v.key, session), []string{result, "agent.mcp_tool_result ok Issue two."}; !reflect.DeepEqual(got, want) {
			t.Fatalf("the calls of the Session hold the results %q; want %q", got, want)
		}
		c.errorsAre(v.key, session)
	})
}

func (c *engineChain) mcpResults(key, session string) []string {
	c.t.Helper()
	var results []string
	for _, line := range transcript(c.sessionEvents(key, session)) {
		if strings.HasPrefix(line, "agent.mcp_tool_result") {
			results = append(results, line)
		}
	}
	return results
}
