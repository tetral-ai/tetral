package integration

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"os/exec"
	"sync"
	"testing"
	"time"
)

// These children are the actual Gateway/SDK and RuntimePodApp factories. Their
// named controls only pause external provider input or an existing refresh
// boundary; no business ACK, declaration, settlement or delivery is synthesized.
type contentGatewayChild struct {
	controlMu sync.Mutex
	command   *exec.Cmd
	input     io.WriteCloser
	lines     chan []byte
	joined    chan error
	output    lockedBuffer
	address   string
	stopped   bool
}

func startContentGatewayChildContext(ctx context.Context, t *testing.T, options map[string]any) *contentGatewayChild {
	t.Helper()
	command := exec.CommandContext(ctx, "bun", "packages/provider-gateway/test/fixtures/content-lifecycle-gateway.ts") //nolint:gosec // Repository-owned fixture.
	command.Dir = "../services/gateway"
	child := &contentGatewayChild{command: command, lines: make(chan []byte, 32), joined: make(chan error, 1)}
	var err error
	child.input, err = command.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := command.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	command.Stderr = &child.output
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	go func() {
		scanner := bufio.NewScanner(stdout)
		scanner.Buffer(make([]byte, 4096), 1024*1024)
		for scanner.Scan() {
			child.lines <- append([]byte(nil), scanner.Bytes()...)
		}
		close(child.lines)
	}()
	go func() { child.joined <- command.Wait() }()
	t.Cleanup(func() {
		if !child.stopped {
			child.stop(t)
		}
	})
	ready := child.control(t, map[string]any{"kind": "start", "options": options}, "ready")
	if err := json.Unmarshal(ready["address"], &child.address); err != nil || child.address == "" {
		t.Fatal("Gateway ready has no RPC address")
	}
	return child
}

func (c *contentGatewayChild) control(t *testing.T, request map[string]any, expected string) map[string]json.RawMessage {
	t.Helper()
	c.controlMu.Lock()
	defer c.controlMu.Unlock()
	encoded, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.input.Write(append(encoded, '\n')); err != nil {
		t.Fatal(err)
	}
	select {
	case raw, ok := <-c.lines:
		if !ok {
			t.Fatalf("Gateway child exited before %s: %s", expected, c.output.String())
		}
		var response map[string]json.RawMessage
		if err := json.Unmarshal(raw, &response); err != nil {
			t.Fatal("Gateway child control is malformed")
		}
		var kind string
		if err := json.Unmarshal(response["kind"], &kind); err != nil || kind != expected {
			t.Fatalf("Gateway control kind = %q; want %s", kind, expected)
		}
		return response
	case <-time.After(20 * time.Second):
		t.Fatalf("Gateway child control %s did not finish: %s", expected, c.output.String())
	}
	return nil
}

func (c *contentGatewayChild) stop(t *testing.T) {
	t.Helper()
	if c.stopped {
		return
	}
	c.stopped = true
	deadline := time.Now().Add(10 * time.Second)
	// Preserve safe admission diagnostics even when the test exits before its
	// first ToolUse. This observation does not replace any lifecycle assertion.
	if _, err := c.input.Write([]byte("{\"kind\":\"observe\"}\n")); err == nil {
		select {
		case raw, ok := <-c.lines:
			if ok {
				var response map[string]json.RawMessage
				if json.Unmarshal(raw, &response) == nil {
					for _, field := range []string{"providerCalls", "admissionFailures", "activeProviderSources", "joinedSources"} {
						if value, exists := response[field]; exists {
							t.Logf("Gateway child evidence %s: %s", field, value)
						}
					}
				}
			}
		case <-time.After(2 * time.Second):
			t.Log("Gateway child admission observation unavailable before shutdown")
		}
	}
	// Closing the control input runs the fixture's real shutdown path even if
	// the test failed while an external provider gate remained held.
	_ = c.input.Close()
	select {
	case err := <-c.joined:
		if err != nil {
			t.Errorf("Gateway child shutdown: %v: %s", err, c.output.String())
		}
	case <-time.After(time.Until(deadline)):
		_ = c.command.Process.Kill()
		<-c.joined
		t.Error("Gateway child failed to join its owners")
	}
}
