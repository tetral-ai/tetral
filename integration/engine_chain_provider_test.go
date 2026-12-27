package integration

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

const (
	providerPortOffset      = 48
	providerReplyPortOffset = 49
)

type providerReplyEvent struct {
	Type      string         `json:"type"`
	Text      string         `json:"text,omitempty"`
	Name      string         `json:"name,omitempty"`
	Arguments map[string]any `json:"arguments,omitempty"`
	Signature string         `json:"signature,omitempty"`
}

func (e providerReplyEvent) MarshalJSON() ([]byte, error) {
	if e.Type == "reasoning" && e.Signature != "" {
		return json.Marshal(map[string]any{"type": e.Type, "text": e.Text, "signature": e.Signature})
	}
	if e.Type != "tool_call" {
		return json.Marshal(map[string]any{"type": e.Type, "text": e.Text})
	}
	arguments := e.Arguments
	if arguments == nil {
		arguments = map[string]any{}
	}
	return json.Marshal(map[string]any{"type": e.Type, "name": e.Name, "arguments": arguments})
}

type providerCut struct {
	Kind        string `json:"kind"`
	AfterChunks int    `json:"after_chunks"`
}

type providerAnswer struct {
	Kind                string               `json:"kind"`
	Events              []providerReplyEvent `json:"events,omitempty"`
	Cut                 *providerCut         `json:"cut,omitempty"`
	PauseAfterToolCalls int                  `json:"pause_after_tool_calls,omitempty"`
	Status              int                  `json:"status,omitempty"`
	Message             string               `json:"message,omitempty"`
	Headers             map[string]string    `json:"headers,omitempty"`
	Location            string               `json:"location,omitempty"`
	Body                any                  `json:"body,omitempty"`
	Usage               *providerUsage       `json:"usage,omitempty"`
}

type providerUsage struct {
	InputTokens         int `json:"input_tokens"`
	OutputTokens        int `json:"output_tokens"`
	CachedInputTokens   int `json:"cached_input_tokens,omitempty"`
	CacheCreationTokens int `json:"cache_creation_input_tokens,omitempty"`
}

type providerExpectation struct {
	ID         string          `json:"id"`
	Route      string          `json:"route,omitempty"`
	Credential string          `json:"credential,omitempty"`
	Contains   string          `json:"contains,omitempty"`
	Model      string          `json:"model,omitempty"`
	Thread     string          `json:"thread,omitempty"`
	Listener   string          `json:"listener,omitempty"`
	Review     *providerReview `json:"review,omitempty"`
	Held       bool            `json:"held,omitempty"`
	HeldBody   bool            `json:"held_body,omitempty"`
	Decision   string          `json:"decision,omitempty"`
	Answer     providerAnswer  `json:"answer"`
}

type providerReview struct {
	Action   string `json:"action,omitempty"`
	Commands int    `json:"commands,omitempty"`
}

type arrivedReview struct {
	Action   string `json:"action"`
	Actions  int    `json:"actions"`
	Commands []struct {
		Cmd    string `json:"cmd"`
		Output string `json:"output"`
	} `json:"commands"`
	Effort string   `json:"effort"`
	Texts  []string `json:"texts"`
}

type providerArrival struct {
	Expectation  string            `json:"expectation"`
	Session      string            `json:"session"`
	Thread       string            `json:"thread"`
	Role         string            `json:"role"`
	Review       *arrivedReview    `json:"review"`
	Decision     string            `json:"decision"`
	Sequence     int               `json:"sequence"`
	At           int64             `json:"at"`
	Listener     string            `json:"listener"`
	URL          string            `json:"url"`
	Method       string            `json:"method"`
	Route        string            `json:"route"`
	Credential   string            `json:"credential"`
	Headers      map[string]string `json:"headers"`
	Body         string            `json:"body"`
	Reply        string            `json:"reply"`
	Disconnected bool              `json:"disconnected"`
	Finished     bool              `json:"finished"`
}

type askedModel struct {
	model   string
	system  []string
	history []string
	results map[string][]string
	tools   []string
}

func resultContent(content json.RawMessage) string {
	var parts []struct {
		Type   string `json:"type"`
		Text   string `json:"text"`
		Source struct {
			MediaType string `json:"media_type"`
			Data      string `json:"data"`
		} `json:"source"`
	}
	if json.Unmarshal(content, &parts) != nil {
		return string(content)
	}
	rendered := make([]string, len(parts))
	for i, part := range parts {
		if part.Type == "text" {
			text, _ := json.Marshal(part.Text)
			rendered[i] = string(text)
			continue
		}
		data, _ := base64.StdEncoding.DecodeString(part.Source.Data)
		rendered[i] = fmt.Sprintf("%s %s sha256:%x", part.Type, part.Source.MediaType, sha256.Sum256(data))
	}
	return strings.Join(rendered, " + ")
}

func (a providerArrival) asked(t *testing.T) askedModel {
	t.Helper()
	var body struct {
		Model  string `json:"model"`
		System []struct {
			Text string `json:"text"`
		} `json:"system"`
		Messages []struct {
			Role    string `json:"role"`
			Content []struct {
				Type      string          `json:"type"`
				Text      string          `json:"text"`
				Thinking  string          `json:"thinking"`
				ID        string          `json:"id"`
				Name      string          `json:"name"`
				Input     json.RawMessage `json:"input"`
				ToolUseID string          `json:"tool_use_id"`
				IsError   bool            `json:"is_error"`
				Content   json.RawMessage `json:"content"`
				Source    struct {
					MediaType string `json:"media_type"`
					Data      string `json:"data"`
				} `json:"source"`
			} `json:"content"`
		} `json:"messages"`
		Tools []struct {
			Name string `json:"name"`
		} `json:"tools"`
	}
	if err := json.Unmarshal([]byte(a.Body), &body); err != nil {
		t.Fatalf("the request of expectation %s is no JSON the Messages route takes: %v", a.Expectation, err)
	}
	asked := askedModel{model: body.Model, results: map[string][]string{}}
	for _, segment := range body.System {
		asked.system = append(asked.system, segment.Text)
	}
	for _, tool := range body.Tools {
		asked.tools = append(asked.tools, tool.Name)
	}
	called, calls := map[string]string{}, map[string]string{}
	for _, message := range body.Messages {
		for _, block := range message.Content {
			if block.Type == "tool_use" {
				called[block.ID], calls[block.ID] = block.Name, fmt.Sprintf("%s %s", block.Name, block.Input)
				asked.history = append(asked.history, fmt.Sprintf("%s: calls %s %s", message.Role, block.Name, block.Input))
				continue
			}
			if block.Type == "tool_result" {
				failed := ""
				if block.IsError {
					failed = " failed"
				}
				asked.history = append(asked.history, fmt.Sprintf("%s: result of %s%s %s", message.Role, called[block.ToolUseID], failed, resultContent(block.Content)))
				asked.results[calls[block.ToolUseID]] = append(asked.results[calls[block.ToolUseID]], strings.TrimSpace(failed+" "+resultContent(block.Content)))
				continue
			}
			if block.Type == "text" {
				asked.history = append(asked.history, message.Role+": "+block.Text)
				continue
			}
			if block.Type == "thinking" {
				asked.history = append(asked.history, message.Role+": thought "+block.Thinking)
				continue
			}
			data, err := base64.StdEncoding.DecodeString(block.Source.Data)
			if err != nil {
				t.Fatalf("the %s of the request of expectation %s carries no base64 data: %v", block.Type, a.Expectation, err)
			}
			asked.history = append(asked.history, fmt.Sprintf("%s: %s %s sha256:%x", message.Role, block.Type, block.Source.MediaType, sha256.Sum256(data)))
		}
	}
	return asked
}

type providerState struct {
	Arrivals   []providerArrival `json:"arrivals"`
	Unmet      []string          `json:"unmet"`
	Violations []string          `json:"violations"`
}

type fakeProvider struct {
	c   *engineChain
	url string
}

func textReply(text string) providerAnswer {
	return providerAnswer{Kind: "reply", Events: []providerReplyEvent{{Type: "text", Text: text}}}
}

var filesOfTheRun = sync.OnceValues(func() (string, error) {
	return os.MkdirTemp("", "tetral-chain-")
})

func removeTheFilesOfTheRun() {
	if dir, err := filesOfTheRun(); err == nil {
		_ = os.RemoveAll(dir)
	}
}

var gatewayTestBundle = sync.OnceValues(func() (string, error) {
	dir, err := filesOfTheRun()
	if err != nil {
		return "", err
	}
	bundle := filepath.Join(dir, "gateway.js")
	build := exec.Command("bun", filepath.Join("fakeprovider", "gateway", "build.ts"), bundle) //nolint:gosec
	if output, err := build.CombinedOutput(); err != nil {
		return "", fmt.Errorf("the Gateway test bundle: %w\n%s", err, output)
	}
	return bundle, nil
})

func (c *engineChain) withFakeProvider() *fakeProvider {
	c.t.Helper()
	bun, err := exec.LookPath("bun")
	if err != nil {
		c.t.Fatalf("the fake provider needs bun: %v", err)
	}
	source, err := filepath.Abs("fakeprovider")
	if err != nil {
		c.t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(source, "node_modules", "emulate")); err != nil {
		c.t.Fatalf("the fake provider's packages are not installed (bun install --frozen-lockfile in integration/fakeprovider): %v", err)
	}
	private := filepath.Join(c.t.TempDir(), "bin")
	if err := os.Mkdir(private, 0o700); err != nil {
		c.t.Fatal(err)
	}
	for _, program := range []string{"tetral-server", "tetral-entry", "tetral-agent-controller", "tetral-agent-runtime", "tetral-script-host", "codex-code-mode-host"} {
		if err := os.Link(filepath.Join(c.bin, program), filepath.Join(private, program)); err != nil {
			data, readErr := os.ReadFile(filepath.Join(c.bin, program)) //nolint:gosec
			if readErr != nil {
				c.t.Fatal(readErr)
			}
			if err := os.WriteFile(filepath.Join(private, program), data, 0o700); err != nil { //nolint:gosec
				c.t.Fatal(err)
			}
		}
	}
	bundle, err := gatewayTestBundle()
	if err != nil {
		c.t.Fatal(err)
	}
	if err := os.Link(bundle, filepath.Join(private, "gateway.js")); err != nil {
		c.t.Fatalf("the Gateway test bundle: %v", err)
	}
	address := "http://" + net.JoinHostPort("127.0.0.1", strconv.Itoa(c.portBase+providerPortOffset))
	if err := os.WriteFile(filepath.Join(private, "provider-address"), []byte(address+"\n"), 0o600); err != nil {
		c.t.Fatal(err)
	}
	cmd := exec.Command(bun, filepath.Join(source, "src", "command.ts"), strconv.Itoa(c.portBase+providerPortOffset), strconv.Itoa(c.portBase+providerReplyPortOffset)) //nolint:gosec
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME")}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		c.t.Fatal(err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		c.t.Fatal(err)
	}
	ready := make(chan string, 1)
	go func() {
		line, _ := bufio.NewReader(stdout).ReadString('\n')
		ready <- strings.TrimSpace(line)
		_, _ = io.Copy(io.Discard, stdout)
	}()
	p := &fakeProvider{c: c, url: address}
	c.t.Cleanup(func() {
		state, stateErr := p.state()
		_ = cmd.Process.Signal(syscall.SIGTERM)
		done := make(chan struct{})
		go func() { _ = cmd.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			_ = cmd.Process.Kill()
			<-done
		}
		if stateErr != nil {
			c.t.Errorf("the fake provider's state: %v\n%s", stateErr, stderr.String())
			return
		}
		if len(state.Violations) != 0 || len(state.Unmet) != 0 {
			c.t.Errorf("the fake provider ended with violations %v and expectations no request met %v", state.Violations, state.Unmet)
		}
	})
	ended := func() string {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return stderr.String()
	}
	select {
	case line := <-ready:
		if line != "ready "+address {
			c.t.Fatalf("the fake provider printed %q; want its ready line for %s\n%s", line, address, ended())
		}
	case <-time.After(30 * time.Second):
		c.t.Fatalf("the fake provider is not ready within 30s\n%s", ended())
	}
	c.bin = private
	return p
}

// The test Gateway reads the addresses when it starts.
func (p *fakeProvider) receivers(origins map[string]string) {
	p.c.t.Helper()
	names := make([]string, 0, len(origins))
	for name := range origins {
		names = append(names, name)
	}
	var listeners map[string]string
	if status, body := p.control(http.MethodPost, "/receivers", map[string]any{"names": names}, &listeners); status != http.StatusOK {
		p.c.t.Fatalf("open the receivers %v: %d %s", names, status, body)
	}
	addresses := map[string]string{}
	for name, origin := range origins {
		addresses[origin] = listeners[name]
	}
	data, err := json.Marshal(addresses)
	if err != nil {
		p.c.t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(p.c.bin, "provider-addresses"), data, 0o600); err != nil {
		p.c.t.Fatal(err)
	}
}

func (c *engineChain) withModel() *fakeProvider {
	c.t.Helper()
	p := c.withFakeProvider()
	c.addProviderKey("anthropic", "pfk_anthropic", anthropicPlatformKey)
	c.addProviderKey("openai", "pfk_openai", openaiPlatformKey)
	return p
}

func (p *fakeProvider) answers(id, message, reply string) {
	p.c.t.Helper()
	p.expect(providerExpectation{ID: id, Contains: message, Answer: textReply(reply)})
}

func (p *fakeProvider) holds(id, message, reply string) {
	p.c.t.Helper()
	p.expect(providerExpectation{ID: id, Contains: message, Held: true, Answer: textReply(reply)})
}

func (p *fakeProvider) control(method, path string, body, into any) (int, string) {
	p.c.t.Helper()
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			p.c.t.Fatal(err)
		}
		reader = bytes.NewReader(data)
	}
	request, err := http.NewRequest(method, p.url+"/_control"+path, reader)
	if err != nil {
		p.c.t.Fatal(err)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		p.c.t.Fatalf("the fake provider's control route %s: %v", path, err)
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		p.c.t.Fatal(err)
	}
	if response.StatusCode == http.StatusOK && into != nil {
		if err := json.Unmarshal(data, into); err != nil {
			p.c.t.Fatalf("the fake provider's answer on %s: %v: %s", path, err, data)
		}
	}
	return response.StatusCode, string(data)
}

func (p *fakeProvider) state() (providerState, error) {
	return p.stateAt("/_control/state")
}

func (p *fakeProvider) stateWithoutBodies() (providerState, error) {
	return p.stateAt("/_control/state?without=bodies")
}

func (p *fakeProvider) counts() (arrived, violations int, err error) {
	response, err := http.Get(p.url + "/_control/state?only=count")
	if err != nil {
		return 0, 0, err
	}
	defer func() { _ = response.Body.Close() }()
	var count struct {
		Arrived    int `json:"arrived"`
		Violations int `json:"violations"`
	}
	err = json.NewDecoder(response.Body).Decode(&count)
	return count.Arrived, count.Violations, err
}

func (p *fakeProvider) stateAt(path string) (providerState, error) {
	response, err := http.Get(p.url + path)
	if err != nil {
		return providerState{}, err
	}
	defer func() { _ = response.Body.Close() }()
	var state providerState
	return state, json.NewDecoder(response.Body).Decode(&state)
}

func (p *fakeProvider) expect(expectation providerExpectation) {
	p.c.t.Helper()
	if status, body := p.control(http.MethodPost, "/expectations", expectation, nil); status != http.StatusOK {
		p.c.t.Fatalf("the fake provider refused expectation %s: %d %s", expectation.ID, status, body)
	}
}

func (p *fakeProvider) cut(id string) {
	p.c.t.Helper()
	if status, body := p.control(http.MethodPost, "/expectations/"+url.PathEscape(id)+"/cut", nil, nil); status != http.StatusOK {
		p.c.t.Fatalf("cut the reply of expectation %s: %d %s", id, status, body)
	}
}

func (p *fakeProvider) release(id string) {
	p.c.t.Helper()
	if status, body := p.control(http.MethodPost, "/expectations/"+url.PathEscape(id)+"/release", nil, nil); status != http.StatusOK {
		p.c.t.Fatalf("the fake provider refused the release of %s: %d %s", id, status, body)
	}
}

func (p *fakeProvider) reached(id, reached string, within time.Duration) providerArrival {
	p.c.t.Helper()
	var arrival providerArrival
	query := url.Values{"reached": {reached}, "within_ms": {strconv.FormatInt(within.Milliseconds(), 10)}}
	if status, body := p.control(http.MethodGet, "/expectations/"+url.PathEscape(id)+"/arrival?"+query.Encode(), nil, &arrival); status != http.StatusOK {
		p.c.t.Fatalf("the request of expectation %s has not %s within %s: %d %s", id, reached, within, status, body)
	}
	return arrival
}

func (p *fakeProvider) arrivals() []providerArrival {
	p.c.t.Helper()
	state, err := p.state()
	if err != nil {
		p.c.t.Fatal(err)
	}
	return state.Arrivals
}

func (c *engineChain) addProviderKey(provider, keyID, secret string) {
	c.t.Helper()
	output := c.runWith(strings.NewReader(secret+"\n"), "provider-key", "add", provider, "--key-id", keyID)
	if strings.TrimSpace(output) != fmt.Sprintf("provider key %s stored", keyID) {
		c.t.Fatalf("provider-key add printed %q", strings.ReplaceAll(output, secret, "<secret>"))
	}
}
