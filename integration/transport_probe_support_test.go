package integration

import (
	"bufio"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"
)

const transportProbeEnvironment = "TETRAL_TEST_TRANSPORT_PROBE"

type transportProbe struct {
	t       *testing.T
	stdin   io.WriteCloser
	mu      sync.Mutex
	answers map[string]chan map[string]any
}

func startTransportProbe(t *testing.T) *transportProbe {
	t.Helper()
	program := os.Getenv(transportProbeEnvironment)
	if program == "" {
		t.Skip("requires the runner-built transport probe")
	}
	command := exec.Command(program)
	stdin, err := command.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := command.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	command.Stderr = io.Discard
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	probe := &transportProbe{t: t, stdin: stdin, answers: map[string]chan map[string]any{}}
	read := make(chan struct{})
	go func() {
		defer close(read)
		scanner := bufio.NewScanner(stdout)
		scanner.Buffer(make([]byte, 0, 1<<16), 1<<24)
		for scanner.Scan() {
			var answer map[string]any
			if err := json.Unmarshal(scanner.Bytes(), &answer); err != nil {
				continue
			}
			id, _ := answer["id"].(string)
			probe.channel(id) <- answer
		}
	}()
	t.Cleanup(func() {
		_, _ = io.WriteString(stdin, `{"id":"exit","step":"exit"}`+"\n")
		_ = stdin.Close()
		ended := make(chan error, 1)
		go func() { ended <- command.Wait() }()
		select {
		case <-ended:
		case <-time.After(30 * time.Second):
			_ = command.Process.Kill()
			<-ended
		}
		<-read
	})
	return probe
}

func (p *transportProbe) channel(id string) chan map[string]any {
	p.mu.Lock()
	defer p.mu.Unlock()
	answers, ok := p.answers[id]
	if !ok {
		answers = make(chan map[string]any, 1)
		p.answers[id] = answers
	}
	return answers
}

func (p *transportProbe) send(step map[string]any) {
	p.t.Helper()
	line, err := json.Marshal(step)
	if err != nil {
		p.t.Fatal(err)
	}
	if _, err := p.stdin.Write(append(line, '\n')); err != nil {
		p.t.Fatalf("send step %v to the probe: %v", step, err)
	}
}

func (p *transportProbe) await(id string, limit time.Duration) map[string]any {
	p.t.Helper()
	select {
	case answer := <-p.channel(id):
		return answer
	case <-time.After(limit):
		p.t.Fatalf("the probe did not answer step %q within %s", id, limit)
		return nil
	}
}

func (p *transportProbe) do(step map[string]any) map[string]any {
	p.t.Helper()
	p.send(step)
	id, _ := step["id"].(string)
	return p.await(id, time.Minute)
}
