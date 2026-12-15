package integration

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os/exec"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	gatewayv1 "github.com/tetral-ai/tetral/services/gateway/gen/tetral/provider_gateway/v1"
)

type scriptedGateway struct {
	t       *testing.T
	stdin   io.WriteCloser
	mu      sync.Mutex
	lines   []map[string]any
	changed chan struct{}
}

func startScriptedGateway(t *testing.T) (*scriptedGateway, string) {
	t.Helper()
	command := exec.Command("bun", "packages/provider-gateway/test/fixtures/scripted-stream-gateway.ts")
	command.Dir = "../services/gateway"
	stdin, err := command.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := command.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr strings.Builder
	command.Stderr = &stderr
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	gateway := &scriptedGateway{t: t, stdin: stdin, changed: make(chan struct{}, 1)}
	read := make(chan struct{})
	go func() {
		defer close(read)
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			var line map[string]any
			if err := json.Unmarshal(scanner.Bytes(), &line); err != nil {
				continue
			}
			gateway.mu.Lock()
			gateway.lines = append(gateway.lines, line)
			gateway.mu.Unlock()
			select {
			case gateway.changed <- struct{}{}:
			default:
			}
		}
	}()
	t.Cleanup(func() {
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
		if t.Failed() {
			t.Logf("scripted Gateway stderr:\n%s", stderr.String())
		}
	})
	listening := gateway.await("listening", func(line map[string]any) bool { return line["kind"] == "listening" })
	return gateway, fmt.Sprintf("127.0.0.1:%v", listening["port"])
}

func matching(lines []map[string]any, match func(map[string]any) bool) []map[string]any {
	var found []map[string]any
	for _, line := range lines {
		if match(line) {
			found = append(found, line)
		}
	}
	return found
}

func (g *scriptedGateway) seen(match func(map[string]any) bool) []map[string]any {
	g.mu.Lock()
	defer g.mu.Unlock()
	return matching(g.lines, match)
}

func (g *scriptedGateway) awaitCount(what string, count int, match func(map[string]any) bool) []map[string]any {
	g.t.Helper()
	limit := time.After(time.Minute)
	for {
		if found := g.seen(match); len(found) >= count {
			return found
		}
		select {
		case <-g.changed:
		case <-limit:
			g.t.Fatalf("the scripted Gateway printed no %s within a minute", what)
			return nil
		}
	}
}

func (g *scriptedGateway) await(what string, match func(map[string]any) bool) map[string]any {
	g.t.Helper()
	return g.awaitCount(what, 1, match)[0]
}

func (g *scriptedGateway) script(requestID string, script map[string]any) {
	g.t.Helper()
	script["kind"], script["request_id"] = "script", requestID
	line, err := json.Marshal(script)
	if err != nil {
		g.t.Fatal(err)
	}
	if _, err := g.stdin.Write(append(line, '\n')); err != nil {
		g.t.Fatalf("send a script to the scripted Gateway: %v", err)
	}
	g.await("script acknowledgement", func(line map[string]any) bool {
		return line["kind"] == "scripted" && line["request_id"] == requestID
	})
}

func (g *scriptedGateway) writes(requestID string, count int) []string {
	g.t.Helper()
	var outcomes []string
	for _, line := range g.awaitCount("writes of "+requestID, count, func(line map[string]any) bool {
		return line["kind"] == "write" && line["request_id"] == requestID
	}) {
		outcomes = append(outcomes, fmt.Sprintf("%v:%v", line["sequence"], line["outcome"]))
	}
	return outcomes
}

func textEventSize(sequence uint32, textBytes int) float64 {
	return float64(proto.Size(&gatewayv1.ProviderStreamEvent{
		Type:          gatewayv1.ProviderStreamEventType_PROVIDER_STREAM_EVENT_TYPE_TEXT_COMPLETE,
		FrameSequence: sequence,
		Payload: &gatewayv1.ProviderStreamEvent_TextComplete{TextComplete: &gatewayv1.ProviderTextCompletePayload{
			ProviderPartId: fmt.Sprintf("part-%d", sequence),
			EventId:        fmt.Sprintf("event-%d", sequence),
			Text:           strings.Repeat("x", textBytes),
		}},
	}))
}

func TestTransportProbeGatewayClientStreamsFromTheGatewaysOwnServer(t *testing.T) {
	besideOtherTests(t)
	probe := startTransportProbe(t)
	gateway, address := startScriptedGateway(t)
	probe.do(map[string]any{"id": "gateway", "step": "gateway", "address": address})
	view := func(answer map[string]any) map[string]any {
		return map[string]any{"events": answer["events"], "end": answer["end"]}
	}

	gateway.script("request-ordered", map[string]any{"events": 5, "text_bytes": 16, "then": "end"})
	ordered := view(probe.do(map[string]any{"id": "ordered", "step": "stream", "scope": "ordered"}))
	events := []any{}
	for sequence := uint32(1); sequence <= 5; sequence++ {
		events = append(events, []any{float64(sequence), textEventSize(sequence, 16)})
	}
	want := map[string]any{"events": events, "end": "clean"}
	if !reflect.DeepEqual(ordered, want) {
		t.Fatalf("a scripted stream of five events reached the probe as %v; want %v", ordered, want)
	}
	if got, want := gateway.writes("request-ordered", 5), []string{"1:success", "2:success", "3:success", "4:success", "5:success"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the handler's writes of the ordered stream were %v; want %v", got, want)
	}

	gateway.script("request-stopped", map[string]any{"events": 1, "text_bytes": 16, "then": "hold"})
	stopped := view(probe.do(map[string]any{"id": "stopped", "step": "stream", "scope": "stopped", "take": 1}))
	if want := map[string]any{"events": []any{[]any{float64(1), textEventSize(1, 16)}}, "end": "stopped"}; !reflect.DeepEqual(stopped, want) {
		t.Fatalf("a consumer that stops after one event saw %v; want %v", stopped, want)
	}
	aborted := gateway.await("the handler's cancellation", func(line map[string]any) bool {
		return line["kind"] == "aborted" && line["request_id"] == "request-stopped"
	})
	if want := map[string]any{"kind": "aborted", "request_id": "request-stopped", "while": "holding"}; !reflect.DeepEqual(aborted, want) {
		t.Fatalf("the handler of the stopped stream printed %v; want %v", aborted, want)
	}

	const eightMiB = 8 << 20
	large := []string{"large-1", "large-2", "large-3", "large-4"}
	for _, id := range large {
		gateway.script("request-"+id, map[string]any{"events": 1, "text_bytes": eightMiB, "then": "end", "group": "large", "group_size": len(large)})
	}
	for _, id := range large {
		probe.send(map[string]any{"id": id, "step": "stream", "scope": id})
	}
	got := map[string]any{}
	for _, id := range large {
		got[id] = view(probe.await(id, 2*time.Minute))
	}
	wantLarge := map[string]any{}
	for _, id := range large {
		wantLarge[id] = map[string]any{"events": []any{[]any{float64(1), textEventSize(1, eightMiB)}}, "end": "clean"}
	}
	if !reflect.DeepEqual(got, wantLarge) {
		t.Fatalf("four multiplexed 8 MiB responses reached the probe as %v; want %v", got, wantLarge)
	}
	for _, id := range large {
		if got, want := gateway.writes("request-"+id, 1), []string{"1:success"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("the handler's write of %s was %v; want %v", id, got, want)
		}
	}
	order := gateway.seen(func(line map[string]any) bool {
		id, _ := line["request_id"].(string)
		return strings.HasPrefix(id, "request-large-") && (line["kind"] == "started" || line["kind"] == "write")
	})
	for index, line := range order {
		if wantKind := map[bool]string{true: "started", false: "write"}[index < len(large)]; line["kind"] != wantKind {
			t.Fatalf("the handlers printed %v; want the four streams started before the first write", order)
		}
	}
}
