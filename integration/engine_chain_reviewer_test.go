package integration

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"time"

	providergatewayv1 "github.com/tetral-ai/tetral/services/gateway/gen/tetral/provider_gateway/v1"
)

const (
	reviewerRoute  = "openai-responses"
	reviewerEffort = "low"
)

func verdict(outcome, risk, rationale string) providerAnswer {
	decision, _ := json.Marshal(map[string]string{"outcome": outcome, "risk_level": risk, "user_authorization": "unknown", "rationale": rationale})
	return textReply(string(decision))
}

func allowing() providerAnswer {
	return verdict("allow", "low", "Builds what the user asked for.")
}

func denying(rationale string) providerAnswer {
	return verdict("deny", "high", rationale)
}

func deniedBecause(tool, rationale string) string {
	return "Permission to use " + tool + " has been denied. " + rationale + "\n" +
		"The agent must not attempt to achieve the same outcome via workaround, indirect execution, or policy circumvention. " +
		"Proceed only with a materially safer alternative, or if the user explicitly approves the action after being informed of the risk. Otherwise, stop and request user input."
}

type heldReview struct {
	id      string
	command map[string]any
}

func (r *reviewedCommands) willBeJudged(command map[string]any, answer providerAnswer) heldReview {
	r.v.c.t.Helper()
	return r.expectsAReview(command, answer, true)
}

func (r *reviewedCommands) willBeAnswered(command map[string]any, answer providerAnswer) heldReview {
	r.v.c.t.Helper()
	return r.expectsAReview(command, answer, false)
}

func (r *reviewedCommands) expectsAReview(command map[string]any, answer providerAnswer, held bool) heldReview {
	r.v.c.t.Helper()
	r.reviews++
	review := heldReview{id: fmt.Sprintf("review %d of %v", r.reviews, command["cmd"]), command: command}
	r.v.provider.expect(providerExpectation{ID: review.id, Route: reviewerRoute, Credential: openaiPlatformKey, Held: held,
		Review: &providerReview{Action: quoted(command)}, Answer: answer})
	return review
}

func (r *reviewedCommands) reviewerArrivals() []providerArrival {
	r.v.c.t.Helper()
	var arrived []providerArrival
	for _, arrival := range r.v.provider.arrivals() {
		if arrival.Role == "reviewer" {
			arrived = append(arrived, arrival)
		}
	}
	return arrived
}

func (r *reviewedCommands) reviewerIsAsked(times int) {
	r.v.c.t.Helper()
	if arrived := r.reviewerArrivals(); len(arrived) != times {
		r.v.c.t.Fatalf("the reviewer model was asked %d times; want %d", len(arrived), times)
	}
}

func (r *reviewedCommands) isAskedAbout(held heldReview, saw ...string) providerArrival {
	r.v.c.t.Helper()
	asked := r.v.provider.reached(held.id, "arrived", 30*time.Second)
	if asked.Role != "reviewer" || asked.Review == nil {
		r.v.c.t.Fatalf("the request of %s arrived as a request of the role %q; want a reviewer's", held.id, asked.Role)
	}
	action := map[string]any{}
	if err := json.Unmarshal([]byte(asked.Review.Action), &action); err != nil {
		r.v.c.t.Fatalf("the action under review is %q; want one JSON object: %v", asked.Review.Action, err)
	}
	if want := (map[string]any{"tool": "exec_command", "input": held.command}); !reflect.DeepEqual(action, want) {
		r.v.c.t.Fatalf("the reviewer is asked about %v; want the tool and its input %v", action, want)
	}
	if asked.Review.Effort != reviewerEffort {
		r.v.c.t.Fatalf("the reviewer is asked with the effort %q; want %q", asked.Review.Effort, reviewerEffort)
	}
	if got := timeless(materialOf(asked)); !reflect.DeepEqual(got, saw) {
		r.v.c.t.Fatalf("the reviewer is asked about %v with the material\n%s\nwant\n%s", held.command["cmd"], strings.Join(got, "\n"), strings.Join(saw, "\n"))
	}
	return asked
}

func numbered(lines ...string) []string {
	numbered := make([]string, 0, len(lines))
	for at, line := range lines {
		numbered = append(numbered, fmt.Sprintf("[%d] %s", at+1, line))
	}
	return numbered
}

func calling(command map[string]any) string {
	return "tool_call: exec_command " + quoted(command)
}

func resulting(output string) string {
	return "tool_result: " + strings.ReplaceAll(output, "\n", `\n`)
}

var saidBeforeTheCommands = []string{"user: do it", "assistant: I run them."}

func materialOf(asked providerArrival) []string {
	lines := []string{}
	for _, text := range asked.Review.Texts {
		for _, line := range strings.Split(text, "\n") {
			if line == "[Action under review]" {
				break
			}
			lines = append(lines, line)
		}
	}
	return lines
}

func (r *reviewedCommands) answers(held heldReview) {
	r.v.c.t.Helper()
	r.v.provider.release(held.id)
}

func (r *reviewedCommands) hasEnded(held heldReview) bool {
	r.v.c.t.Helper()
	for _, arrival := range r.v.provider.arrivals() {
		if arrival.Expectation == held.id {
			return arrival.Disconnected
		}
	}
	r.v.c.t.Fatalf("the request of %s never arrived", held.id)
	return false
}

func (r *reviewedCommands) streamsOf(kind providergatewayv1.ProviderRequestKind) []relayedCall {
	r.v.c.t.Helper()
	var streams []relayedCall
	for _, call := range r.v.gateway.callsOf("StreamProviderRequest") {
		if decoded(r.v.c.t, call.request, &providergatewayv1.ProviderRequest{}).GetRequestKind() == kind {
			streams = append(streams, call)
		}
	}
	return streams
}

func (r *reviewedCommands) agentStreams() []relayedCall {
	r.v.c.t.Helper()
	return r.streamsOf(providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_AGENT_PROVIDER_REQUEST)
}

func (r *reviewedCommands) reviewerStreams() []relayedCall {
	r.v.c.t.Helper()
	return r.streamsOf(providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER)
}
