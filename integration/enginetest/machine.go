package enginetest

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"sync"

	"github.com/tetral-ai/tetral/internal/protocol"
)

// The CLI-direction cases of the case file.
const (
	CaseReady          = "the_cli_sends_ready_on_a_new_connection"
	CaseHeartbeat      = "the_cli_answers_each_heartbeat"
	CasePrepared       = "the_cli_reports_a_preparation_it_completed"
	CasePrepareFailed  = "the_cli_reports_a_preparation_that_failed"
	CaseClosed         = "the_cli_reports_a_close"
	CaseApplied        = "the_cli_reports_a_drive_set_it_applied"
	CaseEnded          = "the_cli_reports_a_command_that_ended"
	CaseRanThenEnded   = "the_cli_reports_a_command_that_runs_then_ends"
	CaseEdited         = "the_cli_reports_an_edit_it_made"
	CaseViewed         = "the_cli_reports_an_image_it_viewed"
	CaseTookInput      = "the_cli_answers_input_to_a_running_command_then_reports_its_end"
	CaseOutputRead     = "the_cli_answers_a_read_of_a_running_commands_output_then_reports_its_end"
	CaseTookInPart     = "the_cli_answers_a_write_its_command_took_in_part_then_reports_its_end"
	CaseCancelled      = "the_cli_answers_a_cancel_of_a_running_command_then_reports_its_end"
	CaseCancelledEarly = "the_cli_answers_a_cancel_of_a_command_that_has_reported_nothing_then_reports_its_end"
	CaseRejected       = "the_cli_rejects_a_command_of_a_binding_it_has_not_prepared"
	CaseNotIsolated    = "the_cli_rejects_a_command_whose_isolation_it_cannot_provide"
	CaseDeliveredAgain = "the_cli_starts_nothing_for_a_command_delivered_again"
	CaseDriveChanges   = "the_cli_reports_the_drive_changes_of_a_command"
	CaseDriveRejection = "the_cli_reports_a_drive_change_rejected_after_its_commands_result"
)

var behaviourCases = sync.OnceValues(LoadBehaviourCases)

type Reaction struct {
	Deliveries []Event

	machine  *Machine
	name     string
	steps    []Step
	bindings *Bindings
	next     int
}

func (m *Machine) Play(name string) (*Reaction, error) {
	file, err := behaviourCases()
	if err != nil {
		return nil, err
	}
	for _, c := range file.Cases {
		if c.Name != name || c.Direction != "cli" {
			continue
		}
		for i, step := range c.Steps {
			if step.Expect == nil || (step.Expect.Event == nil) == (step.Expect.Request == nil) {
				return nil, fmt.Errorf("case %s: step %d is neither an event nor a request", name, i+1)
			}
		}
		bindings := NewBindings(file.Contents)
		bindings.Connection = m.ConnectionID
		return &Reaction{machine: m, name: name, steps: c.Steps, bindings: bindings}, nil
	}
	return nil, fmt.Errorf("no CLI-direction case %s", name)
}

func (r *Reaction) Event(event Event) error {
	if r.next == len(r.steps) {
		return fmt.Errorf("case %s has no step left for the event %s", r.name, abbreviate(event.Data))
	}
	step := r.steps[r.next].Expect
	if step.Event == nil {
		return fmt.Errorf("case %s: step %d is a request to %s; the event %s is out of the case's order",
			r.name, r.next+1, step.Request.Path, abbreviate(event.Data))
	}
	got, err := DecodeJSON(event.Data)
	if err != nil {
		return err
	}
	trial := r.bindings.fork()
	if err := trial.Match(step.Event, got); err != nil {
		return fmt.Errorf("case %s: the event %s is not step %d: %w", r.name, abbreviate(event.Data), r.next+1, err)
	}
	r.bindings, r.next, r.Deliveries = trial, r.next+1, append(r.Deliveries, event)
	return nil
}

func (r *Reaction) Report(report []byte) (Response, error) {
	r.machine.CLI.t().Helper()
	path, err := r.hold(report)
	if err != nil {
		return Response{}, err
	}
	return r.machine.CLI.Post(r.machine.ctx, path, report)
}

func (r *Reaction) End() error {
	if r.next != len(r.steps) {
		return fmt.Errorf("case %s has %d steps; the test played %d", r.name, len(r.steps), r.next)
	}
	return nil
}

func (r *Reaction) hold(report []byte) (string, error) {
	got, err := DecodeJSON(report)
	if err != nil {
		return "", err
	}
	var differs error
	if r.next < len(r.steps) && r.steps[r.next].Expect.Request != nil {
		request, trial := r.steps[r.next].Expect.Request, r.bindings.fork()
		if differs = trial.Match(request.Body, got); differs == nil {
			r.bindings, r.next = trial, r.next+1
			return request.Path, nil
		}
	}
	for i, step := range r.steps {
		if i != r.next && step.Expect.Request != nil && r.bindings.fork().Match(step.Expect.Request.Body, got) == nil {
			return "", fmt.Errorf("case %s: the report %s is step %d, out of the case's order at step %d", r.name, abbreviate(report), i+1, r.next+1)
		}
	}
	if differs != nil {
		return "", fmt.Errorf("case %s: the report %s is not step %d: %w", r.name, abbreviate(report), r.next+1, differs)
	}
	return "", fmt.Errorf("case %s does not state the report %s at step %d", r.name, abbreviate(report), r.next+1)
}

type Reactions struct {
	machine  *Machine
	followed []*Reaction
}

func (m *Machine) PlayAny(names ...string) (*Reactions, error) {
	reactions := &Reactions{machine: m}
	for _, name := range names {
		reaction, err := m.Play(name)
		if err != nil {
			return nil, err
		}
		reactions.followed = append(reactions.followed, reaction)
	}
	return reactions, nil
}

func (r *Reactions) keep(what string, step func(*Reaction) error) error {
	var kept []*Reaction
	var refusals []error
	for _, reaction := range r.followed {
		if err := step(reaction); err != nil {
			refusals = append(refusals, err)
			continue
		}
		kept = append(kept, reaction)
	}
	if len(kept) == 0 {
		return fmt.Errorf("%s is the next step of none of the cases followed: %w", what, errors.Join(refusals...))
	}
	r.followed = kept
	return nil
}

func (r *Reactions) Event(event Event) error {
	return r.keep("the event "+abbreviate(event.Data), func(reaction *Reaction) error { return reaction.Event(event) })
}

func (r *Reactions) Report(report []byte) (Response, error) {
	r.machine.CLI.t().Helper()
	var path string
	if err := r.keep("the report "+abbreviate(report), func(reaction *Reaction) error {
		held, err := reaction.hold(report)
		if err == nil {
			path = held
		}
		return err
	}); err != nil {
		return Response{}, err
	}
	return r.machine.CLI.Post(r.machine.ctx, path, report)
}

func (r *Reactions) End() (string, error) {
	for _, reaction := range r.followed {
		if reaction.End() == nil {
			return reaction.name, nil
		}
	}
	return "", fmt.Errorf("none of the %d cases still followed was played to its end", len(r.followed))
}

// Machine is a scripted machine on top of a CLI. Its default script opens
// the stream, sends ready and answers each heartbeat; a test sends every
// other report itself, through React or Play, which hold each event and
// report to the step of the CLI-direction case that states it as the real
// CLI's behaviour. A test that needs a step late, twice, changed or missing
// replaces Ready or Heartbeat, or sends through CLI directly.
type Machine struct {
	CLI          *CLI
	Capabilities protocol.Capabilities
	// Ready answers connected on a new connection and Heartbeat answers a
	// heartbeat. A nil Heartbeat hands heartbeats to Events unanswered.
	Ready     func(m *Machine, connected Event) error
	Heartbeat func(m *Machine, beat Event) error
	// Events carries every event the script did not consume, and is closed
	// when the stream ends.
	Events       chan Event
	ConnectionID string

	ctx    context.Context
	stream *Stream
}

// NewMachine returns a machine of cli that declares capabilities.
func NewMachine(cli *CLI, capabilities protocol.Capabilities) *Machine {
	return &Machine{CLI: cli, Capabilities: capabilities, Ready: (*Machine).ready, Heartbeat: (*Machine).heartbeat}
}

// Connect opens a stream as a new connection and runs Ready.
func (m *Machine) Connect(ctx context.Context) error {
	m.CLI.t().Helper()
	connected, err := m.open(ctx, m.CLI.EventsQuery("", nil))
	if err != nil {
		return err
	}
	m.ConnectionID = connected.Envelope.ConnectionID
	if err := m.Ready(m, connected); err != nil {
		return err
	}
	m.pump()
	return nil
}

func (m *Machine) Resume(ctx context.Context) error {
	m.CLI.t().Helper()
	m.Close()
	resume := true
	connected, err := m.open(ctx, m.CLI.EventsQuery(m.ConnectionID, &resume))
	if err != nil {
		return err
	}
	if payload := connected.Envelope.Payload.(protocol.ConnectedPayload); !payload.Resumed || connected.Envelope.ConnectionID != m.ConnectionID {
		return fmt.Errorf("event %s; want the connection %s resumed", connected.Data, m.ConnectionID)
	}
	m.pump()
	return nil
}

// Close closes the stream; the connection keeps its lease.
func (m *Machine) Close() {
	if m.stream != nil {
		_ = m.stream.Close()
	}
}

func (m *Machine) open(ctx context.Context, query url.Values) (Event, error) {
	stream, response, err := m.CLI.OpenEvents(ctx, query)
	if err != nil {
		return Event{}, err
	}
	if stream == nil {
		return Event{}, fmt.Errorf("events = %d %s", response.Status, response.Body)
	}
	m.ctx, m.stream = ctx, stream
	connected, err := stream.Next()
	if err != nil {
		return Event{}, err
	}
	if _, ok := connected.Envelope.Payload.(protocol.ConnectedPayload); !ok {
		return Event{}, fmt.Errorf("event %s; want connected", connected.Data)
	}
	return connected, nil
}

// pump reads the stream until it ends, answering heartbeats.
func (m *Machine) pump() {
	stream, events := m.stream, make(chan Event, 64)
	m.Events = events
	go func() {
		defer close(events)
		for {
			event, err := stream.Next()
			if err != nil {
				return
			}
			if _, beat := event.Envelope.Payload.(protocol.HeartbeatPayload); beat && m.Heartbeat != nil {
				if err := m.Heartbeat(m, event); err != nil && m.ctx.Err() == nil {
					m.CLI.t().Errorf("enginetest: heartbeat: %v", err)
				}
				continue
			}
			events <- event
		}
	}()
}

// React plays the whole of the CLI-direction case name at once: trigger is
// its one event and reports are its requests, one each and in its order. No
// report is sent unless the case states every one. A case of more steps is
// played through Play. It returns the reports' answers.
func (m *Machine) React(name string, trigger Event, reports ...[]byte) ([]Response, error) {
	m.CLI.t().Helper()
	reaction, err := m.Play(name)
	if err != nil {
		return nil, err
	}
	if err := reaction.Event(trigger); err != nil {
		return nil, err
	}
	paths := make([]string, len(reports))
	for i, report := range reports {
		if paths[i], err = reaction.hold(report); err != nil {
			return nil, err
		}
	}
	if err := reaction.End(); err != nil {
		return nil, err
	}
	answers := make([]Response, len(reports))
	for i, report := range reports {
		if answers[i], err = m.CLI.Post(m.ctx, paths[i], report); err != nil {
			return nil, err
		}
	}
	return answers, nil
}

func (m *Machine) ready(connected Event) error {
	ready := protocol.Ready{ConnectionID: m.ConnectionID, MessageID: "ready_" + m.ConnectionID, OS: "linux", Arch: "x86_64",
		CLIVersion: "1.0.0", Capabilities: m.Capabilities}
	answers, err := m.React(CaseReady, connected, protocol.Encode(ready))
	if err != nil {
		return err
	}
	_, err = answers[0].Grant()
	return err
}

func (m *Machine) heartbeat(beat Event) error {
	payload := beat.Envelope.Payload.(protocol.HeartbeatPayload)
	answers, err := m.React(CaseHeartbeat, beat, protocol.Encode(protocol.Heartbeat{ConnectionID: m.ConnectionID,
		MessageID: "hb_" + beat.Envelope.MessageID, RequestMessageID: beat.Envelope.MessageID, HeartbeatSeq: payload.HeartbeatSeq}))
	if err != nil {
		return err
	}
	_, err = answers[0].Grant()
	return err
}

// SessionReport is the report of status answering a Session instruction,
// with cwd for a prepared one.
func SessionReport(connectionID string, instruction Event, status string) protocol.SessionStatus {
	report := protocol.SessionStatus{ConnectionID: connectionID, MessageID: "status_" + instruction.Envelope.MessageID,
		RequestMessageID: instruction.Envelope.MessageID, Status: status}
	switch payload := instruction.Envelope.Payload.(type) {
	case protocol.SessionPreparePayload:
		report.SessionID, report.BindingID, report.Cwd = payload.SessionID, payload.BindingID, protocol.Some(payload.Cwd)
	case protocol.SessionClosePayload:
		report.SessionID, report.BindingID = payload.SessionID, payload.BindingID
	case protocol.SessionDrivesPayload:
		report.SessionID, report.BindingID = payload.SessionID, payload.BindingID
	}
	return report
}

// Report sends the Session report the real CLI sends for instruction once
// it has done what the instruction asks: prepared, closed or applied.
func (m *Machine) Report(instruction Event) (Response, error) {
	m.CLI.t().Helper()
	name, status := CasePrepared, "prepared"
	switch instruction.Envelope.Payload.(type) {
	case protocol.SessionClosePayload:
		name, status = CaseClosed, "closed"
	case protocol.SessionDrivesPayload:
		name, status = CaseApplied, "applied"
	}
	answers, err := m.React(name, instruction, protocol.Encode(SessionReport(m.ConnectionID, instruction, status)))
	if err != nil {
		return Response{}, err
	}
	return answers[0], nil
}
