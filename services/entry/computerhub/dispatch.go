package computerhub

import (
	"context"
	"math"
	"time"

	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/workload"
)

type streamState struct {
	stream   *clientStream
	writer   sseWriter
	written  map[string]bool
	unmarked map[string]deliveryMetadata
	accepted bool

	retryBase time.Duration

	beat func() bool

	end string
}

type passOutcome int

const (
	passWritten passOutcome = iota

	passWrote
	passFailed
	passEnded
	passMoved
	passBroken
)

const (
	passRetryFirst = time.Second
	passRetryMax   = 30 * time.Second
	passDeadline   = 10 * time.Second
)

func (state *streamState) retryAfter(r float64) time.Duration {
	if state.retryBase == 0 {
		state.retryBase = passRetryFirst
	} else {
		state.retryBase = min(2*state.retryBase, passRetryMax)
	}
	return time.Duration(float64(state.retryBase) * (1 + r))
}

type deliveryMetadata struct {
	MessageID    string
	Type         string
	TraceContext string
}

type firstWrite struct {
	instruction deliveryMetadata
	queued      time.Duration
}

type choice struct {
	ended        bool
	disconnect   protocol.ErrorCode
	moved        bool
	renewals     []string
	instructions []instance.Instruction
	marked       []string
	firsts       []firstWrite

	resent  []protocol.DriveChangedPayload
	notices []driveNotice
	kept    []driveNotice
	resend  bool
}

func (s *Streams) deliver(ctx context.Context, state *streamState) passOutcome {
	stream := state.stream

	select {
	case <-stream.notified:
	default:
	}
	t := stream.take()
	all := t.all
	unmarked := make([]string, 0, len(state.unmarked))
	for messageID := range state.unmarked {
		unmarked = append(unmarked, messageID)
	}
	txCtx, cancel := context.WithTimeout(ctx, passDeadline)
	pass, err := s.store().InstructionPass(txCtx, stream.workspace, stream.connection, stream.count, t.bound, all, t.resend, unmarked)
	if pass.Raised {
		stream.raise(pass.Bound)
	}
	state.accepted = state.accepted || pass.Accepted
	chosen := choice{kept: t.notices, resend: t.resend, ended: pass.Ended, disconnect: pass.Disconnect, moved: pass.Moved}
	if err == nil && pass.Writable {
		for _, credentialID := range pass.Renewals {
			if !state.written[renewMessageID(credentialID)] {
				chosen.renewals = append(chosen.renewals, credentialID)
			}
		}
		for _, instruction := range pass.Instructions {
			if !state.written[instruction.MessageID] {
				chosen.instructions = append(chosen.instructions, instruction)
			}
		}
		chosen.notices, chosen.kept = releasedNotices(t.notices, pass.UpTo)
		if t.resend {
			chosen.resent = pass.Resent
			chosen.notices, chosen.kept, chosen.resend = uncovered(chosen.notices, chosen.resent), uncovered(chosen.kept, chosen.resent), false
		}
		for _, marked := range pass.Marked {
			chosen.marked = append(chosen.marked, marked.MessageID)
			if marked.First {
				chosen.firsts = append(chosen.firsts, firstWrite{instruction: state.unmarked[marked.MessageID], queued: marked.Queued})
			}
		}
	}
	cancel()
	if err != nil {

		if all {
			stream.raiseAll()
		}
		stream.requeue(t.notices, t.resend)
		return passFailed
	}
	for _, messageID := range chosen.marked {
		delete(state.unmarked, messageID)
	}
	for _, first := range chosen.firsts {
		s.metrics.instructionDelivered(first.queued)
		_, span := workload.StartRemoteChildSpan(ctx, "instruction.deliver", first.instruction.TraceContext)
		span.SetString("message.id", first.instruction.MessageID)
		span.SetString("connection.id", stream.connection)
		span.SetString("message.type", first.instruction.Type)
		span.End()
	}
	switch {
	case chosen.ended:
		if chosen.disconnect != "" {
			_ = state.writer.write(id.New("msg_"), protocol.DisconnectPayload{Scope: "connection", Retryable: protocol.Some(false), Code: protocol.Some(string(chosen.disconnect))})
		}
		return passEnded
	case chosen.moved:
		return passMoved
	}
	stream.requeue(chosen.kept, chosen.resend)
	if len(chosen.renewals) == 0 && len(chosen.instructions) == 0 && len(chosen.resent) == 0 && len(chosen.notices) == 0 {
		return passWritten
	}
	defer s.watch(ctx, state)()
	for _, credentialID := range chosen.renewals {
		if err := state.writer.write(renewMessageID(credentialID), protocol.CredentialRenewPayload{CredentialID: credentialID}); err != nil {
			state.end = state.writer.endCause(err)
			return passBroken
		}
		state.written[renewMessageID(credentialID)] = true
	}
	for _, notice := range chosen.resent {
		if err := state.writer.write(id.New("msg_"), notice); err != nil {
			state.end = state.writer.endCause(err)
			return passBroken
		}
	}
	next := 0
	writeNotices := func(before int64) bool {
		for ; next < len(chosen.notices) && chosen.notices[next].after < before; next++ {
			notice := chosen.notices[next]
			if err := state.writer.write(id.New("msg_"), protocol.DriveChangedPayload{DriveID: notice.driveID, Seq: notice.seq}); err != nil {
				state.end = state.writer.endCause(err)
				return false
			}
		}
		return true
	}
	for _, instruction := range chosen.instructions {
		if !writeNotices(instruction.IssueSeq) || !state.beat() {
			return passBroken
		}
		if err := state.writer.writeEnvelope(instruction.Envelope); err != nil {
			state.end = state.writer.endCause(err)
			return passBroken
		}
		state.written[instruction.MessageID] = true
		state.unmarked[instruction.MessageID] = deliveryMetadata{MessageID: instruction.MessageID, Type: instruction.Type, TraceContext: instruction.TraceContext}
	}
	if !writeNotices(math.MaxInt64) {
		return passBroken
	}
	if len(chosen.instructions) > 0 {
		return passWrote
	}
	return passWritten
}

func (s *Streams) watch(ctx context.Context, state *streamState) func() {
	ctx, cancel := context.WithCancel(ctx)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		for {
			select {
			case <-ctx.Done():
				return
			case <-state.stream.done:
				state.writer.cut(state.stream.closedBy)
				return
			case <-state.stream.notified:
				if cause := s.endedOrMoved(ctx, state.stream); cause != "" {
					state.writer.cut(cause)
					return
				}
			}
		}
	}()
	return func() {
		cancel()
		<-finished
	}
}

func (s *Streams) endedOrMoved(ctx context.Context, stream *clientStream) string {
	var connection instance.Connection
	connection, err := s.store().ReadConnection(ctx, stream.workspace, stream.connection)
	switch {
	case err != nil:
		return ""
	case connection.EndedAt != nil:
		return endConnectionEnded
	case connection.HubReplica != s.replica || connection.StreamCount != stream.count:
		return endMoved
	}
	return ""
}

func renewMessageID(credentialID string) string { return "renew_" + credentialID }
