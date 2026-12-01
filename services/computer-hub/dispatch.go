package computerhub

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/workload"
	"github.com/tetral-ai/tetral/internal/workspace"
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
	bound, all := t.bound, t.all
	var chosen choice
	txCtx, cancel := context.WithTimeout(ctx, passDeadline)
	err := s.database.WithWorkspaceTx(txCtx, string(stream.workspace), "computer_hub.instruction_write", func(tx *dbconnect.Tx) error {

		chosen = choice{kept: t.notices, resend: t.resend}
		connection, current, credential, err := shareRows(txCtx, tx, stream.workspace, stream.connection)
		if err != nil {
			return err
		}
		if connection.EndedAt != nil {
			chosen.ended = true
			chosen.disconnect, _ = disconnectCode(connection)
			return nil
		}
		if connection.HubReplica != s.replica || connection.StreamCount != stream.count {
			chosen.moved = true
			return nil
		}
		if connection.CredentialID != credential.ID {
			return errCredentialMoved
		}
		if all {
			bound = max(bound, connection.LastIssueSeq)
			stream.raise(bound)
		}
		state.accepted = state.accepted || connection.ReadyAcceptedAt != nil
		now, err := instance.Now(txCtx, tx)
		if err != nil || !writable(connection, current, credential, now) {
			return err
		}
		renewals, err := instance.PendingRenewals(txCtx, tx, stream.workspace, connection.InstanceID, stream.connection, now)
		if err != nil {
			return err
		}
		for _, credentialID := range renewals {
			if !state.written[renewMessageID(credentialID)] {
				chosen.renewals = append(chosen.renewals, credentialID)
			}
		}
		upTo := bound
		if connection.FirstSessionReportAt == nil {
			upTo = min(upTo, instance.SessionInstructionCap)
		}
		instructions, err := instance.UnreportedInstructions(txCtx, tx, stream.workspace, stream.connection, upTo)
		if err != nil {
			return err
		}
		for _, instruction := range instructions {
			if !state.written[instruction.MessageID] {
				chosen.instructions = append(chosen.instructions, instruction)
			}
		}
		chosen.notices, chosen.kept = releasedNotices(t.notices, upTo)
		if t.resend {

			if chosen.resent, err = resentDrives(txCtx, tx, stream.workspace, connection); err != nil {
				return err
			}
			chosen.notices, chosen.kept, chosen.resend = uncovered(chosen.notices, chosen.resent), uncovered(chosen.kept, chosen.resent), false
		}

		for messageID, metadata := range state.unmarked {
			first, queued, err := instance.MarkWritten(txCtx, tx, stream.workspace, stream.connection, messageID)
			if err != nil {
				return err
			}
			chosen.marked = append(chosen.marked, messageID)
			if first {
				chosen.firsts = append(chosen.firsts, firstWrite{instruction: metadata, queued: queued})
			}
		}
		return nil
	})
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
	err := s.database.WithWorkspaceReadOnlyTx(ctx, string(stream.workspace), "computer_hub.stream_watch", func(tx *dbconnect.Tx) error {
		var err error
		connection, err = instance.ReadConnection(ctx, tx, stream.workspace, stream.connection)
		return err
	})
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

var errCredentialMoved = errors.New("computer-hub: the connection's credential changed during the transaction")

func shareRows(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, connectionID string) (instance.Connection, instance.Instance, instance.Credential, error) {
	unlocked, err := instance.ReadConnection(ctx, tx, ws, connectionID)
	if err != nil {
		return instance.Connection{}, instance.Instance{}, instance.Credential{}, err
	}
	current, err := instance.ShareInstance(ctx, tx, ws, unlocked.InstanceID)
	if err != nil {
		return instance.Connection{}, instance.Instance{}, instance.Credential{}, err
	}
	credential, err := instance.ShareCredential(ctx, tx, ws, unlocked.InstanceID, unlocked.CredentialID)
	if err != nil {
		return instance.Connection{}, instance.Instance{}, instance.Credential{}, err
	}
	connection, err := instance.ShareConnection(ctx, tx, ws, connectionID)
	return connection, current, credential, err
}

func writable(connection instance.Connection, current instance.Instance, credential instance.Credential, now time.Time) bool {
	if !connection.Live(now) || connection.ReadyAcceptedAt == nil || current.RegistrationState == instance.RegistrationDeregistered {
		return false
	}
	switch instance.CredentialState(credential, now) {
	case instance.CredentialRevoked, instance.CredentialExpired:
		return false
	}
	return true
}

func renewMessageID(credentialID string) string { return "renew_" + credentialID }
