package computerhub

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/workload"
	"github.com/tetral-ai/tetral/internal/workspace"
)

const HeartbeatInterval = 15 * time.Second

const (
	streamStallTimeout = 10 * time.Second
	streamWritePiece   = 16 << 10
)

var errStreamCut = errors.New("computer-hub: the stream's write was cut")

type StreamClock interface {
	After(d time.Duration) <-chan time.Time
}

type systemClock struct{}

func (systemClock) After(d time.Duration) <-chan time.Time { return time.After(d) }

type Streams struct {
	database *dbconnect.Client
	replica  string
	maxAge   time.Duration
	clock    StreamClock
	logger   *slog.Logger
	metrics  *hubMetrics

	listening     chan struct{}
	listeningOnce sync.Once

	mu sync.Mutex

	draining bool
	closed   bool
	streams  map[string]*clientStream
}

type clientStream struct {
	workspace  workspace.ID
	connection string
	count      int64

	mu sync.Mutex

	bound int64
	all   bool
	wake  chan struct{}

	notified chan struct{}

	notices []driveNotice
	resend  bool

	drain     chan struct{}
	drainOnce sync.Once
	done      chan struct{}
	doneOnce  sync.Once

	closedBy string
}

func NewStreams(database *dbconnect.Client, replica string, maxAge time.Duration, clock StreamClock, logger *slog.Logger, metrics *hubMetrics) *Streams {
	if clock == nil {
		clock = systemClock{}
	}
	if logger == nil {
		logger = workload.ComponentLogger(ServiceName)
	}
	return &Streams{database: database, replica: replica, maxAge: maxAge, clock: clock, logger: logger, metrics: metrics, listening: make(chan struct{}), streams: map[string]*clientStream{}}
}

func (s *Streams) accepting() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.draining && !s.closed
}

func (s *Streams) hold(ws workspace.ID, connectionID string, count int64) *clientStream {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	stream := &clientStream{workspace: ws, connection: connectionID, count: count, all: true, resend: true,
		wake: make(chan struct{}, 1), notified: make(chan struct{}, 1), drain: make(chan struct{}), done: make(chan struct{})}
	if s.draining {
		stream.beginDrain()
	}
	if previous := s.streams[connectionID]; previous != nil {
		previous.close(endMoved)
	}
	s.streams[connectionID] = stream
	return stream
}

func (s *Streams) release(stream *clientStream) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.streams[stream.connection] == stream {
		delete(s.streams, stream.connection)
	}
	stream.close(endClientClosed)
}

func (s *Streams) lookup(connectionID string) *clientStream {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.streams[connectionID]
}

func (s *Streams) held() []*clientStream {
	s.mu.Lock()
	defer s.mu.Unlock()
	streams := make([]*clientStream, 0, len(s.streams))
	for _, stream := range s.streams {
		streams = append(streams, stream)
	}
	return streams
}

func (s *Streams) closeAll() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	for _, stream := range s.streams {
		stream.close(endDrain)
	}
}

func (s *Streams) Drain(ctx context.Context, window time.Duration) {
	s.mu.Lock()
	s.draining = true
	s.mu.Unlock()
	streams := s.held()
	started := time.Now()
	for i, stream := range streams {
		due := started.Add(window * time.Duration(i) / time.Duration(len(streams)))
		timer := time.NewTimer(time.Until(due))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		stream.beginDrain()
	}
}

func (c *clientStream) close(cause string) {
	c.doneOnce.Do(func() {
		c.closedBy = cause
		close(c.done)
	})
}

func (c *clientStream) beginDrain() { c.drainOnce.Do(func() { close(c.drain) }) }

func (c *clientStream) release(issueSeq int64, all bool) {
	c.mu.Lock()
	c.bound = max(c.bound, issueSeq)
	c.all = c.all || all
	c.mu.Unlock()
	c.signal()
}

func (c *clientStream) resendAndReleaseAll() {
	c.mu.Lock()
	c.resend, c.all = true, true
	c.mu.Unlock()
	c.signal()
}

func (c *clientStream) signal() {
	for _, signal := range []chan struct{}{c.wake, c.notified} {
		select {
		case signal <- struct{}{}:
		default:
		}
	}
}

func (c *clientStream) raise(issueSeq int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.bound = max(c.bound, issueSeq)
}

func (c *clientStream) raiseAll() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.all = true
}

type taken struct {
	bound   int64
	all     bool
	resend  bool
	notices []driveNotice
}

func (c *clientStream) take() taken {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := taken{bound: c.bound, all: c.all, resend: c.resend, notices: c.notices}
	c.all, c.resend, c.notices = false, false, nil
	return t
}

func (c *clientStream) wakeOnly() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

func (s *Streams) ageLimit() time.Duration {
	return s.maxAge + time.Duration(rand.Int64N(int64(s.maxAge/10)+1)) //nolint:gosec
}

func (s *Streams) serve(ctx context.Context, w http.ResponseWriter, stream *clientStream, started instance.Connection, resumed bool) {
	writer := sseWriter{w: w, controller: http.NewResponseController(w), connectionID: started.ID, cutOff: new(atomic.Pointer[string])}
	state := &streamState{stream: stream, writer: writer, written: map[string]bool{}, unmarked: map[string]deliveryMetadata{}, accepted: started.ReadyAcceptedAt != nil, end: endClientClosed}
	defer func() { s.metrics.streamEndedBy(state.end) }()
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)

	age := s.clock.After(s.ageLimit())
	if err := writer.write(id.New("msg_"), protocol.ConnectedPayload{Resumed: resumed}); err != nil {
		state.end = writer.endCause(err)
		return
	}
	s.metrics.streamStarted(resumed)
	defer s.metrics.streamEnded()
	var (
		next <-chan time.Time
		sent int64
	)
	heartbeat := func() bool {
		sent++
		seq := started.StreamCount*instance.HeartbeatSeqStride + sent
		if err := writer.write(instance.HeartbeatMessageID(started.ID, seq), protocol.HeartbeatPayload{HeartbeatSeq: seq}); err != nil {
			state.end = writer.endCause(err)
			return false
		}
		next = s.clock.After(HeartbeatInterval)
		return true
	}
	state.beat = func() bool {
		select {
		case <-next:
			return heartbeat()
		default:
			return true
		}
	}
	if state.accepted && resumed && !heartbeat() {
		return
	}
	var retry <-chan time.Time
	for pass := true; ; {
		if pass {
			outcome := s.deliver(ctx, state)
			switch outcome {
			case passFailed:
				retry = s.clock.After(state.retryAfter(rand.Float64() * 0.2)) //nolint:gosec
			case passEnded:
				state.end = endConnectionEnded
				return
			case passMoved:
				state.end = endMoved
				return
			case passBroken:
				return
			default:
				state.retryBase = 0
			}
			if state.accepted && next == nil {
				next = s.clock.After(HeartbeatInterval)
			}
			if pass = outcome == passWrote; pass {
				if !state.beat() {
					return
				}
				continue
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-stream.done:

			state.end = stream.closedBy
			select {
			case <-stream.drain:
				state.end = endDrain
				_ = writer.write(id.New("msg_"), protocol.DisconnectPayload{Scope: "stream"})
			default:
			}
			return
		case <-stream.drain:
			state.end = endDrain
			_ = writer.write(id.New("msg_"), protocol.DisconnectPayload{Scope: "stream"})
			return
		case <-age:
			state.end = endAgeLimit
			_ = writer.write(id.New("msg_"), protocol.DisconnectPayload{Scope: "stream"})
			return
		case <-stream.wake:
			pass = true
		case <-retry:
			retry, pass = nil, true
		case <-next:
			if !heartbeat() {
				return
			}
		}
	}
}

func disconnectCode(connection instance.Connection) (protocol.ErrorCode, bool) {
	switch *connection.EndCause {
	case instance.EndRevoked:
		return protocol.ErrorCredentialRevoked, true
	case instance.EndDeregistered:
		return protocol.ErrorInstanceUnavailable, true
	default:
		return "", false
	}
}

type sseWriter struct {
	w            http.ResponseWriter
	controller   *http.ResponseController
	connectionID string
	cutOff       *atomic.Pointer[string]
}

func (s sseWriter) write(messageID string, payload protocol.DownstreamPayload) error {
	return s.writeEnvelope(protocol.Encode(protocol.Downstream{ConnectionID: s.connectionID, MessageID: messageID, Payload: payload}))
}

func (s sseWriter) writeEnvelope(envelope []byte) error {
	event := make([]byte, 0, len(envelope)+8)
	event = append(append(append(event, "data: "...), envelope...), "\n\n"...)
	for len(event) > 0 {
		piece := event[:min(len(event), streamWritePiece)]
		if err := s.controller.SetWriteDeadline(time.Now().Add(streamStallTimeout)); err != nil && !errors.Is(err, http.ErrNotSupported) {
			return err
		}

		if s.cutOff.Load() != nil {
			return errStreamCut
		}
		if _, err := s.w.Write(piece); err != nil {
			return err
		}
		if err := s.controller.Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
			return err
		}
		event = event[len(piece):]
	}
	if err := s.controller.SetWriteDeadline(time.Time{}); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	return nil
}

func (s sseWriter) cut(cause string) {
	s.cutOff.CompareAndSwap(nil, &cause)
	_ = s.controller.SetWriteDeadline(time.Now())
}

func (s sseWriter) endCause(err error) string {
	if cause := s.cutOff.Load(); cause != nil {
		return *cause
	}
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return endStalled
	}
	return endClientClosed
}
