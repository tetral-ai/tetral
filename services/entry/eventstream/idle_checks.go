package eventstream

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"sync"
	"time"

	internaleventstream "github.com/tetral-ai/tetral/internal/eventstream"
	"github.com/tetral-ai/tetral/internal/workload"
	"github.com/tetral-ai/tetral/internal/workspace"
	"github.com/tetral-ai/tetral/services/entry/observability"
)

const (
	idleCheckWorkers = 4

	idleCheckTimeout = 2 * time.Second
)

type SessionSignal = internaleventstream.SessionSignal

type SessionSignalReader interface {
	ReadSessionSignals(ctx context.Context, ws workspace.ID, sessionIDs []string) ([]SessionSignal, error)
}

var (
	errIdleChecksRequired = errors.New("eventstream: shared idle checks are required")
	errIdleChecksClosed   = errors.New("eventstream: shared idle checks are closed")
	errIdleCheckFailed    = errors.New("eventstream: shared idle check failed")
	errIdleSignalMissing  = errors.New("eventstream: shared idle check returned an incomplete batch")
)

type IdleCoalescer struct {
	reader   SessionSignalReader
	interval time.Duration
	logger   *slog.Logger

	ctx       context.Context
	cancel    context.CancelFunc
	work      chan idleChunk
	wake      chan struct{}
	joined    sync.WaitGroup
	closeOnce sync.Once

	mu          sync.Mutex
	closed      bool
	lastID      uint64
	workspaces  map[workspace.ID]*idleWorkspace
	rounds      []*idleWorkspace
	outstanding int

	now       func() time.Time
	published func(chunk idleChunk, err error)
	scheduled func(dispatched int)
}

type idleWorkspace struct {
	id       workspace.ID
	sessions map[string]*idleRegistration

	order     []*idleRegistration
	cursor    uint64
	roundMax  uint64
	nextRound time.Time
	inFlight  bool
	removed   bool
}

type idleRegistration struct {
	id        uint64
	workspace *idleWorkspace
	sessionID string
	refs      int

	detached bool

	observed   bool
	signal     SessionSignal
	generation uint64
	changed    chan struct{}
	err        error

	checkWatchers int
	checked       chan struct{}
}

type idleChunk struct {
	workspace     *idleWorkspace
	registrations []*idleRegistration
}

func NewIdleCoalescer(reader SessionSignalReader, pollInterval time.Duration, logger *slog.Logger) *IdleCoalescer {
	c := newIdleCoalescer(reader, pollInterval, logger)
	c.start()
	return c
}

func newIdleCoalescer(reader SessionSignalReader, pollInterval time.Duration, logger *slog.Logger) *IdleCoalescer {
	if pollInterval <= 0 {
		pollInterval = DefaultStreamConfig().PollInterval
	}
	if logger == nil {
		logger = workload.ComponentLogger(observability.ServiceName)
	}

	ctx, cancel := context.WithCancel(context.Background()) //nolint:gosec
	return &IdleCoalescer{
		reader:     reader,
		interval:   pollInterval,
		logger:     logger,
		ctx:        ctx,
		cancel:     cancel,
		work:       make(chan idleChunk, idleCheckWorkers),
		wake:       make(chan struct{}, 1),
		workspaces: map[workspace.ID]*idleWorkspace{},
		now:        time.Now,
	}
}

func (c *IdleCoalescer) start() {
	c.joined.Add(1 + idleCheckWorkers)
	go c.schedule()
	for range idleCheckWorkers {
		go c.check()
	}
}

func (c *IdleCoalescer) Close() {
	if c == nil {
		return
	}
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		for _, entry := range c.workspaces {
			entry.removed = true
			for _, registration := range entry.sessions {
				registration.detached = true
				registration.fail(errIdleChecksClosed)
			}
		}
		c.workspaces = map[workspace.ID]*idleWorkspace{}
		c.rounds = nil
		c.mu.Unlock()
		c.cancel()
		c.joined.Wait()
	})
}

func (c *IdleCoalescer) signal() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

func (c *IdleCoalescer) join(ws workspace.ID, sessionID string, countChecks bool) (*idleWatch, error) {
	if c == nil || c.reader == nil {
		return nil, errIdleChecksRequired
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, errIdleChecksClosed
	}
	entry := c.workspaces[ws]
	added := entry == nil
	if added {
		entry = &idleWorkspace{id: ws, sessions: map[string]*idleRegistration{}}
		c.workspaces[ws] = entry
		c.rounds = append(c.rounds, entry)
	}
	registration := entry.sessions[sessionID]
	if registration == nil {
		c.lastID++
		registration = &idleRegistration{id: c.lastID, workspace: entry, sessionID: sessionID, changed: make(chan struct{})}
		entry.sessions[sessionID] = registration
		entry.order = append(entry.order, registration)
	}
	registration.refs++
	if countChecks {
		registration.checkWatchers++
		if registration.checked == nil {
			registration.checked = make(chan struct{})
		}
	}
	c.mu.Unlock()
	if added {
		c.signal()
	}
	return &idleWatch{coalescer: c, registration: registration, countChecks: countChecks}, nil
}

func (c *IdleCoalescer) detachLocked(registration *idleRegistration) {
	registration.detached = true
	entry := registration.workspace
	if entry.sessions[registration.sessionID] == registration {
		delete(entry.sessions, registration.sessionID)
	}
	if len(entry.sessions) == 0 && !entry.inFlight && !entry.removed {
		entry.removed = true
		if c.workspaces[entry.id] == entry {
			delete(c.workspaces, entry.id)
		}
	}
}

func (r *idleRegistration) fail(err error) {
	if r.err != nil {
		return
	}
	r.err = err
	close(r.changed)
}

func (c *IdleCoalescer) schedule() {
	defer c.joined.Done()
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	for {
		c.mu.Lock()
		chunks, delay := c.dispatchLocked(c.now())
		c.mu.Unlock()
		for _, chunk := range chunks {

			c.work <- chunk
		}
		if c.scheduled != nil {
			c.scheduled(len(chunks))
		}
		if delay == 0 {
			continue
		}
		var due <-chan time.Time
		if delay > 0 {
			timer.Reset(delay)
			due = timer.C
		}
		select {
		case <-c.ctx.Done():
			timer.Stop()
			return
		case <-c.wake:
		case <-due:
		}
		timer.Stop()
	}
}

func (c *IdleCoalescer) dispatchLocked(now time.Time) ([]idleChunk, time.Duration) {
	var chunks []idleChunk
	delay := time.Duration(-1)
	for pending := len(c.rounds); pending > 0 && c.outstanding < idleCheckWorkers; pending-- {
		entry := c.rounds[0]
		c.rounds[0] = nil
		c.rounds = c.rounds[1:]
		if entry.removed {
			continue
		}
		if entry.roundMax == 0 {
			if wait := entry.nextRound.Sub(now); wait > 0 {
				c.rounds = append(c.rounds, entry)
				if delay < 0 || wait < delay {
					delay = wait
				}
				continue
			}
			entry.startRound(now, c.lastID, c.interval)
		}
		registrations := entry.nextChunk()
		if len(registrations) == 0 {

			c.rounds = append(c.rounds, entry)
			if wait := entry.nextRound.Sub(now); delay < 0 || wait < delay {
				delay = max(wait, 0)
			}
			continue
		}
		entry.inFlight = true
		c.outstanding++
		chunks = append(chunks, idleChunk{workspace: entry, registrations: registrations})
	}
	return chunks, delay
}

func (w *idleWorkspace) startRound(now time.Time, maxID uint64, interval time.Duration) {
	live := w.order[:0]
	for _, registration := range w.order {
		if !registration.detached {
			live = append(live, registration)
		}
	}
	clear(w.order[len(live):])
	w.order = live
	w.cursor = 0
	w.roundMax = maxID
	w.nextRound = now.Add(interval)
}

func (w *idleWorkspace) nextChunk() []*idleRegistration {
	i := sort.Search(len(w.order), func(i int) bool { return w.order[i].id > w.cursor })
	var chunk []*idleRegistration
	for ; i < len(w.order) && w.order[i].id <= w.roundMax; i++ {
		if w.order[i].detached {
			continue
		}
		if len(chunk) == internaleventstream.MaxSessionSignalBatch {
			break
		}
		chunk = append(chunk, w.order[i])
	}
	if len(chunk) > 0 {
		w.cursor = chunk[len(chunk)-1].id
	}
	for ; i < len(w.order) && w.order[i].id <= w.roundMax; i++ {
		if !w.order[i].detached {
			return chunk
		}
	}
	w.roundMax = 0
	return chunk
}

func (c *IdleCoalescer) check() {
	defer c.joined.Done()
	for {
		select {
		case <-c.ctx.Done():
			return
		case chunk := <-c.work:
			c.run(chunk)
		}
	}
}

func (c *IdleCoalescer) run(chunk idleChunk) {
	ids := make([]string, len(chunk.registrations))
	for i, registration := range chunk.registrations {
		ids[i] = registration.sessionID
	}
	ctx, cancel := context.WithTimeout(c.ctx, idleCheckTimeout)
	signals, err := c.reader.ReadSessionSignals(ctx, chunk.workspace.id, ids)
	cancel()
	bySession := make(map[string]SessionSignal, len(signals))
	for _, signal := range signals {
		bySession[signal.SessionID] = signal
	}
	if err == nil && len(bySession) != len(ids) {
		err = errIdleSignalMissing
	}

	failed := c.publish(chunk, bySession, err)
	if failed > 0 && c.ctx.Err() == nil {
		reason := "query_failed"
		if errors.Is(err, context.DeadlineExceeded) {
			reason = "deadline_exceeded"
		}
		c.logger.Warn("event_stream.idle_check_failed", "operation", "event_stream.idle_check", "workspace.id", string(chunk.workspace.id), "failed.count", failed, "reason", reason, "outcome", "detached")
	}
	if c.published != nil {
		c.published(chunk, err)
	}
	c.signal()
}

func (c *IdleCoalescer) publish(chunk idleChunk, signals map[string]SessionSignal, err error) (failed int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry := chunk.workspace
	entry.inFlight = false
	c.outstanding--
	for _, registration := range chunk.registrations {
		if registration.detached {
			continue
		}
		if err != nil {
			c.detachLocked(registration)
			registration.fail(errIdleCheckFailed)
			failed++
			continue
		}
		signal := signals[registration.sessionID]
		if !registration.observed || signal != registration.signal {
			registration.observed, registration.signal = true, signal
			registration.generation++
			close(registration.changed)
			registration.changed = make(chan struct{})
		}
		if registration.checked != nil {
			close(registration.checked)
			registration.checked = make(chan struct{})
		}
	}
	if entry.removed {
		return failed
	}
	if len(entry.sessions) == 0 {
		entry.removed = true
		if c.workspaces[entry.id] == entry {
			delete(c.workspaces, entry.id)
		}
		return failed
	}
	c.rounds = append(c.rounds, entry)
	return failed
}

type idleWatch struct {
	coalescer    *IdleCoalescer
	registration *idleRegistration
	countChecks  bool
}

type idleGeneration struct {
	value   uint64
	changed <-chan struct{}
	checked <-chan struct{}
}

func (w *idleWatch) sample() (idleGeneration, error) {
	w.coalescer.mu.Lock()
	defer w.coalescer.mu.Unlock()
	registration := w.registration
	return idleGeneration{value: registration.generation, changed: registration.changed, checked: registration.checked}, registration.err
}

func (w *idleWatch) changedSince(sample idleGeneration) (bool, error) {
	w.coalescer.mu.Lock()
	defer w.coalescer.mu.Unlock()
	return w.registration.generation != sample.value, w.registration.err
}

func (w *idleWatch) close() {
	c := w.coalescer
	c.mu.Lock()
	defer c.mu.Unlock()
	registration := w.registration
	registration.refs--
	if w.countChecks {
		registration.checkWatchers--
		if registration.checkWatchers == 0 {
			registration.checked = nil
		}
	}
	if registration.refs == 0 && !registration.detached {
		c.detachLocked(registration)
	}
}
