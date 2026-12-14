package delivery

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/tetral-ai/tetral/internal/deliverystore"
	"github.com/tetral-ai/tetral/internal/incharge"
	"github.com/tetral-ai/tetral/internal/workload"

	"github.com/tetral-ai/tetral/internal/dbnotify"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	agentcontroller "github.com/tetral-ai/tetral/services/agent-controller"
	"github.com/tetral-ai/tetral/services/agent-controller/runtimes"
)

type OwedWorkStore interface {
	DiscoverOwedSessions(ctx context.Context, afterWorkspaceID, afterSessionID string, limit int) ([]deliverystore.OwedSession, error)
	ReadOwedWork(ctx context.Context, workspaceID, sessionID string) ([]deliverystore.OwedWork, error)
	SettleOwedWork(ctx context.Context, owed deliverystore.OwedWork) error
}

type OwedWorkDeliverer interface {
	Deliver(context.Context, deliverystore.OwedWork) (deliverystore.RuntimeDeliveryResult, error)
	FinalizeRuntimeDelivery(context.Context, deliverystore.OwedWork, deliverystore.RuntimeDeliveryResult) (deliverystore.RuntimeDeliveryResult, error)
	ReplayRuntimeDeliveryFinalization(context.Context, deliverystore.OwedWork) (deliverystore.RuntimeDeliveryResult, bool, error)
}

type Controller struct {
	Store     OwedWorkStore
	Deliverer OwedWorkDeliverer
	Observer  *runtimes.Observer
	Config    Config
	Logger    *slog.Logger
	Metrics   *Metrics

	mu         sync.Mutex
	active     map[[2]string]chan struct{}
	urgentLeft bool
	pauses     map[string]pause
	resting    map[[2]string]time.Time
	workers    sync.WaitGroup
	places     *places
	failed     chan error
	freed      chan struct{}
}

type places struct {
	mu      sync.Mutex
	free    int
	urgent  []*placeWaiter
	waiting map[string][]*placeWaiter
	turn    []string
}

type placeWaiter struct {
	granted chan struct{}
}

func (p *places) take(ctx context.Context, workspaceID string, urgent bool) bool {
	p.mu.Lock()
	if p.free > 0 && len(p.urgent) == 0 && len(p.turn) == 0 {
		p.free--
		p.mu.Unlock()
		return true
	}
	waiter := &placeWaiter{granted: make(chan struct{})}
	switch {
	case urgent:
		p.urgent = append(p.urgent, waiter)
	default:
		if p.waiting == nil {
			p.waiting = map[string][]*placeWaiter{}
		}
		if len(p.waiting[workspaceID]) == 0 {
			p.turn = append(p.turn, workspaceID)
		}
		p.waiting[workspaceID] = append(p.waiting[workspaceID], waiter)
	}
	p.mu.Unlock()
	select {
	case <-waiter.granted:
		return true
	case <-ctx.Done():
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if at := slices.Index(p.urgent, waiter); at >= 0 {
		p.urgent = slices.Delete(p.urgent, at, at+1)
		return false
	}
	if at := slices.Index(p.waiting[workspaceID], waiter); at >= 0 {
		p.waiting[workspaceID] = slices.Delete(p.waiting[workspaceID], at, at+1)
		if len(p.waiting[workspaceID]) == 0 {
			delete(p.waiting, workspaceID)
			p.turn = slices.DeleteFunc(p.turn, func(waits string) bool { return waits == workspaceID })
		}
		return false
	}
	p.giveLocked()
	return false
}

func (p *places) give() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.giveLocked()
}

func (p *places) giveLocked() {
	if len(p.urgent) > 0 {
		close(p.urgent[0].granted)
		p.urgent = p.urgent[1:]
		return
	}
	if len(p.turn) == 0 {
		p.free++
		return
	}
	workspaceID := p.turn[0]
	p.turn = p.turn[1:]
	close(p.waiting[workspaceID][0].granted)
	p.waiting[workspaceID] = p.waiting[workspaceID][1:]
	if len(p.waiting[workspaceID]) == 0 {
		delete(p.waiting, workspaceID)
		return
	}
	p.turn = append(p.turn, workspaceID)
}

func (p *places) contended() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.urgent) > 0 || len(p.turn) > 0
}

type pause struct {
	until time.Time
	count int
}

type stepOutcome int

const (
	stepDone stepOutcome = iota
	stepPaused
	stepWaiting
)

func (c *Controller) Run(ctx context.Context, wake *dbnotify.WakeSignal) error {
	if c == nil || c.Store == nil || c.Deliverer == nil {
		return errors.New("delivery: store and deliverer are required")
	}
	maxSessions := c.Config.MaxSessions
	if maxSessions <= 0 {
		maxSessions = defaultMaxSessions
	}
	interval := c.Config.ScanInterval
	if interval <= 0 {
		interval = defaultScanInterval
	}
	c.active = map[[2]string]chan struct{}{}
	c.pauses = map[string]pause{}
	c.resting = map[[2]string]time.Time{}
	c.places = &places{free: maxSessions}
	c.failed = make(chan error, 1)
	c.freed = make(chan struct{}, 1)
	if c.Observer != nil {
		go func() {
			if err := c.Observer.Run(ctx); err != nil {
				select {
				case c.failed <- err:
				default:
				}
			}
		}()
	}
	defer c.workers.Wait()
	var heard dbnotify.WakeSnapshot
	var due time.Time
	for {
		var snapshot dbnotify.WakeSnapshot
		if wake != nil {
			snapshot = wake.Snapshot()
		}
		onlyFreed := snapshot.Ready() == heard.Ready() && time.Now().Before(due)
		heard = snapshot
		if err := c.scan(ctx, onlyFreed); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if errors.Is(err, incharge.ErrReplaced) {
				return err
			}
			c.fail(ctx, "delivery.scan.failed", "delivery_scan_failed", err)
		}
		if !onlyFreed {
			due = time.Now().Add(interval)
		}
		timer := time.NewTimer(time.Until(due))
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case err := <-c.failed:
			timer.Stop()
			return err
		case <-snapshot.Ready():
		case <-c.freed:
		case <-timer.C:
		}
		timer.Stop()
	}
}

func (c *Controller) limits() (maxWorkers, maxUrgentWorkers int) {
	maxWorkers, maxSessions := c.Config.MaxWorkers, c.Config.MaxSessions
	if maxWorkers <= 0 {
		maxWorkers = defaultMaxWorkers
	}
	if maxSessions <= 0 {
		maxSessions = defaultMaxSessions
	}
	return maxWorkers, maxWorkers + maxSessions
}

func (c *Controller) scan(ctx context.Context, onlyFreed bool) error {
	maxWorkers, maxUrgentWorkers := c.limits()
	afterWorkspaceID, afterSessionID := "", ""
	waiting := candidates{limit: maxWorkers, working: c.working(), sessions: map[string][][2]string{}}
	urgentLeft := false
	var seen, whenSpare [][2]string
	for {
		page, err := c.Store.DiscoverOwedSessions(ctx, afterWorkspaceID, afterSessionID, discoveryPageSize)
		if err != nil {
			return err
		}
		now := time.Now()
		for _, owed := range page {
			session := [2]string{owed.WorkspaceID, owed.SessionID}
			seen = append(seen, session)
			switch {
			case c.wake(session):
			case owed.Urgent && c.rests(session, now):
				whenSpare = append(whenSpare, session)
			case owed.Urgent:
				if urgentLeft || !c.start(ctx, session, maxUrgentWorkers, true) {
					urgentLeft = true
				}
			default:
				waiting.add(session)
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if len(page) < discoveryPageSize {
			break
		}
		afterWorkspaceID, afterSessionID = page[len(page)-1].WorkspaceID, page[len(page)-1].SessionID
	}
	now := time.Now()
	c.mu.Lock()
	c.urgentLeft = urgentLeft
	maps.DeleteFunc(c.resting, func(_ [2]string, until time.Time) bool { return !until.After(now) })
	c.mu.Unlock()
	c.noteOwed(ctx, seen)
	working := c.working()
	for !urgentLeft {
		next := ""
		for _, workspaceID := range waiting.order {
			if len(waiting.sessions[workspaceID]) > 0 && (next == "" || working[workspaceID] < working[next]) {
				next = workspaceID
			}
		}
		if next == "" || !c.start(ctx, waiting.sessions[next][0], maxWorkers, false) {
			break
		}
		waiting.sessions[next] = waiting.sessions[next][1:]
		working[next]++
	}
	for _, session := range whenSpare {
		if onlyFreed || urgentLeft || !c.start(ctx, session, maxUrgentWorkers, false) {
			break
		}
	}
	return nil
}

func (c *Controller) rests(session [2]string, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.resting[session].After(now)
}

func (c *Controller) working() map[string]int {
	working := map[string]int{}
	c.mu.Lock()
	defer c.mu.Unlock()
	for session := range c.active {
		working[session[0]]++
	}
	return working
}

type candidates struct {
	limit    int
	working  map[string]int
	order    []string
	sessions map[string][][2]string
	held     int
}

func (w *candidates) add(session [2]string) {
	workspaceID := session[0]
	if w.held == w.limit {
		last := -1
		for i, other := range w.order {
			if last < 0 || w.rank(other) >= w.rank(w.order[last]) {
				last = i
			}
		}
		if last < 0 || w.working[workspaceID]+len(w.sessions[workspaceID]) >= w.rank(w.order[last]) {
			return
		}
		dropped := w.order[last]
		w.sessions[dropped] = w.sessions[dropped][:len(w.sessions[dropped])-1]
		w.held--
		if len(w.sessions[dropped]) == 0 {
			delete(w.sessions, dropped)
			w.order = slices.Delete(w.order, last, last+1)
		}
	}
	if _, held := w.sessions[workspaceID]; !held {
		w.order = append(w.order, workspaceID)
	}
	w.sessions[workspaceID] = append(w.sessions[workspaceID], session)
	w.held++
}

func (w *candidates) rank(workspaceID string) int {
	return w.working[workspaceID] + len(w.sessions[workspaceID]) - 1
}

func (c *Controller) noteOwed(ctx context.Context, sessions [][2]string) {
	stalledAfter := c.Config.StalledAfter
	if stalledAfter <= 0 {
		stalledAfter = defaultStalledAfter
	}
	stalled, resumed := c.Metrics.sawOwed(sessions, time.Now(), stalledAfter)
	for _, change := range stalled {
		c.log(ctx, slog.LevelWarn, "delivery.session.stalled", slog.String("workspace.id", change.session[0]),
			slog.String("session.id", change.session[1]), slog.Int64("duration_ms", change.owed.Milliseconds()))
	}
	for _, change := range resumed {
		c.log(ctx, slog.LevelInfo, "delivery.session.resumed", slog.String("workspace.id", change.session[0]),
			slog.String("session.id", change.session[1]), slog.Int64("duration_ms", change.owed.Milliseconds()))
	}
}

func (c *Controller) wake(session [2]string) bool {
	c.mu.Lock()
	again, working := c.active[session]
	c.mu.Unlock()
	if working {
		select {
		case again <- struct{}{}:
		default:
		}
	}
	return working
}

func (c *Controller) start(ctx context.Context, session [2]string, maxWorkers int, waits bool) bool {
	c.mu.Lock()
	if _, working := c.active[session]; working {
		c.mu.Unlock()
		return true
	}
	if len(c.active) >= maxWorkers {
		c.urgentLeft = c.urgentLeft || waits
		c.mu.Unlock()
		return false
	}
	again := make(chan struct{}, 1)
	c.active[session] = again
	delete(c.resting, session)
	c.mu.Unlock()
	c.workers.Add(1)
	go func() {
		defer c.workers.Done()
		var pausedUntil time.Time
		defer func() {
			c.mu.Lock()
			delete(c.active, session)
			if !pausedUntil.IsZero() {
				c.resting[session] = pausedUntil
			}
			rescan := c.urgentLeft
			c.mu.Unlock()
			if rescan {
				select {
				case c.freed <- struct{}{}:
				default:
				}
			}
		}()
		var err error
		if pausedUntil, err = c.work(ctx, session[0], session[1], again); err != nil && ctx.Err() == nil {
			if errors.Is(err, incharge.ErrReplaced) {
				select {
				case c.failed <- err:
				default:
				}
				return
			}
			c.fail(ctx, "delivery.session.failed", "delivery_session_failed", err,
				slog.String("workspace.id", session[0]), slog.String("session.id", session[1]))
		}
	}()
	return true
}

func (c *Controller) work(ctx context.Context, workspaceID, sessionID string, again <-chan struct{}) (time.Time, error) {
	type finished struct {
		owed    deliverystore.OwedWork
		lane    string
		outcome stepOutcome
		err     error
	}
	prefix := workspaceID + "/" + sessionID + "/"
	settled := map[string]bool{}
	inFlight := map[string]bool{}
	done := make(chan finished)
	var failure error
	holding := false
	defer func() {
		if holding {
			c.places.give()
		}
	}()
	for {
		var pausedUntil time.Time
		if failure == nil && ctx.Err() == nil {
			owedWork, err := c.Store.ReadOwedWork(ctx, workspaceID, sessionID)
			if err != nil {
				failure = err
			}
			now := time.Now()
			type startable struct {
				owed deliverystore.OwedWork
				lane string
			}
			var next []startable
			for _, owed := range owedWork {
				key := prefix + owed.Key()
				lane := owed.SessionThreadID
				if owed.SessionScope() {
					lane = ""
				}
				if inFlight[lane] {
					continue
				}
				if settled[key] {
					delete(settled, key)
					if owed.Kind != deliverystore.KindRuntimeInput || !owed.Queued {
						c.pauseFor(key, owed.Tries)
						c.fail(ctx, "delivery.settled_work_still_owed", "settled_work_still_owed", errors.New("work was read as owed after its settlement was stored"), owedAttrs(owed)...)
						continue
					}
				}
				if until := c.pausedUntil(key); until.After(now) {
					if pausedUntil.IsZero() || until.Before(pausedUntil) {
						pausedUntil = until
					}
					continue
				}
				next = append(next, startable{owed: owed, lane: lane})
			}
			if err == nil {
				c.forgetPauses(prefix, owedWork)
			}
			if len(next) > 0 && !holding {
				urgent := slices.ContainsFunc(next, func(start startable) bool { return start.owed.InputKind == "interrupt_control" })
				if !c.places.take(ctx, workspaceID, urgent) {
					return time.Time{}, failure
				}
				holding = true
				continue
			}
			turnStarts := len(inFlight) == 0
			for _, start := range next {
				if inFlight[start.lane] {
					continue
				}
				if !turnStarts && start.owed.InputKind != "interrupt_control" && c.places.contended() {
					continue
				}
				inFlight[start.lane] = true
				go func() {
					outcome, err := c.step(ctx, start.owed)
					done <- finished{owed: start.owed, lane: start.lane, outcome: outcome, err: err}
				}()
			}
		}
		if len(inFlight) == 0 {
			return pausedUntil, failure
		}
		select {
		case <-again:
			continue
		case step := <-done:
			delete(inFlight, step.lane)
			key := prefix + step.owed.Key()
			switch {
			case errors.Is(step.err, incharge.ErrReplaced):
				failure = step.err
			case step.err != nil:
				c.Metrics.observe(outcomeFailed)
				c.pauseFor(key, step.owed.Tries)
				c.fail(ctx, "delivery.step.failed", "delivery_step_failed", step.err, owedAttrs(step.owed)...)
			case step.outcome == stepDone:
				c.Metrics.observe(outcomeDone)
				settled[key] = true
			default:
				c.Metrics.observe(outcomePaused)
				c.pauseFor(key, step.owed.Tries)
			}
			if len(inFlight) == 0 && holding {
				c.places.give()
				holding = false
			}
		}
	}
}

func (c *Controller) step(ctx context.Context, owed deliverystore.OwedWork) (stepOutcome, error) {
	owed.CallID = id.New("call_")
	ctx, span := workload.StartRemoteChildSpan(ctx, "delivery.deliver", owed.TraceContext)
	defer span.End()
	span.SetString("runtime.input.id", owed.RuntimeInputID)
	span.SetString("runtime.input.kind", owed.InputKind)
	if owed.Kind == deliverystore.KindRuntimeInput {
		replayed, found, err := c.Deliverer.ReplayRuntimeDeliveryFinalization(ctx, owed)
		if err != nil {
			return stepPaused, err
		}
		if found {
			c.logStep(ctx, owed, "none", "durable_replay")
			return c.apply(ctx, owed, replayed)
		}
	}
	if owed.TriesUsedUp() {
		finalized, err := c.Deliverer.FinalizeRuntimeDelivery(ctx, owed, deliverystore.RuntimeDeliveryExhaustedResult())
		if err != nil {
			return stepPaused, err
		}
		c.logStep(ctx, owed, "none", runtimeFinalizationDisposition(finalized))
		return c.apply(ctx, owed, finalized)
	}
	result, deliverErr := c.Deliverer.Deliver(ctx, owed)
	if result.Settled {
		return stepDone, deliverErr
	}
	if ctx.Err() != nil {
		return stepPaused, ctx.Err()
	}
	if deliverErr != nil {
		if errors.Is(deliverErr, incharge.ErrReplaced) {
			return stepPaused, deliverErr
		}
		if owed.Kind == deliverystore.KindRuntimeInput && owed.InputKind == "interrupt_control" {
			replayed, found, replayErr := c.Deliverer.ReplayRuntimeDeliveryFinalization(ctx, owed)
			if replayErr != nil {
				return stepPaused, replayErr
			}
			if found {
				c.logStep(ctx, owed, "runtime_transport_error", "durable_replay")
				return c.apply(ctx, owed, replayed)
			}
		}
		kind := runtimePreparationErrorKind(deliverErr)
		if owed.Kind == deliverystore.KindRuntimeConfigUpdate || waitsForRuntime(owed, kind) {
			c.logStep(ctx, owed, kind, "waiting")
			return stepWaiting, nil
		}
		c.logStep(ctx, owed, kind, "paused")
		return stepPaused, nil
	}
	if result.Waiting || shouldWaitRuntimeConfigResult(owed, result) || (result.Status == deliverystore.RuntimeDeliveryRejected && waitsForRuntime(owed, result.ErrorKind)) {
		c.logStep(ctx, owed, valueOrDefault(result.ErrorKind, "none"), "waiting")
		return stepWaiting, nil
	}
	if owed.Kind == deliverystore.KindRuntimeInput && owed.InputKind == "interrupt_control" && result.Status == deliverystore.RuntimeDeliveryRejected {
		result.Retryable = true
	}
	kind := valueOrDefault(result.ErrorKind, "none")
	if runtimeDeliveryRequiresFinalization(owed, result) {
		if owed.Kind == deliverystore.KindSessionDeleteCleanup {
			c.Metrics.observe(outcomeRefusedForGood)
			c.fail(ctx, "delivery.refused_for_good", "delivery_refused_for_good", errors.New(kind), owedAttrs(owed)...)
		}
		finalized, err := c.Deliverer.FinalizeRuntimeDelivery(ctx, owed, result)
		if err != nil {
			return stepPaused, err
		}
		result = finalized
	}
	c.logStep(ctx, owed, kind, runtimeFinalizationDisposition(result))
	return c.apply(ctx, owed, result)
}

func (c *Controller) apply(ctx context.Context, owed deliverystore.OwedWork, result deliverystore.RuntimeDeliveryResult) (stepOutcome, error) {
	if result.Settled {
		return stepDone, nil
	}
	switch result.Status {
	case deliverystore.RuntimeDeliveryAuthorityLost:
		return stepPaused, nil
	case deliverystore.RuntimeDeliveryAccepted, deliverystore.RuntimeDeliveryDuplicate:
		return stepDone, c.Store.SettleOwedWork(ctx, owed)
	case deliverystore.RuntimeDeliveryRejected:
		if result.Retryable {
			return stepPaused, nil
		}
		c.Metrics.observe(outcomeRefusedForGood)
		c.fail(ctx, "delivery.refused_for_good", "delivery_refused_for_good", errors.New(valueOrDefault(result.ErrorKind, "runtime_rejected_input")), owedAttrs(owed)...)
		return stepDone, c.Store.SettleOwedWork(ctx, owed)
	case deliverystore.RuntimeDeliveryBarrierStale:
		return stepPaused, errors.New("a delivery held back by an interrupt was not stored in one transaction")
	default:
		c.Metrics.observe(outcomeRefusedForGood)
		c.fail(ctx, "delivery.refused_for_good", "delivery_refused_for_good", errors.New("invalid_runtime_response"), owedAttrs(owed)...)
		return stepDone, c.Store.SettleOwedWork(ctx, owed)
	}
}

func runtimeDeliveryRequiresFinalization(owed deliverystore.OwedWork, result deliverystore.RuntimeDeliveryResult) bool {
	if result.Status == deliverystore.RuntimeDeliveryBarrierStale {
		return owed.Kind == deliverystore.KindRuntimeInput && owed.InputKind != "interrupt_control"
	}
	if result.Status != deliverystore.RuntimeDeliveryRejected || result.Retryable {
		return false
	}
	if owed.Kind == deliverystore.KindRuntimeInput {
		return owed.InputKind != "interrupt_control"
	}
	return owed.Kind == deliverystore.KindRuntimeRecovery || owed.Kind == deliverystore.KindSessionDeleteCleanup
}

func shouldWaitRuntimeConfigResult(owed deliverystore.OwedWork, result deliverystore.RuntimeDeliveryResult) bool {
	return owed.Kind == deliverystore.KindRuntimeConfigUpdate && result.Status == deliverystore.RuntimeDeliveryRejected &&
		(result.Retryable || result.ErrorKind == invalidRuntimeResponse().ErrorKind)
}

func waitsForRuntime(owed deliverystore.OwedWork, preparationKind string) bool {
	if owed.Kind != deliverystore.KindRuntimeInput && owed.Kind != deliverystore.KindRuntimeRecovery || owed.InputKind == "interrupt_control" {
		return false
	}
	switch preparationKind {
	case "runtime_placement_unavailable", "runtime_binding_not_available", "runtime_binding_retired":
		return true
	}
	return false
}

func runtimePreparationErrorKind(err error) string {
	var preparation runtimecontrol.PreparationError
	if errors.As(err, &preparation) && preparation.Kind != "" {
		return preparation.Kind
	}
	return "runtime_transport_error"
}

func runtimeFinalizationDisposition(result deliverystore.RuntimeDeliveryResult) string {
	if result.ErrorKind != "" {
		return string(result.Status) + ":" + result.ErrorKind
	}
	if result.Status == "" {
		return "none"
	}
	return string(result.Status)
}

func (c *Controller) pausedUntil(key string) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.pauses[key].until
}

func (c *Controller) pauseFor(key string, tries int32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry := c.pauses[key]
	entry.count++
	steps := max(entry.count, int(tries))
	limit := pauseBase
	for step := 1; step < steps && limit < pauseMaximum; step++ {
		limit *= 2
	}
	limit = min(limit, pauseMaximum)
	entry.until = time.Now().Add(time.Duration(rand.Int64N(int64(limit) + 1))) //nolint:gosec
	c.pauses[key] = entry
}

func (c *Controller) forgetPauses(prefix string, owedWork []deliverystore.OwedWork) {
	still := make(map[string]bool, len(owedWork))
	for _, owed := range owedWork {
		still[prefix+owed.Key()] = true
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for key := range c.pauses {
		if len(key) > len(prefix) && key[:len(prefix)] == prefix && !still[key] {
			delete(c.pauses, key)
		}
	}
}

func owedAttrs(owed deliverystore.OwedWork) []any {
	return []any{
		slog.String("component", agentcontroller.ServiceName),
		slog.String("workspace.id", owed.WorkspaceID),
		slog.String("session.id", owed.SessionID),
		slog.String("thread.id", owed.SessionThreadID),
		slog.String("delivery.kind", owed.Kind),
		slog.String("runtime.input.id", owed.RuntimeInputID),
		slog.String("runtime.input.kind", owed.InputKind),
		slog.Int("delivery.tries", int(owed.Tries)),
		slog.Int("delivery.max_tries", int(owed.MaxTries)),
	}
}

func (c *Controller) logStep(ctx context.Context, owed deliverystore.OwedWork, preparationKind string, disposition string) {
	c.log(ctx, slog.LevelInfo, "delivery.step", append(owedAttrs(owed),
		slog.String("operation", "delivery.step"),
		slog.String("event.kind", "delivery_step"),
		slog.String("preparation.error_kind", preparationKind),
		slog.String("finalization.disposition", disposition),
	)...)
}

func (c *Controller) fail(ctx context.Context, event, code string, err error, attrs ...any) {
	if c == nil || c.Logger == nil {
		return
	}
	defer func() { _ = recover() }()
	workload.WriteFailure(ctx, c.Logger, event, code, workload.CauseOf(err), attrs...)
}

func (c *Controller) log(ctx context.Context, level slog.Level, message string, attrs ...any) {
	if c == nil || c.Logger == nil {
		return
	}
	defer func() { _ = recover() }()
	c.Logger.Log(ctx, level, message, attrs...)
}
