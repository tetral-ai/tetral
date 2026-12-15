package delivery

import (
	"context"
	"fmt"
	"reflect"
	"runtime"
	"slices"
	"testing"
)

func (p *places) waiters() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := len(p.urgent)
	for _, waiting := range p.waiting {
		n += len(waiting)
	}
	return n
}

func (p *places) left() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.free
}

func awaitWaiters(p *places, n int) {
	for p.waiters() != n {
		runtime.Gosched()
	}
}

func TestAFreedDeliveryPlaceGoesToAnInterruptFirstThenToTheWorkspacesInTurnAndAWaiterThatGaveUpTakesNone(t *testing.T) {
	t.Parallel()
	p := &places{free: 1}
	if !p.take(context.Background(), "ws_a", false) || p.contended() {
		t.Fatal("the one free place was not taken at once")
	}
	took := make(chan string)
	gaveUp := make(chan string)
	abandon, abandoned := context.WithCancel(context.Background())
	for n, waiter := range []struct {
		name, workspace string
		urgent          bool
		ctx             context.Context
	}{
		{"a2", "ws_a", false, context.Background()},
		{"a3", "ws_a", false, context.Background()},
		{"b1", "ws_b", false, context.Background()},
		{"a4", "ws_a", false, context.Background()},
		{"b2 that gives up", "ws_b", false, abandon},
		{"c1", "ws_c", false, context.Background()},
		{"the interrupt of a", "ws_a", true, context.Background()},
		{"the interrupt of b that gives up", "ws_b", true, abandon},
		{"the interrupt of c", "ws_c", true, context.Background()},
	} {
		go func() {
			if p.take(waiter.ctx, waiter.workspace, waiter.urgent) {
				took <- waiter.name
				return
			}
			gaveUp <- waiter.name
		}()
		awaitWaiters(p, n+1)
	}
	if !p.contended() {
		t.Fatal("with nine waiters the places are not contended")
	}
	abandoned()
	left := []string{<-gaveUp, <-gaveUp}
	slices.Sort(left)
	if want := []string{"b2 that gives up", "the interrupt of b that gives up"}; !reflect.DeepEqual(left, want) || p.waiters() != 7 {
		t.Fatalf("%q gave up and %d wait; want %q, the two whose caller left, and seven", left, p.waiters(), want)
	}
	var order []string
	for range 7 {
		p.give()
		order = append(order, <-took)
	}
	if want := []string{"the interrupt of a", "the interrupt of c", "a2", "b1", "c1", "a3", "a4"}; !reflect.DeepEqual(order, want) {
		t.Fatalf("the freed place went to %q; want %q", order, want)
	}
	if p.give(); p.left() != 1 || p.contended() {
		t.Fatalf("with every waiter served %d places are free and contended is %t; want the one place free", p.left(), p.contended())
	}
}

func TestAPlaceGivenToAWaiterAtTheMomentItsCallerLeavesIsNeverLost(t *testing.T) {
	t.Parallel()
	p := &places{free: 1}
	outcomes := map[bool]int{}
	for range 2000 {
		if !p.take(context.Background(), "ws_a", false) {
			t.Fatal("the free place was not taken")
		}
		ctx, leave := context.WithCancel(context.Background())
		took := make(chan bool)
		go func() { took <- p.take(ctx, "ws_b", false) }()
		awaitWaiters(p, 1)
		leave()
		p.give()
		granted := <-took
		outcomes[granted]++
		if granted {
			p.give()
		}
		if p.left() != 1 || p.waiters() != 0 {
			t.Fatalf("after a waiter that took the place %t there are %d free places and %d waiters; want one and none", granted, p.left(), p.waiters())
		}
	}
	t.Logf("the waiter took the place %d times and left without it %d times", outcomes[true], outcomes[false])
}

func TestAScanHoldsNoMoreWaitingSessionsThanItsWorkersAndKeepsThoseWithTheFewestAheadOfThemInTheirWorkspace(t *testing.T) {
	t.Parallel()
	held := candidates{limit: 4, working: map[string]int{"busy": 3}, sessions: map[string][][2]string{}}
	kept := func() []string {
		var sessions []string
		for _, workspace := range held.order {
			for _, session := range held.sessions[workspace] {
				sessions = append(sessions, session[1])
			}
		}
		return sessions
	}
	offered := map[string]int{}
	for _, workspace := range []string{"busy", "busy", "big", "big", "big", "big", "big", "big", "quiet", "busy", "other"} {
		held.add([2]string{workspace, fmt.Sprintf("%s-%d", workspace, offered[workspace])})
		offered[workspace]++
		if now := kept(); len(now) > held.limit {
			t.Fatalf("the scan holds %q for its %d workers; want no more than they take", now, held.limit)
		}
	}
	if got, want := kept(), []string{"big-0", "big-1", "quiet-0", "other-0"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("with three Sessions of busy at work the scan holds %q; want %q, the four with the fewest of their workspace at work or held before them", got, want)
	}
}
