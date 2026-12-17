//go:build default_age

package integration

import (
	"fmt"
	"testing"
	"time"
)

const (
	defaultConnectionAge  = 5 * time.Minute
	connectionAgeSpread   = 45 * time.Second
	roundsAfterRetirement = 2
	replyHeldFor          = 8 * time.Second
)

func TestRepliesThatOverlapTheDefaultGreatestAgeOfAGatewayConnectionAreEachAskedOnceAndAnswered(t *testing.T) {
	besideOtherTests(t)
	r := newConversationThatRetires(t)
	sessions := []string{r.c.createSession(r.key, r.agent), r.c.createSession(r.key, r.agent)}
	want := [][]string{{"session.thread_created"}, {"session.thread_created"}}
	began := time.Now()
	var asked []string
	send := func(turn int) {
		id := fmt.Sprintf("turn %03d", turn)
		r.provider.holds(id, "question "+id, "reply "+id)
		r.c.sendMessage(r.key, sessions[turn%2], "question "+id)
		r.provider.reached(id, "arrived", 30*time.Second)
		asked = append(asked, id)
		want[turn%2] = append(want[turn%2], answered("question "+id, "reply "+id)...)
	}
	finish := func(turn int) {
		id := fmt.Sprintf("turn %03d", turn)
		r.provider.release(id)
		r.provider.reached(id, "finished", 30*time.Second)
		r.c.awaitRest(r.key, sessions[turn%2])
	}
	retiredAt, after := time.Duration(0), 0
	send(0)
	for turn := 1; after < roundsAfterRetirement; turn++ {
		send(turn)
		connections := r.toGateway.connectionsOf("StreamProviderRequest", nil)
		if retiredAt == 0 && connections[turn] != connections[turn-1] {
			retiredAt = time.Since(began)
			if !r.toGateway.carriesAnOpen("StreamProviderRequest", connections[turn-1]) {
				t.Fatalf("turn %d went over connection %d when connection %d carried no reply; want the retirement under an open reply", turn, connections[turn], connections[turn-1])
			}
		}
		if retiredAt != 0 {
			after++
		} else if time.Since(began) > defaultConnectionAge+connectionAgeSpread {
			t.Fatalf("after %s every request still goes over the connections %v; want the Gateway to have retired the first", time.Since(began), connections)
		}
		time.Sleep(replyHeldFor)
		finish(turn - 1)
		if after == roundsAfterRetirement {
			finish(turn)
		}
	}
	if retiredAt < defaultConnectionAge-connectionAgeSpread {
		t.Fatalf("the Gateway retired the connection after %s; want its default age of %s", retiredAt, defaultConnectionAge)
	}
	t.Logf("the Gateway retired the connection after %s, under an open reply", retiredAt.Round(time.Second))
	for i, session := range sessions {
		r.awaitTranscript(session, 30*time.Second, want[i]...)
	}
	r.theModelWasAsked(asked...)
}

func (p *retiringPeer) carriesAnOpen(method string, connection int) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, stream := range p.arrived {
		if stream.method == method && stream.connection.order == connection && !stream.ended {
			return true
		}
	}
	return false
}
