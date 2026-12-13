package integration

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	providergatewayv1 "github.com/tetral-ai/tetral/services/gateway/gen/tetral/provider_gateway/v1"
)

func (c *engineChain) followFeed(key, session string) *followedEvents {
	c.t.Helper()
	stream := c.follow(key, session)
	stream.after = int64(c.count(`SELECT coalesce(max(stream_position), 0) FROM session_event_stream_changes WHERE session_id = $1`, session))
	return stream
}

type watchedFeed struct {
	id, marker string
	streams    []*followedEvents
}

type feedChange struct {
	position       int64
	id, kind       string
	deferred, ends bool
}

type streamFacts struct {
	after     int64
	closed    bool
	delivered []map[string]any
}

type feedFacts struct {
	id, marker string
	listed     []map[string]any
	stored     []string
	changes    []feedChange
	published  map[string][]string
	streams    []streamFacts
	untaken    int
}

type reconciliation struct {
	feeds    []feedFacts
	finishes map[string]int
	askedBy  map[string]int
	requests map[string]string
	answered map[string]int
	ran      map[string]string
	uses     map[string]string
}

func (r reconciliation) copied() reconciliation {
	doctored := reconciliation{finishes: maps.Clone(r.finishes), askedBy: maps.Clone(r.askedBy), requests: maps.Clone(r.requests), answered: maps.Clone(r.answered), ran: maps.Clone(r.ran), uses: maps.Clone(r.uses)}
	for _, feed := range r.feeds {
		feed.listed, feed.stored = slices.Clone(feed.listed), slices.Clone(feed.stored)
		streams := make([]streamFacts, 0, len(feed.streams))
		for _, stream := range feed.streams {
			delivered := make([]map[string]any, 0, len(stream.delivered))
			for _, event := range stream.delivered {
				delivered = append(delivered, maps.Clone(event))
			}
			stream.delivered = delivered
			streams = append(streams, stream)
		}
		feed.streams = streams
		doctored.feeds = append(doctored.feeds, feed)
	}
	return doctored
}

func (c *engineChain) reconciles(key string, feeds []watchedFeed, gateway *relay, arrivals []providerArrival, ran map[string]string) reconciliation {
	c.t.Helper()
	r := reconciliation{finishes: map[string]int{}, askedBy: map[string]int{}, requests: map[string]string{}, answered: map[string]int{}, ran: ran, uses: map[string]string{}}
	ids := make([]string, 0, len(feeds))
	for _, feed := range feeds {
		ids = append(ids, feed.id)
		facts := feedFacts{id: feed.id, marker: feed.marker}
		deadline := time.Now().Add(30 * time.Second)
		for {
			facts.changes, facts.published = c.feedChanges(feed.id)
			facts.streams = nil
			for _, stream := range feed.streams {
				stream.mu.Lock()
				delivered := slices.Clone(stream.order)
				stream.mu.Unlock()
				closed := false
				select {
				case <-stream.closed:
					closed = true
				default:
				}
				facts.streams = append(facts.streams, streamFacts{after: stream.after, closed: closed, delivered: delivered})
			}
			if len(streamProblems(facts)) == 0 || time.Now().After(deadline) {
				break
			}
			<-time.After(100 * time.Millisecond)
		}
		facts.listed = c.sessionEvents(key, feed.id)
		facts.stored = c.storedPublicEvents(feed.id)
		facts.untaken = c.count(`SELECT count(*) FROM session_runtime_inbox WHERE session_id = $1
			AND status IN ('queued', 'delivering', 'accepted') AND input_kind NOT IN ('machine_message', 'drive_sync')`, feed.id)
		r.feeds = append(r.feeds, facts)
	}
	for _, call := range gateway.callsOf("StreamProviderRequest") {
		asked := decoded(c.t, call.request, &providergatewayv1.ProviderRequest{})
		if !slices.Contains(ids, asked.GetSessionId()) {
			continue
		}
		r.finishes[asked.GetModelRequestId()] += 0
		for _, answer := range call.answers {
			if decoded(c.t, answer, &providergatewayv1.ProviderStreamEvent{}).GetFinish() != nil {
				r.finishes[asked.GetModelRequestId()]++
			}
		}
		if asked.GetRequestKind() != providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER {
			r.askedBy[asked.GetSessionId()]++
		}
	}
	c.eachRow(`SELECT model_request_id, session_id FROM session_model_requests WHERE session_id = ANY($1)`, []any{ids}, func(columns []string) {
		r.requests[columns[0]] = columns[1]
	})
	c.eachRow(`SELECT event_id, session_id FROM session_events WHERE type = 'agent.tool_use' AND session_id = ANY($1)`, []any{ids}, func(columns []string) {
		r.uses[columns[0]] = columns[1]
	})
	for _, arrival := range arrivals {
		if arrival.Role != "reviewer" && arrival.Finished && arrival.Decision != "" && arrival.Decision != "rate limit" && !strings.HasPrefix(arrival.Decision, "cut") {
			r.answered[arrival.Session]++
		}
	}
	return r
}

func (c *engineChain) eachRow(query string, args []any, take func(columns []string)) {
	c.t.Helper()
	rows, err := c.admin.Query(query, args...)
	if err != nil {
		c.t.Fatalf("%s: %v", query, err)
	}
	defer func() { _ = rows.Close() }()
	shape, err := rows.Columns()
	if err != nil {
		c.t.Fatal(err)
	}
	for rows.Next() {
		columns := make([]string, len(shape))
		into := make([]any, len(shape))
		for at := range columns {
			into[at] = &columns[at]
		}
		if err := rows.Scan(into...); err != nil {
			c.t.Fatal(err)
		}
		take(columns)
	}
	if err := rows.Err(); err != nil {
		c.t.Fatal(err)
	}
}

func (c *engineChain) feedChanges(session string) ([]feedChange, map[string][]string) {
	c.t.Helper()
	var changes []feedChange
	c.eachRow(`SELECT c.stream_position::text, c.event_id, e.type,
	        (e.type = 'agent.message' AND e.model_request_id IS NOT NULL)::text,
	        (e.type = 'span.model_request_end' AND e.model_request_id IS NOT NULL)::text
	   FROM session_event_stream_changes c
	   JOIN session_events e ON e.workspace_id = c.workspace_id AND e.session_id = c.session_id
	    AND e.session_thread_id IS NOT DISTINCT FROM c.session_thread_id AND e.event_id = c.event_id AND e.visibility = 'public'
	   LEFT JOIN session_threads t ON t.workspace_id = c.workspace_id AND t.session_id = c.session_id AND t.id = c.session_thread_id
	  WHERE c.session_id = $1 AND c.visibility = 'public' AND c.session_visible
	    AND (c.session_thread_id IS NULL OR (t.visibility = 'public' AND t.role <> 'approval_reviewer'))
	  ORDER BY c.stream_position`, []any{session}, func(columns []string) {
		var position int64
		_, _ = fmt.Sscan(columns[0], &position)
		changes = append(changes, feedChange{position: position, id: columns[1], kind: columns[2], deferred: columns[3] == "true", ends: columns[4] == "true"})
	})
	published := map[string][]string{}
	c.eachRow(`SELECT ended.event_id, m.event_id
	   FROM session_events ended
	   JOIN session_model_requests request ON request.workspace_id = ended.workspace_id AND request.session_id = ended.session_id
	    AND request.model_request_id = ended.model_request_id AND request.request_kind = 'agent_provider_request'
	   JOIN session_events m ON m.workspace_id = ended.workspace_id AND m.session_id = ended.session_id AND m.session_thread_id = ended.session_thread_id
	    AND m.model_request_id = ended.model_request_id AND m.type = 'agent.message' AND m.visibility = 'public' AND m.session_visible
	    AND m.sequence < ended.sequence
	  WHERE ended.session_id = $1 AND ended.type = 'span.model_request_end'
	  ORDER BY ended.event_id, m.sequence`, []any{session}, func(columns []string) {
		published[columns[0]] = append(published[columns[0]], columns[1])
	})
	return changes, published
}

func (c *engineChain) storedPublicEvents(session string) []string {
	c.t.Helper()
	var stored []string
	c.eachRow(`SELECT e.event_id FROM session_events e
	   LEFT JOIN session_threads t ON t.workspace_id = e.workspace_id AND t.session_id = e.session_id AND t.id = e.session_thread_id
	  WHERE e.session_id = $1 AND e.visibility = 'public' AND e.session_visible
	    AND (e.session_thread_id IS NULL OR (t.visibility = 'public' AND t.role <> 'approval_reviewer'))
	  ORDER BY e.insert_stream_position, e.event_id`, []any{session}, func(columns []string) {
		stored = append(stored, columns[0])
	})
	return stored
}

func (f feedFacts) expected(from int) []string {
	var ids []string
	for _, change := range f.changes[from:] {
		switch {
		case change.deferred:
		case change.ends:
			ids = append(append(ids, f.published[change.id]...), change.id)
		default:
			ids = append(ids, change.id)
		}
	}
	return ids
}

func (f feedFacts) matched(nth int) (int, bool) {
	stream := f.streams[nth]
	delivered := make([]string, 0, len(stream.delivered))
	for _, event := range stream.delivered {
		id, _ := event["id"].(string)
		delivered = append(delivered, id)
	}
	open := len(f.changes)
	for at, change := range f.changes {
		if change.position > stream.after {
			open = at
			break
		}
	}
	whole := nth == len(f.streams)-1
	for from := open; from >= 0; from-- {
		want := f.expected(from)
		if slices.Equal(delivered, want) || (!whole && len(delivered) <= len(want) && slices.Equal(delivered, want[:len(delivered)])) {
			return from, true
		}
	}
	return open, false
}

func streamProblems(feed feedFacts) []string {
	var problems []string
	for nth, stream := range feed.streams {
		if nth == len(feed.streams)-1 && stream.closed {
			problems = append(problems, fmt.Sprintf("the last stream of %s closed while its Engine ran", feed.marker))
		}
		from, ok := feed.matched(nth)
		if ok {
			continue
		}
		want := feed.expected(from)
		at := 0
		for at < len(stream.delivered) && at < len(want) && stream.delivered[at]["id"] == want[at] {
			at++
		}
		kinds := map[string]string{}
		for _, change := range feed.changes {
			kinds[change.id] = change.kind
		}
		var got, owed []string
		for _, event := range stream.delivered[at:min(at+4, len(stream.delivered))] {
			got = append(got, fmt.Sprintf("%v %v", event["type"], event["id"]))
		}
		for _, id := range want[at:min(at+4, len(want))] {
			owed = append(owed, kinds[id]+" "+id)
		}
		problems = append(problems, fmt.Sprintf("the stream %d of %s delivered %d events and its changes since it opened give %d; from the %dth it delivered %v where its changes give %v",
			nth+1, feed.marker, len(stream.delivered), len(want), at+1, got, owed))
	}
	return problems
}

func judgeTheFeeds(r reconciliation) []string {
	var problems []string
	owner := map[string]string{}
	for _, feed := range r.feeds {
		for _, event := range feed.listed {
			id, _ := event["id"].(string)
			if earlier, seen := owner[id]; seen {
				problems = append(problems, fmt.Sprintf("the event %s is listed by %s and by %s", id, earlier, feed.marker))
			}
			owner[id] = feed.marker
		}
	}
	for _, feed := range r.feeds {
		problems = append(problems, judgeAFeed(feed, r.feeds)...)
	}
	for id, finishes := range r.finishes {
		if finishes > 1 {
			problems = append(problems, fmt.Sprintf("the Gateway finished the model request %s %d times", id, finishes))
		}
		if _, stored := r.requests[id]; !stored {
			problems = append(problems, fmt.Sprintf("the model request %s went to the Gateway and is not stored", id))
		}
	}
	for _, feed := range r.feeds {
		if r.answered[feed.marker] > r.askedBy[feed.id] {
			problems = append(problems, fmt.Sprintf("the provider answered %d requests of %s and its Runtimes asked the Gateway %d times", r.answered[feed.marker], feed.marker, r.askedBy[feed.id]))
		}
	}
	for use, session := range r.ran {
		if r.uses[use] != session {
			problems = append(problems, fmt.Sprintf("a machine ran the call %s for the Session %s, and that Session stores no such call", use, session))
		}
	}
	slices.Sort(problems)
	return problems
}

func judgeAFeed(feed feedFacts, feeds []feedFacts) []string {
	problems := streamProblems(feed)
	listed := make([]string, 0, len(feed.listed))
	shown := map[string]map[string]any{}
	for _, event := range feed.listed {
		id, _ := event["id"].(string)
		listed = append(listed, id)
		shown[id] = event
		body, _ := json.Marshal(event)
		for _, other := range feeds {
			if other.id != feed.id && strings.Contains(string(body), other.id) {
				problems = append(problems, fmt.Sprintf("%s lists the event %s, which names %s", feed.marker, id, other.marker))
			}
		}
	}
	if !slices.Equal(listed, feed.stored) {
		problems = append(problems, fmt.Sprintf("the list of %s shows %d events and the store holds %d public ones in another order or set: listed only %v, stored only %v",
			feed.marker, len(listed), len(feed.stored), without(listed, feed.stored), without(feed.stored, listed)))
	}
	if len(feed.streams) > 0 {
		latest := map[string]map[string]any{}
		for _, event := range feed.streams[len(feed.streams)-1].delivered {
			id, _ := event["id"].(string)
			latest[id] = event
		}
		for id, delivered := range latest {
			listedEvent, ok := shown[id]
			if !ok {
				continue
			}
			for _, field := range []string{"type", "processed_at", "delivery_status"} {
				if fmt.Sprint(delivered[field]) != fmt.Sprint(listedEvent[field]) {
					problems = append(problems, fmt.Sprintf("the last stream of %s last delivered the event %s with %s %v and its list shows %v", feed.marker, id, field, delivered[field], listedEvent[field]))
				}
			}
		}
	}
	if feed.untaken != 0 {
		problems = append(problems, fmt.Sprintf("%s holds %d inputs no Runtime took", feed.marker, feed.untaken))
	}
	return problems
}

func without(these, those []string) []string {
	var left []string
	for _, id := range these {
		if !slices.Contains(those, id) {
			left = append(left, id)
		}
	}
	return left
}

func theReconciliationCatches(t *testing.T, r reconciliation) {
	t.Helper()
	if problems := judgeTheFeeds(r); len(problems) != 0 {
		t.Fatalf("the reconciliation to doctor already names %q", problems)
	}
	catches := func(what string, doctored reconciliation, want string) {
		t.Helper()
		for _, problem := range judgeTheFeeds(doctored) {
			if strings.Contains(problem, want) {
				return
			}
		}
		t.Errorf("with %s the reconciliation names %q; want a problem that says %q", what, judgeTheFeeds(doctored), want)
	}
	if len(r.feeds) < 2 {
		t.Fatalf("the reconciliation has %d feeds to doctor; want two", len(r.feeds))
	}
	feed, nth := 0, 0
	for at, f := range r.feeds {
		for n, stream := range f.streams {
			if len(stream.delivered) > len(r.feeds[feed].streams[nth].delivered) {
				feed, nth = at, n
			}
		}
	}
	other := (feed + 1) % len(r.feeds)
	if len(r.feeds[feed].listed) == 0 || len(r.feeds[other].listed) == 0 {
		t.Fatalf("the Sessions %s and %s list nothing to doctor", r.feeds[feed].marker, r.feeds[other].marker)
	}
	var firsts []int
	seen := map[any]bool{}
	for at, event := range r.feeds[feed].streams[nth].delivered {
		if !seen[event["id"]] {
			seen[event["id"]] = true
			firsts = append(firsts, at)
		}
	}
	if len(firsts) < 3 {
		t.Fatalf("the longest stream delivered %d events to doctor; want three", len(firsts))
	}
	marker := r.feeds[feed].marker
	theStream := fmt.Sprintf("the stream %d of %s", nth+1, marker)

	doctored := r.copied()
	doctored.feeds[other].listed = append(doctored.feeds[other].listed, doctored.feeds[feed].listed[0])
	catches("an event of one Session listed by another", doctored, "is listed by")

	doctored = r.copied()
	doctored.feeds[feed].stored = doctored.feeds[feed].stored[:len(doctored.feeds[feed].stored)-1]
	catches("an event listed and not stored", doctored, "the store holds")

	doctored = r.copied()
	doctored.feeds[feed].streams[nth].delivered = slices.Insert(doctored.feeds[feed].streams[nth].delivered, firsts[1], maps.Clone(r.feeds[other].listed[0]))
	catches("a stream that delivers an event of another Session", doctored, theStream)

	doctored = r.copied()
	stream := doctored.feeds[feed].streams[nth].delivered
	stream[firsts[1]], stream[firsts[2]] = stream[firsts[2]], stream[firsts[1]]
	catches("a stream that delivers two events in another order than their changes", doctored, theStream)

	doctored = r.copied()
	doctored.feeds[feed].streams[nth].delivered = slices.Delete(doctored.feeds[feed].streams[nth].delivered, firsts[1], firsts[1]+1)
	catches("a stream that skipped an event between two it delivered", doctored, theStream)

	doctored = r.copied()
	doctored.feeds[feed].streams[nth].delivered = slices.Insert(doctored.feeds[feed].streams[nth].delivered, firsts[1], maps.Clone(r.feeds[feed].streams[nth].delivered[firsts[1]]))
	catches("a stream that delivered an event twice for one change", doctored, theStream)

	doctored = r.copied()
	lastly := doctored.feeds[feed].streams[len(doctored.feeds[feed].streams)-1].delivered
	if len(lastly) == 0 {
		t.Fatalf("the last stream of %s delivered nothing to doctor", marker)
	}
	lastly[len(lastly)-1]["processed_at"] = "doctored"
	catches("a stream whose last delivery of an event differs from its list", doctored, "and its list shows")

	doctored = r.copied()
	doctored.feeds[feed].untaken = 1
	catches("an input no Runtime took", doctored, "inputs no Runtime took")

	asked := ""
	for id := range r.finishes {
		asked = id
		break
	}
	if asked == "" {
		t.Fatal("no model request went to the Gateway to doctor")
	}
	doctored = r.copied()
	doctored.finishes[asked] = 2
	catches("a model request the Gateway finished twice", doctored, "the Gateway finished the model request")

	doctored = r.copied()
	delete(doctored.requests, asked)
	catches("a model request at the Gateway that is not stored", doctored, "is not stored")

	doctored = r.copied()
	doctored.answered[marker] = r.askedBy[r.feeds[feed].id] + 1
	catches("more answers at the provider than requests at the Gateway", doctored, "the provider answered")

	use := ""
	for id := range r.ran {
		use = id
		break
	}
	if use == "" {
		t.Fatal("no machine ran a call to doctor")
	}
	doctored = r.copied()
	delete(doctored.uses, use)
	catches("a call a machine ran that no Session stores", doctored, "stores no such call")
}
