package integration

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/eventwire"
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
	projected  map[string]string
	changes    []feedChange
	published  map[string][]string
	streams    []streamFacts
	untaken    int
}

type askedRequest struct {
	id, session, marker string
	inputs              []string
	finished            bool
}

type arrivedAttempt struct {
	session, body string
	answered, cut bool
}

type reconciliation struct {
	feeds    []feedFacts
	finishes map[string]int
	asked    []askedRequest
	arrived  []arrivedAttempt
	requests map[string]string
	ran      map[string]string
	uses     map[string]string
}

func (r reconciliation) copied() reconciliation {
	doctored := reconciliation{finishes: maps.Clone(r.finishes), asked: slices.Clone(r.asked), arrived: slices.Clone(r.arrived), requests: maps.Clone(r.requests), ran: maps.Clone(r.ran), uses: maps.Clone(r.uses)}
	for _, feed := range r.feeds {
		feed.listed, feed.stored, feed.projected = slices.Clone(feed.listed), slices.Clone(feed.stored), maps.Clone(feed.projected)
		listed := make([]map[string]any, 0, len(feed.listed))
		for _, event := range feed.listed {
			listed = append(listed, maps.Clone(event))
		}
		feed.listed = listed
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
	r := reconciliation{finishes: map[string]int{}, requests: map[string]string{}, ran: ran, uses: map[string]string{}}
	ids := make([]string, 0, len(feeds))
	markers := map[string]string{}
	for _, feed := range feeds {
		ids = append(ids, feed.id)
		markers[feed.marker] = feed.id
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
		facts.stored, facts.projected = c.storedPublicEvents(feed.id)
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
		finished := false
		for _, answer := range call.answers {
			if decoded(c.t, answer, &providergatewayv1.ProviderStreamEvent{}).GetFinish() != nil {
				r.finishes[asked.GetModelRequestId()]++
				finished = true
			}
		}
		if asked.GetRequestKind() != providergatewayv1.ProviderRequestKind_PROVIDER_REQUEST_KIND_APPROVAL_REVIEWER {
			marker := ""
			for named, id := range markers {
				if id == asked.GetSessionId() {
					marker = named
				}
			}
			r.asked = append(r.asked, askedRequest{id: asked.GetModelRequestId(), session: asked.GetSessionId(), marker: marker, inputs: inputsOf(asked), finished: finished})
		}
	}
	c.eachRow(`SELECT model_request_id, session_id FROM session_model_requests WHERE session_id = ANY($1)`, []any{ids}, func(columns []string) {
		r.requests[columns[0]] = columns[1]
	})
	c.eachRow(`SELECT tool_use_event_id, session_id, tool_name, input_json
	   FROM session_runtime_tool_results WHERE tool_kind = 'machine_tool' AND session_id = ANY($1)`, []any{ids}, func(columns []string) {
		r.uses[columns[0]] = ranCall(columns[1], columns[2], json.RawMessage(columns[3]))
	})
	for _, arrival := range arrivals {
		session, ours := markers[arrival.Session]
		if arrival.Role == "reviewer" || !ours {
			continue
		}
		answered := arrival.Finished && arrival.Decision != "" && arrival.Decision != "rate limit" && !strings.HasPrefix(arrival.Decision, "cut")
		r.arrived = append(r.arrived, arrivedAttempt{session: session, body: arrival.Body, answered: answered, cut: arrival.Finished && strings.HasPrefix(arrival.Decision, "cut")})
	}
	return r
}

func ranCall(session, tool string, input json.RawMessage) string {
	var decoded any
	if err := json.Unmarshal(input, &decoded); err != nil {
		return session + " " + tool + " " + string(input)
	}
	canonical, _ := json.Marshal(decoded)
	return session + " " + tool + " " + string(canonical)
}

func asJSONText(text string) string {
	var encoded bytes.Buffer
	encoder := json.NewEncoder(&encoded)
	encoder.SetEscapeHTML(false)
	_ = encoder.Encode(text)
	quoted := strings.TrimSpace(encoded.String())
	return quoted[1 : len(quoted)-1]
}

func inputsOf(asked *providergatewayv1.ProviderRequest) []string {
	var inputs []string
	for _, entry := range asked.GetContext() {
		for _, item := range entry.GetContent() {
			switch {
			case strings.TrimSpace(item.GetText().GetText()) != "":
				inputs = append(inputs, asJSONText(item.GetText().GetText()))
			case item.GetToolCall() != nil:
				inputs = append(inputs, asJSONText(item.GetToolCall().GetModelToolCallId()))
			case item.GetToolResult() != nil:
				inputs = append(inputs, asJSONText(item.GetToolResult().GetModelToolCallId()))
			}
		}
	}
	return inputs
}

func (a arrivedAttempt) holds(request askedRequest) bool {
	if len(request.inputs) > 0 && !strings.Contains(a.body, request.inputs[len(request.inputs)-1]) {
		return false
	}
	for _, input := range request.inputs {
		if !strings.Contains(a.body, input) {
			return false
		}
	}
	return true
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

func (c *engineChain) storedPublicEvents(session string) ([]string, map[string]string) {
	c.t.Helper()
	var stored []string
	projected := map[string]string{}
	attachments := map[string]string{}
	c.eachRow(`SELECT attachment_id, media_type || ' ' || content_sha256 FROM session_attachments WHERE session_id = $1`, []any{session}, func(columns []string) {
		attachments[columns[0]] = columns[1]
	})
	c.eachRow(`SELECT e.event_id, e.type, coalesce(e.payload_json::text, ''),
	        CASE WHEN e.session_thread_id IS NOT NULL AND t.role <> 'main' THEN e.session_thread_id ELSE '' END
	   FROM session_events e
	   LEFT JOIN session_threads t ON t.workspace_id = e.workspace_id AND t.session_id = e.session_id AND t.id = e.session_thread_id
	  WHERE e.session_id = $1 AND e.visibility = 'public' AND e.session_visible
	    AND (e.session_thread_id IS NULL OR (t.visibility = 'public' AND t.role <> 'approval_reviewer'))
	  ORDER BY e.insert_stream_position, e.event_id`, []any{session}, func(columns []string) {
		stored = append(stored, columns[0])
		served, err := eventwire.MarshalSessionStreamEvent(columns[0], columns[1], json.RawMessage(columns[2]), nil, "", columns[3])
		if err != nil {
			c.t.Fatalf("the stored event %s does not project: %v", columns[0], err)
		}
		var event map[string]any
		if err := json.Unmarshal(served, &event); err != nil {
			c.t.Fatal(err)
		}
		projected[columns[0]] = canonicalEvent(event, attachments)
	})
	return stored, projected
}

func canonicalEvent(event map[string]any, attachments map[string]string) string {
	kept := maps.Clone(event)
	delete(kept, "processed_at")
	delete(kept, "delivery_status")
	if content, listed := kept["content"].([]any); listed {
		kept["content"] = digested(content, attachments)
	}
	body, _ := json.Marshal(kept)
	return string(body)
}

func digested(content []any, attachments map[string]string) []any {
	blocks := make([]any, 0, len(content))
	for _, block := range content {
		fields, _ := block.(map[string]any)
		source, _ := fields["source"].(map[string]any)
		switch source["type"] {
		case "base64":
			data, _ := source["data"].(string)
			if decoded, err := base64.StdEncoding.DecodeString(data); err == nil {
				block = withDigest(fields, fmt.Sprintf("%v %x", source["media_type"], sha256.Sum256(decoded)))
			}
		case "attachment":
			id, _ := source["attachment_id"].(string)
			if stored, found := attachments[id]; found {
				block = withDigest(fields, stored)
			}
		}
		blocks = append(blocks, block)
	}
	return blocks
}

func withDigest(block map[string]any, digest string) map[string]any {
	kept := maps.Clone(block)
	kept["source"] = map[string]any{"type": "digest", "digest": digest}
	return kept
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
	problems = append(problems, joinTheAttempts(r.asked, r.arrived)...)
	for use, ran := range r.ran {
		if r.uses[use] != ran {
			problems = append(problems, fmt.Sprintf("a machine ran the call %s as %s, and its Session stores no such call", use, ran))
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
	for _, id := range listed {
		if want, stored := feed.projected[id]; stored {
			if got := canonicalEvent(shown[id], nil); got != want {
				problems = append(problems, fmt.Sprintf("the list of %s shows the event %s as %s and the store holds it as %s", feed.marker, id, got, want))
			}
		}
	}
	for nth, stream := range feed.streams {
		for _, event := range stream.delivered {
			id, _ := event["id"].(string)
			if want, stored := feed.projected[id]; stored {
				if got := canonicalEvent(event, nil); got != want {
					problems = append(problems, fmt.Sprintf("the stream %d of %s delivered the event %s as %s and the store holds it as %s", nth+1, feed.marker, id, got, want))
				}
			}
		}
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
	doctored.arrived = slices.Clone(r.arrived)
	slices.Reverse(doctored.arrived)
	if problems := judgeTheFeeds(doctored); len(problems) != 0 {
		t.Errorf("with the provider's requests in the reverse order the reconciliation names %q; want none, the order of the attempts being no part of their join", problems)
	}

	groups, _, _ := groupTheAttempts(r.asked, r.arrived)
	candidates := joinOrder(r.asked)
	owed := make([]*attemptGroup, len(r.arrived))
	for at, attempt := range r.arrived {
		if joined := joinedTo(r.asked, candidates[attempt.session], attempt); attempt.answered && joined >= 0 {
			owed[at] = groups[inputGroup(r.asked[joined])]
		}
	}
	first, second := -1, -1
	for at, attempt := range r.arrived {
		if full := owed[at]; full == nil || full.answered != full.requests {
			continue
		}
		for other := range r.arrived {
			if group := owed[other]; r.arrived[other].session == attempt.session && group != nil && group != owed[at] && group.finished == group.answered+group.cut {
				second = other
				break
			}
		}
		if second >= 0 {
			first = at
			break
		}
	}
	if first < 0 {
		t.Fatal("no Session had a request the provider answered once for each of its model requests beside another whose finished requests it answered, to doctor")
	}
	doctored = r.copied()
	doctored.arrived[second].body = r.arrived[first].body
	catches("a request the provider answered twice beside one it never answered", doctored, "want at most one for each")
	catches("a request the provider answered twice beside one it never answered", doctored, "requests with their input")

	text, at := "", -1
	for n, event := range doctored.feeds[feed].streams[nth].delivered {
		if event["type"] == "agent.message" {
			text, at = fmt.Sprint(event["content"]), n
			break
		}
	}
	if at < 0 {
		t.Fatalf("the longest stream of %s delivered no agent.message to doctor", marker)
	}
	doctored = r.copied()
	doctored.feeds[feed].streams[nth].delivered[at]["content"] = []any{map[string]any{"type": "text", "text": "doctored " + text}}
	catches("a stream that delivered an agent.message with another text under its identity", doctored, "delivered the event")

	doctored = r.copied()
	doctored.feeds[feed].listed[0]["doctored"] = true
	catches("a list that shows an event with a field the store does not hold", doctored, "the list of "+marker+" shows the event")

	imaged, event, block := -1, -1, -1
	for f := range r.feeds {
		for at, listed := range r.feeds[f].listed {
			content, _ := listed["content"].([]any)
			block = slices.IndexFunc(content, func(each any) bool {
				fields, _ := each.(map[string]any)
				source, _ := fields["source"].(map[string]any)
				return source["type"] == "base64"
			})
			if block >= 0 {
				imaged, event = f, at
				break
			}
		}
		if imaged >= 0 {
			break
		}
	}
	if imaged < 0 {
		t.Fatal("no Session listed an image to doctor")
	}
	doctored = r.copied()
	content := slices.Clone(doctored.feeds[imaged].listed[event]["content"].([]any))
	fields := maps.Clone(content[block].(map[string]any))
	image := maps.Clone(fields["source"].(map[string]any))
	image["data"] = base64.StdEncoding.EncodeToString([]byte("another image"))
	fields["source"], content[block] = image, fields
	doctored.feeds[imaged].listed[event]["content"] = content
	catches("a list that shows another image than its store holds", doctored, "the list of "+r.feeds[imaged].marker+" shows the event")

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

	doctored = r.copied()
	doctored.ran[use] = r.ran[use] + " "
	catches("a call a machine ran with another input than its Session stores", doctored, "stores no such call")
}

func joinOrder(asked []askedRequest) map[string][]int {
	order := map[string][]int{}
	for at, request := range asked {
		order[request.session] = append(order[request.session], at)
	}
	for _, candidates := range order {
		slices.SortStableFunc(candidates, func(a, b int) int { return len(asked[b].inputs) - len(asked[a].inputs) })
	}
	return order
}

func joinedTo(asked []askedRequest, candidates []int, attempt arrivedAttempt) int {
	for _, at := range candidates {
		if attempt.holds(asked[at]) {
			return at
		}
	}
	return -1
}

type attemptGroup struct {
	marker                            string
	ids                               []string
	requests, finished, answered, cut int
}

func inputGroup(request askedRequest) string {
	return request.session + "\n" + strings.Join(request.inputs, "\n")
}

func groupTheAttempts(asked []askedRequest, arrived []arrivedAttempt) (map[string]*attemptGroup, []string, []arrivedAttempt) {
	groups := map[string]*attemptGroup{}
	var order []string
	for _, request := range asked {
		key := inputGroup(request)
		group, seen := groups[key]
		if !seen {
			group = &attemptGroup{}
			groups[key], order = group, append(order, key)
		}
		group.ids = append(group.ids, request.id)
		group.requests++
		if request.marker != "" {
			group.marker = request.marker
		}
		if request.finished {
			group.finished++
		}
	}
	var unjoined []arrivedAttempt
	candidates := joinOrder(asked)
	for _, attempt := range arrived {
		at := joinedTo(asked, candidates[attempt.session], attempt)
		if at < 0 {
			unjoined = append(unjoined, attempt)
			continue
		}
		switch {
		case attempt.answered:
			groups[inputGroup(asked[at])].answered++
		case attempt.cut:
			groups[inputGroup(asked[at])].cut++
		}
	}
	return groups, order, unjoined
}

func joinTheAttempts(asked []askedRequest, arrived []arrivedAttempt) []string {
	var problems []string
	groups, order, unjoined := groupTheAttempts(asked, arrived)
	for _, attempt := range unjoined {
		marker := attempt.session
		for _, request := range asked {
			if request.session == attempt.session && request.marker != "" {
				marker = request.marker
			}
		}
		problems = append(problems, fmt.Sprintf("the provider received a request of %s whose input no model request of it at the Gateway holds", marker))
	}
	for _, key := range order {
		group := groups[key]
		ids := strings.Join(group.ids, ", ")
		if group.answered > group.requests {
			problems = append(problems, fmt.Sprintf("the provider answered %d requests with the input of the model requests %s of %s; want at most one for each", group.answered, ids, group.marker))
		}
		if group.finished > group.answered+group.cut {
			problems = append(problems, fmt.Sprintf("the Gateway finished %d of the model requests %s of %s and the provider answered %d requests with their input and cut %d after some part of its answer", group.finished, ids, group.marker, group.answered, group.cut))
		}
	}
	return problems
}
