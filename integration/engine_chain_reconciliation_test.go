package integration

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	_ "image/gif"
	_ "image/jpeg"
	_ "image/png"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	_ "golang.org/x/image/webp"

	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/eventwire"
	"github.com/tetral-ai/tetral/internal/runtimeapistore"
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

type sentPart struct {
	media                    bool
	text, mime, digest, note string
}

type said struct {
	kind, role, id, name, text string
	parts                      []sentPart
	failed, optional, joined   bool
	signature                  *string
}

type askedRequest struct {
	id, session, marker, route, model, group string
	inputs                                   []said
	least, most, notes                       int
	finished                                 bool
}

type arrivedAttempt struct {
	session, route, body string
	said                 []said
	unread               error
	answered, cut        bool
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

func (r reconciliation) withFeed(at int) reconciliation {
	r.feeds = slices.Clone(r.feeds)
	feed := r.feeds[at]
	feed.listed, feed.stored, feed.projected = clonedEvents(feed.listed), slices.Clone(feed.stored), maps.Clone(feed.projected)
	streams := make([]streamFacts, 0, len(feed.streams))
	for _, stream := range feed.streams {
		stream.delivered = clonedEvents(stream.delivered)
		streams = append(streams, stream)
	}
	feed.streams = streams
	r.feeds[at] = feed
	return r
}

func clonedEvents(events []map[string]any) []map[string]any {
	cloned := make([]map[string]any, 0, len(events))
	for _, event := range events {
		cloned = append(cloned, maps.Clone(event))
	}
	return cloned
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
	reader := gatewayMediaReader(c.t)
	objects, err := blob.NewFolderBlobStore(filepath.Join(c.home, "objects"))
	if err != nil {
		c.t.Fatal(err)
	}
	edges := map[string]int{}
	c.eachRow(`SELECT a.session_id, a.attachment_id, a.content_sha256, a.size_bytes, coalesce(a.pdf_page_count, 0), a.media_type, a.workspace_id, coalesce(o.object_id, '')
		FROM session_attachments a LEFT JOIN session_attachment_objects o ON o.workspace_id = a.workspace_id AND o.content_sha256 = a.content_sha256 AND o.released_at IS NULL
		WHERE a.session_id = ANY($1) AND a.created_at + make_interval(secs => $2::float8) > clock_timestamp()`,
		[]any{ids, runtimeapistore.DefaultAttachmentLifetime.Seconds()}, func(columns []string) {
			size, sizeErr := strconv.Atoi(columns[3])
			pages, pagesErr := strconv.Atoi(columns[4])
			if sizeErr != nil || pagesErr != nil {
				c.t.Fatalf("the attachment %s states a size %q and %q pages", columns[1], columns[3], columns[4])
			}
			edge, measured := edges[columns[2]]
			if !measured && strings.HasPrefix(columns[5], "image/") && columns[7] != "" {
				edge = storedEdge(c.t.Context(), objects, "attachments/"+columns[6]+"/"+columns[2]+"/"+columns[7])
				edges[columns[2]] = edge
			}
			reader.attachments[columns[0]+" "+columns[1]] = attachmentFact{digest: columns[2], size: size, pages: pages, edge: edge}
		})
	for _, arrival := range arrivals {
		session, ours := markers[arrival.Session]
		if arrival.Role == "reviewer" || !ours {
			continue
		}
		answered := arrival.Finished && arrival.Decision != "" && arrival.Decision != "rate limit" && !strings.HasPrefix(arrival.Decision, "cut")
		r.arrived = append(r.arrived, reader.arrivedAs(arrivedAttempt{session: session, answered: answered, cut: arrival.Finished && strings.HasPrefix(arrival.Decision, "cut")}, arrival.Route, arrival.Body))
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
			r.asked = append(r.asked, reader.gatewayAsked(asked, marker, finished))
		}
	}
	c.eachRow(`SELECT model_request_id, session_id FROM session_model_requests WHERE session_id = ANY($1)`, []any{ids}, func(columns []string) {
		r.requests[columns[0]] = columns[1]
	})
	c.eachRow(`SELECT tool_use_event_id, session_id, tool_name, input_json
	   FROM session_runtime_tool_results WHERE tool_kind = 'machine_tool' AND session_id = ANY($1)`, []any{ids}, func(columns []string) {
		r.uses[columns[0]] = ranCall(columns[1], columns[2], json.RawMessage(columns[3]))
	})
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

var providerRoutes = map[string]string{"anthropic": "anthropic-messages", "moonshotai": "anthropic-messages", "minimax": "anthropic-messages", "openai": "openai-responses", "deepseek": "openai-chat", "zai": "openai-chat", "stepfun": "openai-chat"}

const (
	expiredImageNote    = "[This image is no longer visible. Do not make claims about its contents from memory. If needed, retrieve it again with an available tool or ask the user to attach it again.]"
	expiredDocumentNote = "[This document is no longer available. Do not make claims about its contents from memory. If needed, ask the user to attach it again.]"
	removedImageNote    = "[This image was removed to reduce the request size and is no longer visible. Do not make claims about its contents from memory. If needed, retrieve it again with an available tool or ask the user to attach it again.]"
	removedDocumentNote = "[This document was removed to reduce the request size and is no longer visible. Do not make claims about its contents from memory. If needed, ask the user to attach it again.]"
)

type attachmentFact struct {
	digest            string
	size, pages, edge int
}

type mediaRule struct {
	exact, prefixes                  []string
	images, pixelsAbove, edge, pages int
}

func (rule mediaRule) accepts(mime string) bool {
	return slices.Contains(rule.exact, mime) || slices.ContainsFunc(rule.prefixes, func(prefix string) bool { return strings.HasPrefix(mime, prefix) })
}

type wireReader struct {
	attachments     map[string]attachmentFact
	rules           map[string]mediaRule
	canonical       map[string]string
	trigger, target int
}

func gatewayMediaReader(t testing.TB) wireReader {
	t.Helper()
	read := func(path string) string {
		source, err := os.ReadFile(filepath.Join("..", "services", "gateway", "packages", path))
		if err != nil {
			t.Fatalf("read the Gateway's media rules: %v", err)
		}
		return string(source)
	}
	number := func(text, pattern string) int {
		found := regexp.MustCompile(pattern).FindStringSubmatch(text)
		if found == nil {
			return -1
		}
		value, err := strconv.Atoi(strings.ReplaceAll(found[1], "_", ""))
		if err != nil {
			return -1
		}
		return value
	}
	var support map[string]struct {
		Exact    []string `json:"exactMimes"`
		Prefixes []string `json:"mimePrefixes"`
	}
	if err := json.Unmarshal([]byte(read("protocol/src/model-media.json")), &support); err != nil {
		t.Fatalf("decode the Gateway's media table: %v", err)
	}
	reader := wireReader{attachments: map[string]attachmentFact{}, rules: map[string]mediaRule{}, canonical: map[string]string{}}
	for _, entry := range regexp.MustCompile(`(?s)\{\s*providerId: "([^"]+)",\s*modelId: "([^"]+)",(.*?)\n  \}`).FindAllStringSubmatch(read("provider-gateway/src/providers/catalog.ts"), -1) {
		model := entry[1] + "/" + entry[2]
		rule := mediaRule{
			exact:       support[model].Exact,
			prefixes:    support[model].Prefixes,
			images:      number(entry[3], `imageCountLimit: ([0-9_]+)`),
			pixelsAbove: number(entry[3], `aboveImageCount: ([0-9_]+)`),
			edge:        number(entry[3], `maxEdgePx: ([0-9_]+)`),
			pages:       number(entry[3], `pdfPageLimit: ([0-9_]+)`),
		}
		if _, listed := support[model]; !listed || rule.images < 0 || rule.pages < 0 || (rule.pixelsAbove < 0) != (rule.edge < 0) {
			t.Fatalf("the Gateway's media rules state no media and limits for %s", model)
		}
		reader.rules[model] = rule
	}
	budget := read("provider-gateway/src/media.ts")
	reader.trigger = number(budget, `DefaultRequestMediaTriggerBytes = ([0-9_]+);`)
	reader.target = number(budget, `DefaultRequestMediaTargetBytes = ([0-9_]+);`)
	if len(reader.rules) != len(support) || reader.trigger < 0 || reader.target < 0 {
		t.Fatalf("the Gateway's media rules name %d models of the %d its media table names, a trigger of %d bytes and a target of %d", len(reader.rules), len(support), reader.trigger, reader.target)
	}
	return reader
}

func storedEdge(ctx context.Context, objects blob.BlobStore, key string) int {
	stored, err := objects.Get(ctx, key)
	if err != nil {
		return 0
	}
	defer func() { _ = stored.Close() }()
	shape, _, err := image.DecodeConfig(stored)
	if err != nil {
		return 0
	}
	return max(shape.Width, shape.Height)
}

func (w wireReader) settled(asked *providergatewayv1.ProviderRequest, model string) []sentPart {
	rule := w.rules[model]
	type held struct {
		at, bytes, pages int
		image, oversized bool
	}
	var parts []sentPart
	var kept []held
	for _, entry := range asked.GetContext() {
		for _, item := range entry.GetContent() {
			refs := []*providergatewayv1.ProviderMediaRef{item.GetMedia()}
			if item.GetMedia() == nil {
				refs = nil
				for _, part := range item.GetToolResult().GetParts() {
					if part.GetMedia() != nil {
						refs = append(refs, part.GetMedia())
					}
				}
			}
			for _, ref := range refs {
				mime := ref.GetMime()
				picture := strings.HasPrefix(mime, "image/")
				fact, live := w.attachments[asked.GetSessionId()+" "+ref.GetAttachmentRef()]
				switch {
				case mime != "text/plain" && !rule.accepts(mime):
					parts = append(parts, sentPart{text: "ERROR: media " + mime + " is not supported by " + model + "."})
				case !live && picture:
					parts = append(parts, sentPart{text: expiredImageNote})
				case !live:
					parts = append(parts, sentPart{text: expiredDocumentNote})
				case mime == "text/plain":
					parts = append(parts, sentPart{digest: fact.digest})
				default:
					kept = append(kept, held{at: len(parts), bytes: 4 * ((fact.size + 2) / 3), pages: fact.pages, image: picture, oversized: picture && fact.edge > rule.edge})
					parts = append(parts, sentPart{media: true, mime: mime, digest: fact.digest})
				}
			}
		}
	}
	removedNote := func(h held) string {
		if h.image {
			return removedImageNote
		}
		return removedDocumentNote
	}
	count := func(take func(h held) int) int {
		sum := 0
		for _, h := range kept {
			sum += take(h)
		}
		return sum
	}
	images := func() int {
		return count(func(h held) int {
			if h.image {
				return 1
			}
			return 0
		})
	}
	removeOldest := func(pictures, documents bool) bool {
		at := slices.IndexFunc(kept, func(h held) bool { return h.image && pictures || !h.image && documents })
		if at < 0 {
			return false
		}
		parts[kept[at].at] = sentPart{text: removedNote(kept[at])}
		kept = slices.Delete(kept, at, at+1)
		return true
	}
	for images() > rule.images && removeOldest(true, false) {
	}
	for rule.edge > 0 && images() > rule.pixelsAbove && slices.ContainsFunc(kept, func(h held) bool { return h.oversized }) {
		removeOldest(true, false)
	}
	if count(func(h held) int { return h.bytes }) > w.trigger {
		for count(func(h held) int { return h.bytes }) > w.target && removeOldest(true, true) {
		}
	}
	for count(func(h held) int { return h.pages }) > rule.pages && removeOldest(false, true) {
	}
	return parts
}

func (w wireReader) canonicalJSON(text string) string {
	canonical, known := w.canonical[text]
	if !known {
		canonical = canonicalJSON(text)
		if w.canonical != nil {
			w.canonical[text] = canonical
		}
	}
	return canonical
}

func (w wireReader) gatewayAsked(asked *providergatewayv1.ProviderRequest, marker string, finished bool) askedRequest {
	provider := asked.GetModel().GetProviderId()
	model := provider + "/" + asked.GetModel().GetModelId()
	request := askedRequest{id: asked.GetModelRequestId(), session: asked.GetSessionId(), marker: marker, route: providerRoutes[provider], model: model, finished: finished}
	chat := request.route == "openai-chat"
	callRole, resultRole := "assistant", "user"
	switch request.route {
	case "openai-chat":
		resultRole = "tool"
	case "openai-responses":
		callRole, resultRole = "", ""
	}
	settled := w.settled(asked, model)
	for _, part := range settled {
		if part.text != "" || part.note != "" {
			request.notes++
		}
	}
	media := func() sentPart {
		if len(settled) == 0 {
			return sentPart{media: true}
		}
		part := settled[0]
		settled = settled[1:]
		return part
	}
	calls := map[string]string{}
	for _, entry := range asked.GetContext() {
		if entry.GetRole() == providergatewayv1.ProviderContextRole_PROVIDER_CONTEXT_ROLE_USER {
			for _, item := range entry.GetContent() {
				switch {
				case item.GetText().GetText() != "":
					request.inputs = append(request.inputs, said{kind: "text", role: "user", text: item.GetText().GetText()})
				case item.GetMedia() != nil:
					request.inputs = append(request.inputs, said{kind: "media", role: "user", parts: []sentPart{media()}})
				}
			}
			continue
		}
		spoken, thought := "", ""
		var assistant, results []said
		moved := said{kind: "moved", role: "user"}
		for _, item := range entry.GetContent() {
			switch {
			case item.GetText().GetText() != "" && chat:
				spoken += item.GetText().GetText()
			case item.GetText().GetText() != "":
				assistant = append(assistant, said{kind: "text", role: "assistant", text: item.GetText().GetText()})
			case item.GetReasoning() != nil && chat:
				thought += item.GetReasoning().GetText()
			case item.GetReasoning() != nil:
				assistant = append(assistant, said{kind: "reasoning", role: callRole, text: item.GetReasoning().GetText(), optional: true})
			case item.GetToolCall() != nil:
				call := item.GetToolCall()
				id := call.GetModelToolCallId()
				if provider == "anthropic" {
					id = scrubbedCallID(id)
				}
				calls[call.GetModelToolCallId()] = id
				assistant = append(assistant, said{kind: "call", role: callRole, id: id, name: call.GetName(), text: w.canonicalJSON(call.GetInputJson())})
			case item.GetToolResult() != nil:
				result := item.GetToolResult()
				sent := said{kind: "result", role: resultRole, id: calls[result.GetModelToolCallId()], joined: chat}
				for _, part := range result.GetParts() {
					switch {
					case part.GetMedia() != nil:
						sent.parts = append(sent.parts, media())
						if last := sent.parts[len(sent.parts)-1]; chat && last.media {
							moved.parts = append(moved.parts, last)
						}
					case part.GetText() != "":
						sent.parts = append(sent.parts, sentPart{text: part.GetText()})
					}
				}
				if result.Text != nil || (len(sent.parts) == 0 && !chat) {
					sent.parts, sent.failed = []sentPart{{text: result.GetText()}}, request.route == "anthropic-messages" && result.GetIsError()
				}
				results = append(results, sent)
			}
		}
		if thought != "" {
			request.inputs = append(request.inputs, said{kind: "reasoning", role: "assistant", text: thought})
		}
		if spoken != "" {
			request.inputs = append(request.inputs, said{kind: "text", role: "assistant", text: spoken})
		}
		request.inputs = slices.Concat(request.inputs, assistant, results)
		if len(moved.parts) > 0 {
			request.inputs = append(request.inputs, moved)
		}
	}
	group := sha256.New()
	write := func(values ...string) {
		for _, value := range values {
			_, _ = fmt.Fprintf(group, "%d:%s", len(value), value)
		}
	}
	write(request.session, request.route, model)
	for _, input := range request.inputs {
		switch {
		case input.kind == "moved":
			request.most += len(input.parts)
		case input.optional:
			request.most++
		default:
			request.least++
			request.most++
		}
		write(input.kind, input.role, input.id, input.name, input.text, fmt.Sprint(input.failed, input.optional, input.joined, len(input.parts)))
		for _, part := range input.parts {
			write(fmt.Sprint(part.media), part.text, part.mime, part.digest, part.note)
		}
	}
	request.group = request.session + " " + fmt.Sprintf("%x", group.Sum(nil))
	return request
}

func scrubbedCallID(id string) string {
	return strings.Map(func(r rune) rune {
		if r == '_' || r == '-' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' {
			return r
		}
		return '_'
	}, id)
}

func canonicalJSON(text string) string {
	var decoded any
	if err := json.Unmarshal([]byte(text), &decoded); err != nil {
		return text
	}
	canonical, _ := json.Marshal(decoded)
	return string(canonical)
}

func (w wireReader) arrivedAs(attempt arrivedAttempt, route, body string) arrivedAttempt {
	attempt.route, attempt.body = route, body
	attempt.said, attempt.unread = w.providerReceived(route, body)
	return attempt
}

type wireSource struct {
	Type      string `json:"type"`
	MediaType string `json:"media_type"`
	Data      string `json:"data"`
}

type wireBlock struct {
	Type             string          `json:"type"`
	Role             string          `json:"role"`
	Text             string          `json:"text"`
	Thinking         string          `json:"thinking"`
	Signature        *string         `json:"signature"`
	EncryptedContent *string         `json:"encrypted_content"`
	ID               string          `json:"id"`
	Name             string          `json:"name"`
	Input            json.RawMessage `json:"input"`
	ToolUseID        string          `json:"tool_use_id"`
	IsError          bool            `json:"is_error"`
	Content          json.RawMessage `json:"content"`
	Source           *wireSource     `json:"source"`
	ImageURL         json.RawMessage `json:"image_url"`
	FileData         string          `json:"file_data"`
	File             *wireBlock      `json:"file"`
	Summary          []wireBlock     `json:"summary"`
	CallID           string          `json:"call_id"`
	Arguments        string          `json:"arguments"`
	Output           json.RawMessage `json:"output"`
	ToolCallID       string          `json:"tool_call_id"`
	ReasoningContent string          `json:"reasoning_content"`
	ToolCalls        []struct {
		ID       string `json:"id"`
		Function struct {
			Name      string `json:"name"`
			Arguments string `json:"arguments"`
		} `json:"function"`
	} `json:"tool_calls"`
}

func wireBlocks(content json.RawMessage) ([]wireBlock, error) {
	switch {
	case len(content) == 0:
		return nil, nil
	case content[0] == '"':
		var text string
		err := json.Unmarshal(content, &text)
		return []wireBlock{{Type: "text", Text: text}}, err
	}
	var blocks []wireBlock
	err := json.Unmarshal(content, &blocks)
	return blocks, err
}

func (b wireBlock) media() (sentPart, bool) {
	switch b.Type {
	case "image", "document":
		if b.Source == nil || b.Source.Type != "base64" {
			return sentPart{media: true}, true
		}
		return encodedPart(b.Source.MediaType, b.Source.Data), true
	case "input_image", "image_url":
		var url struct {
			URL string `json:"url"`
		}
		if len(b.ImageURL) > 0 && b.ImageURL[0] == '"' {
			_ = json.Unmarshal(b.ImageURL, &url.URL)
		} else {
			_ = json.Unmarshal(b.ImageURL, &url)
		}
		return fromDataURL(url.URL), true
	case "input_file":
		return fromDataURL(b.FileData), true
	case "file":
		if b.File == nil {
			return sentPart{media: true}, true
		}
		return fromDataURL(b.File.FileData), true
	}
	return sentPart{}, false
}

func fromDataURL(url string) sentPart {
	rest, data := strings.CutPrefix(url, "data:")
	mime, encoded, base64ed := strings.Cut(rest, ";base64,")
	if !data || !base64ed {
		return sentPart{media: true}
	}
	return encodedPart(mime, encoded)
}

func encodedPart(mime, encoded string) sentPart {
	decoded, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return sentPart{media: true, mime: mime}
	}
	return sentPart{media: true, mime: mime, digest: fmt.Sprintf("%x", sha256.Sum256(decoded))}
}

func wireParts(content json.RawMessage) ([]sentPart, error) {
	blocks, err := wireBlocks(content)
	parts := make([]sentPart, 0, len(blocks))
	for _, block := range blocks {
		media, isMedia := block.media()
		switch {
		case isMedia:
			parts = append(parts, media)
		case block.Type == "text" || block.Type == "input_text":
			parts = append(parts, sentPart{text: block.Text})
		default:
			parts = append(parts, sentPart{text: "\x00" + block.Type})
		}
	}
	return parts, err
}

func (w wireReader) providerReceived(route, body string) ([]said, error) {
	var asked struct {
		Messages []wireBlock `json:"messages"`
		Input    []wireBlock `json:"input"`
	}
	if err := json.Unmarshal([]byte(body), &asked); err != nil {
		return nil, err
	}
	var received []said
	var err error
	spoken := func(role string, content json.RawMessage) {
		blocks, blocksErr := wireBlocks(content)
		err = errors.Join(err, blocksErr)
		for _, block := range blocks {
			switch block.Type {
			case "text", "input_text", "output_text":
				if block.Text != "" {
					received = append(received, said{kind: "text", role: role, text: block.Text})
				}
			case "thinking":
				received = append(received, said{kind: "reasoning", role: role, text: block.Thinking, signature: block.Signature})
			case "redacted_thinking":
				received = append(received, said{kind: "reasoning", role: role})
			case "tool_use":
				received = append(received, said{kind: "call", role: role, id: block.ID, name: block.Name, text: w.canonicalJSON(string(block.Input))})
			case "tool_result":
				parts, partsErr := wireParts(block.Content)
				err = errors.Join(err, partsErr)
				received = append(received, said{kind: "result", role: role, id: block.ToolUseID, parts: parts, failed: block.IsError})
			default:
				if media, isMedia := block.media(); isMedia {
					received = append(received, said{kind: "media", role: role, parts: []sentPart{media}})
					continue
				}
				received = append(received, said{kind: block.Type, role: role})
			}
		}
	}
	switch route {
	case "anthropic-messages":
		for _, message := range asked.Messages {
			if message.Role != "system" {
				spoken(message.Role, message.Content)
			}
		}
	case "openai-responses":
		for _, item := range asked.Input {
			switch {
			case item.Type == "function_call":
				received = append(received, said{kind: "call", role: item.Role, id: item.CallID, name: item.Name, text: w.canonicalJSON(item.Arguments)})
			case item.Type == "function_call_output":
				parts, partsErr := wireParts(item.Output)
				err = errors.Join(err, partsErr)
				received = append(received, said{kind: "result", role: item.Role, id: item.CallID, parts: parts})
			case item.Type == "reasoning" && len(item.Summary) == 0:
				received = append(received, said{kind: "reasoning", role: item.Role, signature: item.EncryptedContent})
			case item.Type == "reasoning":
				for _, summary := range item.Summary {
					received = append(received, said{kind: "reasoning", role: item.Role, text: summary.Text, signature: item.EncryptedContent})
				}
			case item.Role == "system" || item.Role == "developer":
			case item.Role == "user" || item.Role == "assistant":
				spoken(item.Role, item.Content)
			default:
				received = append(received, said{kind: item.Type, role: item.Role})
			}
		}
	case "openai-chat":
		for _, message := range asked.Messages {
			switch message.Role {
			case "system":
			case "tool":
				var text string
				err = errors.Join(err, json.Unmarshal(message.Content, &text))
				received = append(received, said{kind: "result", role: message.Role, id: message.ToolCallID, parts: []sentPart{{text: text}}})
			default:
				if message.ReasoningContent != "" {
					received = append(received, said{kind: "reasoning", role: message.Role, text: message.ReasoningContent})
				}
				spoken(message.Role, message.Content)
				for _, call := range message.ToolCalls {
					received = append(received, said{kind: "call", role: message.Role, id: call.ID, name: call.Function.Name, text: w.canonicalJSON(call.Function.Arguments)})
				}
			}
		}
	default:
		return nil, fmt.Errorf("no route of a provider is %q", route)
	}
	return received, err
}

func (want sentPart) takes(got sentPart) bool {
	switch {
	case got.media:
		return want.media && got.mime == want.mime && got.digest != "" && got.digest == want.digest
	case want.media:
		return want.note != "" && got.text == want.note
	case want.digest != "":
		return fmt.Sprintf("%x", sha256.Sum256([]byte(got.text))) == want.digest
	}
	return got.text == want.text
}

func (want said) takes(got said) bool {
	if got.role != want.role {
		return false
	}
	switch want.kind {
	case "media":
		if got.kind == "text" {
			return want.parts[0].takes(sentPart{text: got.text})
		}
		return got.kind == "media" && want.parts[0].takes(got.parts[0])
	case "result":
		if got.kind != "result" || got.id != want.id || got.failed != want.failed {
			return false
		}
		if want.joined {
			return len(got.parts) == 1 && !got.parts[0].media && len(joinedOmissions(want.parts, got.parts[0].text)) > 0
		}
		if len(got.parts) != len(want.parts) {
			return false
		}
		for at, part := range want.parts {
			if !part.takes(got.parts[at]) {
				return false
			}
		}
		return true
	case "moved":
		return false
	}
	return got.kind == want.kind && got.id == want.id && got.name == want.name && got.text == want.text
}

func joinedOmissions(parts []sentPart, text string) [][]sentPart {
	var found [][]sentPart
	var walk func(at int, rest string, first bool, omitted []sentPart)
	walk = func(at int, rest string, first bool, omitted []sentPart) {
		if at == len(parts) {
			if rest == "" {
				found = append(found, omitted)
			}
			return
		}
		part := parts[at]
		if part.media {
			walk(at+1, rest, first, slices.Concat(omitted, []sentPart{part}))
		}
		if !first {
			separated := false
			if rest, separated = strings.CutPrefix(rest, "\n"); !separated {
				return
			}
		}
		if !part.media && part.digest == "" {
			if after, held := strings.CutPrefix(rest, part.text); held {
				walk(at+1, after, false, omitted)
			}
			return
		}
		for end := 0; ; {
			stop := len(rest)
			if line := strings.IndexByte(rest[end:], '\n'); line >= 0 {
				stop = end + line
			}
			if part.takes(sentPart{text: rest[:stop]}) {
				walk(at+1, rest[stop:], false, omitted)
			}
			if stop == len(rest) {
				break
			}
			end = stop + 1
		}
	}
	walk(0, text, true, nil)
	return found
}

type reached struct {
	at   int
	owed []sentPart
}

func (want said) advances(got []said, from reached) []reached {
	switch {
	case want.kind == "moved":
		if len(got)-from.at < len(from.owed) {
			return nil
		}
		for n, part := range from.owed {
			if each := got[from.at+n]; each.kind != "media" || each.role != want.role || !part.takes(each.parts[0]) {
				return nil
			}
		}
		return []reached{{at: from.at + len(from.owed)}}
	case from.at == len(got):
		return nil
	case want.kind == "result" && want.joined:
		received := got[from.at]
		if received.kind != "result" || received.role != want.role || received.id != want.id || received.failed != want.failed || len(received.parts) != 1 || received.parts[0].media {
			return nil
		}
		var next []reached
		for _, omitted := range joinedOmissions(want.parts, received.parts[0].text) {
			next = append(next, reached{at: from.at + 1, owed: slices.Concat(from.owed, omitted)})
		}
		return next
	case want.takes(got[from.at]):
		return []reached{{at: from.at + 1, owed: from.owed}}
	}
	return nil
}

func withReached(states []reached, state reached) []reached {
	for _, each := range states {
		if each.at == state.at && slices.Equal(each.owed, state.owed) {
			return states
		}
	}
	return append(states, state)
}

func (a arrivedAttempt) follow(request askedRequest) (bool, int, int) {
	reach, furthest := []reached{{}}, 0
	for n, want := range request.inputs {
		var next []reached
		for _, from := range reach {
			if want.optional {
				next = withReached(next, from)
			}
			for _, to := range want.advances(a.said, from) {
				next = withReached(next, to)
			}
		}
		if len(next) == 0 {
			return false, n, furthest
		}
		reach = next
		for _, each := range reach {
			furthest = max(furthest, each.at)
		}
	}
	for _, each := range reach {
		if each.at == len(a.said) && len(each.owed) == 0 {
			return true, -1, furthest
		}
	}
	return false, len(request.inputs), furthest
}

func (a arrivedAttempt) holds(request askedRequest) bool {
	if a.unread != nil || a.route != request.route || len(a.said) < request.least || len(a.said) > request.most {
		return false
	}
	if n := len(request.inputs); n > 0 && len(a.said) > 0 {
		if last := request.inputs[n-1]; !last.optional && last.kind != "moved" && !last.takes(a.said[len(a.said)-1]) {
			return false
		}
	}
	held, _, _ := a.follow(request)
	return held
}

func (a arrivedAttempt) agreesWith(request askedRequest) (int, string, string) {
	_, stuck, furthest := a.follow(request)
	held, received := "nothing more", "nothing more"
	if stuck >= 0 && stuck < len(request.inputs) {
		held = request.inputs[stuck].String()
	}
	if furthest < len(a.said) {
		received = a.said[furthest].String()
	}
	return furthest, held, received
}

func (s said) String() string {
	shown := func(text string) string {
		if runes := []rune(text); len(runes) > 80 {
			return fmt.Sprintf("%q… (%d bytes)", string(runes[:80]), len(text))
		}
		return fmt.Sprintf("%q", text)
	}
	parts := make([]string, 0, len(s.parts))
	for _, part := range s.parts {
		switch {
		case !part.media && part.digest != "":
			parts = append(parts, fmt.Sprintf("a text of the content %.12s", part.digest))
		case !part.media:
			parts = append(parts, shown(part.text))
		case part.digest == "":
			parts = append(parts, "media "+part.mime)
		case part.note != "":
			parts = append(parts, fmt.Sprintf("media %s %.12s or %s", part.mime, part.digest, shown(part.note)))
		default:
			parts = append(parts, fmt.Sprintf("media %s %.12s", part.mime, part.digest))
		}
	}
	role := ""
	if s.role != "" {
		role = s.role + ": "
	}
	switch s.kind {
	case "text", "reasoning":
		return role + s.kind + " " + shown(s.text)
	case "call":
		return fmt.Sprintf("%sthe call %s of %s with %s", role, s.id, s.name, shown(s.text))
	case "result":
		failed := ""
		if s.failed {
			failed = " failed"
		}
		return fmt.Sprintf("%sthe%s result of %s: %s", role, failed, s.id, strings.Join(parts, " + "))
	case "media":
		return role + strings.Join(parts, " + ")
	case "moved":
		return role + "the media moved out of its results: " + strings.Join(parts, " + ")
	}
	return role + s.kind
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

type judgement struct {
	listings, gateway, attempts, machines []string
	feeds                                 [][]string
	join                                  joinedAttempts
}

type judgedParts struct {
	feeds                       []int
	gateway, attempts, machines bool
	arrival                     int
}

func judged(r reconciliation) judgement {
	j := judgement{listings: judgeTheListings(r.feeds), gateway: judgeTheGateway(r), join: joined(r.asked, r.arrived), machines: judgeTheMachines(r)}
	j.attempts = j.join.problems(r.asked, r.arrived)
	for _, feed := range r.feeds {
		j.feeds = append(j.feeds, judgeAFeed(feed, r.feeds))
	}
	return j
}

func (j judgement) redone(r reconciliation, parts judgedParts) []string {
	if len(parts.feeds) != 0 {
		j.listings, j.feeds = judgeTheListings(r.feeds), slices.Clone(j.feeds)
		for _, at := range parts.feeds {
			j.feeds[at] = judgeAFeed(r.feeds[at], r.feeds)
		}
	}
	if parts.gateway {
		j.gateway = judgeTheGateway(r)
	}
	switch {
	case parts.attempts:
		j.join = joined(r.asked, r.arrived)
		j.attempts = j.join.problems(r.asked, r.arrived)
	case parts.arrival > 0:
		j.join = j.join.rejoined(r.asked, r.arrived, parts.arrival-1)
		j.attempts = j.join.problems(r.asked, r.arrived)
	}
	if parts.machines {
		j.machines = judgeTheMachines(r)
	}
	return j.problems()
}

func (j judgement) problems() []string {
	problems := slices.Concat(j.listings, j.gateway, j.attempts, j.machines)
	for _, feed := range j.feeds {
		problems = append(problems, feed...)
	}
	slices.Sort(problems)
	return problems
}

func judgeTheFeeds(r reconciliation) []string {
	return judged(r).problems()
}

func judgeTheListings(feeds []feedFacts) []string {
	var problems []string
	owner := map[string]string{}
	for _, feed := range feeds {
		for _, event := range feed.listed {
			id, _ := event["id"].(string)
			if earlier, seen := owner[id]; seen {
				problems = append(problems, fmt.Sprintf("the event %s is listed by %s and by %s", id, earlier, feed.marker))
			}
			owner[id] = feed.marker
		}
	}
	return problems
}

func judgeTheGateway(r reconciliation) []string {
	var problems []string
	for id, finishes := range r.finishes {
		if finishes > 1 {
			problems = append(problems, fmt.Sprintf("the Gateway finished the model request %s %d times", id, finishes))
		}
		if _, stored := r.requests[id]; !stored {
			problems = append(problems, fmt.Sprintf("the model request %s went to the Gateway and is not stored", id))
		}
	}
	return problems
}

func judgeTheMachines(r reconciliation) []string {
	var problems []string
	for use, ran := range r.ran {
		if r.uses[use] != ran {
			problems = append(problems, fmt.Sprintf("a machine ran the call %s as %s, and its Session stores no such call", use, ran))
		}
	}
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
	base := judged(r)
	if problems := base.problems(); len(problems) != 0 {
		t.Fatalf("the reconciliation to doctor already names %q", problems)
	}
	catches := func(what string, problems []string, wants ...string) {
		t.Helper()
		for _, want := range wants {
			if !slices.ContainsFunc(problems, func(problem string) bool { return strings.Contains(problem, want) }) {
				t.Errorf("with %s the reconciliation names %q; want a problem that says %q", what, problems, want)
			}
		}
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
	ofTheFeed := judgedParts{feeds: []int{feed}}

	doctored := r.withFeed(other)
	doctored.feeds[other].listed = append(doctored.feeds[other].listed, maps.Clone(r.feeds[feed].listed[0]))
	catches("an event of one Session listed by another", base.redone(doctored, judgedParts{feeds: []int{other}}), "is listed by")

	doctored = r.withFeed(feed)
	doctored.feeds[feed].stored = doctored.feeds[feed].stored[:len(doctored.feeds[feed].stored)-1]
	catches("an event listed and not stored", base.redone(doctored, ofTheFeed), "the store holds")

	doctored = r.withFeed(feed)
	doctored.feeds[feed].streams[nth].delivered = slices.Insert(doctored.feeds[feed].streams[nth].delivered, firsts[1], maps.Clone(r.feeds[other].listed[0]))
	catches("a stream that delivers an event of another Session", base.redone(doctored, ofTheFeed), theStream)

	doctored = r.withFeed(feed)
	stream := doctored.feeds[feed].streams[nth].delivered
	stream[firsts[1]], stream[firsts[2]] = stream[firsts[2]], stream[firsts[1]]
	catches("a stream that delivers two events in another order than their changes", base.redone(doctored, ofTheFeed), theStream)

	doctored = r.withFeed(feed)
	doctored.feeds[feed].streams[nth].delivered = slices.Delete(doctored.feeds[feed].streams[nth].delivered, firsts[1], firsts[1]+1)
	catches("a stream that skipped an event between two it delivered", base.redone(doctored, ofTheFeed), theStream)

	doctored = r.withFeed(feed)
	doctored.feeds[feed].streams[nth].delivered = slices.Insert(doctored.feeds[feed].streams[nth].delivered, firsts[1], maps.Clone(r.feeds[feed].streams[nth].delivered[firsts[1]]))
	catches("a stream that delivered an event twice for one change", base.redone(doctored, ofTheFeed), theStream)

	doctored = r.withFeed(feed)
	lastly := doctored.feeds[feed].streams[len(doctored.feeds[feed].streams)-1].delivered
	if len(lastly) == 0 {
		t.Fatalf("the last stream of %s delivered nothing to doctor", marker)
	}
	lastly[len(lastly)-1]["processed_at"] = "doctored"
	catches("a stream whose last delivery of an event differs from its list", base.redone(doctored, ofTheFeed), "and its list shows")

	doctored = r.withFeed(feed)
	doctored.feeds[feed].untaken = 1
	catches("an input no Runtime took", base.redone(doctored, ofTheFeed), "inputs no Runtime took")

	asked := ""
	for id := range r.finishes {
		asked = id
		break
	}
	if asked == "" {
		t.Fatal("no model request went to the Gateway to doctor")
	}
	doctored = r
	doctored.finishes = maps.Clone(r.finishes)
	doctored.finishes[asked] = 2
	catches("a model request the Gateway finished twice", base.redone(doctored, judgedParts{gateway: true}), "the Gateway finished the model request")

	doctored = r
	doctored.requests = maps.Clone(r.requests)
	delete(doctored.requests, asked)
	catches("a model request at the Gateway that is not stored", base.redone(doctored, judgedParts{gateway: true}), "is not stored")

	ofTheAttempts := judgedParts{attempts: true}
	doctored = r
	doctored.arrived = slices.Clone(r.arrived)
	slices.Reverse(doctored.arrived)
	if problems := base.redone(doctored, ofTheAttempts); len(problems) != 0 {
		t.Errorf("with the provider's requests in the reverse order the reconciliation names %q; want none, the order of the attempts being no part of their join", problems)
	}

	owed := make([]*attemptGroup, len(r.arrived))
	for at, attempt := range r.arrived {
		if attempt.answered {
			owed[at] = base.join.groups[base.join.of[at]]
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
	doctored = r
	doctored.arrived = slices.Clone(r.arrived)
	doctored.arrived[second] = wireReader{}.arrivedAs(r.arrived[second], r.arrived[first].route, r.arrived[first].body)
	catches("a request the provider answered twice beside one it never answered", base.redone(doctored, judgedParts{arrival: second + 1}), "want at most one for each", "requests with their input")

	for _, route := range []struct {
		name  string
		kinds []string
	}{
		{"anthropic-messages", []string{"text", "call", "result", "reasoning", "media bytes", "media mime", "media as text", "media as expired note", "media as removed note", "media as unsupported note", "call role", "result role"}},
		{"openai-responses", []string{"text", "call", "result", "media bytes", "media mime", "media as text", "media as expired note", "media as removed note", "media as unsupported note"}},
		{"openai-chat", []string{"text", "call", "result", "media bytes", "media mime", "media as text", "media as expired note", "media as removed note", "media as unsupported note", "call role"}},
	} {
		for _, kind := range route.kinds {
			doctored, at, what := r.withAChange(t, route.name, kind)
			catches(what, base.redone(doctored, judgedParts{arrival: at + 1}), "whose input no model request of it at the Gateway holds")
		}
	}

	text, at := "", -1
	for n, event := range r.feeds[feed].streams[nth].delivered {
		if event["type"] == "agent.message" {
			text, at = fmt.Sprint(event["content"]), n
			break
		}
	}
	if at < 0 {
		t.Fatalf("the longest stream of %s delivered no agent.message to doctor", marker)
	}
	doctored = r.withFeed(feed)
	doctored.feeds[feed].streams[nth].delivered[at]["content"] = []any{map[string]any{"type": "text", "text": "doctored " + text}}
	catches("a stream that delivered an agent.message with another text under its identity", base.redone(doctored, ofTheFeed), "delivered the event")

	doctored = r.withFeed(feed)
	doctored.feeds[feed].listed[0]["doctored"] = true
	catches("a list that shows an event with a field the store does not hold", base.redone(doctored, ofTheFeed), "the list of "+marker+" shows the event")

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
	doctored = r.withFeed(imaged)
	content := slices.Clone(doctored.feeds[imaged].listed[event]["content"].([]any))
	fields := maps.Clone(content[block].(map[string]any))
	image := maps.Clone(fields["source"].(map[string]any))
	image["data"] = base64.StdEncoding.EncodeToString([]byte("another image"))
	fields["source"], content[block] = image, fields
	doctored.feeds[imaged].listed[event]["content"] = content
	catches("a list that shows another image than its store holds", base.redone(doctored, judgedParts{feeds: []int{imaged}}), "the list of "+r.feeds[imaged].marker+" shows the event")

	use := ""
	for id := range r.ran {
		use = id
		break
	}
	if use == "" {
		t.Fatal("no machine ran a call to doctor")
	}
	doctored = r
	doctored.uses = maps.Clone(r.uses)
	delete(doctored.uses, use)
	catches("a call a machine ran that no Session stores", base.redone(doctored, judgedParts{machines: true}), "stores no such call")

	doctored = r
	doctored.ran = maps.Clone(r.ran)
	doctored.ran[use] = r.ran[use] + " "
	catches("a call a machine ran with another input than its Session stores", base.redone(doctored, judgedParts{machines: true}), "stores no such call")
}

func noteFor(as, mime, model string) string {
	picture := strings.HasPrefix(mime, "image/")
	return map[string]string{
		"text":             "doctored: no image",
		"unsupported note": "ERROR: media " + mime + " is not supported by " + model + ".",
		"expired note":     map[bool]string{true: expiredImageNote, false: expiredDocumentNote}[picture],
		"removed note":     map[bool]string{true: removedImageNote, false: removedDocumentNote}[picture],
	}[as]
}

func (r reconciliation) withAJoinedNote(t *testing.T, as string) (reconciliation, int, string) {
	t.Helper()
	for at, attempt := range r.arrived {
		if !attempt.answered || attempt.route != "openai-chat" || attempt.unread != nil {
			continue
		}
		held := slices.IndexFunc(r.asked, func(request askedRequest) bool { return request.session == attempt.session && attempt.holds(request) })
		if held < 0 {
			continue
		}
		request := r.asked[held]
		for n, input := range request.inputs {
			for k, part := range input.parts {
				if input.kind != "result" || !part.media {
					continue
				}
				text := noteFor(as, part.mime, request.model)
				body, doctored := joinedNoteBody(t, attempt.body, request, n, k, text)
				if !doctored {
					continue
				}
				changed := wireReader{}.arrivedAs(attempt, attempt.route, body)
				justified := request
				justified.inputs = slices.Clone(request.inputs)
				justified.inputs[n].parts = slices.Clone(input.parts)
				justified.inputs[n].parts[k].note = text
				if changed.unread == nil && changed.holds(justified) {
					r.arrived = slices.Clone(r.arrived)
					r.arrived[at] = changed
					return r, at, fmt.Sprintf("the media %s %.12s of the result of %s received on openai-chat as %q in its text in a request of %s the provider answered", part.mime, part.digest, input.id, text, attempt.session)
				}
			}
		}
	}
	t.Fatalf("no request the provider answered on openai-chat holds a media of a result to change alone into the %s", as)
	return r, 0, ""
}

func joinedNoteBody(t *testing.T, body string, request askedRequest, n, k int, note string) (string, bool) {
	t.Helper()
	tree := wireTree(t, body)
	fields, _ := tree.(map[string]any)
	messages, _ := fields["messages"].([]any)
	results := map[any][]sentPart{}
	for _, input := range request.inputs {
		if input.kind == "result" {
			results[input.id] = input.parts
		}
	}
	tool := func(at int) map[string]any {
		if message, _ := messages[at].(map[string]any); message["role"] == "tool" {
			return message
		}
		return nil
	}
	at := slices.IndexFunc(messages, func(each any) bool {
		message, _ := each.(map[string]any)
		return message["role"] == "tool" && message["tool_call_id"] == request.inputs[n].id
	})
	if at < 0 {
		return "", false
	}
	first, last := at, at
	for first > 0 && tool(first-1) != nil {
		first--
	}
	for last+1 < len(messages) && tool(last+1) != nil {
		last++
	}
	if last+1 == len(messages) {
		return "", false
	}
	user, _ := messages[last+1].(map[string]any)
	content, _ := user["content"].([]any)
	moved := 0
	for before := first; before < at; before++ {
		for _, part := range results[tool(before)["tool_call_id"]] {
			if part.media {
				moved++
			}
		}
	}
	var texts []string
	for each, part := range request.inputs[n].parts {
		switch {
		case each == k:
			texts = append(texts, note)
		case part.media && each < k:
			moved++
		case !part.media:
			texts = append(texts, part.text)
		}
	}
	if user["role"] != "user" || moved >= len(content) {
		return "", false
	}
	tool(at)["content"] = strings.Join(texts, "\n")
	if content = slices.Delete(slices.Clone(content), moved, moved+1); len(content) > 0 {
		user["content"] = content
	} else {
		fields["messages"] = slices.Delete(messages, last+1, last+2)
	}
	encoded, err := json.Marshal(tree)
	if err != nil {
		t.Fatal(err)
	}
	return string(encoded), true
}

func (r reconciliation) withAChange(t *testing.T, route, kind string) (reconciliation, int, string) {
	t.Helper()
	if as, noted := strings.CutPrefix(kind, "media as "); noted && as != "text" && route == "openai-chat" {
		return r.withAJoinedNote(t, as)
	}
	for at, attempt := range r.arrived {
		if !attempt.answered || attempt.route != route || attempt.unread != nil {
			continue
		}
		model := ""
		if at := slices.IndexFunc(r.asked, func(request askedRequest) bool { return request.session == attempt.session && request.route == route }); at >= 0 {
			model = r.asked[at].model
		}
		for site := range doctoredSites(route, kind, model, wireTree(t, attempt.body), -1) {
			tree := wireTree(t, attempt.body)
			doctoredSites(route, kind, model, tree, site)
			body, err := json.Marshal(tree)
			if err != nil {
				t.Fatal(err)
			}
			changed := wireReader{}.arrivedAs(attempt, route, string(body))
			if was, now, alone := changedAlone(attempt.said, changed.said, kind); alone && changed.unread == nil {
				r.arrived = slices.Clone(r.arrived)
				r.arrived[at] = changed
				return r, at, fmt.Sprintf("%s received on %s as %s in a request of %s the provider answered", was, route, now, attempt.session)
			}
		}
	}
	t.Fatalf("no request the provider answered on %s holds a %s to change alone", route, kind)
	return r, 0, ""
}

func wireTree(t *testing.T, body string) any {
	t.Helper()
	decoder := json.NewDecoder(strings.NewReader(body))
	decoder.UseNumber()
	var tree any
	if err := decoder.Decode(&tree); err != nil {
		t.Fatal(err)
	}
	return tree
}

func doctoredSites(route, kind, model string, tree any, apply int) int {
	sites := 0
	site := func(edit func()) {
		if sites == apply {
			edit()
		}
		sites++
	}
	appended := func(fields map[string]any, key string) {
		if text, _ := fields[key].(string); text != "" {
			site(func() { fields[key] = text + " doctored" })
		}
	}
	argued := func(fields map[string]any, key string) {
		input, _ := fields[key].(map[string]any)
		encoded, isText := fields[key].(string)
		if isText {
			_ = json.Unmarshal([]byte(encoded), &input)
		}
		for _, name := range slices.Sorted(maps.Keys(input)) {
			if value, _ := input[name].(string); value != "" {
				site(func() {
					input[name] = value + " doctored"
					fields[key] = input
					if isText {
						changed, _ := json.Marshal(input)
						fields[key] = string(changed)
					}
				})
				return
			}
		}
	}
	textType := map[string]string{"anthropic-messages": "text", "openai-responses": "input_text", "openai-chat": "text"}[route]
	pictured := func(list []any) {
		for at, each := range list {
			block, _ := each.(map[string]any)
			if _, isMedia := (wireBlock{Type: fmt.Sprint(block["type"])}).media(); !isMedia {
				continue
			}
			if as, noted := strings.CutPrefix(kind, "media as "); noted {
				encoded, _ := json.Marshal(block)
				var wire wireBlock
				_ = json.Unmarshal(encoded, &wire)
				part, _ := wire.media()
				text := noteFor(as, part.mime, model)
				site(func() { list[at] = map[string]any{"type": textType, "text": text} })
				continue
			}
			source, _ := block["source"].(map[string]any)
			url, _ := block["image_url"].(map[string]any)
			switch {
			case source != nil && kind == "media mime":
				site(func() { source["media_type"] = otherMime(fmt.Sprint(source["media_type"])) })
			case source != nil:
				site(func() { source["data"] = otherBytes(fmt.Sprint(source["data"])) })
			case url != nil:
				site(func() { url["url"] = otherDataURL(fmt.Sprint(url["url"]), kind) })
			case block["image_url"] != nil:
				site(func() { block["image_url"] = otherDataURL(fmt.Sprint(block["image_url"]), kind) })
			}
		}
	}
	texts := func(list []any) {
		for _, each := range list {
			if block, _ := each.(map[string]any); block["type"] == "text" || block["type"] == "input_text" || block["type"] == "output_text" {
				appended(block, "text")
			}
		}
	}
	body, _ := tree.(map[string]any)
	key := "messages"
	if route == "openai-responses" {
		key = "input"
	}
	items, _ := body[key].([]any)
	for at, item := range items {
		message, _ := item.(map[string]any)
		role, _ := message["role"].(string)
		content, _ := message["content"].([]any)
		var blocks []map[string]any
		for _, each := range content {
			if block, _ := each.(map[string]any); block != nil {
				blocks = append(blocks, block)
			}
		}
		holding := func(kind string) bool {
			return slices.ContainsFunc(blocks, func(block map[string]any) bool { return block["type"] == kind })
		}
		switch kind {
		case "text":
			if role == "user" || role == "assistant" {
				appended(message, "content")
				texts(content)
			}
		case "reasoning":
			appended(message, "reasoning_content")
			for _, block := range blocks {
				if block["type"] == "thinking" {
					appended(block, "thinking")
				}
			}
			if summary, _ := message["summary"].([]any); message["type"] == "reasoning" {
				texts(summary)
			}
		case "call":
			for _, block := range blocks {
				if block["type"] == "tool_use" {
					argued(block, "input")
				}
			}
			if message["type"] == "function_call" {
				argued(message, "arguments")
			}
			calls, _ := message["tool_calls"].([]any)
			for _, call := range calls {
				fields, _ := call.(map[string]any)
				function, _ := fields["function"].(map[string]any)
				argued(function, "arguments")
			}
		case "result":
			if role == "tool" {
				appended(message, "content")
			}
			if message["type"] == "function_call_output" {
				appended(message, "output")
				output, _ := message["output"].([]any)
				texts(output)
			}
			for _, block := range blocks {
				if block["type"] == "tool_result" {
					appended(block, "content")
					inner, _ := block["content"].([]any)
					texts(inner)
				}
			}
		case "media bytes", "media mime", "media as text", "media as expired note", "media as removed note", "media as unsupported note":
			pictured(content)
			if output, _ := message["output"].([]any); message["type"] == "function_call_output" {
				pictured(output)
			}
			for _, block := range blocks {
				if inner, _ := block["content"].([]any); block["type"] == "tool_result" {
					pictured(inner)
				}
			}
		case "call role":
			if role == "assistant" && (holding("tool_use") || message["tool_calls"] != nil) {
				site(func() { body[key] = slices.Concat(items[:at], regrouped(message, "tool_use", "user"), items[at+1:]) })
			}
		case "result role":
			if role == "user" && holding("tool_result") {
				site(func() {
					body[key] = slices.Concat(items[:at], regrouped(message, "tool_result", "assistant"), items[at+1:])
				})
			}
		}
	}
	return sites
}

func regrouped(message map[string]any, target, role string) []any {
	if calls, held := message["tool_calls"]; held {
		kept := maps.Clone(message)
		delete(kept, "tool_calls")
		return []any{kept, map[string]any{"role": role, "content": nil, "tool_calls": calls}}
	}
	content, _ := message["content"].([]any)
	var grouped []any
	for _, each := range content {
		block, _ := each.(map[string]any)
		owner := message["role"]
		if block["type"] == target {
			owner = role
		}
		if len(grouped) > 0 {
			if last, _ := grouped[len(grouped)-1].(map[string]any); last["role"] == owner {
				last["content"] = append(last["content"].([]any), each)
				continue
			}
		}
		grouped = append(grouped, map[string]any{"role": owner, "content": []any{each}})
	}
	return grouped
}

func otherBytes(encoded string) string {
	decoded, _ := base64.StdEncoding.DecodeString(encoded)
	return base64.StdEncoding.EncodeToString(append(decoded, " doctored"...))
}

func otherMime(mime string) string {
	if mime == "image/jpeg" {
		return "image/png"
	}
	return "image/jpeg"
}

func otherDataURL(url, kind string) string {
	prefix, encoded, _ := strings.Cut(url, ";base64,")
	if kind == "media mime" {
		return "data:" + otherMime(strings.TrimPrefix(prefix, "data:")) + ";base64," + encoded
	}
	return prefix + ";base64," + otherBytes(encoded)
}

func changedAlone(before, after []said, kind string) (said, said, bool) {
	if len(before) != len(after) {
		return said{}, said{}, false
	}
	var changed []int
	for at := range before {
		if !before[at].same(after[at]) {
			changed = append(changed, at)
		}
	}
	if len(changed) == 0 {
		return said{}, said{}, false
	}
	if target, roled := strings.CutSuffix(kind, " role"); roled {
		hit := -1
		for _, at := range changed {
			moved := after[at]
			moved.role = before[at].role
			if !before[at].same(moved) {
				return said{}, said{}, false
			}
			if before[at].kind == target && hit < 0 {
				hit = at
			}
		}
		if hit < 0 {
			return said{}, said{}, false
		}
		return before[hit], after[hit], true
	}
	was, now := before[changed[0]], after[changed[0]]
	if len(changed) != 1 {
		return was, now, false
	}
	switch kind {
	case "media as text", "media as expired note", "media as removed note", "media as unsupported note":
		return was, now, was.kind == "media" && now.kind == "text" && was.role == now.role ||
			onePartChanged(was, now, func(before, after sentPart) bool { return before.media && !after.media })
	case "media bytes":
		return was, now, onePartChanged(was, now, func(before, after sentPart) bool {
			return before.media && after.media && before.mime == after.mime && before.digest != "" && after.digest != "" && before.digest != after.digest
		})
	case "media mime":
		return was, now, onePartChanged(was, now, func(before, after sentPart) bool {
			return before.media && after.media && before.digest != "" && before.digest == after.digest && before.mime != after.mime
		})
	}
	return was, now, was.kind == kind && now.kind == kind && was.role == now.role && was.id == now.id && was.name == now.name
}

func onePartChanged(was, now said, changed func(before, after sentPart) bool) bool {
	if was.kind != now.kind || was.role != now.role || was.id != now.id || len(was.parts) != len(now.parts) {
		return false
	}
	differ := 0
	for at := range was.parts {
		if was.parts[at] != now.parts[at] {
			if !changed(was.parts[at], now.parts[at]) {
				return false
			}
			differ++
		}
	}
	return differ == 1
}

func (s said) same(other said) bool {
	return s.kind == other.kind && s.role == other.role && s.id == other.id && s.name == other.name && s.text == other.text && s.failed == other.failed && slices.Equal(s.parts, other.parts)
}

type attemptGroup struct {
	marker                            string
	ids                               []string
	requests, finished, answered, cut int
}

type joinedAttempts struct {
	groups     map[string]*attemptGroup
	order      []string
	of         []string
	candidates map[string][]int
}

func joined(asked []askedRequest, arrived []arrivedAttempt) joinedAttempts {
	join := joinedAttempts{groups: map[string]*attemptGroup{}, of: make([]string, len(arrived)), candidates: map[string][]int{}}
	for at, request := range asked {
		group, seen := join.groups[request.group]
		if !seen {
			group = &attemptGroup{}
			join.groups[request.group], join.order = group, append(join.order, request.group)
			join.candidates[request.session] = append(join.candidates[request.session], at)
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
	for at, attempt := range arrived {
		join.of[at] = join.joinOf(asked, attempt)
		join.count(attempt, join.of[at], 1)
	}
	return join
}

func (j joinedAttempts) joinOf(asked []askedRequest, attempt arrivedAttempt) string {
	for _, candidate := range j.candidates[attempt.session] {
		if attempt.holds(asked[candidate]) {
			return asked[candidate].group
		}
	}
	return ""
}

func (j joinedAttempts) count(attempt arrivedAttempt, key string, by int) {
	switch group := j.groups[key]; {
	case group == nil:
	case attempt.answered:
		group.answered += by
	case attempt.cut:
		group.cut += by
	}
}

func (j joinedAttempts) rejoined(asked []askedRequest, arrived []arrivedAttempt, at int) joinedAttempts {
	groups := make(map[string]*attemptGroup, len(j.groups))
	for key, group := range j.groups {
		kept := *group
		groups[key] = &kept
	}
	j.groups, j.of = groups, slices.Clone(j.of)
	j.count(arrived[at], j.of[at], -1)
	j.of[at] = j.joinOf(asked, arrived[at])
	j.count(arrived[at], j.of[at], 1)
	return j
}

func (j joinedAttempts) problems(asked []askedRequest, arrived []arrivedAttempt) []string {
	var problems []string
	for at, attempt := range arrived {
		if j.of[at] == "" {
			problems = append(problems, attempt.unjoined(asked))
		}
	}
	for _, key := range j.order {
		group := j.groups[key]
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

func (a arrivedAttempt) unjoined(asked []askedRequest) string {
	marker, nearest, agreed, held, received := a.session, -1, -1, "", ""
	for at, request := range asked {
		if request.session != a.session {
			continue
		}
		if request.marker != "" {
			marker = request.marker
		}
		if request.route != a.route || a.unread != nil {
			continue
		}
		if n, wanted, got := a.agreesWith(request); n > agreed || n == agreed && held == "nothing more" {
			nearest, agreed, held, received = at, n, wanted, got
		}
	}
	said := fmt.Sprintf("the provider received a request of %s whose input no model request of it at the Gateway holds", marker)
	switch {
	case a.unread != nil:
		return fmt.Sprintf("%s: it does not read as a request of %s: %v", said, a.route, a.unread)
	case nearest < 0:
		return fmt.Sprintf("%s: none went to %s", said, a.route)
	}
	return fmt.Sprintf("%s: the nearest, %s, agrees with its first %d of %d values and then holds %s where the provider received %s", said, asked[nearest].id, agreed, len(a.said), held, received)
}
