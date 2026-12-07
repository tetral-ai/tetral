package integration

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/enginetest"
	providergatewayv1 "github.com/tetral-ai/tetral/services/gateway/gen/tetral/provider_gateway/v1"
)

const (
	modelWithoutImages          = "zai/glm-5.3"
	ownZaiKey                   = "test-zai-key-of-the-developer"
	modelThatReadsAHundredPages = "openai/gpt-6.2-astra"
	openaiPlatformKey           = "test-openai-platform-key"
	removedDocument             = "[This document was removed to reduce the request size and is no longer visible. Do not make claims about its contents from memory. If needed, ask the user to attach it again.]"
)

func textBlock(text string) map[string]any { return map[string]any{"type": "text", "text": text} }

func pictureBlock(t *testing.T, width, height int) (map[string]any, string) {
	t.Helper()
	picture := image.NewRGBA(image.Rect(0, 0, width, height))
	for x := range width {
		picture.Set(x, x%height, color.RGBA{R: uint8(x * 255 / width), G: 40, B: 200, A: 255})
	}
	var encoded bytes.Buffer
	if err := png.Encode(&encoded, picture); err != nil {
		t.Fatal(err)
	}
	return map[string]any{"type": "image", "source": map[string]any{
		"type": "base64", "media_type": "image/png", "data": base64.StdEncoding.EncodeToString(encoded.Bytes()),
	}}, fmt.Sprintf("image image/png sha256:%x", sha256.Sum256(encoded.Bytes()))
}

func paperBlock(pages int) (map[string]any, string) {
	return paperBlockCounted(pages, strconv.Itoa(pages))
}

func paperBlockCounted(pages int, count string) (map[string]any, string) {
	var body strings.Builder
	body.WriteString("%PDF-1.4\n")
	offsets := make([]int, 3+pages)
	object := func(number int, value string) {
		offsets[number] = body.Len()
		fmt.Fprintf(&body, "%d 0 obj\n%s\nendobj\n", number, value)
	}
	object(1, "<< /Type /Catalog /Pages 2 0 R >>")
	kids := make([]string, 0, pages)
	for page := range pages {
		kids = append(kids, fmt.Sprintf("%d 0 R", 3+page))
	}
	object(2, fmt.Sprintf("<< /Type /Pages /Kids [%s] /Count %s >>", strings.Join(kids, " "), count))
	for page := range pages {
		object(3+page, "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] >>")
	}
	table := body.Len()
	fmt.Fprintf(&body, "xref\n0 %d\n0000000000 65535 f \n", len(offsets))
	for number := 1; number < len(offsets); number++ {
		fmt.Fprintf(&body, "%010d 00000 n \n", offsets[number])
	}
	fmt.Fprintf(&body, "trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n", len(offsets), table)
	return documentBlock([]byte(body.String()))
}

func documentBlock(pdf []byte) (map[string]any, string) {
	return map[string]any{"type": "document", "source": map[string]any{
		"type": "base64", "media_type": "application/pdf", "data": base64.StdEncoding.EncodeToString(pdf),
	}}, fmt.Sprintf("document application/pdf sha256:%x", sha256.Sum256(pdf))
}

func (c *engineChain) sendContent(key, session string, content ...map[string]any) {
	c.t.Helper()
	blocks := make([]any, 0, len(content))
	for _, block := range content {
		blocks = append(blocks, block)
	}
	sent := c.call(http.MethodPost, "/v1/sessions/"+session+"/events", apiKey(key), map[string]any{"events": []any{map[string]any{"type": "user.message", "content": blocks}}})
	if sent.status != http.StatusOK {
		c.t.Fatalf("send the message: %d %s", sent.status, sent.body)
	}
}

func (v *conversation) handedToGateway(request int) []string {
	v.c.t.Helper()
	calls := v.gateway.callsOf("StreamProviderRequest")
	if request >= len(calls) {
		v.c.t.Fatalf("the Runtime made %d model requests; want at least %d", len(calls), request+1)
	}
	var lines []string
	for _, entry := range decoded(v.c.t, calls[request].request, &providergatewayv1.ProviderRequest{}).GetContext() {
		role := strings.ToLower(strings.TrimPrefix(entry.GetRole().String(), "PROVIDER_CONTEXT_ROLE_"))
		for _, item := range entry.GetContent() {
			switch {
			case item.GetMedia() != nil:
				lines = append(lines, fmt.Sprintf("%s: reference %s %s", role, item.GetMedia().GetMime(), item.GetMedia().GetAttachmentRef()))
			case item.GetText() != nil:
				lines = append(lines, role+": "+item.GetText().GetText())
			default:
				lines = append(lines, role+": another item")
			}
		}
	}
	return lines
}

func TestAnImageAndADocumentReachTheModelWhereTheirMessageHoldsThemInEveryLaterTurn(t *testing.T) {
	besideOtherTests(t)
	v := newRelayedConversation(t)
	c := v.c
	session := c.createSession(v.key, v.agent)
	picture, pictureAsked := pictureBlock(t, 16, 9)
	paper, paperAsked := paperBlock(2)
	stream := c.follow(v.key, session)
	turn := func(id, marker, reply string, content ...map[string]any) askedModel {
		t.Helper()
		v.provider.answers(id, marker, reply)
		c.sendContent(v.key, session, content...)
		return v.provider.reached(id, "finished", 30*time.Second).asked(t)
	}

	history := []string{"user: before the picture", "user: " + pictureAsked, "user: after the picture"}
	if first := turn("picture", "after the picture", "the picture's reply", textBlock("before the picture"), picture, textBlock("after the picture")); !reflect.DeepEqual(first.history, history) {
		t.Fatalf("the picture's turn asked the model %q; want %q", first.history, history)
	}
	events := append([]string{"session.thread_created"}, answered("before the picture|<image>|after the picture", "the picture's reply")...)
	c.awaitTranscript(v.key, session, 30*time.Second, events...)
	sent := []any{textBlock("before the picture"), picture, textBlock("after the picture")}
	var listed any
	for _, event := range c.sessionEvents(v.key, session) {
		if event["type"] == "user.message" {
			listed = event["content"]
		}
	}
	if streamed := stream.await("user.message", 1)[0]["content"]; !reflect.DeepEqual(jsonOf(t, listed), jsonOf(t, sent)) || !reflect.DeepEqual(jsonOf(t, streamed), jsonOf(t, sent)) {
		t.Fatalf("the picture's message is listed as %.300v and streamed as %.300v; want its blocks with the picture's bytes in both", listed, streamed)
	}
	bytesOfThePicture, err := base64.StdEncoding.DecodeString(picture["source"].(map[string]any)["data"].(string))
	if err != nil {
		t.Fatal(err)
	}
	var stored int
	if err := c.admin.QueryRow(`SELECT count(*) FROM session_attachments WHERE session_id=$1 AND size_bytes=$2`, session, len(bytesOfThePicture)).Scan(&stored); err != nil || stored != 1 {
		t.Fatalf("stored attachments of the picture's %d bytes = %d, %v; want one", len(bytesOfThePicture), stored, err)
	}
	if files := c.homeFilesHolding(string(bytesOfThePicture)); len(files) != 1 {
		t.Fatalf("files under the home holding the picture's bytes = %v; want the one stored object", files)
	}

	history = append(history, "assistant: the picture's reply", "user: before the paper", "user: "+paperAsked, "user: after the paper")
	if second := turn("paper", "after the paper", "the paper's reply", textBlock("before the paper"), paper, textBlock("after the paper")); !reflect.DeepEqual(second.history, history) {
		t.Fatalf("the paper's turn asked the model %q; want %q", second.history, history)
	}
	events = append(events, answered("before the paper|<document>|after the paper", "the paper's reply")...)
	c.awaitTranscript(v.key, session, 30*time.Second, events...)
	kept := v.handedToGateway(1)
	if len(kept) != 7 || !strings.HasPrefix(kept[1], "user: reference image/png ") || !strings.HasPrefix(kept[5], "user: reference application/pdf ") {
		t.Fatalf("the Runtime that kept the thread handed Gateway %q; want the picture and the paper as references where their messages hold them", kept)
	}

	v.runtime.signal(syscall.SIGTERM)
	v.runtime.awaitExit(30 * time.Second)
	v.startRuntime()
	history = append(history, "assistant: the paper's reply", "user: a message with words only")
	if third := turn("words", "a message with words only", "the last reply", textBlock("a message with words only")); !reflect.DeepEqual(third.history, history) {
		t.Fatalf("the turn of a Runtime that read the thread from what is stored asked the model %q; want %q", third.history, history)
	}
	c.awaitTranscript(v.key, session, 30*time.Second, append(events, answered("a message with words only", "the last reply")...)...)
	if loads := len(v.controller.callsOf("LoadContext")); loads != 2 {
		t.Fatalf("the thread was read %d times; want once by each Runtime", loads)
	}
	if read := v.handedToGateway(2); !reflect.DeepEqual(read, append(kept, "assistant: the paper's reply", "user: a message with words only")) {
		t.Fatalf("the Runtime that read the thread from what is stored handed Gateway %q; want what the first Runtime handed, %q, and the new turn", read, kept)
	}
}

func TestAModelThatTakesNoImageIsToldSoWhereTheImageStoodAndReadsThePlainTextDocumentsWords(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.developer = enginetest.NewDeveloper(t)
	c.init()
	provider := c.withModel()
	key := c.createWorkspace("first")
	c.start()
	done := func(what string, answer publicAnswer) string {
		t.Helper()
		if answer.status != http.StatusOK {
			t.Fatalf("%s = %d %s", what, answer.status, answer.body)
		}
		id, _ := answer.json(t)["id"].(string)
		return id
	}
	vault := done("create the vault", c.call(http.MethodPost, "/v1/vaults", apiKey(key), map[string]any{"display_name": "the developer's own keys"}))
	credential := done("store the developer's own key", c.call(http.MethodPost, "/v1/vaults/"+vault+"/credentials", apiKey(key), map[string]any{
		"auth": map[string]any{"type": "provider_api_key", "provider_id": "zai", "access_mode": "user_api_key", "token": ownZaiKey},
	}))
	session := done("create the Session", c.call(http.MethodPost, "/v1/sessions", apiKey(key), map[string]any{
		"agent": c.createAgentOf(key, "agent", modelWithoutImages), "vault_ids": []any{vault},
		"providers": map[string]any{"zai": map[string]any{"credential_id": credential}},
	}))
	picture, _ := pictureBlock(t, 16, 9)
	words := "The plain words of the document,\nin two lines."
	provider.expect(providerExpectation{ID: "words", Route: "openai-chat", Credential: ownZaiKey, Contains: "after both", Answer: textReply("the reply")})
	c.sendContent(key, session, textBlock("before both"), picture,
		map[string]any{"type": "document", "source": map[string]any{"type": "text", "media_type": "text/plain", "data": words}}, textBlock("after both"))
	var body struct {
		Messages []struct {
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		} `json:"messages"`
	}
	arrival := provider.reached("words", "finished", 30*time.Second)
	if err := json.Unmarshal([]byte(arrival.Body), &body); err != nil {
		t.Fatalf("the request is no JSON the chat route takes: %v", err)
	}
	var asked []string
	for _, message := range body.Messages {
		if message.Role != "user" {
			continue
		}
		var parts []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		}
		var whole string
		switch {
		case json.Unmarshal(message.Content, &whole) == nil:
			asked = append(asked, whole)
		case json.Unmarshal(message.Content, &parts) == nil:
			for _, part := range parts {
				asked = append(asked, part.Type+": "+part.Text)
			}
		default:
			t.Fatalf("the user message's content is %s", message.Content)
		}
	}
	want := []string{"text: before both", "text: ERROR: media image/png is not supported by " + modelWithoutImages + ".", "text: " + words, "text: after both"}
	if !reflect.DeepEqual(asked, want) {
		t.Fatalf("the model that takes no image was asked %q; want %q", asked, want)
	}
	c.awaitAnswered(key, session, "before both|<image>|<document>|after both", "the reply")
}

func userContentAsked(t *testing.T, arrival providerArrival) []string {
	t.Helper()
	var body struct {
		Input []struct {
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		} `json:"input"`
	}
	if err := json.Unmarshal([]byte(arrival.Body), &body); err != nil {
		t.Fatalf("the request is no JSON the Responses route takes: %v", err)
	}
	var asked []string
	for _, item := range body.Input {
		if item.Role != "user" {
			continue
		}
		var parts []struct {
			Type     string `json:"type"`
			Text     string `json:"text"`
			FileData string `json:"file_data"`
		}
		if err := json.Unmarshal(item.Content, &parts); err != nil {
			t.Fatalf("the user message's content is %s", item.Content)
		}
		for _, part := range parts {
			encoded, isPDF := strings.CutPrefix(part.FileData, "data:application/pdf;base64,")
			if !isPDF {
				asked = append(asked, part.Type+": "+part.Text)
				continue
			}
			data, err := base64.StdEncoding.DecodeString(encoded)
			if err != nil {
				t.Fatalf("the document of the request carries no base64 data: %v", err)
			}
			asked = append(asked, fmt.Sprintf("document application/pdf sha256:%x", sha256.Sum256(data)))
		}
	}
	return asked
}

func TestTwoPDFsOfSixtyPagesReachAModelThatReadsAHundredWithTheOlderOneReplacedWhereItStood(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.developer = enginetest.NewDeveloper(t)
	c.init()
	provider := c.withFakeProvider()
	c.addProviderKey("openai", "pfk_openai", openaiPlatformKey)
	key := c.createWorkspace("first")
	c.start()
	session := c.createSession(key, c.createAgentOf(key, "agent", modelThatReadsAHundredPages))
	older, _ := paperBlock(60)
	later, laterAsked := paperBlockCounted(60, "% the pages of this tree\n60")
	provider.expect(providerExpectation{ID: "papers", Route: "openai-responses", Credential: openaiPlatformKey, Contains: "after the papers", Answer: textReply("the reply")})
	c.sendContent(key, session, textBlock("before the papers"), older, textBlock("between the papers"), later, textBlock("after the papers"))
	asked := userContentAsked(t, provider.reached("papers", "finished", 30*time.Second))
	want := []string{"input_text: before the papers", "input_text: " + removedDocument, "input_text: between the papers", laterAsked, "input_text: after the papers"}
	if !reflect.DeepEqual(asked, want) {
		t.Fatalf("the model that reads 100 pages was asked %q; want %q: both documents taken by the public API, 120 pages between them, the older one replaced where it stood", asked, want)
	}
	c.awaitAnswered(key, session, "before the papers|<document>|between the papers|<document>|after the papers", "the reply")
}

func (c *engineChain) storedPDFPages(session string) []int {
	c.t.Helper()
	rows, err := c.admin.Query(`SELECT pdf_page_count FROM session_attachments WHERE session_id=$1 AND media_type='application/pdf' ORDER BY created_at, attachment_id`, session)
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var pages []int
	for rows.Next() {
		var count int
		if err := rows.Scan(&count); err != nil {
			c.t.Fatal(err)
		}
		pages = append(pages, count)
	}
	if err := rows.Err(); err != nil {
		c.t.Fatal(err)
	}
	return pages
}

func TestAPDFOfSixtyPagesIsStoredWithItsSixtyPagesAndCountsAgainstTheHundredAModelReadsHoweverItWasWritten(t *testing.T) {
	besideOtherTests(t)
	c := newEngineChain(t)
	c.developer = enginetest.NewDeveloper(t)
	c.init()
	provider := c.withFakeProvider()
	c.addProviderKey("openai", "pfk_openai", openaiPlatformKey)
	key := c.createWorkspace("first")
	c.start()
	agent := c.createAgentOf(key, "agent", modelThatReadsAHundredPages)
	older, _ := paperBlock(60)
	for _, written := range []struct {
		how string
		pdf []byte
	}{
		{"saved sixty-five times, each save a section of its own", sixtyPagesSavedInSections(t, 65)},
		{"with a predictor of four bits and two components", sixtyPagesInStreams(deflatedWithAPredictorOfFourBitsAndTwoComponents)},
		{"through ASCIIHexDecode over FlateDecode", sixtyPagesInStreams(hexOverDeflated)},
	} {
		session := c.createSession(key, agent)
		later, laterAsked := documentBlock(written.pdf)
		last := "after the paper written " + written.how
		provider.expect(providerExpectation{ID: written.how, Route: "openai-responses", Credential: openaiPlatformKey, Contains: last, Answer: textReply("the reply")})
		c.sendContent(key, session, textBlock("before the papers"), older, textBlock("between the papers"), later, textBlock(last))
		if pages := c.storedPDFPages(session); !reflect.DeepEqual(pages, []int{60, 60}) {
			t.Fatalf("with the later PDF written %s the two PDFs are stored with the pages %v; want 60 each", written.how, pages)
		}
		asked := userContentAsked(t, provider.reached(written.how, "finished", 30*time.Second))
		want := []string{"input_text: before the papers", "input_text: " + removedDocument, "input_text: between the papers", laterAsked, "input_text: " + last}
		if !reflect.DeepEqual(asked, want) {
			t.Fatalf("with the later PDF written %s the model that reads 100 pages was asked %q; want %q: 120 pages between the two documents, the older one replaced where it stood", written.how, asked, want)
		}
		c.awaitAnswered(key, session, "before the papers|<document>|between the papers|<document>|"+last, "the reply")
	}
}

func jsonOf(t *testing.T, value any) any {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	var decoded any
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	return decoded
}
