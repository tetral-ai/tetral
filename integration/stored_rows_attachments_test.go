package integration

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
)

type storedSource struct {
	Type         string `json:"type"`
	AttachmentID string `json:"attachment_id"`
	MediaType    string `json:"media_type"`
	SizeBytes    int64  `json:"size_bytes"`
}

func (s *rowsSession) storedSources(inputID string) (string, []storedSource) {
	s.t.Helper()
	content := s.queryString(`SELECT content_json FROM session_runtime_inbox WHERE workspace_id='default' AND session_id=$1 AND runtime_input_id=$2`, inputID)
	var items []struct {
		Content []struct {
			Type   string                     `json:"type"`
			Source map[string]json.RawMessage `json:"source"`
		} `json:"content"`
	}
	if err := json.Unmarshal([]byte(content), &items); err != nil {
		s.t.Fatalf("the mailbox content %s: %v", content, err)
	}
	var sources []storedSource
	for _, item := range items {
		for _, block := range item.Content {
			raw, err := json.Marshal(block.Source)
			if err != nil {
				s.t.Fatal(err)
			}
			var source storedSource
			if err := json.Unmarshal(raw, &source); err != nil {
				s.t.Fatal(err)
			}
			if len(block.Source) != 4 || source.Type != "attachment" {
				s.t.Fatalf("the mailbox holds the %s source %s; want an attachment source of four fields", block.Type, raw)
			}
			sources = append(sources, source)
		}
	}
	return content, sources
}

func TestAMessageWithAttachmentsKeepsItsStoredSourcesThroughItsCommit(t *testing.T) {
	s := newRowsSession(t)
	s.api = sessionevent.NewService(sessionevent.NewPostgreSQLStore(dbconnect.NewClientForTesting(storagetest.OpenRuntimeRoleDBWithTracer(t, s.workloads, nil)),
		sessionevent.WithAttachmentBlobs(blob.NewFakeBlobStore())))
	image, document := pngFile(t, 64, 64, 0), pdfFile(t, 2000)
	encodedImage, encodedDocument := base64.StdEncoding.EncodeToString(image), base64.StdEncoding.EncodeToString(document)
	inputID := s.accept(sessionevent.IncomingEvent{Type: sessionevent.EventTypeUserMessage, Content: []sessionevent.ContentBlock{
		{Type: sessionevent.ContentBlockTypeImage, Source: &sessionevent.ContentSource{Type: "base64", MediaType: "image/png", Data: encodedImage}},
		{Type: sessionevent.ContentBlockTypeDocument, Source: &sessionevent.ContentSource{Type: "base64", MediaType: "application/pdf", Data: encodedDocument}},
	}})[0]

	before, sources := s.storedSources(inputID)
	if len(sources) != 2 || sources[0].MediaType != "image/png" || sources[1].MediaType != "application/pdf" ||
		sources[0].SizeBytes != int64(len(image)) || sources[1].SizeBytes != int64(len(document)) || sources[0].AttachmentID == sources[1].AttachmentID {
		t.Fatalf("the mailbox's sources = %+v; want the image's and then the document's", sources)
	}
	for _, source := range sources {
		if got := s.queryString(`SELECT media_type || ' ' || size_bytes FROM session_attachments WHERE workspace_id='default' AND session_id=$1 AND attachment_id=$2`, source.AttachmentID); got != fmt.Sprintf("%s %d", source.MediaType, source.SizeBytes) {
			t.Fatalf("the stored attachment of %s = %q", source.AttachmentID, got)
		}
	}
	noBase64 := func(name, content string) {
		t.Helper()
		if strings.Contains(content, encodedImage[:48]) || strings.Contains(content, encodedDocument[:48]) || strings.Contains(content, `"base64"`) || strings.Contains(content, `"data"`) {
			t.Fatalf("%s holds base64 data: %s", name, content)
		}
	}
	noBase64("the mailbox row before the commit", before)

	s.acceptByTheRuntime(inputID)
	s.running(s.mainID, inputID)
	committed := s.commit(s.mainID, inputID)
	if committed.GetCommitted() == nil {
		t.Fatalf("the commit of the message = %v", committed)
	}
	historyBefore := s.queryString(`SELECT count(*) || ' ' || COALESCE(string_agg(message_id, ',' ORDER BY sequence), '') FROM session_messages WHERE workspace_id='default' AND session_id=$1`)
	if repeated := s.commit(s.mainID, inputID); !proto.Equal(repeated, committed) {
		t.Fatalf("the repeated commit of the message = %v; want the stored answer %v", repeated, committed)
	}
	if got := s.queryString(`SELECT count(*) || ' ' || COALESCE(string_agg(message_id, ',' ORDER BY sequence), '') FROM session_messages WHERE workspace_id='default' AND session_id=$1`); got != historyBefore {
		t.Fatalf("the repeated commit changed the history from %s to %s", historyBefore, got)
	}

	after, sourcesAfter := s.storedSources(inputID)
	noBase64("the mailbox row after the commit", after)
	if after != before {
		t.Fatalf("the mailbox content changed with the commit:\n%s\nto\n%s", before, after)
	}
	if fmt.Sprint(sourcesAfter) != fmt.Sprint(sources) {
		t.Fatalf("the sources after the commit = %+v; want %+v", sourcesAfter, sources)
	}

	var entries [][]map[string]any
	for _, entry := range s.load(s.mainID).GetEntries() {
		if entry.GetKind() != "user" {
			continue
		}
		var parts []map[string]any
		for _, encoded := range entry.GetPartsJson() {
			var part map[string]any
			if err := json.Unmarshal([]byte(encoded), &part); err != nil {
				t.Fatalf("the user entry's part %s: %v", encoded, err)
			}
			parts = append(parts, part)
		}
		entries = append(entries, parts)
	}
	want := []map[string]any{
		{"type": "media", "attachmentRef": sources[0].AttachmentID, "mimeType": "image/png"},
		{"type": "media", "attachmentRef": sources[1].AttachmentID, "mimeType": "application/pdf"},
	}
	if len(entries) != 1 || !reflect.DeepEqual(entries[0], want) {
		t.Fatalf("the user entries = %v; want one entry of the parts %v", entries, want)
	}
}
