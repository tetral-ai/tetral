package sessionevent_test

import (
	"bytes"
	"database/sql"
	"encoding/base64"
	"fmt"
	"image"
	"image/png"
	"reflect"
	"strings"
	"testing"

	"github.com/tetral-ai/tetral/internal/blob/blobtest"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/workspace"
)

func pdfOfPages(pages int) string {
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
	object(2, fmt.Sprintf("<< /Type /Pages /Kids [%s] /Count %d >>", strings.Join(kids, " "), pages))
	for page := range pages {
		object(3+page, "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] >>")
	}
	table := body.Len()
	fmt.Fprintf(&body, "xref\n0 %d\n0000000000 65535 f \n", len(offsets))
	for number := 1; number < len(offsets); number++ {
		fmt.Fprintf(&body, "%010d 00000 n \n", offsets[number])
	}
	fmt.Fprintf(&body, "trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n", len(offsets), table)
	return base64.StdEncoding.EncodeToString([]byte(body.String()))
}

func TestAMessageStoresEachPDFWithThePagesItsAdmissionCountedAndItsImageAndTextDocumentWithNone(t *testing.T) {
	const session, thread = "sesn_attachment_pages", "sthr_attachment_pages"
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	sessionfixture.SeedRuntimeAPISession(t, admin, "default", session, thread)
	events := sessionevent.NewService(sessionevent.NewPostgreSQLStore(dbconnect.NewClientForTesting(runtime), sessionevent.WithAttachmentBlobs(blobtest.NewFakeBlobStore())))

	var picture bytes.Buffer
	if err := png.Encode(&picture, image.NewRGBA(image.Rect(0, 0, 2, 2))); err != nil {
		t.Fatal(err)
	}
	document := func(pages int) sessionevent.ContentBlock {
		return sessionevent.ContentBlock{Type: sessionevent.ContentBlockTypeDocument, Source: &sessionevent.ContentSource{
			Type: sessionevent.SourceTypeBase64, MediaType: sessionevent.MediaTypePDF, Data: pdfOfPages(pages),
		}}
	}
	if _, err := events.AppendClientEvents(t.Context(), workspace.DefaultID, session, sessionevent.NoIdempotencyKey, sessionevent.AppendRequest{
		Events: []sessionevent.IncomingEvent{{Type: "user.message", Content: []sessionevent.ContentBlock{
			{Type: sessionevent.ContentBlockTypeText, Text: "four attachments"},
			document(60),
			{Type: sessionevent.ContentBlockTypeImage, Source: &sessionevent.ContentSource{
				Type: sessionevent.SourceTypeBase64, MediaType: "image/png", Data: base64.StdEncoding.EncodeToString(picture.Bytes()),
			}},
			document(3),
			{Type: sessionevent.ContentBlockTypeDocument, Source: &sessionevent.ContentSource{
				Type: sessionevent.SourceTypeText, MediaType: sessionevent.MediaTypePlainText, Data: "a text document",
			}},
		}}},
	}); err != nil {
		t.Fatal(err)
	}

	type stored struct {
		MediaType string
		Pages     sql.NullInt32
	}
	rows, err := admin.QueryContext(t.Context(), `SELECT media_type, pdf_page_count FROM session_attachments WHERE session_id=$1 ORDER BY media_type, pdf_page_count`, session)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var got []stored
	for rows.Next() {
		var row stored
		if err := rows.Scan(&row.MediaType, &row.Pages); err != nil {
			t.Fatal(err)
		}
		got = append(got, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	want := []stored{
		{"application/pdf", sql.NullInt32{Int32: 3, Valid: true}}, {"application/pdf", sql.NullInt32{Int32: 60, Valid: true}},
		{"image/png", sql.NullInt32{}}, {"text/plain", sql.NullInt32{}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("the attachments stored for the message = %+v; want %+v", got, want)
	}
}
