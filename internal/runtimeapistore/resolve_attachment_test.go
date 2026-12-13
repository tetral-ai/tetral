package runtimeapistore_test

import (
	"context"
	"io"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/blob"
	"github.com/tetral-ai/tetral/internal/blob/blobtest"
	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/imagestore"
	"github.com/tetral-ai/tetral/internal/runtimeapistore"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/runtimefixture"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/sessionfixture"
	"github.com/tetral-ai/tetral/internal/workspace"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

func TestResolveAttachmentAnswersAPDFWithItsStoredPagesAndRefusesAPDFRowWhosePagesAreNotACount(t *testing.T) {
	t.Parallel()
	const session, thread = "sesn_resolve_pages", "sthr_resolve_pages"
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	client := dbconnect.NewClientForTesting(runtime)
	ctx, _ := runtimefixture.RegisterController(context.Background(), t, client)
	runtimefixture.AcceptingProcess(ctx, t, client, runtimecontrol.ProcessIdentity{RuntimeID: runtimeID, ID: "process-1"}, 3)
	sessionfixture.SeedRuntimeAPISession(t, admin, "default", session, thread)
	binding := runtimefixture.Bind(ctx, t, client, "default", session)
	blobs := blobtest.NewFakeBlobStore()
	store := runtimeapistore.NewPostgreSQLStore(client)
	store.AttachmentBlobStore = blobs

	pages := func(count int32) *int32 { return &count }
	stored := func(mediaType, data string, pdfPageCount *int32) string {
		t.Helper()
		upload, err := imagestore.Upload(ctx, client, blobs, workspace.DefaultID, mediaType, []byte(data), pdfPageCount)
		if err != nil {
			t.Fatal(err)
		}
		var reference imagestore.Reference
		if err := client.WithWorkspaceTx(ctx, "default", "test.store_attachment", func(tx *dbconnect.Tx) error {
			reference, err = imagestore.Store(ctx, tx, workspace.DefaultID, upload, session, thread)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return reference.AttachmentID
	}
	resolve := func(attachment string) (*agentcontrollerv1.ResolveAttachmentResponse, error) {
		return store.ResolveAttachment(ctx, &agentcontrollerv1.ResolveAttachmentRequest{
			Scope: &agentcontrollerv1.RuntimeScope{WorkspaceId: "default", SessionId: session, SessionThreadId: thread, Binding: &agentcontrollerv1.RuntimeBindingRef{
				BindingId: binding.BindingID, BindingGeneration: binding.BindingGeneration, TargetRuntimeId: binding.RuntimeID, RuntimeProcessId: binding.RuntimeProcessID,
			}},
			AttachmentId: attachment,
		})
	}
	resolved := func(attachment *agentcontrollerv1.ResolvedAttachment) *agentcontrollerv1.ResolveAttachmentResponse {
		return &agentcontrollerv1.ResolveAttachmentResponse{Outcome: &agentcontrollerv1.ResolveAttachmentResponse_Resolved{Resolved: attachment}}
	}

	paper := stored("application/pdf", "a PDF of sixty pages", pages(60))
	blank := stored("application/pdf", "a PDF of no pages", pages(0))
	picture := stored("image/png", "an image", nil)
	for _, answer := range []struct {
		attachment string
		want       *agentcontrollerv1.ResolvedAttachment
	}{
		{paper, &agentcontrollerv1.ResolvedAttachment{MediaType: "application/pdf", Data: []byte("a PDF of sixty pages"), PdfPageCount: pages(60)}},
		{blank, &agentcontrollerv1.ResolvedAttachment{MediaType: "application/pdf", Data: []byte("a PDF of no pages"), PdfPageCount: pages(0)}},
		{picture, &agentcontrollerv1.ResolvedAttachment{MediaType: "image/png", Data: []byte("an image")}},
	} {
		got, err := resolve(answer.attachment)
		if err != nil || !proto.Equal(got, resolved(answer.want)) {
			t.Fatalf("the answer for the %s attachment = %v, %v; want %v", answer.want.GetMediaType(), got, err, resolved(answer.want))
		}
	}

	if _, err := admin.ExecContext(ctx, `ALTER TABLE session_attachments DROP CONSTRAINT session_attachments_pdf_page_count_shape`); err != nil {
		t.Fatal(err)
	}
	for attachment, written := range map[string]any{paper: nil, blank: -1} {
		if _, err := admin.ExecContext(ctx, `UPDATE session_attachments SET pdf_page_count=$2 WHERE attachment_id=$1`, attachment, written); err != nil {
			t.Fatal(err)
		}
		if got, err := resolve(attachment); got != nil || status.Code(err) != codes.Internal {
			t.Fatalf("the answer for a PDF row whose pages were written as %v = %v, %v; want no answer and Internal", written, got, err)
		}
	}
}

type heldReadStore struct {
	blob.BlobStore
	entered chan struct{}
	resume  chan struct{}
}

func (s *heldReadStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	s.entered <- struct{}{}
	<-s.resume
	return s.BlobStore.Get(ctx, key)
}

func TestResolveAttachmentHoldsNoTransactionOpenWhileItsStoreDoesNotAnswer(t *testing.T) {
	t.Parallel()
	const session, thread = "sesn_resolve_held", "sthr_resolve_held"
	runtime, admin := storagetest.NewPostgreSQLDBWithAdmin(t)
	client := dbconnect.NewClientForTesting(runtime)
	ctx, _ := runtimefixture.RegisterController(context.Background(), t, client)
	runtimefixture.AcceptingProcess(ctx, t, client, runtimecontrol.ProcessIdentity{RuntimeID: runtimeID, ID: "process-1"}, 3)
	sessionfixture.SeedRuntimeAPISession(t, admin, "default", session, thread)
	binding := runtimefixture.Bind(ctx, t, client, "default", session)
	held := &heldReadStore{BlobStore: blobtest.NewFakeBlobStore(), entered: make(chan struct{}, 1), resume: make(chan struct{})}
	store := runtimeapistore.NewPostgreSQLStore(client)
	store.AttachmentBlobStore = held
	upload, err := imagestore.Upload(ctx, client, held, workspace.DefaultID, "image/png", []byte("an image read slowly"), nil)
	if err != nil {
		t.Fatal(err)
	}
	var reference imagestore.Reference
	if err := client.WithWorkspaceTx(ctx, "default", "test.store_attachment", func(tx *dbconnect.Tx) error {
		reference, err = imagestore.Store(ctx, tx, workspace.DefaultID, upload, session, thread)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	type answer struct {
		response *agentcontrollerv1.ResolveAttachmentResponse
		err      error
	}
	answered := make(chan answer, 1)
	go func() {
		response, err := store.ResolveAttachment(ctx, &agentcontrollerv1.ResolveAttachmentRequest{
			Scope: &agentcontrollerv1.RuntimeScope{WorkspaceId: "default", SessionId: session, SessionThreadId: thread, Binding: &agentcontrollerv1.RuntimeBindingRef{
				BindingId: binding.BindingID, BindingGeneration: binding.BindingGeneration, TargetRuntimeId: binding.RuntimeID, RuntimeProcessId: binding.RuntimeProcessID,
			}},
			AttachmentId: reference.AttachmentID,
		})
		answered <- answer{response, err}
	}()
	<-held.entered
	var open int
	if err := admin.QueryRowContext(ctx, `SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND xact_start IS NOT NULL`).Scan(&open); err != nil {
		t.Fatal(err)
	}
	close(held.resume)
	got := <-answered
	if open != 0 {
		t.Fatalf("while the store did not answer the read, %d transactions were open on the database; want none", open)
	}
	if got.err != nil || string(got.response.GetResolved().GetData()) != "an image read slowly" {
		t.Fatalf("the attachment read slowly = %v, %v; want its bytes", got.response, got.err)
	}
}
