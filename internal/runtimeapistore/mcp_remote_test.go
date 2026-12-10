package runtimeapistore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/blob/blobtest"
	"github.com/tetral-ai/tetral/internal/internalgrpc/auth"
	"github.com/tetral-ai/tetral/internal/roletoken"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/storage/storagetest/runtimefixture"
	agentcontrollerv1 "github.com/tetral-ai/tetral/services/agent-controller/gen/tetral/agent_controller/v1"
)

const toolDidNotAnswer = "The tool did not answer: the call may have run; check effects before retrying."

type remoteMCPCall struct {
	*heldThread
	blobs *blobtest.FakeBlobStore
	use   string
}

type cancelAtTheResultWrite struct {
	mu       sync.Mutex
	cancel   context.CancelFunc
	happened bool
}

func (c *cancelAtTheResultWrite) arm(cancel context.CancelFunc) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cancel = cancel
}

func (c *cancelAtTheResultWrite) fired() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.happened
}

func (c *cancelAtTheResultWrite) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if !strings.Contains(data.SQL, "mcp_claim_status = 'stored'") {
		return ctx
	}
	c.mu.Lock()
	cancel := c.cancel
	c.cancel = nil
	c.happened = c.happened || cancel != nil
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return ctx
}

func (c *cancelAtTheResultWrite) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func newRemoteMCPBench(t *testing.T, tracers ...pgx.QueryTracer) (*engineBench, *blobtest.FakeBlobStore) {
	t.Helper()
	bench := newEngineBench(t, tracers...)
	blobs := blobtest.NewFakeBlobStore()
	bench.store.AttachmentBlobStore = blobs
	return bench, blobs
}

func remoteMCPCallOf(bench *engineBench, blobs *blobtest.FakeBlobStore, name string) *remoteMCPCall {
	bench.t.Helper()
	h := bench.threadOf(name)
	h.startRun(h.say("look it up"))
	h.openRequest()
	execution := "exec_" + h.thread
	write := declared{Model: "toolu_execute", Tool: runtimecontrol.ToolExecute, Input: `{"code":"await tools.docs.search({})"}`, Permission: "allow", Route: runtimecontrol.RouteScript}.message(h.request)
	write.ToolDeclaration.ScriptExecutionId = &execution
	write.Scope = h.scope
	h.reportsItsProcess()
	if written, err := h.store.WriteEvent(h.caller, write); err != nil || written.GetCommitted() == nil {
		h.t.Fatalf("the declaration of the script: %v, %v", written, err)
	}
	h.endRequest("tool_calls")
	h.reportsItsProcess()
	server, evaluation := "docs", `{"type":"always_allow"}`
	called, err := h.store.WriteEvent(h.caller, &agentcontrollerv1.WriteEventRequest{Scope: h.scope, RuntimeWriteId: execution + ":search", ToolDeclaration: &agentcontrollerv1.RuntimeToolDeclaration{
		EventKind: agentcontrollerv1.RuntimeToolEventKind_RUNTIME_TOOL_EVENT_KIND_MCP, ToolName: "search", PublicExecutionInputJson: `{"query":"cats"}`,
		EvaluatedPermission: "allow", EvaluationJson: &evaluation, RouteCapability: runtimecontrol.RouteMCPExecute, McpServerName: &server, ScriptExecutionId: &execution}})
	if err != nil || called.GetCommitted() == nil {
		h.t.Fatalf("the remote MCP call of the script: %v, %v", called, err)
	}
	return &remoteMCPCall{heldThread: h, blobs: blobs, use: called.GetCommitted().GetEventId()}
}

func (c *remoteMCPCall) connector() context.Context {
	return auth.ContextWithIdentity(c.ctx, auth.Identity{Role: roletoken.RoleGateway})
}

func (c *remoteMCPCall) claim(claim string) (*agentcontrollerv1.ClaimMcpToolResultResponse, error) {
	return c.store.ClaimMcpToolResult(c.connector(), &agentcontrollerv1.ClaimMcpToolResultRequest{Scope: c.scope, ToolUseEventId: c.use, ClaimId: claim})
}

func (c *remoteMCPCall) acquires(claim string) {
	c.t.Helper()
	got, err := c.claim(claim)
	want := &agentcontrollerv1.ClaimMcpToolResultResponse{Outcome: &agentcontrollerv1.ClaimMcpToolResultResponse_Acquired{Acquired: &agentcontrollerv1.McpToolClaimAcquired{
		McpServerName: "docs", ToolName: "search", InputJson: `{"query":"cats"}`}}}
	if err != nil || !proto.Equal(got, want) {
		c.t.Fatalf("the claim %s answered %v, %v; want %v", claim, got, err, want)
	}
}

func (c *remoteMCPCall) commitIn(ctx context.Context, claim string, result pendingResult) (*agentcontrollerv1.CommitMcpToolResultResponse, error) {
	return c.store.CommitMcpToolResult(ctx, &agentcontrollerv1.CommitMcpToolResultRequest{Scope: c.scope, ToolUseEventId: c.use, ClaimId: claim,
		ResultJson: result.json, InlineMedia: result.media})
}

func (c *remoteMCPCall) commit(claim string, result pendingResult) (*agentcontrollerv1.CommitMcpToolResultResponse, error) {
	return c.commitIn(c.connector(), claim, result)
}

func (c *remoteMCPCall) settle(output string, isError bool, data string) (*agentcontrollerv1.SettleToolResultResponse, error) {
	encoded, err := json.Marshal(output)
	if err != nil {
		return nil, err
	}
	outputJSON := string(encoded)
	request := &agentcontrollerv1.SettleToolResultRequest{Scope: c.scope, Settlement: &agentcontrollerv1.RuntimeToolSettlement{ToolUseEventId: c.use, OutputJson: &outputJSON, IsError: isError}}
	if data != "" {
		request.ScriptDataJson = &data
	}
	return c.store.SettleToolResult(c.caller, request)
}

func (c *remoteMCPCall) read(scope *agentcontrollerv1.RuntimeScope) (*agentcontrollerv1.ReadMcpToolResultResponse, error) {
	return c.store.ReadMcpToolResult(c.caller, &agentcontrollerv1.ReadMcpToolResultRequest{Scope: scope, ToolUseEventId: c.use})
}

type mcpResultRow struct {
	Present    bool
	Status     string
	ResultJSON string
	ClaimID    string
	Lease      string
	UpdatedAt  string
}

func (c *remoteMCPCall) row() mcpResultRow {
	c.t.Helper()
	var row mcpResultRow
	err := c.admin.QueryRowContext(c.ctx, `SELECT COALESCE(mcp_claim_status, ''), result_json, COALESCE(mcp_claim_id, ''),
		COALESCE(mcp_claim_lease_expires_at::text, ''), updated_at::text
		FROM session_runtime_tool_results WHERE session_id = $1 AND tool_use_event_id = $2`, c.session, c.use).
		Scan(&row.Status, &row.ResultJSON, &row.ClaimID, &row.Lease, &row.UpdatedAt)
	if err != nil && !strings.Contains(err.Error(), "no rows") {
		c.t.Fatal(err)
	}
	row.Present = err == nil
	return row
}

func (c *remoteMCPCall) state() mcpResultRow {
	c.t.Helper()
	row := c.row()
	row.UpdatedAt = ""
	if row.Lease != "" {
		row.Lease = "leased"
	}
	return row
}

type storedImage struct {
	AttachmentID string
	Thread       string
	MediaType    string
	SizeBytes    int64
	ContentHash  string
}

func (c *remoteMCPCall) images() []storedImage {
	c.t.Helper()
	rows, err := c.admin.QueryContext(c.ctx, `SELECT attachment_id, session_thread_id, media_type, size_bytes, content_sha256
		FROM session_attachments WHERE session_id = $1 ORDER BY content_sha256`, c.session)
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var images []storedImage
	for rows.Next() {
		var image storedImage
		if err := rows.Scan(&image.AttachmentID, &image.Thread, &image.MediaType, &image.SizeBytes, &image.ContentHash); err != nil {
			c.t.Fatal(err)
		}
		images = append(images, image)
	}
	if err := rows.Err(); err != nil {
		c.t.Fatal(err)
	}
	return images
}

func (c *remoteMCPCall) uploads() int {
	c.t.Helper()
	return len(c.uploadedContents())
}

func (c *remoteMCPCall) uploadedContents() []string {
	c.t.Helper()
	rows, err := c.admin.QueryContext(c.ctx, `SELECT content_sha256 FROM session_attachment_uploads ORDER BY content_sha256`)
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var contents []string
	for rows.Next() {
		var content string
		if err := rows.Scan(&content); err != nil {
			c.t.Fatal(err)
		}
		contents = append(contents, content)
	}
	if err := rows.Err(); err != nil {
		c.t.Fatal(err)
	}
	return contents
}

func (c *remoteMCPCall) results() []string {
	c.t.Helper()
	rows, err := c.admin.QueryContext(c.ctx, `SELECT payload_json FROM session_events
		WHERE session_id = $1 AND type = 'agent.mcp_tool_result' AND tool_use_event_id = $2 ORDER BY sequence`, c.session, c.use)
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var payloads []string
	for rows.Next() {
		var payload string
		if err := rows.Scan(&payload); err != nil {
			c.t.Fatal(err)
		}
		payloads = append(payloads, canonicalJSONOf(c.t, payload))
	}
	if err := rows.Err(); err != nil {
		c.t.Fatal(err)
	}
	return payloads
}

func canonicalJSONOf(t *testing.T, raw string) string {
	t.Helper()
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		t.Fatalf("%s is no JSON: %v", raw, err)
	}
	encoded, err := runtimecontrol.MarshalDataJSON(value)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func encodedJSON(t *testing.T, value any) string {
	t.Helper()
	encoded, err := runtimecontrol.MarshalDataJSON(value)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

type pendingResult struct {
	json  string
	media []*agentcontrollerv1.McpInlineMedia
}

type resultImage struct {
	resource string
	mime     string
	data     []byte
}

func (i resultImage) hash() string {
	sum := sha256.Sum256(i.data)
	return hex.EncodeToString(sum[:])
}

func (i resultImage) block(ref string) map[string]any {
	if i.resource != "" {
		return map[string]any{"type": "resource", "resource": map[string]any{"uri": i.resource, "mimeType": i.mime, "attachment_ref": ref, "size_bytes": len(i.data)}}
	}
	return map[string]any{"type": "image", "attachment_ref": ref, "size_bytes": len(i.data), "mimeType": i.mime}
}

func pngImage(text string) resultImage {
	return resultImage{mime: "image/png", data: append([]byte("\x89PNG\r\n\x1a\n"), text...)}
}

func jpegImage(text string) resultImage {
	return resultImage{mime: "image/jpeg", data: append([]byte("\xff\xd8\xff\xe0"), text...)}
}

func resultWith(t *testing.T, text string, images ...resultImage) pendingResult {
	t.Helper()
	content := []any{map[string]any{"type": "text", "text": text}}
	media := make([]*agentcontrollerv1.McpInlineMedia, 0, len(images))
	for index, image := range images {
		content = append(content, image.block(""))
		media = append(media, &agentcontrollerv1.McpInlineMedia{Data: image.data, Mime: image.mime, SuggestedFilename: fmt.Sprintf("mcp-image-%d.png", index+1)})
	}
	return pendingResult{json: encodedJSON(t, map[string]any{"content": content, "structuredContent": map[string]any{"count": len(images)}, "isError": false}), media: media}
}

func completedResult(t *testing.T, text string, refs []string, images ...resultImage) string {
	t.Helper()
	content := []any{map[string]any{"type": "text", "text": text}}
	for index, image := range images {
		content = append(content, image.block(refs[index]))
	}
	return encodedJSON(t, map[string]any{"content": content, "structuredContent": map[string]any{"count": len(images)}, "isError": false})
}

func resultEvent(t *testing.T, use string, isError bool, content ...map[string]any) string {
	t.Helper()
	return encodedJSON(t, map[string]any{"type": "agent.mcp_tool_result", "mcp_tool_use_id": use, "content": content, "is_error": isError})
}

func textItem(text string) map[string]any {
	return map[string]any{"type": "text", "text": text}
}

func imageItem(ref string, image resultImage) map[string]any {
	return map[string]any{"type": "image", "source": map[string]any{"type": "attachment", "attachment_id": ref, "media_type": image.mime, "size_bytes": len(image.data)}}
}

func committedAs(resultJSON string) *agentcontrollerv1.CommitMcpToolResultResponse {
	return &agentcontrollerv1.CommitMcpToolResultResponse{Outcome: &agentcontrollerv1.CommitMcpToolResultResponse_Committed{Committed: &agentcontrollerv1.McpToolCommitCommitted{ResultJson: resultJSON}}}
}

func duplicateOf(resultJSON string) *agentcontrollerv1.CommitMcpToolResultResponse {
	return &agentcontrollerv1.CommitMcpToolResultResponse{Outcome: &agentcontrollerv1.CommitMcpToolResultResponse_Duplicate{Duplicate: &agentcontrollerv1.McpToolCommitDuplicate{ResultJson: resultJSON}}}
}

func staleCommit() *agentcontrollerv1.CommitMcpToolResultResponse {
	return &agentcontrollerv1.CommitMcpToolResultResponse{Outcome: &agentcontrollerv1.CommitMcpToolResultResponse_Stale{Stale: &agentcontrollerv1.McpToolCommitStale{}}}
}

func settledWithData(dataJSON string) *agentcontrollerv1.SettleToolResultResponse {
	return &agentcontrollerv1.SettleToolResultResponse{Outcome: &agentcontrollerv1.SettleToolResultResponse_Committed{Committed: &agentcontrollerv1.ToolResultCommitted{
		ScriptOutcome: &agentcontrollerv1.ScriptCallOutcome{Outcome: &agentcontrollerv1.ScriptCallOutcome_DataJson{DataJson: dataJSON}}}}}
}

func settledWithThrown(text string) *agentcontrollerv1.SettleToolResultResponse {
	return &agentcontrollerv1.SettleToolResultResponse{Outcome: &agentcontrollerv1.SettleToolResultResponse_Committed{Committed: &agentcontrollerv1.ToolResultCommitted{
		ScriptOutcome: &agentcontrollerv1.ScriptCallOutcome{Outcome: &agentcontrollerv1.ScriptCallOutcome_Thrown{Thrown: text}}}}}
}

func settledAgain(first *agentcontrollerv1.SettleToolResultResponse) *agentcontrollerv1.SettleToolResultResponse {
	committed := first.GetCommitted()
	return &agentcontrollerv1.SettleToolResultResponse{Outcome: &agentcontrollerv1.SettleToolResultResponse_Duplicate{Duplicate: &agentcontrollerv1.ToolResultDuplicate{
		Result: committed.GetResult(), ScriptOutcome: committed.GetScriptOutcome()}}}
}

func readStored(resultJSON string) *agentcontrollerv1.ReadMcpToolResultResponse {
	return &agentcontrollerv1.ReadMcpToolResultResponse{Outcome: &agentcontrollerv1.ReadMcpToolResultResponse_Stored{Stored: &agentcontrollerv1.McpToolResultStored{ResultJson: resultJSON}}}
}

func readNone() *agentcontrollerv1.ReadMcpToolResultResponse {
	return &agentcontrollerv1.ReadMcpToolResultResponse{Outcome: &agentcontrollerv1.ReadMcpToolResultResponse_None{None: &agentcontrollerv1.McpToolResultNone{}}}
}

func readStale() *agentcontrollerv1.ReadMcpToolResultResponse {
	return &agentcontrollerv1.ReadMcpToolResultResponse{Outcome: &agentcontrollerv1.ReadMcpToolResultResponse_Stale{Stale: &agentcontrollerv1.McpToolResultReadStale{}}}
}

func claimStale() *agentcontrollerv1.ClaimMcpToolResultResponse {
	return &agentcontrollerv1.ClaimMcpToolResultResponse{Outcome: &agentcontrollerv1.ClaimMcpToolResultResponse_Stale{Stale: &agentcontrollerv1.McpToolClaimStale{}}}
}

func claimCompleted(resultJSON string) *agentcontrollerv1.ClaimMcpToolResultResponse {
	return &agentcontrollerv1.ClaimMcpToolResultResponse{Outcome: &agentcontrollerv1.ClaimMcpToolResultResponse_AlreadyCompleted{AlreadyCompleted: &agentcontrollerv1.McpToolAlreadyCompleted{ResultJson: resultJSON}}}
}

func (c *remoteMCPCall) refsOf(images ...resultImage) ([]string, []storedImage) {
	c.t.Helper()
	byHash := map[string]string{}
	for _, stored := range c.images() {
		byHash[stored.ContentHash] = stored.AttachmentID
	}
	refs := make([]string, len(images))
	want := make([]storedImage, 0, len(images))
	for index, image := range images {
		refs[index] = byHash[image.hash()]
		want = append(want, storedImage{AttachmentID: refs[index], Thread: c.thread, MediaType: image.mime, SizeBytes: int64(len(image.data)), ContentHash: image.hash()})
	}
	return refs, want
}

func sortedByHash(images []storedImage) []storedImage {
	sorted := append([]storedImage(nil), images...)
	for i := range sorted {
		for j := i + 1; j < len(sorted); j++ {
			if sorted[j].ContentHash < sorted[i].ContentHash {
				sorted[i], sorted[j] = sorted[j], sorted[i]
			}
		}
	}
	return sorted
}

func (c *remoteMCPCall) holdsBlobsOf(images ...resultImage) bool {
	for _, image := range images {
		stored, ok := c.blobs.Bytes("attachments/default/" + image.hash())
		if !ok || string(stored) != string(image.data) {
			return false
		}
	}
	return true
}

func TestARemoteMCPCommitStoresEveryImageInItsBlockAndAnswersARepeatAsTheFirst(t *testing.T) {
	t.Parallel()
	bench, blobs := newRemoteMCPBench(t)
	for _, shape := range []struct {
		name   string
		images []resultImage
	}{
		{"mcp_commit_zero", nil},
		{"mcp_commit_one", []resultImage{pngImage("one picture")}},
		{"mcp_commit_three", []resultImage{pngImage("first picture"), jpegImage("second picture"), {resource: "file:///charts/chart.png", mime: "image/png", data: []byte("\x89PNG\r\n\x1a\nthe chart")}}},
	} {
		call := remoteMCPCallOf(bench, blobs, shape.name)
		call.acquires("claim-1")
		before := blobs.Len()
		committed, err := call.commit("claim-1", resultWith(t, "cats found", shape.images...))
		refs, wantImages := call.refsOf(shape.images...)
		stored := completedResult(t, "cats found", refs, shape.images...)
		if err != nil || !proto.Equal(committed, committedAs(stored)) {
			t.Fatalf("%s: the commit answered %v, %v; want %v", shape.name, committed, err, committedAs(stored))
		}
		if got, want := call.state(), (mcpResultRow{Present: true, Status: "stored", ResultJSON: stored}); got != want {
			t.Fatalf("%s: the call's row is %+v; want %+v", shape.name, got, want)
		}
		if got := call.images(); !reflect.DeepEqual(got, sortedByHash(wantImages)) {
			t.Fatalf("%s: the attachment rows are %+v; want %+v", shape.name, got, sortedByHash(wantImages))
		}
		if !call.holdsBlobsOf(shape.images...) || blobs.Len() != before+len(shape.images) || call.uploads() != 0 {
			t.Fatalf("%s: the store holds %d blobs (%d before) and %d upload entries; want each image's bytes, %d more blobs and no entry",
				shape.name, blobs.Len(), before, call.uploads(), len(shape.images))
		}

		again, err := call.commit("claim-1", resultWith(t, "cats found", shape.images...))
		if err != nil || !proto.Equal(again, duplicateOf(stored)) {
			t.Fatalf("%s: the repeated commit answered %v, %v; want %v", shape.name, again, err, duplicateOf(stored))
		}
		if got := call.images(); !reflect.DeepEqual(got, sortedByHash(wantImages)) || blobs.Len() != before+len(shape.images) || call.uploads() != 0 {
			t.Fatalf("%s: the repeat left the attachment rows %+v, %d blobs and %d upload entries; want them unchanged", shape.name, got, blobs.Len(), call.uploads())
		}
		if replay, err := call.claim("claim-2"); err != nil || !proto.Equal(replay, claimCompleted(stored)) {
			t.Fatalf("%s: a later claim answered %v, %v; want %v", shape.name, replay, err, claimCompleted(stored))
		}
	}
}

func TestARemoteMCPCommitThatDoesNotFitItsImagesIsRefusedAndStoresNothing(t *testing.T) {
	t.Parallel()
	bench, blobs := newRemoteMCPBench(t)
	call := remoteMCPCallOf(bench, blobs, "mcp_commit_refused")
	call.acquires("claim-1")
	picture, other := pngImage("a picture"), jpegImage("another picture")
	media := func(images ...resultImage) []*agentcontrollerv1.McpInlineMedia {
		var all []*agentcontrollerv1.McpInlineMedia
		for _, image := range images {
			all = append(all, &agentcontrollerv1.McpInlineMedia{Data: image.data, Mime: image.mime, SuggestedFilename: "mcp-image.png"})
		}
		return all
	}
	withContent := func(blocks ...map[string]any) string {
		content := []any{textItem("cats found")}
		for _, block := range blocks {
			content = append(content, block)
		}
		return encodedJSON(t, map[string]any{"content": content, "isError": false})
	}
	for _, refused := range []struct {
		name   string
		result pendingResult
	}{
		{"fewer images than blocks", pendingResult{withContent(picture.block(""), other.block("")), media(picture)}},
		{"more images than blocks", pendingResult{withContent(picture.block("")), media(picture, other)}},
		{"an image block that holds its data", pendingResult{withContent(map[string]any{"type": "image", "data": "iVBORw0KGgo=", "mimeType": "image/png"}), nil}},
		{"an image block that holds its data beside its reference", pendingResult{withContent(map[string]any{"type": "image", "data": "iVBORw0KGgo=", "attachment_ref": "", "size_bytes": len(picture.data), "mimeType": "image/png"}), media(picture)}},
		{"a blob resource that holds its blob", pendingResult{withContent(map[string]any{"type": "resource", "resource": map[string]any{"uri": "file:///a.png", "mimeType": "image/png", "blob": "iVBORw0KGgo="}}), nil}},
		{"an audio block that holds its data", pendingResult{withContent(map[string]any{"type": "audio", "data": "UklGRg==", "mimeType": "audio/wav"}), nil}},
		{"bytes that are not of the declared type", pendingResult{withContent(picture.block("")), []*agentcontrollerv1.McpInlineMedia{{Data: other.data, Mime: "image/png", SuggestedFilename: "mcp-image.png"}}}},
		{"an image of a type that is not stored", pendingResult{withContent(map[string]any{"type": "image", "attachment_ref": "", "size_bytes": 5, "mimeType": "image/svg+xml"}),
			[]*agentcontrollerv1.McpInlineMedia{{Data: []byte("<svg/>"), Mime: "image/svg+xml", SuggestedFilename: "a.svg"}}}},
		{"a block that names another type than its image", pendingResult{withContent(other.block("")), media(picture)}},
		{"a block whose reference is already set", pendingResult{withContent(picture.block("att_forged")), nil}},
		{"a result without content", pendingResult{`{"isError":false}`, nil}},
	} {
		answer, err := call.commit("claim-1", refused.result)
		if status.Code(err) != codes.InvalidArgument || answer != nil {
			t.Fatalf("the commit of %s answered %v, %v; want InvalidArgument", refused.name, answer, err)
		}
		if got, want := call.state(), (mcpResultRow{Present: true, Status: "in_flight", ResultJSON: "{}", ClaimID: "claim-1", Lease: "leased"}); got != want {
			t.Fatalf("the commit of %s left the row %+v; want %+v", refused.name, got, want)
		}
		if images := call.images(); len(images) != 0 || blobs.Len() != 0 || call.uploads() != 0 {
			t.Fatalf("the commit of %s left the attachment rows %+v, %d blobs and %d upload entries; want none", refused.name, images, blobs.Len(), call.uploads())
		}
	}
	committed, err := call.commit("claim-1", resultWith(t, "cats found", picture))
	refs, _ := call.refsOf(picture)
	if want := committedAs(completedResult(t, "cats found", refs, picture)); err != nil || !proto.Equal(committed, want) {
		t.Fatalf("the commit that fits after the refusals answered %v, %v; want %v", committed, err, want)
	}
}

func TestARemoteMCPCommitWhoseUploadOrTransactionFailsLeavesNoBlob(t *testing.T) {
	t.Parallel()
	cancelsAtTheStore := &cancelAtTheResultWrite{}
	bench, blobs := newRemoteMCPBench(t, cancelsAtTheStore)
	images := []resultImage{pngImage("upload one"), jpegImage("upload two"), pngImage("upload three")}
	failing := remoteMCPCallOf(bench, blobs, "mcp_upload_fails")
	failing.acquires("claim-1")
	puts := 0
	blobs.SetPutHook(func(context.Context, string) error {
		puts++
		if puts == 3 {
			return errors.New("the object store is down")
		}
		return nil
	})
	answer, err := failing.commit("claim-1", resultWith(t, "cats found", images...))
	blobs.SetPutHook(nil)
	if status.Code(err) != codes.Unavailable || answer != nil || puts != 3 {
		t.Fatalf("the commit whose third upload fails answered %v, %v after %d puts; want Unavailable after 3", answer, err, puts)
	}
	idle := mcpResultRow{Present: true, Status: "in_flight", ResultJSON: "{}", ClaimID: "claim-1", Lease: "leased"}
	failedPut := []string{images[2].hash()}
	if got := failing.state(); got != idle || len(failing.images()) != 0 || blobs.Len() != 0 || !reflect.DeepEqual(failing.uploadedContents(), failedPut) {
		t.Fatalf("the failed upload left the row %+v, the attachment rows %+v, %d blobs and the upload entries %q; want %+v, nothing stored and only the entry of the failed put, which the collection ends",
			got, failing.images(), blobs.Len(), failing.uploadedContents(), idle)
	}
	committed, err := failing.commit("claim-1", resultWith(t, "cats found", images...))
	refs, _ := failing.refsOf(images...)
	if want := committedAs(completedResult(t, "cats found", refs, images...)); err != nil || !proto.Equal(committed, want) || !failing.holdsBlobsOf(images...) ||
		!reflect.DeepEqual(failing.uploadedContents(), failedPut) {
		t.Fatalf("the commit sent again answered %v, %v and left the upload entries %q; want %v with each image stored and only the failed put's entry", committed, err, failing.uploadedContents(), want)
	}

	broken := remoteMCPCallOf(bench, blobs, "mcp_transaction_fails")
	broken.acquires("claim-1")
	others := []resultImage{pngImage("lost one"), jpegImage("lost two")}
	ctx, cancel := context.WithCancel(broken.connector())
	defer cancel()
	cancelsAtTheStore.arm(cancel)
	answer, err = broken.commitIn(ctx, "claim-1", resultWith(t, "cats found", others...))
	if err == nil || answer != nil || !cancelsAtTheStore.fired() {
		t.Fatalf("the commit whose transaction fails after it stored the images answered %v, %v; want the failure of its cancelled write of the result", answer, err)
	}
	if got := broken.state(); got != idle || len(broken.images()) != 0 || blobs.Len() != len(images) || !failing.holdsBlobsOf(images...) || !reflect.DeepEqual(broken.uploadedContents(), failedPut) {
		t.Fatalf("the failed transaction left the row %+v, the attachment rows %+v, %d blobs and the upload entries %q; want %+v, only the first call's %d blobs and no entry of its own",
			got, broken.images(), blobs.Len(), broken.uploadedContents(), idle, len(images))
	}
}

func TestARemoteMCPResultCommittedBeforeTheSettlementIsTheResultOfTheCall(t *testing.T) {
	t.Parallel()
	bench, blobs := newRemoteMCPBench(t)
	images := []resultImage{pngImage("settled one"), {resource: "file:///charts/settled.png", mime: "image/png", data: []byte("\x89PNG\r\n\x1a\nsettled chart")}}
	for _, settlement := range []struct {
		name    string
		output  string
		isError bool
		data    bool
	}{
		{"mcp_commit_then_settle_data", "cats found", false, true},
		{"mcp_commit_then_settle_thrown", toolDidNotAnswer, true, false},
	} {
		call := remoteMCPCallOf(bench, blobs, settlement.name)
		call.acquires("claim-1")
		if read, err := call.read(call.scope); err != nil || !proto.Equal(read, readNone()) {
			t.Fatalf("%s: the read of the claimed call answered %v, %v; want %v", settlement.name, read, err, readNone())
		}
		if _, err := call.commit("claim-1", resultWith(t, "cats found", images...)); err != nil {
			t.Fatalf("%s: the commit: %v", settlement.name, err)
		}
		refs, _ := call.refsOf(images...)
		stored := completedResult(t, "cats found", refs, images...)
		data := ""
		if settlement.data {
			data = stored
		}
		settled, err := call.settle(settlement.output, settlement.isError, data)
		if err != nil || !proto.Equal(settled, settledWithData(stored)) {
			t.Fatalf("%s: the settlement answered %v, %v; want %v", settlement.name, settled, err, settledWithData(stored))
		}
		event := resultEvent(t, call.use, false, textItem("cats found"), imageItem(refs[0], images[0]), imageItem(refs[1], images[1]))
		if got, want := call.results(), []string{event}; !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: the result events are %q; want %q", settlement.name, got, want)
		}
		if got, want := call.state(), (mcpResultRow{Present: true, Status: "consumed", ResultJSON: stored}); got != want {
			t.Fatalf("%s: the call's row is %+v; want %+v", settlement.name, got, want)
		}
		again, err := call.settle(settlement.output, settlement.isError, data)
		if err != nil || !proto.Equal(again, settledAgain(settled)) {
			t.Fatalf("%s: the repeated settlement answered %v, %v; want %v", settlement.name, again, err, settledAgain(settled))
		}
		if late, err := call.commit("claim-1", resultWith(t, "cats found", images...)); err != nil || !proto.Equal(late, duplicateOf(stored)) {
			t.Fatalf("%s: the commit repeated after the settlement answered %v, %v; want %v", settlement.name, late, err, duplicateOf(stored))
		}
		if late, err := call.commit("claim-2", resultWith(t, "cats found again", pngImage("a later picture"))); err != nil || !proto.Equal(late, staleCommit()) {
			t.Fatalf("%s: a commit of another claim after the settlement answered %v, %v; want %v", settlement.name, late, err, staleCommit())
		}
		if got := call.results(); len(got) != 1 || len(call.images()) != len(images) || call.uploads() != 0 || !call.holdsBlobsOf(images...) || call.blobs.Has("attachments/default/"+pngImage("a later picture").hash()) {
			t.Fatalf("%s: after the late commits the events are %q, the attachment rows %+v and %d upload entries; want one event and only the committed images", settlement.name, got, call.images(), call.uploads())
		}
	}
}

func TestARemoteMCPSettlementBeforeTheCommitEndsTheClaimAndTheCommitIsStale(t *testing.T) {
	t.Parallel()
	bench, blobs := newRemoteMCPBench(t)
	images := []resultImage{pngImage("late one"), jpegImage("late two")}
	for _, order := range []string{"mcp_settle_then_commit", "mcp_settle_during_commit"} {
		call := remoteMCPCallOf(bench, blobs, order)
		call.acquires("claim-1")
		var settled *agentcontrollerv1.SettleToolResultResponse
		var settleErr error
		if order == "mcp_settle_then_commit" {
			settled, settleErr = call.settle(toolDidNotAnswer, true, "")
		} else {
			blobs.SetPutHook(func(context.Context, string) error {
				if settled == nil && settleErr == nil {
					settled, settleErr = call.settle(toolDidNotAnswer, true, "")
				}
				return nil
			})
		}
		committed, err := call.commit("claim-1", resultWith(t, "cats found", images...))
		blobs.SetPutHook(nil)
		if settleErr != nil || !proto.Equal(settled, settledWithThrown(toolDidNotAnswer)) {
			t.Fatalf("%s: the settlement answered %v, %v; want %v", order, settled, settleErr, settledWithThrown(toolDidNotAnswer))
		}
		if err != nil || !proto.Equal(committed, staleCommit()) {
			t.Fatalf("%s: the commit answered %v, %v; want %v", order, committed, err, staleCommit())
		}
		if got, want := call.results(), []string{resultEvent(t, call.use, true, textItem(toolDidNotAnswer))}; !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: the result events are %q; want %q", order, got, want)
		}
		if got, want := call.state(), (mcpResultRow{Present: true, Status: "consumed", ResultJSON: "{}"}); got != want {
			t.Fatalf("%s: the call's row is %+v; want %+v", order, got, want)
		}
		if len(call.images()) != 0 || blobs.Len() != 0 || call.uploads() != 0 {
			t.Fatalf("%s: the stale commit left the attachment rows %+v, %d blobs and %d upload entries; want none", order, call.images(), blobs.Len(), call.uploads())
		}
		if claim, err := call.claim("claim-2"); err != nil || !proto.Equal(claim, claimStale()) {
			t.Fatalf("%s: a claim after the settlement answered %v, %v; want %v", order, claim, err, claimStale())
		}
		if read, err := call.read(call.scope); err != nil || !proto.Equal(read, readNone()) {
			t.Fatalf("%s: the read after the settlement answered %v, %v; want %v", order, read, err, readNone())
		}
	}
}

func TestARemoteMCPCallWithoutAClaimIsSettledWithTheThrownTextAndNoLaterClaimStartsIt(t *testing.T) {
	t.Parallel()
	bench, blobs := newRemoteMCPBench(t)
	thrown := "The tool call was not executed: the MCP server could not be reached"
	for _, before := range []string{"mcp_relinquish_then_settle", "mcp_settle_then_claim"} {
		call := remoteMCPCallOf(bench, blobs, before)
		if before == "mcp_relinquish_then_settle" {
			call.acquires("claim-1")
			relinquished, err := call.store.RelinquishMcpToolResult(call.connector(), &agentcontrollerv1.RelinquishMcpToolResultRequest{Scope: call.scope, ToolUseEventId: call.use, ClaimId: "claim-1"})
			want := &agentcontrollerv1.RelinquishMcpToolResultResponse{Outcome: &agentcontrollerv1.RelinquishMcpToolResultResponse_Relinquished{Relinquished: &agentcontrollerv1.McpToolRelinquishRelinquished{}}}
			if err != nil || !proto.Equal(relinquished, want) {
				t.Fatalf("%s: the relinquish answered %v, %v; want %v", before, relinquished, err, want)
			}
		}
		settled, err := call.settle(thrown, true, "")
		if err != nil || !proto.Equal(settled, settledWithThrown(thrown)) {
			t.Fatalf("%s: the settlement answered %v, %v; want %v", before, settled, err, settledWithThrown(thrown))
		}
		again, err := call.settle(thrown, true, "")
		if err != nil || !proto.Equal(again, settledAgain(settled)) {
			t.Fatalf("%s: the repeated settlement answered %v, %v; want %v", before, again, err, settledAgain(settled))
		}
		if got, want := call.results(), []string{resultEvent(t, call.use, true, textItem(thrown))}; !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: the result events are %q; want %q", before, got, want)
		}
		if got := call.state(); got != (mcpResultRow{}) {
			t.Fatalf("%s: the settlement left the row %+v; want none", before, got)
		}
		claim, err := call.claim("claim-2")
		if status.Code(err) != codes.FailedPrecondition || claim != nil {
			t.Fatalf("%s: a claim after the settlement answered %v, %v; want FailedPrecondition", before, claim, err)
		}
		if got := call.state(); got != (mcpResultRow{}) {
			t.Fatalf("%s: the late claim left the row %+v; want none", before, got)
		}
		if read, err := call.read(call.scope); err != nil || !proto.Equal(read, readNone()) {
			t.Fatalf("%s: the read answered %v, %v; want %v", before, read, err, readNone())
		}
	}
}

func TestReadMcpToolResultAnswersOnlyAStoredResultUnderTheCurrentBindingAndChangesNoRow(t *testing.T) {
	t.Parallel()
	bench, blobs := newRemoteMCPBench(t)
	call := remoteMCPCallOf(bench, blobs, "mcp_read")
	unchanged := func(step string, scope *agentcontrollerv1.RuntimeScope, want *agentcontrollerv1.ReadMcpToolResultResponse) {
		t.Helper()
		before := call.row()
		read, err := call.read(scope)
		if err != nil || !proto.Equal(read, want) {
			t.Fatalf("the read %s answered %v, %v; want %v", step, read, err, want)
		}
		if after := call.row(); after != before {
			t.Fatalf("the read %s changed the row from %+v to %+v", step, before, after)
		}
	}
	unchanged("before any claim", call.scope, readNone())
	call.acquires("claim-1")
	unchanged("of the claimed call", call.scope, readNone())
	images := []resultImage{pngImage("read one")}
	if _, err := call.commit("claim-1", resultWith(t, "cats found", images...)); err != nil {
		t.Fatalf("the commit: %v", err)
	}
	refs, _ := call.refsOf(images...)
	stored := completedResult(t, "cats found", refs, images...)
	unchanged("of the stored result", call.scope, readStored(stored))

	former := call.scope
	runtimefixture.Unbind(call.ctx, t, call.client, "default", call.session, call.binding)
	call.binding = runtimefixture.Bind(call.ctx, t, call.client, "default", call.session)
	call.scope = &agentcontrollerv1.RuntimeScope{WorkspaceId: "default", SessionId: call.session, SessionThreadId: call.thread,
		Binding: &agentcontrollerv1.RuntimeBindingRef{BindingId: call.binding.BindingID, BindingGeneration: call.binding.BindingGeneration, TargetRuntimeId: benchRuntime, RuntimeProcessId: benchProcess}}
	unchanged("under a binding that is not current", former, readStale())
	unchanged("under the new binding", call.scope, readStored(stored))

	if _, err := call.settle("cats found", false, stored); err != nil {
		t.Fatalf("the settlement: %v", err)
	}
	unchanged("of the consumed result", call.scope, readStored(stored))
	if got := call.results(); len(got) != 1 {
		t.Fatalf("the reads and the settlement left the result events %q; want one", got)
	}
}
