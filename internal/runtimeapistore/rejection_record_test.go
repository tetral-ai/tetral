package runtimeapistore

import (
	"bytes"
	"context"
	"database/sql"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/workload"
)

func TestARefusedInputCommitSaysWhichOfItsConditionsTheStoredInputFails(t *testing.T) {
	t.Parallel()
	valid := func(text string) sql.NullString { return sql.NullString{String: text, Valid: true} }
	for _, row := range []struct {
		mailbox runtimecontrol.MailboxRow
		found   bool
		want    string
	}{
		{found: false, want: "it is not stored"},
		{mailbox: runtimecontrol.MailboxRow{Status: "accepted", BindingID: valid("bind_old")}, found: true, want: "it is accepted under another binding"},
		{mailbox: runtimecontrol.MailboxRow{Status: "queued", BindingID: valid("bind_old")}, found: true, want: "it is queued under a binding"},
		{mailbox: runtimecontrol.MailboxRow{Status: "queued"}, found: true, want: "it is queued and no run took it"},
		{mailbox: runtimecontrol.MailboxRow{Status: "queued", RunID: valid("run_closed")}, found: true, want: "it is queued for a run that is not the thread's open run"},
	} {
		if got := undeliverableBecause(row.mailbox, row.found); got != row.want {
			t.Errorf("an input stored as %+v (found: %t) is refused because %q; want %q", row.mailbox, row.found, got, row.want)
		}
	}
}

func TestAWriteOrAContextLoadThatItsRuntimeCancelledIsNoRejectionAndOneItWaitsForIs(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		name    string
		leaves  bool
		records int
	}{
		{name: "a Runtime that waits", records: 2},
		{name: "a Runtime that cancelled", leaves: true},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			var buffer bytes.Buffer
			logger := workload.NewLogger(&buffer, "agent-controller", "test", "unit")
			ctx, leave := context.WithCancel(context.Background())
			defer leave()
			if row.leaves {
				leave()
			}
			rejection := status.Error(codes.Internal, "api_error")
			logRuntimeContextLoadRejected(ctx, logger, nil, "durable_rows", rejection)
			logRuntimeDeclarationRejected(ctx, logger, nil, runtimeDeclarationRejectionEvidence{Operation: "write_event"}, rejection)
			if got := strings.Count(buffer.String(), `"level":"ERROR"`); got != row.records {
				t.Fatalf("the refused load and write wrote %d error records:\n%s\nwant %d", got, buffer.String(), row.records)
			}
		})
	}
}
