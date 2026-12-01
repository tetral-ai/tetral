package integration

import (
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/sessionevent"
	"github.com/tetral-ai/tetral/internal/storage/storagetest"
)

func TestARuntimeLossHandsTheInputsBackInTheirMailboxOrder(t *testing.T) {
	s := newRowsSession(t)
	first := s.message("first")
	s.api = sessionevent.NewService(sessionevent.NewPostgreSQLStore(dbconnect.NewClientForTesting(storagetest.OpenRuntimeRoleDBWithTracer(t, s.workloads, nil))),
		sessionevent.WithClock(func() time.Time { return time.Now().Add(-time.Hour) }))
	second := s.message("second, from a replica whose clock runs behind")
	s.acceptByTheRuntime(first)
	s.acceptByTheRuntime(second)
	if order := s.queryString(`SELECT string_agg(runtime_input_id, ',' ORDER BY created_at) FROM session_runtime_inbox WHERE workspace_id='default' AND session_id=$1`); order != second+","+first {
		t.Fatalf("the rows by their creation time = %s; want the second first", order)
	}

	s.repairTheRuntime()
	order := s.queryString(`SELECT string_agg(inbox.runtime_input_id, ',' ORDER BY job.queue_partition_sequence)
		FROM session_runtime_inbox inbox JOIN queue_jobs job ON job.workspace_id=inbox.workspace_id AND job.status='pending'
		 AND job.dedupe_key='runtime_input:' || inbox.workspace_id || ':' || inbox.session_id || ':' || inbox.runtime_input_id
		WHERE inbox.workspace_id='default' AND inbox.session_id=$1`)
	if order != first+","+second {
		t.Fatalf("the jobs of the handed-back inputs in Queue order = %s; want %s,%s", order, first, second)
	}
}
