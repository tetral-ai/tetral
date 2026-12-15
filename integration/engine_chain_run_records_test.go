package integration

import (
	"fmt"
	"slices"
	"strings"
	"time"
)

type runRecord struct {
	outcome       string
	modelRequests int
	takenOver     bool
	answeredCall  string
	waitingCalls  string
	trace         string
}

func (c *engineChain) runsOf(log, session string) []runRecord {
	c.t.Helper()
	var runs []runRecord
	for _, record := range c.logRecords(log) {
		if record["msg"] != "run.completed" || record["session.id"] != session {
			continue
		}
		requests, _ := record["model_requests"].(float64)
		outcome, _ := record["outcome"].(string)
		takenOver, _ := record["run.taken_over"].(bool)
		answered, _ := record["run.answered.tool.use.event.id"].(string)
		waiting, _ := record["run.waiting.tool.use.event.ids"].(string)
		trace, _ := record["trace_id"].(string)
		runs = append(runs, runRecord{outcome: outcome, modelRequests: int(requests), takenOver: takenOver, answeredCall: answered, waitingCalls: waiting, trace: trace})
	}
	return runs
}

func (r runRecord) waitsOn() []string {
	if r.waitingCalls == "" {
		return nil
	}
	calls := strings.Split(r.waitingCalls, ",")
	slices.Sort(calls)
	return calls
}

func (c *engineChain) awaitRuns(log, session string, count int) []runRecord {
	c.t.Helper()
	var runs []runRecord
	c.eventually(fmt.Sprintf("%d runs of %s are recorded", count, session), 30*time.Second, func() (bool, string) {
		runs = c.runsOf(log, session)
		return len(runs) >= count, fmt.Sprint(runs)
	})
	if len(runs) != count {
		c.t.Fatalf("the runs of %s recorded are %+v; want %d", session, runs, count)
	}
	return runs
}

func traceOf(traceparent string) string {
	parts := strings.Split(traceparent, "-")
	if len(parts) != 4 {
		return ""
	}
	return parts[1]
}
