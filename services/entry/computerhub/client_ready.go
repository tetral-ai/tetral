package computerhub

import (
	"context"
	"net/http"
	"time"

	"github.com/tetral-ai/tetral/internal/hubstore"

	"github.com/tetral-ai/tetral/internal/computer"
	"github.com/tetral-ai/tetral/internal/hubflow"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/workload"
)

func (h *clientHandler) ready(w http.ResponseWriter, r *http.Request) {
	received := time.Now()
	ctx, id := r.Context(), identityOf(r)
	body, err := readClientBody(r)
	if err != nil {
		writeClientFailure(w, r, err)
		return
	}
	ready, err := protocol.DecodeReady(body)
	if err != nil {
		writeClientFailure(w, r, err)
		return
	}
	fingerprint := fingerprintOf(body)
	var (
		answer      hubstore.ClientAnswer
		outcome     hubstore.ReadyOutcome
		transitions hubflow.ReadyTransitions
		acceptedAt  time.Time
	)
	answer, outcome, transitions, acceptedAt, err = h.store().Ready(ctx, id, ready, fingerprint)
	if err != nil {
		writeClientFailure(w, r, err)
		return
	}
	for _, request := range transitions.Fulfilled {
		phase := "request"
		if request.FirstClaimedAt != nil {
			phase = "instance"
		}
		computer.RecordRequestPhase(ctx, request, phase, acceptedAt)
	}
	for _, binding := range transitions.Preparations {
		computer.RecordPreparationStarted(ctx, binding)
	}
	h.logSkippedLostChanges(ctx, ready.ConnectionID, ready.MessageID, "", "", transitions.SkippedLostChanges)
	if ready.Startup.Set && outcome != hubstore.ReadyReplayed {
		recordCLIColdStart(ctx, received, ready.Startup.Value, outcome)
	}
	writeClientAnswer(w, answer)
}

func recordCLIColdStart(ctx context.Context, received time.Time, startup protocol.ReadyStartup, outcome hubstore.ReadyOutcome) {
	coldStart := workload.BeginReportedColdStart(ctx, "cli", "new", received, []workload.ReportedPhase{
		{Name: "config", Duration: time.Duration(startup.ConfigMS) * time.Millisecond},
		{Name: "connect", Duration: time.Duration(startup.ConnectMS) * time.Millisecond},
		{Name: "ready", Duration: time.Duration(startup.ReadyMS) * time.Millisecond},
	}, "register")
	if outcome == hubstore.ReadyRefused {
		coldStart.Fail(ctx, instance.RefusedCLIUpgradeRequired)
		return
	}
	coldStart.Complete(ctx)
}
