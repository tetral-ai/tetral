package workload

import (
	"context"
	"log/slog"
	"sort"
	"sync"
)

const InternalErrorMessage = "internal error"

var internalErrors = struct {
	sync.Mutex
	byCause map[string]int64
}{byCause: map[string]int64{}}

func RecordInternalError(ctx context.Context, code string, cause error, workspaceID, sessionID, threadID string, fields ...any) {
	internalErrors.Lock()
	internalErrors.byCause[code]++
	internalErrors.Unlock()
	defer func() { _ = recover() }()
	WriteFailure(ctx, slog.Default(), "session.internal_error", code, CauseOf(cause), append([]any{
		slog.String("workspace.id", workspaceID),
		slog.String("session.id", sessionID),
		slog.String("thread.id", threadID),
	}, fields...)...)
}

func InternalErrorMetrics() MetricsCollector {
	return func(context.Context) ([]Metric, error) {
		internalErrors.Lock()
		defer internalErrors.Unlock()
		causes := make([]string, 0, len(internalErrors.byCause))
		for cause := range internalErrors.byCause {
			causes = append(causes, cause)
		}
		sort.Strings(causes)
		metrics := make([]Metric, 0, len(causes))
		for _, cause := range causes {
			metrics = append(metrics, Metric{
				Name:   "tetral_session_internal_errors_total",
				Help:   "Internal failures a developer was told of as an internal error, by cause.",
				Type:   "counter",
				Labels: []MetricLabel{{Name: "cause", Value: cause}},
				Value:  float64(internalErrors.byCause[cause]),
			})
		}
		return metrics, nil
	}
}
