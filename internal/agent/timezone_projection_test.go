package agent

import (
	"database/sql"
	"testing"
	"time"
)

func TestAgentProjectionNormalizesScannedTimestampsToUTC(t *testing.T) {
	t.Parallel()
	shanghai, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatalf("load location: %v", err)
	}
	instant := time.Date(2026, 7, 25, 0, 13, 41, 123456000, time.UTC)
	scanned := instant.In(shanghai)

	projected, err := agentFromStoredConfig(
		"agnt_timezone",
		"agev_timezone",
		1,
		`{"name":"timezone","instructions":"i","model":"anthropic/claude-fable-5-2"}`,
		sql.NullTime{Time: scanned, Valid: true},
		scanned,
		scanned,
	)
	if err != nil {
		t.Fatalf("agentFromStoredConfig: %v", err)
	}

	for name, value := range map[string]time.Time{
		"created_at":  projected.CreatedAt,
		"updated_at":  projected.UpdatedAt,
		"archived_at": *projected.ArchivedAt,
	} {
		if !value.Equal(instant) {
			t.Errorf("%s instant = %s; want %s", name, value, instant)
		}
		if offset := value.Format("Z07:00"); offset != "Z" {
			t.Errorf("%s renders with offset %q; want UTC so the response body does not depend on the host timezone", name, offset)
		}
	}
}
