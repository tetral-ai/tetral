package computerhub

import (
	"context"
	"encoding/json"
	"log/slog"

	"github.com/tetral-ai/tetral/internal/drive"
	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/workload"
	"github.com/tetral-ai/tetral/internal/workspace"
)

type driveNotice struct {
	driveID string
	seq     int64
	after   int64
}

func (s *Streams) driveNotice(ctx context.Context, payload string) {
	var notice drive.Notice
	if json.Unmarshal([]byte(payload), &notice) != nil || notice.WorkspaceID == "" || notice.DriveID == "" || notice.Seq <= 0 {
		return
	}
	ws := workspace.ID(notice.WorkspaceID)
	streams := map[string]*clientStream{}
	connections := []string{}
	for _, stream := range s.held() {
		if stream.workspace == ws {
			streams[stream.connection] = stream
			connections = append(connections, stream.connection)
		}
	}
	if len(connections) == 0 {
		return
	}
	var listeners []string
	routeCtx, cancel := context.WithTimeout(ctx, passDeadline)
	defer cancel()
	listeners, err := s.store().DriveListeners(routeCtx, ws, notice, connections)
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		workload.WriteFailure(ctx, s.logger, "drive_notices.route_failed", "drive_notice_route_failed", workload.CauseOf(err),
			slog.String("operation", "computer_hub.drive_notice_route"))
		for _, stream := range streams {
			stream.resendDrives()
		}
		return
	}
	for _, connectionID := range listeners {
		streams[connectionID].offerDrive(notice.DriveID, notice.Seq)
	}
}

func (c *clientStream) offerDrive(driveID string, seq int64) {
	c.mu.Lock()
	c.notices = mergeNotice(c.notices, driveNotice{driveID: driveID, seq: seq, after: c.bound})
	c.mu.Unlock()
	c.wakeOnly()
}

func (c *clientStream) resendDrives() {
	c.mu.Lock()
	c.resend = true
	c.mu.Unlock()
	c.wakeOnly()
}

func (c *clientStream) requeue(notices []driveNotice, resend bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	merged := append([]driveNotice{}, notices...)
	for _, later := range c.notices {
		merged = mergeNotice(merged, later)
	}
	c.notices, c.resend = merged, c.resend || resend
}

func mergeNotice(notices []driveNotice, notice driveNotice) []driveNotice {
	for i := range notices {
		if notices[i].driveID == notice.driveID {
			notices[i].seq = max(notices[i].seq, notice.seq)
			return notices
		}
	}
	return append(notices, notice)
}

func releasedNotices(notices []driveNotice, upTo int64) (released, kept []driveNotice) {
	for _, notice := range notices {
		if notice.after <= upTo {
			released = append(released, notice)
		} else {
			kept = append(kept, notice)
		}
	}
	return released, kept
}

func uncovered(notices []driveNotice, resent []protocol.DriveChangedPayload) []driveNotice {
	covered := map[string]int64{}
	for _, notice := range resent {
		covered[notice.DriveID] = notice.Seq
	}
	var kept []driveNotice
	for _, notice := range notices {
		if seq, found := covered[notice.driveID]; !found || notice.seq > seq {
			kept = append(kept, notice)
		}
	}
	return kept
}
