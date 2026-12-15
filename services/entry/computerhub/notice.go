package computerhub

import (
	"context"
	"encoding/json"
	"log/slog"

	"github.com/tetral-ai/tetral/internal/dbnotify"
	"github.com/tetral-ai/tetral/internal/drive"
	"github.com/tetral-ai/tetral/internal/instance"
	"github.com/tetral-ai/tetral/internal/workload"
	"github.com/tetral-ai/tetral/internal/workspace"
)

func (s *Streams) Run(ctx context.Context) error {
	defer s.closeAll()
	listener := dbnotify.PostgreSQLNotificationListener{Client: s.database, Operation: "computer_hub.connection_notices"}
	onReady := func() {
		for _, stream := range s.held() {
			stream.resendAndReleaseAll()
		}
		s.listeningOnce.Do(func() { close(s.listening) })
	}

	channels := []string{drive.NoticeChannel, instance.ConnectionNoticeChannel(s.replica)}
	onNotification := func(channel, payload string) {
		if channel == drive.NoticeChannel {
			s.driveNotice(ctx, payload)
			return
		}
		s.notice(payload)
	}
	return dbnotify.RunChannelsListener(ctx, listener, channels, onReady, onNotification, func(err error) {
		workload.WriteFailure(ctx, s.logger, "connection_notices.listener_disconnected", "notification_listener_disconnected", workload.CauseOf(err),
			slog.String("operation", "computer_hub.connection_notices"))
	})
}

func (s *Streams) notice(payload string) {
	var notice instance.ConnectionNotice
	if json.Unmarshal([]byte(payload), &notice) != nil || notice.WorkspaceID == "" {
		return
	}
	if stream := s.lookup(notice.ConnectionID); stream != nil && stream.workspace == workspace.ID(notice.WorkspaceID) {
		stream.release(notice.IssueSeq, false)
	}
}
