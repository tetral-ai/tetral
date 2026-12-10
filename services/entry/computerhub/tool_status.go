package computerhub

import (
	"context"
	"encoding/base64"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/tetral-ai/tetral/internal/hubstore"

	"github.com/tetral-ai/tetral/internal/imagestore"
	"github.com/tetral-ai/tetral/internal/protocol"
	"github.com/tetral-ai/tetral/internal/runtimecontrol"
	"github.com/tetral-ai/tetral/internal/workload"
)

const (
	reportDeadlineStep    = 10 * time.Second
	reportProgressTimeout = 10 * time.Second
	reportDeadlineBytes   = 65_536
)

func (h *clientHandler) toolStatus(w http.ResponseWriter, r *http.Request) {
	ctx, id := r.Context(), identityOf(r)
	received := time.Now()
	body, err := readReportBody(w, r, protocol.MediaToolStatusJSONBytes)
	if err != nil {
		writeClientFailure(w, r, err)
		return
	}
	report, err := protocol.DecodeReceivedToolStatus(body)
	if err != nil {
		writeClientFailure(w, r, err)
		return
	}
	fingerprint := fingerprintOf(body)
	address := report.Status.Address()
	answer, replayed, err := h.store().ReplayedToolStatus(ctx, id, address, fingerprint)
	if err != nil {
		writeClientFailure(w, r, err)
		return
	}
	if replayed {
		writeClientAnswer(w, answer)
		return
	}
	var (
		upload   *imagestore.Uploaded
		imageErr error
		staged   []imagestore.Uploaded
	)
	release := func() {
		for _, unused := range staged {
			_ = imagestore.Release(context.WithoutCancel(ctx), h.Database, h.Blobs, id.Workspace, unused)
		}
	}
	if media, ok := report.Image(); ok {
		data, _ := base64.StdEncoding.DecodeString(media.DataBase64)
		if detected := http.DetectContentType(data); detected != media.Mime {
			imageErr = hubstore.Refuse(protocol.ErrorInvalidMessage, "the image content is "+detected+", not "+media.Mime)
		} else {
			uploaded, err := imagestore.Upload(ctx, h.Database, h.Blobs, id.Workspace, media.Mime, data, nil)
			if err != nil {
				writeClientFailure(w, r, err)
				return
			}
			upload, staged = &uploaded, append(staged, uploaded)
		}
	}
	mcpImages, err := h.uploadMCPImages(ctx, id.Workspace, report)
	for _, image := range mcpImages {
		if image != nil {
			staged = append(staged, *image)
		}
	}
	if err != nil {
		release()
		writeClientFailure(w, r, err)
		return
	}
	var (
		stored runtimecontrol.StoredReport
		stores bool
	)
	settleStart := time.Now()
	answer, stored, stores, err = h.store().ReportToolStatus(ctx, id, address, fingerprint, report, imageErr, upload, mcpImages)
	if err != nil || !stores {
		release()
	}
	if err != nil {
		writeClientFailure(w, r, err)
		return
	}
	if stores {
		h.observeToolReport(ctx, id, report, stored, received, settleStart, time.Now())
	}
	writeClientAnswer(w, answer)
}

func readReportBody(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, error) {
	tooLarge := hubstore.Refuse(protocol.ErrorRequestTooLarge, "the request body exceeds its limit of "+strconv.FormatInt(limit, 10)+" bytes")
	if r.ContentLength > limit {
		return nil, tooLarge
	}
	length := r.ContentLength
	if length < 0 {
		length = limit
	}
	steps := max(1, (length+reportDeadlineBytes-1)/reportDeadlineBytes)
	reader := &progressReader{body: io.LimitReader(r.Body, limit+1), controller: http.NewResponseController(w),
		deadline: time.Now().Add(time.Duration(steps) * reportDeadlineStep)}
	body, err := io.ReadAll(reader)
	if err := reader.controller.SetReadDeadline(time.Time{}); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return nil, err
	}
	if err != nil {
		return nil, hubstore.Refuse(protocol.ErrorInvalidMessage, "the request body could not be read")
	}
	if int64(len(body)) > limit {
		return nil, tooLarge
	}
	return body, nil
}

type progressReader struct {
	body       io.Reader
	controller *http.ResponseController
	deadline   time.Time
}

func (p *progressReader) Read(b []byte) (int, error) {
	next := time.Now().Add(reportProgressTimeout)
	if p.deadline.Before(next) {
		next = p.deadline
	}
	if err := p.controller.SetReadDeadline(next); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return 0, err
	}
	return p.body.Read(b)
}

func (h *clientHandler) observeToolReport(ctx context.Context, id hubstore.ClientIdentity, report protocol.ReceivedToolStatus, stored runtimecontrol.StoredReport,
	received, settleStart, settleEnd time.Time) {
	address := report.Status.Address()
	execution, _ := report.Status.(protocol.ExecutionReport)
	if stored.LogRejection {
		workload.WriteFailure(ctx, h.logger, "tool.report_rejected", execution.Error.Value.Code, workload.NoCause,
			slog.String("instance.id", id.InstanceID),
			slog.String("connection.id", address.ConnectionID),
			slog.String("session.id", address.SessionID),
			slog.String("task.id", address.TaskID))
	}
	runtimecontrol.RecordToolSpans(ctx, stored.Dispatch, report.Helper(), execution.Phase, stored.Settled, received, settleStart, settleEnd)
}
