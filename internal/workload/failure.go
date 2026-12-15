package workload

import (
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

type Cause struct{ text string }

func CauseOf(err error) Cause {
	if err == nil {
		return Cause{}
	}
	text := err.Error()
	var wrapper interface{ RecordedCause() error }
	if errors.As(err, &wrapper) {
		if hidden := wrapper.RecordedCause(); hidden != nil && !strings.Contains(text, hidden.Error()) {
			text += ": " + hidden.Error()
		}
	}
	return Cause{text: shapeCause(text)}
}

func WithoutPaths(err error, paths ...string) error {
	if err == nil {
		return nil
	}
	text := err.Error()
	for _, pathError := range pathErrors(err) {
		text = strings.ReplaceAll(text, pathError.Op+" "+pathError.Path+":", pathError.Op+":")
	}
	for _, path := range paths {
		if path == "" {
			continue
		}
		text = strings.ReplaceAll(text, " "+strconv.Quote(path), "")
		text = strings.ReplaceAll(text, strconv.Quote(path), "")
		text = strings.ReplaceAll(text, " "+path, "")
		text = strings.ReplaceAll(text, path, "")
	}
	if text == err.Error() {
		return err
	}
	return pathlessError{text: text, err: err}
}

func pathErrors(err error) []*fs.PathError {
	var found []*fs.PathError
	for err != nil {
		if pathError, ok := err.(*fs.PathError); ok {
			found = append(found, pathError)
		}
		switch wrapper := err.(type) {
		case interface{ Unwrap() []error }:
			for _, inner := range wrapper.Unwrap() {
				found = append(found, pathErrors(inner)...)
			}
			return found
		case interface{ Unwrap() error }:
			err = wrapper.Unwrap()
		default:
			return found
		}
	}
	return found
}

type pathlessError struct {
	text string
	err  error
}

func (e pathlessError) Error() string { return e.text }
func (e pathlessError) Unwrap() error { return e.err }

var NoCause = Cause{}

func WriteFailure(ctx context.Context, logger *slog.Logger, event, code string, cause Cause, fields ...any) {
	if logger == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	handler, owned := logger.Handler().(*diagnosticHandler)
	if !owned {
		fields = append(fields, slog.String("error.code", code))
		if cause.text != "" {
			fields = append(fields, slog.String("error.message", cause.text))
		}
		logger.Log(ctx, slog.LevelError, event, fields...)
		return
	}
	handler.writeFailure(ctx, event, code, cause, fields)
}

const causeLimitBytes = 1024

var (
	causeURLPattern     = regexp.MustCompile(`[A-Za-z][A-Za-z0-9+.-]*://[^\s"'<>` + "`" + `]+`)
	causeURLHostPattern = regexp.MustCompile(`^(?:\[[0-9A-Fa-f:.]+\]|[A-Za-z0-9._~%-]*)(?::[0-9]*)?$`)
	causeAssignedSecret = regexp.MustCompile(`(?i)\b(authorization|proxy-authorization|x-api-key|api[-_]?key|(?:access|refresh|id|auth|api|session)[-_]?token|client[-_]?secret|password|passwd|secret)\b("? *[:=] *[\["]*)(?:[A-Za-z]+ +)?[^ "',;&\]]+`)
	causeSchemeSecret   = regexp.MustCompile(`(?i)\b(bearer|basic) +[A-Za-z0-9._~+/-]{8,}=*`)
	causePrefixedSecret = regexp.MustCompile(`\b(tetral_[a-z]{2}_|sk-ant-|sk-proj-|sk-|gh[opusr]_|github_pat_|xox[abprs]-|AIza)[A-Za-z0-9_-]{8,}`)
	causeSignedToken    = regexp.MustCompile(`\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}`)
)

func shapeCause(text string) string {
	text = causeURLPattern.ReplaceAllStringFunc(text, shapeCauseURL)
	text = strings.Map(func(r rune) rune {
		if r < 32 || r == 127 {
			return ' '
		}
		return r
	}, text)
	text = causeAssignedSecret.ReplaceAllString(text, "${1}${2}[REDACTED]")
	text = causeSchemeSecret.ReplaceAllString(text, "${1} [REDACTED]")
	text = causePrefixedSecret.ReplaceAllString(text, "${1}[REDACTED]")
	text = causeSignedToken.ReplaceAllString(text, "[REDACTED]")
	if len(text) <= causeLimitBytes {
		return text
	}
	end := causeLimitBytes
	for end > 0 && !utf8.RuneStart(text[end]) {
		end--
	}
	return text[:end] + "[TRUNCATED]"
}

func shapeCauseURL(raw string) string {
	trimmed := strings.TrimRight(raw, ".,;:!?)]}")
	if len(trimmed) < len(raw) && raw[len(trimmed)] == ']' && strings.Count(trimmed, "[") > strings.Count(trimmed, "]") {
		trimmed = raw[:len(trimmed)+1]
	}
	scheme, rest, _ := strings.Cut(trimmed, "://")
	authority, tail := cutBeforeAny(rest, "/?#")
	host := authority[strings.LastIndex(authority, "@")+1:]
	if !causeURLHostPattern.MatchString(host) {
		return scheme + "://[REDACTED]" + raw[len(trimmed):]
	}
	path, _ := cutBeforeAny(tail, "?#")
	return scheme + "://" + host + path + raw[len(trimmed):]
}

func cutBeforeAny(text, chars string) (before, rest string) {
	if i := strings.IndexAny(text, chars); i >= 0 {
		return text[:i], text[i:]
	}
	return text, ""
}

var failRecordRule = func(problem string) {
	go panic("workload: " + problem)
	select {}
}

func recordRuleBroken(event, code, rule string) {
	if !failOnUndeclared {
		return
	}
	problem := "event " + strconv.Quote(event)
	if code != "" {
		problem += ", error code " + strconv.Quote(code)
	}
	failRecordRule(problem + ": " + rule + "; written at " + writingSite())
}

func writingSite() string {
	pcs := make([]uintptr, 32)
	frames := runtime.CallersFrames(pcs[:runtime.Callers(2, pcs)])
	for {
		frame, more := frames.Next()
		library := strings.Contains(frame.File, "/internal/workload/") && !strings.HasSuffix(frame.File, "_test.go") || strings.Contains(frame.File, "/log/slog/")
		if frame.File != "" && !library {
			return frame.File + ":" + strconv.Itoa(frame.Line)
		}
		if !more {
			return "an unknown site"
		}
	}
}

func (h *diagnosticHandler) writeFailure(ctx context.Context, event, code string, cause Cause, args []any) {
	defer func() {
		if recover() != nil {
			h.state.counts.dropped.Add(1)
		}
	}()
	service, _ := h.base["service.name"].(string)
	declared, eventKnown := lookupEvent(service, event)
	fixed, known := declared.Errors[code]
	level := slog.LevelError
	if known {
		_ = level.UnmarshalText([]byte(declared.Level))
	}
	enabled := h.passes(level)
	if !enabled && !failOnUndeclared {
		return
	}
	record := slog.NewRecord(time.Now(), level, event, 0)
	record.Add(args...)
	fields := h.recordFields(ctx, record)
	for _, key := range []string{"error.class", "error.code", "error.message_safe", "error.message"} {
		if _, passed := fields[key]; passed {
			recordRuleBroken(event, code, "the site passes "+key+" as a field; the entry sets it from the code's declaration")
			delete(fields, key)
		}
	}
	switch {
	case !eventKnown && RegisteredDeclarations(service) == nil:
		if !enabled {
			return
		}
		fields["error.code"] = code
		if cause.text != "" {
			fields["error.message"] = cause.text
		}
		h.finishRecord(record, fields, event)
		return
	case !eventKnown:
		recordRuleBroken(event, code, "the event is not declared in the observability.json of service "+service)
		if enabled {
			fields["event.original"] = event
			h.finishRecord(record, fields, "diagnostic.invalid_event")
		}
		return
	case !known:
		recordRuleBroken(event, code, "the event does not declare the code in the observability.json of service "+service)
		if enabled {
			h.writeInvalidEvent(record, fields, event, "undeclared_error_code")
		}
		return
	case fixed.Cause && cause.text == "":
		recordRuleBroken(event, code, "the code is declared with a cause and was written without one")
	case !fixed.Cause && cause.text != "":
		recordRuleBroken(event, code, "the code is declared without a cause and was written with one")
	}
	if !enabled {
		return
	}
	fields["error.class"] = fixed.Class
	fields["error.code"] = code
	fields["error.message_safe"] = fixed.MessageSafe
	if fixed.Cause && cause.text != "" {
		fields["error.message"] = cause.text
	}
	h.finishRecord(record, fields, event)
}
