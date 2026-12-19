package launcher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/tetral-ai/tetral/internal/providerendpoint"
)

// The processes that read the provider endpoints file, in the order of their
// lines.
var endpointReaders = []string{"entry", "gateway"}

type endpointReader struct {
	name   string
	url    string
	before providerendpoint.Status
	after  providerendpoint.Status
	answer bool
}

// ReloadEndpoints has the entry and the Gateway take the provider endpoints
// file again. It reads and checks the file first and signals no process unless
// both answer as processes of this home that serve endpoints. It succeeds only
// when both serve the bytes it read; with check it signals nothing and says
// whether they do.
func ReloadEndpoints(ctx context.Context, home Home, binDir, path string, wait time.Duration, check bool, out io.Writer) error {
	_, programs, _, err := home.planned(binDir)
	if err != nil {
		return err
	}
	if path == "" {
		return errors.New(providerendpoint.Setting + " is not set: run reload-endpoints with the environment the processes have; nothing was signalled")
	}
	_, expected, fileErr := providerendpoint.Read(path)
	if fileErr != nil && !check {
		return fmt.Errorf("%w; nothing was signalled", fileErr)
	}
	client := &http.Client{Timeout: wait}
	readers := make([]*endpointReader, 0, len(endpointReaders))
	for _, name := range endpointReaders {
		for _, prog := range programs {
			if prog.name == name {
				readers = append(readers, &endpointReader{name: name, url: strings.TrimSuffix(prog.ready, "/ready") + "/endpoints"})
			}
		}
	}
	for _, r := range readers {
		status, code, err := endpointStatus(ctx, client, r.url)
		switch {
		case err != nil:
			return fmt.Errorf("%s does not answer within %s; nothing was signalled", r.name, wait)
		case code == http.StatusNotFound:
			return fmt.Errorf("%s does not reload provider endpoints: restart it on this release; nothing was signalled", r.name)
		case code != http.StatusOK:
			return fmt.Errorf("%s answers its endpoints with HTTP %d; nothing was signalled", r.name, code)
		case !status.On:
			return fmt.Errorf("%s was started without %s; restart it to turn endpoints on; nothing was signalled", r.name, providerendpoint.Setting)
		case !home.heldBy(r.name, status.PID):
			return fmt.Errorf("the process that answers for %s is not the one of %s; nothing was signalled", r.name, home.Dir)
		}
		r.before, r.after, r.answer = status, status, true
	}
	if !check {
		for _, r := range readers {
			if !r.answer {
				continue
			}
			if err := syscall.Kill(r.before.PID, syscall.SIGHUP); err != nil {
				r.answer = false
			}
		}
		deadline := time.Now().Add(wait)
		for _, r := range readers {
			for r.answer {
				status, code, err := endpointStatus(ctx, client, r.url)
				if err == nil && code == http.StatusOK && status.PID == r.before.PID && status.Reloads > r.before.Reloads {
					r.after = status
					break
				}
				if !time.Now().Before(deadline) || ctx.Err() != nil {
					r.answer = false
					break
				}
				time.Sleep(readyPoll)
			}
		}
	}
	return endpointOutcome(out, readers, expected, fileErr, wait)
}

func endpointOutcome(out io.Writer, readers []*endpointReader, expected string, fileErr error, wait time.Duration) error {
	short := func(sum string) string { return sum[:min(len(sum), 12)] }
	active := fileErr == nil
	for _, r := range readers {
		if !r.answer {
			_, _ = fmt.Fprintf(out, "%s (process %d) did not answer within %s of the signal: it last served endpoints %s; what it serves now is unknown\n", r.name, r.before.PID, wait, short(r.before.SHA256))
			active = false
			continue
		}
		line := fmt.Sprintf("%s (process %d): endpoints %s after %d reloads", r.name, r.after.PID, short(r.after.SHA256), r.after.Reloads)
		if r.after.Refused != "" {
			line += "; the last reload was refused: " + r.after.Refused
		}
		_, _ = fmt.Fprintln(out, line)
		if r.after.SHA256 != expected || r.after.Refused != "" {
			active = false
		}
	}
	if active {
		_, _ = fmt.Fprintf(out, "provider endpoints %s active in entry and gateway\n", short(expected))
		return nil
	}
	if fileErr != nil {
		return fmt.Errorf("the file is refused: %w", fileErr)
	}
	for _, r := range readers {
		served := r.after.SHA256
		if served == expected {
			continue
		}
		switch {
		case r.name == "gateway" && r.answer:
			_, _ = fmt.Fprintf(out, "the gateway still sends keys under endpoints %s: a rule the file no longer holds may still be used\n", short(served))
		case r.name == "gateway":
			_, _ = fmt.Fprintf(out, "the gateway may still send keys under endpoints %s: a rule the file no longer holds may still be used\n", short(served))
		case r.answer:
			_, _ = fmt.Fprintf(out, "the entry still binds keys and admits Sessions under endpoints %s\n", short(served))
		default:
			_, _ = fmt.Fprintf(out, "the entry may still bind keys and admit Sessions under endpoints %s\n", short(served))
		}
	}
	return fmt.Errorf("provider endpoints %s are not active in both processes: fix the cause and run reload-endpoints again", short(expected))
}

func endpointStatus(ctx context.Context, client *http.Client, url string) (providerendpoint.Status, int, error) {
	var status providerendpoint.Status
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return status, 0, err
	}
	answer, err := client.Do(request)
	if err != nil {
		return status, 0, err
	}
	defer func() { _ = answer.Body.Close() }()
	if answer.StatusCode != http.StatusOK {
		return status, answer.StatusCode, nil
	}
	return status, answer.StatusCode, json.NewDecoder(io.LimitReader(answer.Body, 1<<16)).Decode(&status)
}

// heldBy says whether pid holds the lock file of the home's process name,
// which start and exec both leave open in the process, so that a signal never
// goes to a process that only answers at its address.
func (h Home) heldBy(name string, pid int) bool {
	if pid <= 1 {
		return false
	}
	lock, err := os.Stat(filepath.Join(h.runDir(), name+".lock"))
	if err != nil {
		return false
	}
	if _, err := os.Stat("/proc/self/fd"); err != nil {
		live, ok := h.livePID(name)
		return ok && live == pid
	}
	descriptors := filepath.Join("/proc", strconv.Itoa(pid), "fd")
	entries, err := os.ReadDir(descriptors)
	if err != nil {
		return false
	}
	for _, entry := range entries {
		if held, err := os.Stat(filepath.Join(descriptors, entry.Name())); err == nil && os.SameFile(held, lock) {
			return true
		}
	}
	return false
}
