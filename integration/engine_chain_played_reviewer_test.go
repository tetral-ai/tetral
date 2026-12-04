package integration

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"sync"
	"testing"
	"time"
)

const playedReviewerRuntimeEnvironment = "TETRAL_TEST_PLAYED_REVIEWER_RUNTIME"

type heldReview struct {
	Review   int    `json:"review"`
	Thread   string `json:"thread"`
	Call     string `json:"call"`
	Tool     string `json:"tool"`
	Input    string `json:"input"`
	Computer string `json:"computer"`
	Ended    bool   `json:"ended"`
	History  []struct {
		Role  string `json:"role"`
		Parts []struct {
			Text      *string `json:"text"`
			Reasoning *string `json:"reasoning"`
			Call      string  `json:"call"`
			Tool      string  `json:"tool"`
			Input     string  `json:"input"`
			Result    string  `json:"result"`
			Output    string  `json:"output"`
			IsError   bool    `json:"is_error"`
		} `json:"parts"`
	} `json:"history"`
}

func (h heldReview) saw() []string {
	lines := []string{}
	called := map[string]string{}
	for _, entry := range h.History {
		for _, part := range entry.Parts {
			switch {
			case part.Text != nil:
				lines = append(lines, entry.Role+": "+*part.Text)
			case part.Reasoning != nil:
				lines = append(lines, entry.Role+": thought "+*part.Reasoning)
			case part.Result != "":
				failed := ""
				if part.IsError {
					failed = " failed"
				}
				lines = append(lines, fmt.Sprintf("%s: result of %s%s %s", entry.Role, called[part.Result], failed, quoted(part.Output)))
			default:
				called[part.Call] = part.Tool
				lines = append(lines, fmt.Sprintf("%s: calls %s %s", entry.Role, part.Tool, part.Input))
			}
		}
	}
	return timeless(lines)
}

type playedReviewer struct {
	t       *testing.T
	address string
	mu      sync.Mutex
	told    []heldReview
	read    int
	runtime net.Conn
	changed chan struct{}
}

func playReviewer(t *testing.T) *playedReviewer {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	r := &playedReviewer{t: t, address: listener.Addr().String(), changed: make(chan struct{}, 1)}
	t.Cleanup(func() {
		_ = listener.Close()
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.runtime != nil {
			_ = r.runtime.Close()
		}
	})
	go func() {
		for {
			runtime, err := listener.Accept()
			if err != nil {
				return
			}
			r.mu.Lock()
			r.runtime = runtime
			r.mu.Unlock()
			go func() {
				lines := bufio.NewScanner(runtime)
				lines.Buffer(make([]byte, 0, 1<<16), 1<<24)
				for lines.Scan() {
					var told heldReview
					if err := json.Unmarshal(lines.Bytes(), &told); err != nil {
						continue
					}
					r.mu.Lock()
					r.told = append(r.told, told)
					r.mu.Unlock()
					select {
					case r.changed <- struct{}{}:
					default:
					}
				}
			}()
		}
	}()
	return r
}

func (r *playedReviewer) next() (heldReview, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for r.read < len(r.told) {
		told := r.told[r.read]
		r.read++
		if !told.Ended {
			return told, true
		}
	}
	return heldReview{}, false
}

func (r *playedReviewer) waits() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, told := range r.told[r.read:] {
		if !told.Ended {
			return true
		}
	}
	return false
}

func (r *playedReviewer) isAsked(limit time.Duration) heldReview {
	r.t.Helper()
	deadline := time.After(limit)
	for {
		if asked, found := r.next(); found {
			return asked
		}
		select {
		case <-r.changed:
		case <-deadline:
			r.t.Fatalf("the reviewer was asked for no review within %s", limit)
		}
	}
}

func (r *playedReviewer) isAskedNothing() {
	r.t.Helper()
	if asked, found := r.next(); found {
		r.t.Fatalf("the reviewer is asked about the call %s of %s; want no review asked now", asked.Input, asked.Tool)
	}
}

func (r *playedReviewer) hasEnded(review heldReview) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, told := range r.told {
		if told.Ended && told.Review == review.Review {
			return true
		}
	}
	return false
}

func (r *playedReviewer) answers(review heldReview, verdict map[string]any) {
	r.t.Helper()
	verdict["review"] = review.Review
	line, err := json.Marshal(verdict)
	if err != nil {
		r.t.Fatal(err)
	}
	r.mu.Lock()
	runtime := r.runtime
	r.mu.Unlock()
	if _, err := runtime.Write(append(line, '\n')); err != nil {
		r.t.Fatalf("answer the review of %s: %v", review.Input, err)
	}
}

func (r *playedReviewer) allows(review heldReview) {
	r.t.Helper()
	r.answers(review, map[string]any{"verdict": "allow"})
}

func (r *playedReviewer) denies(review heldReview, reasonCode, message string) {
	r.t.Helper()
	r.answers(review, map[string]any{"verdict": "deny", "reason_code": reasonCode, "message": message})
}

func newReviewedConversation(t *testing.T, settings ...string) (*conversation, *playedReviewer) {
	t.Helper()
	program := os.Getenv(playedReviewerRuntimeEnvironment)
	if program == "" {
		if os.Getenv("TETRAL_TEST_EVIDENCE_DIR") != "" || os.Getenv("CI") != "" {
			t.Fatal("the test runner gave no Runtime whose reviewer the test plays in " + playedReviewerRuntimeEnvironment)
		}
		t.Skip("requires the Runtime whose reviewer the test plays in " + playedReviewerRuntimeEnvironment)
	}
	reviewer := playReviewer(t)
	return newConversationWithTheRuntime(t, program, append([]string{"TETRAL_TEST_REVIEWER_ADDR=" + reviewer.address}, settings...)...), reviewer
}
