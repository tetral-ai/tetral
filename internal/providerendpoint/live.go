package providerendpoint

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
)

// Live holds the endpoints a process serves. Reload reads the file again and
// keeps the endpoints it holds when the file is refused.
type Live struct {
	path    string
	current atomic.Pointer[Endpoints]
	mu      sync.Mutex
	status  Status
}

// Status is what a process answers at /endpoints: the SHA-256 of the bytes it
// serves, how many reloads it has taken, and the refusal of the last one if
// it was refused.
type Status struct {
	PID     int    `json:"pid"`
	On      bool   `json:"on"`
	SHA256  string `json:"sha256"`
	Reloads int    `json:"reloads"`
	Refused string `json:"refused"`
}

func Open(path string) (*Live, error) {
	endpoints, sum, err := Read(path)
	if err != nil {
		return nil, err
	}
	l := &Live{path: path, status: Status{PID: os.Getpid(), On: path != "", SHA256: sum}}
	l.current.Store(&endpoints)
	return l, nil
}

func (l *Live) Endpoints() Endpoints {
	if l == nil {
		return Endpoints{}
	}
	return *l.current.Load()
}

func (l *Live) Reload() (Status, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	var err error
	if l.path != "" {
		var endpoints Endpoints
		var sum string
		if endpoints, sum, err = Read(l.path); err == nil {
			l.current.Store(&endpoints)
			l.status.SHA256, l.status.Refused = sum, ""
		} else {
			l.status.Refused = err.Error()
		}
	}
	l.status.Reloads++
	return l.status, err
}

func (l *Live) Status() Status {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.status
}

func (l *Live) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(l.Status())
}

func digest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
