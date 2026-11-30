package reference

import (
	"fmt"
	"net/http"
	"sync"
	"time"
)

type Config struct {
	Listen        string `json:"listen"`
	ControlListen string `json:"control_listen"`

	Credentials []Credential `json:"credentials"`

	MinCLIVersion string `json:"min_cli_version"`

	MaxStreamAgeMs int64 `json:"max_stream_age_ms"`

	StreamStallMs int64 `json:"stream_stall_ms"`

	ClockStart time.Time `json:"clock_start"`
}

type Credential struct {
	InstanceID    string    `json:"instance_id"`
	CredentialID  string    `json:"credential_id"`
	ConnectionKey string    `json:"connection_key"`
	ExpiresAt     time.Time `json:"expires_at"`
	State         string    `json:"state"`
}

type Addresses struct {
	Listen        string `json:"listen"`
	ControlListen string `json:"control_listen"`
}

const (
	DefaultListen = "127.0.0.1:0"

	DefaultMaxStreamAge = 30 * time.Minute

	DefaultStreamStall = 10 * time.Second

	GrantMax = 45 * time.Second

	HeartbeatInterval = 15 * time.Second

	StagingLimit = 64
)

type Server struct {
	mu     sync.Mutex
	clock  *Clock
	config Config
	lastID int

	credentials map[string]*credential
	instances   map[string]*instance
	connections map[string]*connection

	faults         []*fault
	eventsModes    []eventsMode
	earlyDispatch  map[string][]instructionSpec
	held           []*heldAnswer
	throttledReads []*throttledRead
	toolLists      map[toolListKey]*toolList
	drives         map[string]*drive
	budget         uploadBudget

	failures []string

	log     serverLog
	traffic traffic
}

func New(config Config) (*Server, error) {
	if config.MaxStreamAgeMs == 0 {
		config.MaxStreamAgeMs = DefaultMaxStreamAge.Milliseconds()
	}
	if config.StreamStallMs == 0 {
		config.StreamStallMs = DefaultStreamStall.Milliseconds()
	}
	if config.MinCLIVersion != "" && !validVersion(config.MinCLIVersion) {
		return nil, fmt.Errorf("min_cli_version %q is not a semantic version", config.MinCLIVersion)
	}
	start := config.ClockStart
	if start.IsZero() {
		start = time.Now().UTC()
	}
	server := &Server{
		clock:         NewClock(start),
		config:        config,
		credentials:   map[string]*credential{},
		instances:     map[string]*instance{},
		connections:   map[string]*connection{},
		earlyDispatch: map[string][]instructionSpec{},
		toolLists:     map[toolListKey]*toolList{},
		drives:        map[string]*drive{},
		budget:        uploadBudget{perMinute: DefaultUploadBudget, level: DefaultUploadBudget, at: start},
	}
	for _, given := range config.Credentials {
		if err := server.addCredential(given); err != nil {
			return nil, err
		}
	}
	return server, nil
}

func (server *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/client/events", server.events)
	mux.HandleFunc("POST /v1/client/ready", server.ready)
	mux.HandleFunc("POST /v1/client/heartbeat", server.heartbeat)
	mux.HandleFunc("POST /v1/client/session-status", server.sessionStatus)
	mux.HandleFunc("POST /v1/client/tool-status", server.toolStatus)
	mux.HandleFunc("POST /v1/client/credential", server.credential)
	mux.HandleFunc("POST /v1/client/protocol-error", server.protocolError)
	mux.HandleFunc("POST /v1/client/mcp-tools", server.mcpTools)
	mux.HandleFunc("POST /v1/client/disconnect", server.disconnect)
	mux.HandleFunc("POST /v1/client/drive-sync", server.driveSync)
	mux.HandleFunc("GET /v1/client/drives/{drive_id}/files", server.listFiles)
	mux.HandleFunc("GET /v1/client/drives/{drive_id}/changes", server.listChanges)
	mux.HandleFunc("PUT /v1/client/drives/{drive_id}/content/{sha256}", server.uploadContent)
	mux.HandleFunc("POST /v1/client/drives/{drive_id}/commits", server.commit)
	mux.HandleFunc("GET /v1/client/drives/{drive_id}/content/{sha256}", server.downloadContent)
	return server.traffic.recorded(mux)
}

func (server *Server) newID(prefix string) string {
	server.lastID++
	return fmt.Sprintf("%s_%d", prefix, server.lastID)
}
