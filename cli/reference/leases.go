package reference

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/tetral-ai/tetral/cli/reference/wire"
)

type credential struct {
	Credential
	fetched           bool
	renewalConnection string
	renewalSent       int
	replaces          *credential
	reuses            int
}

type instance struct {
	id   string
	live *connection
}

type connection struct {
	id         string
	instance   *instance
	credential *credential
	leaseUntil time.Time
	ended      bool
	stream     *stream
	streams    int

	readyMessageID string
	readyAccepted  bool
	readyRefused   bool
	mountsDrives   bool

	heartbeatSeq         int64
	acceptedHeartbeatSeq int64

	ledger            map[string]*ledgerEntry
	issued            map[string]*issuedInstruction
	order             []string
	queue             []*issuedInstruction
	bindings          map[string]*binding
	sessionIssued     int
	firstReportStored bool
}

func (server *Server) addCredential(given Credential) error {
	switch given.State {
	case "active", "pending", "revoked", "expired":
	default:
		return fmt.Errorf("credential %q: state %q is not active, pending, revoked or expired", given.CredentialID, given.State)
	}
	if given.InstanceID == "" || given.CredentialID == "" {
		return fmt.Errorf("a credential needs instance_id and credential_id")
	}
	if given.State != "pending" && given.ConnectionKey == "" {
		return fmt.Errorf("credential %q: connection_key is required", given.CredentialID)
	}
	if _, exists := server.credentials[given.CredentialID]; exists {
		return fmt.Errorf("credential %q exists", given.CredentialID)
	}
	server.credentials[given.CredentialID] = &credential{Credential: given}
	if server.instances[given.InstanceID] == nil {
		server.instances[given.InstanceID] = &instance{id: given.InstanceID}
	}
	return nil
}

type refusal struct {
	code            string
	message         string
	retry           time.Duration
	status          int
	missing         []wire.Sha256
	retryAfter      int64
	outsideContract bool
}

func (r *refusal) Error() string { return r.code + ": " + r.message }

func refuse(code, message string) *refusal { return &refusal{code: code, message: message} }

func (server *Server) authenticate(key, instanceID, credentialID string, events bool) (*credential, *refusal) {
	var found *credential
	for _, candidate := range server.credentials {
		if candidate.ConnectionKey != "" && candidate.ConnectionKey == key {
			found = candidate
			break
		}
	}
	invalid := refuse("credential_invalid", "the key does not authenticate the instance and credential")
	if found == nil || (found.State == "pending" && !found.fetched) {
		return nil, invalid
	}
	if credentialID != "" && (found.CredentialID != credentialID || found.InstanceID != instanceID) {
		return nil, invalid
	}
	switch {
	case found.State == "revoked":
		found.reuses++
		return nil, refuse("credential_revoked", "the credential has been revoked")
	case found.State == "expired" || !server.clock.Now().Before(found.ExpiresAt):
		return nil, refuse("credential_expired", "the credential has expired")
	case found.State == "pending" && !events:
		return nil, invalid
	}
	return found, nil
}

func (server *Server) credentialOfKey(key string) string {
	for _, candidate := range server.credentials {
		if candidate.ConnectionKey != "" && candidate.ConnectionKey == key {
			return candidate.CredentialID
		}
	}
	return ""
}

func (server *Server) live(instanceID string) *connection {
	instance := server.instances[instanceID]
	if instance == nil || instance.live == nil || instance.live.ended {
		return nil
	}
	if !server.clock.Now().Before(instance.live.leaseUntil) {
		server.endConnection(instance.live)
		return nil
	}
	return instance.live
}

func (server *Server) endConnection(conn *connection) {
	if conn.ended {
		return
	}
	conn.ended = true
	if conn.stream != nil {
		conn.stream.close()
		conn.stream = nil
	}
	if conn.instance.live == conn {
		conn.instance.live = nil
	}
}

func (server *Server) grant(conn *connection) (time.Duration, *refusal) {
	remaining := conn.credential.ExpiresAt.Sub(server.clock.Now())
	if remaining <= 0 {
		return 0, refuse("credential_expired", "no lease grant remains before the credential expires")
	}
	return min(remaining, GrantMax), nil
}

func (server *Server) connect(cred *credential, previous string, resume bool) (*connection, bool, *refusal) {
	now := server.clock.Now()
	active := server.live(cred.InstanceID)
	switch {
	case active == nil:
		conn := &connection{
			id:         server.newID("conn"),
			instance:   server.instances[cred.InstanceID],
			credential: cred,
			ledger:     map[string]*ledgerEntry{},
			issued:     map[string]*issuedInstruction{},
			bindings:   map[string]*binding{},
		}
		conn.leaseUntil = now.Add(min(GrantMax, cred.ExpiresAt.Sub(now)))
		conn.instance.live = conn
		server.connections[conn.id] = conn
		server.commitRenewal(conn, cred)
		return conn, false, nil
	case previous == active.id && resume:
		server.commitRenewal(active, cred)
		return active, true, nil
	case previous == active.id:
		return nil, false, &refusal{
			code: "previous_connection_active", message: "the previous connection's lease is live",
			retry: active.leaseUntil.Sub(now),
		}
	default:
		return nil, false, refuse("connection_conflict", "another connection of the instance is live")
	}
}

func validVersion(text string) bool {
	_, ok := parseVersion(text)
	return ok
}

type version struct {
	core [3]int64
	pre  []string
}

func parseVersion(text string) (version, bool) {
	text, _, _ = strings.Cut(text, "+")
	core, pre, hasPre := strings.Cut(text, "-")
	parts := strings.Split(core, ".")
	var parsed version
	if len(parts) != 3 {
		return parsed, false
	}
	for index, part := range parts {
		number, err := strconv.ParseInt(part, 10, 64)
		if err != nil || number < 0 {
			return parsed, false
		}
		parsed.core[index] = number
	}
	if hasPre {
		parsed.pre = strings.Split(pre, ".")
	}
	return parsed, true
}

func older(a, b string) bool {
	left, _ := parseVersion(a)
	right, _ := parseVersion(b)
	for index := range left.core {
		if left.core[index] != right.core[index] {
			return left.core[index] < right.core[index]
		}
	}
	switch {
	case len(left.pre) == 0:
		return false
	case len(right.pre) == 0:
		return true
	}
	for index := 0; index < len(left.pre) && index < len(right.pre); index++ {
		x, y := left.pre[index], right.pre[index]
		if x == y {
			continue
		}
		xNumber, xErr := strconv.ParseInt(x, 10, 64)
		yNumber, yErr := strconv.ParseInt(y, 10, 64)
		switch {
		case xErr == nil && yErr == nil:
			return xNumber < yNumber
		case xErr == nil:
			return true
		case yErr == nil:
			return false
		}
		return x < y
	}
	return len(left.pre) < len(right.pre)
}
