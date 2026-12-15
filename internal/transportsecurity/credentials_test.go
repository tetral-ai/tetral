package transportsecurity_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/integration/transporttest"
	"github.com/tetral-ai/tetral/internal/transportsecurity"
	"github.com/tetral-ai/tetral/internal/workload"
	"github.com/tetral-ai/tetral/internal/workload/workloadtest"
)

func nativeOwner(t *testing.T, root *transporttest.Authority, leaf transporttest.Leaf) (*transportsecurity.Owner, string) {
	t.Helper()
	dir := t.TempDir()
	if err := transporttest.Project(dir, "initial", map[string][]byte{"ca.crt": root.PEM, "tls.crt": leaf.Certificate, "tls.key": leaf.Key}); err != nil {
		t.Fatal(err)
	}
	owner, err := transportsecurity.Open(t.Context(), transportsecurity.Config{CAPath: filepath.Join(dir, "ca.crt"), CertPath: filepath.Join(dir, "tls.crt"), KeyPath: filepath.Join(dir, "tls.key")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := owner.Close(); err != nil {
			t.Error(err)
		}
	})
	return owner, dir
}
func requiringServer(t *testing.T, clientCAs []*transporttest.Authority, leaf transporttest.Leaf) string {
	t.Helper()
	pair, err := tls.X509KeyPair(leaf.Certificate, leaf.Key)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	for _, authority := range clientCAs {
		pool.AddCert(authority.Certificate)
	}
	config := &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{pair}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: pool}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	t.Cleanup(func() { _ = listener.Close(); <-done })
	go func() {
		defer close(done)
		for {
			raw, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer func() { _ = raw.Close() }()
				_ = raw.SetDeadline(time.Now().Add(2 * time.Second))
				connection := tls.Server(raw, config)
				if err := connection.Handshake(); err != nil {
					return
				}
				presented := sha256.Sum256(connection.ConnectionState().PeerCertificates[0].Raw)
				_, _ = connection.Write(presented[:])
			}()
		}
	}()
	return listener.Addr().String()
}

func presentedLeaf(ctx context.Context, address string, owner *transportsecurity.Owner) ([32]byte, error) {
	cfg, err := owner.ClientTLSConfig("receiver.transport.test")
	if err != nil {
		return [32]byte{}, err
	}
	dialer := &tls.Dialer{Config: cfg}
	connection, err := dialer.DialContext(ctx, "tcp", address)
	if err != nil {
		return [32]byte{}, err
	}
	defer func() { _ = connection.Close() }()
	_ = connection.SetDeadline(time.Now().Add(2 * time.Second))
	presented, err := io.ReadAll(connection)
	if err != nil {
		return [32]byte{}, err
	}
	if len(presented) != sha256.Size {
		return [32]byte{}, errors.New("the server refused the presented leaf")
	}
	return [32]byte(presented), nil
}

func TestCredentialGenerationAtomicActivationAndProjectedReload(t *testing.T) {
	root := transporttest.Must(transporttest.NewAuthority("loader"))
	serverLeaf := transporttest.Must(root.ValidLeaf("receiver.transport.test"))
	callerLeaf := transporttest.Must(root.ValidLeaf("caller.transport.test"))
	caller, dir := nativeOwner(t, root, callerLeaf)
	address := requiringServer(t, []*transporttest.Authority{root}, serverLeaf)
	before, err := presentedLeaf(t.Context(), address, caller)
	if err != nil {
		t.Fatal(err)
	}
	if before != sha256.Sum256(callerLeaf.Parsed.Raw) {
		t.Fatal("the client presented another leaf than its generation's")
	}
	next := transporttest.Must(root.ValidLeaf("caller.transport.test"))
	if err := transporttest.Project(dir, "replacement", map[string][]byte{"ca.crt": root.PEM, "tls.crt": next.Certificate, "tls.key": next.Key}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := transporttest.Await(ctx, func() bool {
		presented, err := presentedLeaf(ctx, address, caller)
		return err == nil && presented == sha256.Sum256(next.Parsed.Raw)
	}); err != nil {
		t.Fatal("projected generation was not activated within observation bound")
	}
	if err := transporttest.Project(dir, "mismatched", map[string][]byte{"ca.crt": root.PEM, "tls.crt": next.Certificate, "tls.key": callerLeaf.Key}); err != nil {
		t.Fatal(err)
	}
	if err := caller.Reload(); err == nil {
		t.Fatal("mismatched generation activated")
	}
	if presented, err := presentedLeaf(t.Context(), address, caller); err != nil || presented != sha256.Sum256(next.Parsed.Raw) {
		t.Fatal("malformed update replaced the valid last-known generation")
	}
}

func trustBundle(roots ...*transporttest.Authority) []byte {
	var bundle []byte
	for _, root := range roots {
		bundle = append(bundle, root.PEM...)
	}
	return bundle
}

func projectedOwner(t *testing.T, trust []byte, leaf transporttest.Leaf) (*transportsecurity.Owner, string, error) {
	t.Helper()
	dir := t.TempDir()
	transporttest.Must(0, transporttest.Project(dir, "initial", map[string][]byte{"ca.crt": trust, "tls.crt": leaf.Certificate, "tls.key": leaf.Key}))
	owner, err := transportsecurity.Open(t.Context(), transportsecurity.Config{CAPath: filepath.Join(dir, "ca.crt"), CertPath: filepath.Join(dir, "tls.crt"), KeyPath: filepath.Join(dir, "tls.key")})
	if err == nil {
		t.Cleanup(func() { _ = owner.Close() })
	}
	return owner, dir, err
}

func TestCredentialLoadFailureCarriesTheUnderlyingError(t *testing.T) {
	authority := transporttest.Must(transporttest.NewAuthority("current"))
	other := transporttest.Must(transporttest.NewAuthority("other"))
	leaf := transporttest.Must(authority.ValidLeaf("receiver.transport.test"))
	foreign := transporttest.Must(other.ValidLeaf("receiver.transport.test"))
	missing := filepath.Join(t.TempDir(), "ca.crt")
	if _, err := transportsecurity.Open(t.Context(), transportsecurity.Config{CAPath: missing}); !errors.Is(err, fs.ErrNotExist) || strings.Contains(err.Error(), missing) {
		t.Fatalf("missing trust bundle = %v; want the file system's error without the mounted path", err)
	}
	unreadable := t.TempDir()
	if _, err := transportsecurity.Open(t.Context(), transportsecurity.Config{CAPath: unreadable}); err == nil || !strings.Contains(err.Error(), "is a directory") || strings.Contains(err.Error(), unreadable) {
		t.Fatalf("unreadable trust bundle = %v; want the file system's error without the mounted path", err)
	}
	mismatched := transporttest.Leaf{Certificate: leaf.Certificate, Key: foreign.Key}
	if _, _, err := projectedOwner(t, authority.PEM, mismatched); err == nil || !strings.Contains(err.Error(), "private key does not match public key") {
		t.Fatalf("mismatched key = %v; want the key pair's error", err)
	}
	if _, _, err := projectedOwner(t, authority.PEM, foreign); err == nil || !strings.Contains(err.Error(), "x509: certificate signed by unknown authority") {
		t.Fatalf("leaf of another authority = %v; want the verification's error", err)
	}
}

func TestCredentialTrustBundleAnchorValidity(t *testing.T) {
	now := time.Now()
	expired := transporttest.Must(transporttest.NewAuthorityWithValidity("expired", now.Add(-2*time.Hour), now.Add(-time.Hour)))
	current := transporttest.Must(transporttest.NewAuthority("current"))
	future := transporttest.Must(transporttest.NewAuthorityWithValidity("future", now.Add(time.Hour), now.Add(2*time.Hour)))
	serverLeaf := transporttest.Must(current.ValidLeaf("receiver.transport.test"))
	callerLeaf := transporttest.Must(current.ValidLeaf("caller.transport.test"))

	t.Run("ExpiredAnchorIgnored", func(t *testing.T) {
		caller, _, err := projectedOwner(t, trustBundle(expired, current), callerLeaf)
		if err != nil {
			t.Fatal("expired anchor disabled a bundle with a current CA:", err)
		}
		if _, err := presentedLeaf(t.Context(), requiringServer(t, []*transporttest.Authority{current}, serverLeaf), caller); err != nil {
			t.Fatal("handshake under the current anchor failed:", err)
		}
	})
	t.Run("OnlyExpiredAnchors", func(t *testing.T) {
		expiredLeaf := transporttest.Must(expired.Issue("receiver.transport.test", now.Add(-2*time.Hour), now.Add(-time.Hour-time.Minute)))
		if _, _, err := projectedOwner(t, expired.PEM, expiredLeaf); err == nil {
			t.Fatal("bundle without a currently valid CA was accepted")
		}
	})
	t.Run("NotYetValidAnchorKeepsLastKnownGood", func(t *testing.T) {
		if _, _, err := projectedOwner(t, trustBundle(current, future), serverLeaf); err == nil {
			t.Fatal("not-yet-valid anchor was accepted")
		}
		owner, dir, err := projectedOwner(t, current.PEM, serverLeaf)
		if err != nil {
			t.Fatal(err)
		}
		transporttest.Must(0, transporttest.Project(dir, "future", map[string][]byte{"ca.crt": trustBundle(current, future), "tls.crt": serverLeaf.Certificate, "tls.key": serverLeaf.Key}))
		if err := owner.Reload(); err == nil {
			t.Fatal("not-yet-valid anchor activated")
		}
		if _, err := owner.ClientTLSConfig("receiver.transport.test"); err != nil {
			t.Fatal("valid last-known generation was not retained:", err)
		}
	})
	t.Run("OverlapSurvivesOldAnchorExpiry", func(t *testing.T) {

		r1 := transporttest.Must(transporttest.NewAuthorityWithValidity("expiring", time.Now().Add(-30*time.Second), time.Now().Add(2*time.Second)))
		r2 := transporttest.Must(transporttest.NewAuthority("replacement"))
		overlap := trustBundle(r1, r2)
		serverLeaf := transporttest.Must(r2.ValidLeaf("receiver.transport.test"))
		caller, _, err := projectedOwner(t, overlap, transporttest.Must(r2.ValidLeaf("caller.transport.test")))
		if err != nil {
			t.Fatal(err)
		}
		retiring, _, err := projectedOwner(t, overlap, transporttest.Must(r1.ValidLeaf("caller.transport.test")))
		if err != nil {
			t.Fatal(err)
		}
		address := requiringServer(t, []*transporttest.Authority{r1, r2}, serverLeaf)
		if _, err := presentedLeaf(t.Context(), address, caller); err != nil {
			t.Fatal("overlap handshake failed before R1 expiry:", err)
		}
		ctx, cancel := context.WithDeadline(t.Context(), r1.Certificate.NotAfter.Add(100*time.Millisecond))
		defer cancel()
		<-ctx.Done()
		if _, err := caller.ClientTLSConfig("receiver.transport.test"); err != nil {
			t.Fatal("expired old anchor disabled the R2 generation:", err)
		}
		if _, err := presentedLeaf(t.Context(), address, caller); err != nil {
			t.Fatal("R2 handshake failed after R1 expiry:", err)
		}
		if _, err := retiring.ClientTLSConfig("receiver.transport.test"); err == nil {
			t.Fatal("leaf chained only to an expired anchor admitted a new handshake")
		}
	})
}

func TestCredentialLastKnownGoodExpiryFailsNewHandshake(t *testing.T) {
	root := transporttest.Must(transporttest.NewAuthority("expiry"))
	leaf := transporttest.Must(root.Issue("receiver.transport.test", time.Now().Add(-30*time.Second), time.Now().Add(2*time.Second)))
	owner, dir := nativeOwner(t, root, leaf)
	if err := transporttest.Project(dir, "malformed", map[string][]byte{"ca.crt": root.PEM, "tls.crt": []byte("invalid"), "tls.key": leaf.Key}); err != nil {
		t.Fatal(err)
	}
	if err := owner.Reload(); err == nil {
		t.Fatal("malformed update did not fail")
	}
	if _, err := owner.ClientTLSConfig("receiver.transport.test"); err != nil {
		t.Fatal("valid last-known generation was not retained")
	}
	ctx, cancel := context.WithDeadline(t.Context(), leaf.Parsed.NotAfter.Add(100*time.Millisecond))
	defer cancel()
	<-ctx.Done()
	if _, err := owner.ClientTLSConfig("receiver.transport.test"); err == nil {
		t.Fatal("expired retained client leaf admitted a new handshake")
	}
}

func TestCredentialWatcherCloseJoinsAndBlocksNewConnections(t *testing.T) {
	root := transporttest.Must(transporttest.NewAuthority("close"))
	leaf := transporttest.Must(root.ValidLeaf("receiver.transport.test"))
	owner, _ := nativeOwner(t, root, leaf)
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := owner.ClientTLSConfig("receiver.transport.test"); err == nil {
		t.Fatal("closed credential owner admitted a connection")
	}
}

type failingReloadHandler struct {
	panicSink bool
	silent    bool
}

func (h failingReloadHandler) Enabled(context.Context, slog.Level) bool { return !h.silent }
func (h failingReloadHandler) Handle(context.Context, slog.Record) error {
	if h.panicSink {
		panic("fixture secret-shaped sink failure")
	}
	return errors.New("fixture sink failure")
}
func (h failingReloadHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h failingReloadHandler) WithGroup(string) slog.Handler      { return h }

func TestCredentialReloadDiagnosticsAreBoundedAndIndependent(t *testing.T) {
	root := transporttest.Must(transporttest.NewAuthority("diagnostics"))
	leaf := transporttest.Must(root.ValidLeaf("receiver.transport.test"))
	for _, mode := range []string{"json", "silent", "error", "panic"} {
		t.Run(mode, func(t *testing.T) {
			var records bytes.Buffer
			var handler slog.Handler = slog.NewJSONHandler(&records, nil)
			if mode != "json" {
				handler = failingReloadHandler{panicSink: mode == "panic", silent: mode == "silent"}
			}
			defer workload.InstallTelemetry(workload.NewTelemetry(workload.TelemetryOptions{Service: "test", Logger: slog.New(handler)}))()
			dir := t.TempDir()
			transporttest.Must(0, transporttest.Project(dir, "valid", map[string][]byte{"ca.crt": root.PEM, "tls.crt": leaf.Certificate, "tls.key": leaf.Key}))
			owner := transporttest.Must(transportsecurity.Open(t.Context(), transportsecurity.Config{CAPath: filepath.Join(dir, "ca.crt"), CertPath: filepath.Join(dir, "tls.crt"), KeyPath: filepath.Join(dir, "tls.key"), Purpose: "runtime-direct"}))
			defer func() { _ = owner.Close() }()
			transporttest.Must(0, transporttest.Project(dir, "malformed", map[string][]byte{"ca.crt": []byte("fixture-secret-never-log"), "tls.crt": leaf.Certificate, "tls.key": leaf.Key}))
			for range 20 {
				if err := owner.Reload(); err == nil {
					t.Fatal("malformed generation accepted")
				}
			}
			if _, err := owner.ClientTLSConfig("receiver.transport.test"); err != nil {
				t.Fatal("diagnostics changed retained credential", err)
			}
			transporttest.Must(0, transporttest.Project(dir, "recovered", map[string][]byte{"ca.crt": root.PEM, "tls.crt": leaf.Certificate, "tls.key": leaf.Key}))
			if err := owner.Reload(); err != nil {
				t.Fatal(err)
			}
			if count := transportsecurity.ReloadFailureCount(owner); count != 20 {
				t.Fatalf("rejected observations=%d", count)
			}
			if err := owner.Close(); err != nil {
				t.Fatal(err)
			}
			if err := owner.Reload(); err == nil {
				t.Fatal("closed owner reloaded credential work")
			}
			if mode == "json" {
				decoder := json.NewDecoder(&records)
				rows := []map[string]any{}
				for {
					var row map[string]any
					if err := decoder.Decode(&row); err == io.EOF {
						break
					} else if err != nil {
						t.Fatal(err)
					}
					rows = append(rows, row)
				}
				if len(rows) != 2 || rows[0]["msg"] != "transport.credential_reload_failed" || rows[1]["msg"] != "transport.credential_reload_recovered" || rows[1]["failed.count"] != float64(20) {
					t.Fatalf("bounded failure/recovery records=%v", rows)
				}
				for _, row := range rows {
					for key, value := range row {
						if strings.Contains(fmt.Sprint(value), "fixture-secret") || strings.Contains(fmt.Sprint(value), dir) {
							t.Fatalf("credential diagnostic exposed material/path in%s", key)
						}
					}
				}
			}
		})
	}
}

func TestCredentialReloadFailureRecordCarriesTheLoadError(t *testing.T) {
	root := transporttest.Must(transporttest.NewAuthority("reload-cause"))
	var records bytes.Buffer
	defer workload.InstallTelemetry(workload.NewTelemetry(workload.TelemetryOptions{Service: "test", Logger: workloadtest.Logger(t, &records, "test", "")}))()
	dir := filepath.Join(t.TempDir(), "mounted-trust")
	transporttest.Must(0, transporttest.Project(dir, "valid", map[string][]byte{"ca.crt": root.PEM}))
	owner := transporttest.Must(transportsecurity.Open(t.Context(), transportsecurity.Config{CAPath: filepath.Join(dir, "ca.crt"), Purpose: "database"}))
	defer func() { _ = owner.Close() }()
	transporttest.Must(0, transporttest.Project(dir, "emptied", map[string][]byte{}))
	if err := owner.Reload(); err == nil {
		t.Fatal("a generation without its trust bundle was accepted")
	}
	failures := workloadtest.Find(workloadtest.Records(t, records.Bytes()), "transport.credential_reload_failed")
	if len(failures) != 1 {
		t.Fatalf("reload failure records = %v; want one", failures)
	}
	if got, want := failures[0]["error.message"], "TLS mounted generation is unavailable: lstat: no such file or directory"; got != want || failures[0]["error.code"] != "operation_failed" || failures[0]["level"] != "WARN" {
		t.Fatalf("reload failure record = %v; want code operation_failed at WARN with cause %q", failures[0], want)
	}
}

func TestAnOwnerReadsItsFilesAgainOnlyWhenTheirPathSizeOrTimeChangedWhileTheLastReadFailedOrJustAfterAWrite(t *testing.T) {
	t.Parallel()
	root := transporttest.Must(transporttest.NewAuthority("unchanged"))
	path := filepath.Join(t.TempDir(), "ca.crt")
	written := func(content []byte, age time.Duration) {
		t.Helper()
		if err := os.WriteFile(path, content, 0o600); err != nil {
			t.Fatal(err)
		}
		at := time.Now().Add(-age)
		if err := os.Chtimes(path, at, at); err != nil {
			t.Fatal(err)
		}
	}
	info := func() os.FileInfo {
		t.Helper()
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		return info
	}
	written(root.PEM, time.Hour)
	first := info().ModTime()
	owner, err := transportsecurity.Open(t.Context(), transportsecurity.Config{CAPath: path})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = owner.Close() })
	serves := func(when string) {
		t.Helper()
		if _, err := owner.ClientTLSConfig("store.transport.test"); err != nil {
			t.Fatalf("%s the owner holds no trust: %v", when, err)
		}
	}
	if transportsecurity.Refresh(owner) {
		t.Fatal("files that did not change were read again")
	}
	if err := os.WriteFile(path, bytes.Repeat([]byte("x"), len(root.PEM)), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, first, first); err != nil {
		t.Fatal(err)
	}
	if transportsecurity.Refresh(owner) || transportsecurity.ReloadFailureCount(owner) != 0 {
		t.Fatalf("a file of the same path, size and time was read again: %d failed reads", transportsecurity.ReloadFailureCount(owner))
	}
	later := first.Add(time.Minute)
	if err := os.Chtimes(path, later, later); err != nil {
		t.Fatal(err)
	}
	if !transportsecurity.Refresh(owner) || transportsecurity.ReloadFailureCount(owner) == 0 {
		t.Fatalf("a file whose time changed was not read again: %d failed reads", transportsecurity.ReloadFailureCount(owner))
	}
	failed := transportsecurity.ReloadFailureCount(owner)
	if !transportsecurity.Refresh(owner) || transportsecurity.ReloadFailureCount(owner) <= failed {
		t.Fatal("after a failed read the unchanged file was not read again")
	}
	serves("after the failed reads")
	written(root.PEM, 30*time.Minute)
	transportsecurity.Refresh(owner)
	failed = transportsecurity.ReloadFailureCount(owner)
	if transportsecurity.Refresh(owner) || transportsecurity.ReloadFailureCount(owner) != failed {
		t.Fatal("after the valid file was read the unchanged file was read again")
	}
	serves("after the valid file returned")
	written(root.PEM, 0)
	transportsecurity.Refresh(owner)
	if !transportsecurity.Refresh(owner) {
		t.Fatal("a file written within the last two seconds was not read again, so a second write within the clock's step could be missed")
	}
}
