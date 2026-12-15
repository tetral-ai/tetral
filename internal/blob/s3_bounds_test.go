package blob_test

import (
	"bytes"
	"context"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tetral-ai/tetral/internal/blob"
)

const systemRootsChild = "TETRAL_BLOB_TEST_SYSTEM_ROOTS_ENDPOINT"

func objectServer(t *testing.T, tls bool) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var served atomic.Int32
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		served.Add(1)
		switch r.Method {
		case http.MethodPut:
			_, _ = io.Copy(io.Discard, r.Body)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			_, _ = w.Write([]byte("the bytes of the object"))
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	})
	server := httptest.NewUnstartedServer(handler)
	if tls {
		server.StartTLS()
	} else {
		server.Start()
	}
	t.Cleanup(server.Close)
	return server, &served
}

func storeOf(endpoint string) *blob.Config {
	return &blob.Config{Endpoint: endpoint, Region: "us-east-1", Bucket: "bucket", AccessKey: "fixture", SecretKey: "fixture"}
}

func readThrough(ctx context.Context, cfg *blob.Config) (string, error) {
	store, err := blob.Open(ctx, cfg)
	if err != nil {
		return "", fmt.Errorf("open: %w", err)
	}
	defer func() { _ = store.Close() }()
	if err := store.Put(ctx, "a/key", strings.NewReader("sent"), 4); err != nil {
		return "", fmt.Errorf("put: %w", err)
	}
	body, err := store.Get(ctx, "a/key")
	if err != nil {
		return "", fmt.Errorf("get: %w", err)
	}
	defer func() { _ = body.Close() }()
	data, err := io.ReadAll(body)
	return string(data), err
}

func TestAStoreWithNoTrustBundleIsVerifiedAgainstTheSystemsRootsAndAPlainOneIsServedOnlyUnderBothLocalSettings(t *testing.T) {
	t.Parallel()
	if endpoint := os.Getenv(systemRootsChild); endpoint != "" {
		read, err := readThrough(t.Context(), storeOf(endpoint))
		fmt.Printf("child read %q %v\n", read, err)
		return
	}
	ctx := t.Context()
	secure, served := objectServer(t, true)
	if read, err := readThrough(ctx, storeOf(secure.URL)); err == nil || !strings.HasPrefix(err.Error(), "put: ") || served.Load() != 0 {
		t.Fatalf("a store whose certificate no root of the system signed was read as %q (%v) after %d requests reached it; want the put refused and no request served", read, err, served.Load())
	}

	roots := filepath.Join(t.TempDir(), "roots.pem")
	if err := os.WriteFile(roots, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: secure.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	child := exec.CommandContext(ctx, os.Args[0], "-test.run", "^"+t.Name()+"$", "-test.count=1")
	child.Env = append(os.Environ(), systemRootsChild+"="+secure.URL, "SSL_CERT_FILE="+roots)
	output, err := child.CombinedOutput()
	if want := `child read "the bytes of the object" <nil>`; err != nil || !bytes.Contains(output, []byte(want)) || served.Load() < 2 {
		t.Fatalf("a process whose system roots hold the store's certificate printed %q (%v) and %d requests were served; want %q", output, err, served.Load(), want)
	}

	plain, plainServed := objectServer(t, false)
	for name, change := range map[string]func(*blob.Config){
		"neither local setting":      func(*blob.Config) {},
		"only the insecure setting":  func(c *blob.Config) { c.AllowInsecure = true },
		"only the local setting":     func(c *blob.Config) { c.LocalTestMode = true },
		"a server name and no trust": func(c *blob.Config) { c.Endpoint, c.TLSServerName = secure.URL, "store.test" },
	} {
		cfg := storeOf(plain.URL)
		change(cfg)
		var refused *blob.ConfigError
		if read, err := readThrough(ctx, cfg); !errors.As(err, &refused) || !strings.HasPrefix(err.Error(), "open: ") {
			t.Fatalf("a plain store under %s was read as %q (%v); want it refused when opened", name, read, err)
		}
	}
	if plainServed.Load() != 0 {
		t.Fatalf("%d requests reached the plain store before both local settings were given", plainServed.Load())
	}
	local := storeOf(plain.URL)
	local.AllowInsecure, local.LocalTestMode = true, true
	if read, err := readThrough(ctx, local); err != nil || read != "the bytes of the object" {
		t.Fatalf("a plain store under both local settings was read as %q (%v)", read, err)
	}
}

func TestAStoreThatStopsAnsweringEndsTheReadWithinItsBoundAndAReaderThatPausesIsNotCut(t *testing.T) {
	t.Parallel()
	const stall = 200 * time.Millisecond
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodHead || strings.HasSuffix(r.URL.Path, "/no-headers"):
			select {
			case <-release:
			case <-r.Context().Done():
			}
		case strings.HasSuffix(r.URL.Path, "/half"):
			w.Header().Set("Content-Length", "20")
			_, _ = w.Write([]byte("first half"))
			w.(http.Flusher).Flush()
			select {
			case <-release:
			case <-r.Context().Done():
			}
		default:
			w.Header().Set("Content-Length", "20")
			_, _ = w.Write([]byte("first half"))
			w.(http.Flusher).Flush()
			_, _ = w.Write([]byte("other half"))
		}
	}))
	t.Cleanup(server.Close)
	cfg := storeOf(server.URL)
	cfg.AllowInsecure, cfg.LocalTestMode, cfg.StallTimeout = true, true, stall
	store, err := blob.NewS3BlobStore(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	within := func(what string, bound time.Duration, call func() error) error {
		t.Helper()
		done := make(chan error, 1)
		go func() { done <- call() }()
		select {
		case err := <-done:
			return err
		case <-time.After(bound):
			t.Fatalf("%s had not ended after %s; its bound is %s", what, bound, stall)
			return nil
		}
	}
	if err := within("a read whose store sends no headers", 20*stall, func() error {
		_, err := store.Get(t.Context(), "no-headers")
		return err
	}); err == nil {
		t.Fatal("a read whose store sends no headers was answered")
	}
	if err := within("a size asked of a store that does not answer", 20*stall, func() error {
		_, err := store.HeadObject(t.Context(), "any")
		return err
	}); err == nil {
		t.Fatal("a size asked of a store that does not answer was given")
	}
	var half []byte
	if err := within("a read whose store stops after half the bytes", 20*stall, func() error {
		body, err := store.Get(t.Context(), "half")
		if err != nil {
			return err
		}
		defer func() { _ = body.Close() }()
		half, err = io.ReadAll(body)
		return err
	}); err == nil || string(half) != "first half" {
		t.Fatalf("a read whose store stops after half the bytes gave %q (%v); want the first half and a failure", half, err)
	}
	body, err := store.Get(t.Context(), "whole")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = body.Close() }()
	first := make([]byte, 10)
	if _, err := io.ReadFull(body, first); err != nil {
		t.Fatal(err)
	}
	paused := time.NewTimer(3 * stall)
	<-paused.C
	rest, err := io.ReadAll(body)
	if err != nil || string(first)+string(rest) != "first halfother half" {
		t.Fatalf("a reader that paused for three times the bound read %q (%v); want the whole object", string(first)+string(rest), err)
	}
}
