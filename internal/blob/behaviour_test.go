package blob_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/tetral-ai/tetral/internal/blob"
)

type gatedReader struct {
	body    []byte
	started chan<- struct{}
	release <-chan struct{}
	once    sync.Once
	read    int
}

func (r *gatedReader) Read(p []byte) (int, error) {
	r.once.Do(func() {
		r.started <- struct{}{}
		<-r.release
	})
	if r.read == len(r.body) {
		return 0, io.EOF
	}
	n := copy(p, r.body[r.read:])
	r.read += n
	return n, nil
}

func (r *gatedReader) Seek(offset int64, whence int) (int64, error) {
	position, err := seek(int64(r.read), int64(len(r.body)), offset, whence)
	r.read = int(position)
	return position, err
}

func seek(current, size, offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
	case io.SeekCurrent:
		offset += current
	case io.SeekEnd:
		offset += size
	default:
		return current, errors.New("seek: unknown whence")
	}
	if offset < 0 || offset > size {
		return current, errors.New("seek: out of range")
	}
	return offset, nil
}

type cutReader struct {
	body []byte
	read int
}

func (r *cutReader) Read(p []byte) (int, error) {
	half := len(r.body) / 2
	if r.read >= half {
		return 0, io.ErrUnexpectedEOF
	}
	n := copy(p, r.body[r.read:half])
	r.read += n
	return n, nil
}

func (r *cutReader) Seek(offset int64, whence int) (int64, error) {
	position, err := seek(int64(r.read), int64(len(r.body)), offset, whence)
	r.read = int(position)
	return position, err
}

func outcome(err error) string {
	var duplicate *blob.DuplicateKeyError
	var missing *blob.NotFoundError
	switch {
	case err == nil:
		return "ok"
	case errors.As(err, &duplicate):
		return "duplicate"
	case errors.As(err, &missing):
		return "missing"
	default:
		return "failed"
	}
}

func read(ctx context.Context, store blob.BlobStore, key string) (string, string) {
	got, err := store.Get(ctx, key)
	if err != nil {
		return "", outcome(err)
	}
	defer func() { _ = got.Close() }()
	body, err := io.ReadAll(got)
	if err != nil {
		return "", "failed"
	}
	return string(body), "ok"
}

func behaviour(t *testing.T, store blob.BlobStore) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var transcript []string
	note := func(format string, args ...any) { transcript = append(transcript, fmt.Sprintf(format, args...)) }

	first, second := bytes.Repeat([]byte("a"), 64*1024), bytes.Repeat([]byte("b"), 64*1024+3)
	started, release := make(chan struct{}, 2), make(chan struct{})
	results := make(chan [2]string, 2)
	for _, body := range [][]byte{first, second} {
		go func() {
			err := store.Put(ctx, "race/object", &gatedReader{body: body, started: started, release: release}, int64(len(body)))
			results <- [2]string{string(body[:1]), outcome(err)}
		}()
	}
	<-started
	<-started
	close(release)
	won := map[string]string{}
	for range 2 {
		result := <-results
		won[result[1]] = result[0]
	}
	stored, state := read(ctx, store, "race/object")
	winner := first
	if won["ok"] == "b" {
		winner = second
	}
	note("race: one ok %t, one duplicate %t, stored is the winner's bytes %t (%s)", won["ok"] != "", won["duplicate"] != "" && won["duplicate"] != won["ok"], state == "ok" && stored == string(winner), state)

	body := []byte(strings.Repeat("cut off before its end ", 1000))
	note("cut: put %s", outcome(store.Put(ctx, "cut/object", &cutReader{body: body}, int64(len(body)))))
	_, head := store.HeadObject(ctx, "cut/object")
	note("cut: head %s", outcome(head))
	note("cut: retry %s", outcome(store.Put(ctx, "cut/object", bytes.NewReader(body), int64(len(body)))))
	got, state := read(ctx, store, "cut/object")
	note("cut: get %s, exact %t", state, got == string(body))

	plain := []byte("plain object")
	note("plain: put %s", outcome(store.Put(ctx, "plain/object", bytes.NewReader(plain), int64(len(plain)))))
	size, err := store.HeadObject(ctx, "plain/object")
	note("plain: head %s, size %d", outcome(err), size.SizeBytes)
	got, state = read(ctx, store, "plain/object")
	note("plain: get %s, exact %t", state, got == string(plain))
	note("plain: delete %s", outcome(store.Delete(ctx, "plain/object")))
	_, state = read(ctx, store, "plain/object")
	_, head = store.HeadObject(ctx, "plain/object")
	note("plain: after delete get %s, head %s", state, outcome(head))
	_, state = read(ctx, store, "never/written")
	note("missing: get %s", state)
	return transcript
}

var wantBehaviour = []string{
	"race: one ok true, one duplicate true, stored is the winner's bytes true (ok)",
	"cut: put failed",
	"cut: head missing",
	"cut: retry ok",
	"cut: get ok, exact true",
	"plain: put ok",
	"plain: head ok, size 12",
	"plain: get ok, exact true",
	"plain: delete ok",
	"plain: after delete get missing, head missing",
	"missing: get missing",
}

func requireBehaviour(t *testing.T, got []string) {
	t.Helper()
	if strings.Join(got, "\n") != strings.Join(wantBehaviour, "\n") {
		t.Fatalf("the store's behaviour:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(wantBehaviour, "\n"))
	}
}

func TestTheFolderStoreKeepsOneWinnerNoHalfFileAndItsObjectsAcrossAReopen(t *testing.T) {
	root := t.TempDir()
	store, err := blob.NewFolderBlobStore(root)
	if err != nil {
		t.Fatal(err)
	}
	requireBehaviour(t, behaviour(t, store))
	entries, err := os.ReadDir(root + "/cut")
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "object" {
		t.Fatalf("the cut directory holds %v; want only the retried object", entries)
	}
	reopened, err := blob.NewFolderBlobStore(root)
	if err != nil {
		t.Fatal(err)
	}
	if got, state := read(context.Background(), reopened, "cut/object"); state != "ok" || !strings.HasPrefix(got, "cut off before its end") {
		t.Fatalf("the reopened folder's object = %s, %d bytes", state, len(got))
	}
}

func TestTheS3StoreBehavesAsTheFolderStore(t *testing.T) {
	endpoint := os.Getenv("TETRAL_TEST_MINIO_ENDPOINT")
	if endpoint == "" {
		t.Fatal("TETRAL_TEST_MINIO_ENDPOINT is required for the S3 store's behaviour")
	}
	ctx := context.Background()
	accessKey := valueOrDefault(os.Getenv("TETRAL_TEST_MINIO_ACCESS_KEY"), "tetralminio")
	secretKey := valueOrDefault(os.Getenv("TETRAL_TEST_MINIO_SECRET_KEY"), "tetralminio123")
	region := valueOrDefault(os.Getenv("TETRAL_TEST_MINIO_REGION"), "us-east-1")
	bucket := fmt.Sprintf("tetral-behaviour-%d", time.Now().UnixNano())
	admin := s3.New(s3.Options{Region: region, Credentials: credentials.NewStaticCredentialsProvider(accessKey, secretKey, ""), BaseEndpoint: aws.String(endpoint), UsePathStyle: true})
	if _, err := admin.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	t.Cleanup(func() { cleanupMinIOBucket(context.Background(), t, admin, bucket) })
	store, err := blob.NewS3BlobStore(ctx, &blob.Config{Endpoint: endpoint, Region: region, Bucket: bucket, AccessKey: accessKey, SecretKey: secretKey,
		AllowInsecure: strings.HasPrefix(endpoint, "http://"), LocalTestMode: true})
	if err != nil {
		t.Fatalf("NewS3BlobStore: %v", err)
	}
	requireBehaviour(t, behaviour(t, store))
}
