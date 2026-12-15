package integration

import (
	"io"
	"io/fs"
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tetral-ai/tetral/internal/blob"
)

func TestTheBuiltProgramsKeepTheirObjectsInTheStoreTheLaunchersEnvironmentNamesUnderItsPrivateAuthority(t *testing.T) {
	besideOtherTests(t)
	_, cfg, ctx := protectedObjectStore(t)
	c := newEngineChain(t)
	c.env = append(c.env,
		"TETRAL_BLOB_ENDPOINT="+cfg.Endpoint, "TETRAL_BLOB_REGION="+cfg.Region, "TETRAL_BLOB_BUCKET="+cfg.Bucket,
		"TETRAL_BLOB_ACCESS_KEY="+cfg.AccessKey, "TETRAL_BLOB_SECRET_KEY="+cfg.SecretKey,
		"TETRAL_BLOB_TLS_CA_PATH="+cfg.TLSCAPath, "TETRAL_BLOB_TLS_SERVER_NAME="+cfg.TLSServerName,
		"TETRAL_DEPLOYMENT_ENVIRONMENT=staging")
	c.init()
	c.start()
	key := c.createWorkspace("objects")
	drive, _ := objectOf(t, "create a drive", c.call(http.MethodPost, "/v1/drives", apiKey(key), map[string]any{}), http.StatusCreated)["id"].(string)
	const words = "kept in the store the environment names"
	objectOf(t, "upload a file", c.callForm("/v1/drives/"+drive+"/files", key, map[string]string{"path": "notes/a.txt"}, map[string][]byte{"file": []byte(words)}), http.StatusCreated)
	read := c.call(http.MethodGet, "/v1/drives/"+drive+"/files/content?path=notes/a.txt", apiKey(key), nil)
	if read.status != http.StatusOK || string(read.body) != words {
		t.Fatalf("the file reads as %d %q; want %q", read.status, read.body, words)
	}
	var objectKey string
	if err := c.admin.QueryRow(`SELECT blob_key FROM drive_contents`).Scan(&objectKey); err != nil {
		t.Fatalf("the key of the file's object: %v", err)
	}
	store, err := blob.NewS3BlobStore(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()
	body, err := store.Get(ctx, objectKey)
	if err != nil {
		t.Fatalf("the store the environment names holds no object %s: %v", objectKey, err)
	}
	stored, err := io.ReadAll(body)
	_ = body.Close()
	if err != nil || string(stored) != words {
		t.Fatalf("the store holds %q (%v) under %s; want %q", stored, err, objectKey, words)
	}
	var local []string
	_ = filepath.WalkDir(filepath.Join(c.home, "objects"), func(path string, entry fs.DirEntry, err error) error {
		if err == nil && !entry.IsDir() {
			local = append(local, path)
		}
		return nil
	})
	if len(local) != 0 {
		t.Fatalf("with a store named, the home folder still holds the objects %v", local)
	}
	if records := c.recordsOf(`"deployment.environment":"local"`); records != "" {
		t.Fatalf("under the environment staging some records name another:\n%s", records)
	}
	if records := c.recordsOf(`"deployment.environment":"staging"`); !strings.Contains(records, "entry.log: ") {
		t.Fatalf("no record of the entry names the environment staging:\n%s", records)
	}
}
