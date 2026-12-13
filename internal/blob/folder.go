package blob

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"github.com/tetral-ai/tetral/internal/stagedfile"
)

const (
	EnvDirectory = "TETRAL_BLOB_DIRECTORY"
	stagedPrefix = ".put-"
)

func (s *FolderBlobStore) RemoveAbandonedStaging(now time.Time) (int, error) {
	return s.staged.RemoveAbandoned(now)
}

type OwnedBlobStore interface {
	BlobStore
	Close() error
}

type FolderBlobStore struct {
	root   string
	staged *stagedfile.Folder
}

func NewFolderBlobStore(root string) (*FolderBlobStore, error) {
	if !filepath.IsAbs(root) {
		return nil, &ConfigError{Message: "blob: " + EnvDirectory + " must be an absolute path"}
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		return nil, &ConfigError{Message: "blob: " + EnvDirectory + " cannot be created"}
	}
	root = filepath.Clean(root)
	return &FolderBlobStore{root: root, staged: &stagedfile.Folder{Root: root, Prefixes: []string{stagedPrefix}}}, nil
}

func Open(ctx context.Context, cfg *Config) (OwnedBlobStore, error) {
	if cfg != nil && cfg.Directory != "" {
		return NewFolderBlobStore(cfg.Directory)
	}
	return NewS3BlobStore(ctx, cfg)
}

func (s *FolderBlobStore) Close() error { return nil }

func (s *FolderBlobStore) file(key string) (string, error) {
	if key == "" || strings.HasPrefix(key, "/") || path.Clean(key) != key || key == "." || strings.HasPrefix(key, "../") || key == ".." || strings.ContainsRune(key, 0) {
		return "", errors.New("blob: object key is not a relative path")
	}
	return filepath.Join(s.root, filepath.FromSlash(key)), nil
}

func (s *FolderBlobStore) Put(ctx context.Context, key string, content io.Reader, size int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	name, err := s.file(key)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(name), 0o700); err != nil {
		return newProviderError("put")
	}
	staged, err := s.staged.Create(filepath.Dir(name), stagedPrefix+"*")
	if err != nil {
		return newProviderError("put")
	}
	defer func() {
		_ = os.Remove(staged.Name())
		_ = staged.Close()
	}()
	written, copyErr := io.Copy(staged, io.LimitReader(content, size+1))
	syncErr := staged.Sync()
	switch {
	case copyErr != nil:
		return fmt.Errorf("blob: put failed: %w", copyErr)
	case written != size:
		return errors.New("blob: put content length differs from its declared size")
	case syncErr != nil:
		return newProviderError("put")
	}
	if err := os.Link(staged.Name(), name); err != nil {
		if errors.Is(err, fs.ErrExist) {
			return &DuplicateKeyError{Key: key}
		}
		return newProviderError("put")
	}
	return nil
}

func (s *FolderBlobStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	return s.GetRange(ctx, key, 0, -1)
}

func (s *FolderBlobStore) GetRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	name, err := s.file(key)
	if err != nil {
		return nil, err
	}
	opened, err := os.Open(name) //nolint:gosec
	if err != nil {
		return nil, s.missing(err, key, "get")
	}
	if offset > 0 {
		if _, err := opened.Seek(offset, io.SeekStart); err != nil {
			_ = opened.Close()
			return nil, newProviderError("get")
		}
	}
	if length < 0 {
		return opened, nil
	}
	return limitedFile{Reader: io.LimitReader(opened, length), Closer: opened}, nil
}

func (s *FolderBlobStore) HeadObject(ctx context.Context, key string) (ObjectMetadata, error) {
	if err := ctx.Err(); err != nil {
		return ObjectMetadata{}, err
	}
	name, err := s.file(key)
	if err != nil {
		return ObjectMetadata{}, err
	}
	info, err := os.Stat(name)
	if err != nil {
		return ObjectMetadata{}, s.missing(err, key, "head")
	}
	return ObjectMetadata{SizeBytes: info.Size()}, nil
}

func (s *FolderBlobStore) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	name, err := s.file(key)
	if err != nil {
		return err
	}
	if err := os.Remove(name); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return newProviderError("delete")
	}
	return nil
}

func (s *FolderBlobStore) missing(err error, key, operation string) error {
	if errors.Is(err, fs.ErrNotExist) {
		return &NotFoundError{Key: key}
	}
	return newProviderError(operation)
}

type limitedFile struct {
	io.Reader
	io.Closer
}
