package blobtest

import (
	"bytes"
	"context"
	"io"
	"strings"
	"sync"

	"github.com/tetral-ai/tetral/internal/blob"
)

type FakeBlobStore struct {
	mu      sync.Mutex
	objects map[string][]byte
	deletes []string

	putHook func(ctx context.Context, key string) error

	headHook func(ctx context.Context, key string) error

	deleteHook func(ctx context.Context, key string) error
}

func NewFakeBlobStore() *FakeBlobStore {
	return &FakeBlobStore{objects: make(map[string][]byte)}
}

func (f *FakeBlobStore) Put(ctx context.Context, key string, content io.Reader, size int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	body, err := io.ReadAll(content)
	if err != nil {
		return err
	}
	if size >= 0 && int64(len(body)) != size {
		return &blob.ConfigError{Message: "blob: declared size does not match body length"}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, exists := f.objects[key]; exists {
		return &blob.DuplicateKeyError{Key: key}
	}
	if f.putHook != nil {
		if err := f.putHook(ctx, key); err != nil {
			return err
		}
	}
	stored := make([]byte, len(body))
	copy(stored, body)
	f.objects[key] = stored
	return nil
}

func (f *FakeBlobStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	stored, ok := f.objects[key]
	if !ok {
		return nil, &blob.NotFoundError{Key: key}
	}
	clone := make([]byte, len(stored))
	copy(clone, stored)
	return io.NopCloser(bytes.NewReader(clone)), nil
}

func (f *FakeBlobStore) GetRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if offset < 0 || length <= 0 {
		return nil, &blob.ConfigError{Message: "blob: range must be positive"}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	stored, ok := f.objects[key]
	if !ok {
		return nil, &blob.NotFoundError{Key: key}
	}
	if offset >= int64(len(stored)) {
		return io.NopCloser(bytes.NewReader(nil)), nil
	}
	end := offset + length
	if end > int64(len(stored)) {
		end = int64(len(stored))
	}
	clone := make([]byte, end-offset)
	copy(clone, stored[offset:end])
	return io.NopCloser(bytes.NewReader(clone)), nil
}

func (f *FakeBlobStore) HeadObject(ctx context.Context, key string) (blob.ObjectMetadata, error) {
	if err := ctx.Err(); err != nil {
		return blob.ObjectMetadata{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.headHook != nil {
		if err := f.headHook(ctx, key); err != nil {
			return blob.ObjectMetadata{}, err
		}
	}
	stored, ok := f.objects[key]
	if !ok {
		return blob.ObjectMetadata{}, &blob.NotFoundError{Key: key}
	}
	return metadataForBytes(stored), nil
}

func (f *FakeBlobStore) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deletes = append(f.deletes, key)
	if f.deleteHook != nil {
		if err := f.deleteHook(ctx, key); err != nil {
			return err
		}
	}
	if _, ok := f.objects[key]; !ok {
		return &blob.NotFoundError{Key: key}
	}
	delete(f.objects, key)
	return nil
}

func (f *FakeBlobStore) Len() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.objects)
}

func (f *FakeBlobStore) Bytes(key string) ([]byte, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	stored, ok := f.objects[key]
	if !ok {
		return nil, false
	}
	clone := make([]byte, len(stored))
	copy(clone, stored)
	return clone, true
}

func (f *FakeBlobStore) BytesUnder(prefix string) ([]byte, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for key, stored := range f.objects {
		if strings.HasPrefix(key, prefix) {
			clone := make([]byte, len(stored))
			copy(clone, stored)
			return clone, true
		}
	}
	return nil, false
}

func metadataForBytes(body []byte) blob.ObjectMetadata {
	return blob.ObjectMetadata{SizeBytes: int64(len(body))}
}

func (f *FakeBlobStore) Has(key string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.objects[key]
	return ok
}

func (f *FakeBlobStore) Deletes() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, len(f.deletes))
	copy(out, f.deletes)
	return out
}

func (f *FakeBlobStore) SetPutHook(hook func(ctx context.Context, key string) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.putHook = hook
}

func (f *FakeBlobStore) SetHeadHook(hook func(ctx context.Context, key string) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.headHook = hook
}

func (f *FakeBlobStore) SetDeleteHook(hook func(ctx context.Context, key string) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleteHook = hook
}
