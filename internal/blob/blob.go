package blob

import (
	"context"
	"io"
)

type BlobStore interface {
	Put(ctx context.Context, key string, content io.Reader, size int64) error
	Get(ctx context.Context, key string) (io.ReadCloser, error)
	HeadObject(ctx context.Context, key string) (ObjectMetadata, error)
	Delete(ctx context.Context, key string) error
}

type ObjectMetadata struct {
	SizeBytes int64
}

type DuplicateKeyError struct {
	Key string
}

func (e *DuplicateKeyError) Error() string {
	return "blob: object already exists"
}

type NotFoundError struct {
	Key string
}

func (e *NotFoundError) Error() string {
	return "blob: object not found"
}

type ConfigError struct {
	Message string
}

func (e *ConfigError) Error() string {
	return e.Message
}
