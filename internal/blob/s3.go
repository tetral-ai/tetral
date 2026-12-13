package blob

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"

	"github.com/tetral-ai/tetral/internal/transportsecurity"
)

type S3API interface {
	PutObject(ctx context.Context, in *s3.PutObjectInput, opts ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	GetObject(ctx context.Context, in *s3.GetObjectInput, opts ...func(*s3.Options)) (*s3.GetObjectOutput, error)
	HeadObject(ctx context.Context, in *s3.HeadObjectInput, opts ...func(*s3.Options)) (*s3.HeadObjectOutput, error)
	DeleteObject(ctx context.Context, in *s3.DeleteObjectInput, opts ...func(*s3.Options)) (*s3.DeleteObjectOutput, error)
}

type S3BlobStore struct {
	deleteTimeout  time.Duration
	stallTimeout   time.Duration
	client         S3API
	bucket         string
	closeResources func() error
}

const (
	connectTimeout        = 10 * time.Second
	connectionsPerHost    = 64
	idleConnectionsToKeep = 16
)

func boundTransport(transport *http.Transport, stall time.Duration) {
	transport.TLSHandshakeTimeout = connectTimeout
	transport.ResponseHeaderTimeout = stall
	transport.MaxConnsPerHost = connectionsPerHost
	transport.MaxIdleConnsPerHost = idleConnectionsToKeep
}

func systemTrustClient(stall time.Duration) *awshttp.BuildableClient {
	return awshttp.NewBuildableClient().
		WithDialerOptions(func(dialer *net.Dialer) { dialer.Timeout = connectTimeout }).
		WithTransportOptions(func(transport *http.Transport) { boundTransport(transport, stall) })
}

func NewS3BlobStore(ctx context.Context, cfg *Config) (*S3BlobStore, error) {
	return newS3BlobStore(ctx, cfg, false)
}

func NewProtectedS3BlobStore(ctx context.Context, cfg *Config) (*S3BlobStore, error) {
	return newS3BlobStore(ctx, cfg, true)
}

func newS3BlobStore(ctx context.Context, cfg *Config, protected bool) (*S3BlobStore, error) {
	if cfg == nil {
		return nil, &ConfigError{Message: "blob: configuration is nil"}
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	options := []func(*awsconfig.LoadOptions) error{
		awsconfig.WithRegion(cfg.Region),
		awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(cfg.AccessKey, cfg.SecretKey, cfg.SessionToken)),
	}
	var closeResources func() error
	if protected || cfg.TLSCAPath != "" || cfg.TLSServerName != "" {
		if cfg.LocalTestMode || cfg.AllowInsecure {
			return nil, &ConfigError{Message: "blob: protected transport cannot use local plaintext configuration"}
		}
		if cfg.TLSCAPath == "" {
			return nil, &ConfigError{Message: "blob: " + EnvTLSServerName + " is read only with " + EnvTLSCAPath + "; without a trust bundle the store is verified against the system's roots under its endpoint's name"}
		}
		owner, err := transportsecurity.Open(ctx, transportsecurity.Config{CAPath: cfg.TLSCAPath, Purpose: "blob"})
		if err != nil {
			return nil, err
		}
		if _, err = owner.ClientTLSConfig(cfg.TLSServerName); err != nil {
			_ = owner.Close()
			return nil, err
		}
		transport, err := newProtectedTransport(owner, cfg.TLSServerName, cfg.stallTimeout())
		if err != nil {
			_ = owner.Close()
			return nil, err
		}
		closeResources = transport.Close

		options = append(options, awsconfig.WithHTTPClient(&http.Client{Transport: transport}))
	} else {
		options = append(options, awsconfig.WithHTTPClient(systemTrustClient(cfg.stallTimeout())))
	}
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, options...)
	if err != nil {
		if closeResources != nil {
			_ = closeResources()
		}
		return nil, &ConfigError{Message: "blob: AWS SDK configuration failed"}
	}
	client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		if cfg.Endpoint != "" {
			o.BaseEndpoint = aws.String(cfg.Endpoint)

			o.UsePathStyle = true

			o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		}
	})
	return &S3BlobStore{client: client, bucket: cfg.Bucket, closeResources: closeResources, deleteTimeout: cfg.deleteTimeout(), stallTimeout: cfg.stallTimeout()}, nil
}

func (s *S3BlobStore) Close() error {
	if s.closeResources != nil {
		return s.closeResources()
	}
	return nil
}

func NewS3BlobStoreFromAPI(api S3API, bucket string) *S3BlobStore {
	return &S3BlobStore{client: api, bucket: bucket, deleteTimeout: DefaultDeleteTimeout, stallTimeout: DefaultStallTimeout}
}

func (s *S3BlobStore) Put(ctx context.Context, key string, content io.Reader, size int64) error {
	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        aws.String(s.bucket),
		Key:           aws.String(key),
		Body:          content,
		ContentLength: aws.Int64(size),
		IfNoneMatch:   aws.String("*"),
	})
	if err != nil {
		return mapPutErr(err)
	}
	return nil
}

type stallGuardedBody struct {
	io.ReadCloser
	stall  time.Duration
	timer  *time.Timer
	cancel context.CancelFunc
}

func (b *stallGuardedBody) Read(into []byte) (int, error) {
	b.timer.Reset(b.stall)
	n, err := b.ReadCloser.Read(into)
	b.timer.Stop()
	return n, err
}

func (b *stallGuardedBody) Close() error {
	b.timer.Stop()
	b.cancel()
	return b.ReadCloser.Close()
}

func (s *S3BlobStore) read(ctx context.Context, key string, in *s3.GetObjectInput) (io.ReadCloser, error) {
	ctx, cancel := context.WithCancel(ctx)
	timer := time.AfterFunc(s.stallTimeout, cancel)
	out, err := s.client.GetObject(ctx, in)
	timer.Stop()
	if err != nil {
		cancel()
		return nil, mapGetErr(err, key)
	}
	return &stallGuardedBody{ReadCloser: out.Body, stall: s.stallTimeout, timer: timer, cancel: cancel}, nil
}

func (s *S3BlobStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	return s.read(ctx, key, &s3.GetObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
	})
}

func (s *S3BlobStore) GetRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	if offset < 0 || length <= 0 {
		return nil, &ConfigError{Message: "blob: range must be positive"}
	}
	return s.read(ctx, key, &s3.GetObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
		Range:  aws.String(fmt.Sprintf("bytes=%d-%d", offset, offset+length-1)),
	})
}

func (s *S3BlobStore) HeadObject(ctx context.Context, key string) (ObjectMetadata, error) {
	ctx, cancel := context.WithTimeout(ctx, s.stallTimeout)
	defer cancel()
	out, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return ObjectMetadata{}, mapHeadErr(err, key)
	}
	return ObjectMetadata{SizeBytes: aws.ToInt64(out.ContentLength)}, nil
}

func (s *S3BlobStore) Delete(ctx context.Context, key string) error {
	ctx, cancel := context.WithTimeout(ctx, s.deleteTimeout)
	defer cancel()
	_, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return mapDeleteErr(err, key)
	}
	return nil
}

func mapPutErr(err error) error {
	if err == nil {
		return nil
	}
	if isPreconditionFailed(err) {
		return &DuplicateKeyError{}
	}
	return mapProviderErr("put", err)
}

func mapGetErr(err error, key string) error {
	if err == nil {
		return nil
	}
	var nsk *types.NoSuchKey
	if errors.As(err, &nsk) {
		return &NotFoundError{Key: key}
	}
	if isHTTPStatus(err, http.StatusNotFound) {
		return &NotFoundError{Key: key}
	}
	return mapProviderErr("get", err)
}

func mapHeadErr(err error, key string) error {
	if err == nil {
		return nil
	}
	if isHTTPStatus(err, http.StatusNotFound) {
		return &NotFoundError{Key: key}
	}
	return mapProviderErr("head", err)
}

func mapDeleteErr(err error, key string) error {
	if err == nil {
		return nil
	}
	if isHTTPStatus(err, http.StatusNotFound) {
		return &NotFoundError{Key: key}
	}
	return mapProviderErr("delete", err)
}

func mapProviderErr(operation string, err error) error {
	if err == nil {
		return nil
	}
	if isContextErr(err) {
		return err
	}
	return newProviderError(operation)
}

type providerError struct {
	operation string
}

func newProviderError(operation string) error {
	return &providerError{operation: operation}
}

func (e *providerError) Error() string {
	if e.operation == "" {
		return "blob: provider operation failed"
	}
	return "blob: " + e.operation + " failed"
}

func isContextErr(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

func isPreconditionFailed(err error) bool {
	if isHTTPStatus(err, http.StatusPreconditionFailed) ||
		isHTTPStatus(err, http.StatusConflict) {
		return true
	}
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		switch apiErr.ErrorCode() {
		case "PreconditionFailed", "AlreadyExists", "ObjectExists", "Conflict":
			return true
		}
	}
	return false
}

func isHTTPStatus(err error, status int) bool {
	type httpStatusReporter interface {
		HTTPStatusCode() int
	}
	var hr httpStatusReporter
	if errors.As(err, &hr) {
		return hr.HTTPStatusCode() == status
	}
	return false
}
