# internal/blob

The object store every Engine command that keeps bytes uses, and its
configuration: a folder on the machine, or an S3-compatible store (AWS S3,
MinIO, R2, B2).

## Configuration

`LoadConfig` reads the process environment and validates it. The API, the
event stream, Agent Controller, the Computer Hub and cleanup call it at
start, with no request to the store. A command that fails
it does not start.

| Variable | Rule |
| --- | --- |
| `TETRAL_BLOB_DIRECTORY` | an absolute path; when set, objects are files under it and no S3 variable may be set |
| `TETRAL_BLOB_REGION` | required without a directory |
| `TETRAL_BLOB_BUCKET` | required without a directory |
| `TETRAL_BLOB_ACCESS_KEY` | required without a directory |
| `TETRAL_BLOB_SECRET_KEY` | required without a directory |
| `TETRAL_BLOB_ENDPOINT` | optional, the AWS endpoints when empty; otherwise an `https` URL with a host, at most 4096 characters, with no credentials, query or fragment |
| `TETRAL_BLOB_ALLOW_INSECURE` | `true` permits an `http` endpoint, and only together with `TETRAL_BLOB_LOCAL_TEST_MODE=true` |
| `TETRAL_BLOB_LOCAL_TEST_MODE` | `true` marks a local or test process |
| `TETRAL_BLOB_TLS_CA_PATH` / `TETRAL_BLOB_TLS_SERVER_NAME` | the trust bundle and the DNS name the protected client verifies |
| `TETRAL_BLOB_DELETE_TIMEOUT_MS` | optional, default 30000; a positive integer of milliseconds bounding each delete |

Every value comes from the environment; no request populates a `Config`. A
validation failure is a `*ConfigError` whose message names the variable and
holds no value of the access key, the secret key or the endpoint.

`AssertProductionReady` is the start check that follows: it refuses
`TETRAL_BLOB_ALLOW_INSECURE` without `TETRAL_BLOB_LOCAL_TEST_MODE`. `Open`
returns the folder store for a configured directory and the S3 store
otherwise.

The folder store keeps the same contract as S3: `Put` stages the bytes in a
file beside the target and links it into place, so a second `Put` of a key
answers `*DuplicateKeyError` and keeps the stored object; a content length
other than the declared size stores nothing. A key is a relative slash path
that names no parent directory. One behaviour suite holds both stores to the
same results: two writers racing for one key, a write cut off part-way and
then retried, read, size, delete and a missing key
(`TestTheFolderStoreKeepsOneWinnerNoHalfFileAndItsObjectsAcrossAReopen`,
`TestTheS3StoreBehavesAsTheFolderStore`, which runs against the MinIO
fixture). Over a plain-HTTP endpoint a `Put` body that cannot seek fails; the
protected store dials HTTPS only.
`ParseDeleteTimeoutMS` is the delete bound's parser, shared with commands that
compose their configuration themselves.

## Store

`S3BlobStore` serves `BlobStore` on any S3-compatible endpoint.
`NewProtectedS3BlobStore` is the production constructor and requires the trust
bundle and DNS name; `NewS3BlobStore` serves fixtures and local development and
checks them only when they are set. A custom endpoint is addressed path-style.
The request checksum is computed only when the operation requires it: a body
that cannot seek would otherwise go aws-chunked in one chunk of its whole
length, which S3-compatible providers refuse (MinIO takes chunks of at most
16 MiB).

The protected store keeps one HTTP pool per trust generation and dials the
store directly over HTTPS. A response body admitted under a generation keeps
that generation until it reaches EOF, is closed or is retired after a bound; a
new request always takes the current generation and never returns to a retired
one. Trust past its expiry admits no new operation, even on an established
connection.

- `Put` is create-only (`If-None-Match: *`). A collision answers 412
  `PreconditionFailed` on AWS and 409 `Conflict`, `AlreadyExists` or
  `ObjectExists` on some compatible providers; each becomes a
  `*DuplicateKeyError`, and the stored object is kept.
- `Get`, `GetRange` and `HeadObject` answer a missing key with a
  `*NotFoundError`. `GetRange` is a capability of the concrete store, not of
  `BlobStore`.
- `Delete` runs within one deadline that includes the SDK's retries; an earlier
  caller deadline wins. A timeout does not establish whether the provider
  removed the object.
- `HeadObject` answers the object's size and nothing else.
- `Get` returns the exact stored bytes to Engine's own readers; a public API
  decides for itself whether to expose them. `Delete` also serves the cleanup
  after a failed transaction, so an upload that did not commit leaves no
  object behind.
- Every other provider failure becomes fixed blob-layer text, so no provider
  body, endpoint or credential crosses the package boundary. A
  `*NotFoundError`'s text holds no key, and a `*ConfigError` names the
  variable without its value.
- Only this package imports the AWS SDK and smithy-go
  (`TestBlobPackageImportsAreConfined`).

`blobtest.FakeBlobStore`, for tests only, keeps the same create-only `Put`,
records each `Delete` in call order, takes hooks that fail or interleave `Put`,
`HeadObject` and `Delete`, and is safe for concurrent use.
