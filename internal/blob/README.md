# internal/blob

The S3-compatible object store every Engine command that keeps bytes uses, and
its configuration. One configuration path serves AWS S3, MinIO, R2 and B2.

## Configuration

`LoadConfig` reads the process environment and validates it. The API, the
event stream, Bridge, Job Runner, the Computer Hub, cleanup and the web
connector call it at start, with no request to the store. A command that fails
it does not start.

| Variable | Rule |
| --- | --- |
| `TETRAL_BLOB_REGION` | required |
| `TETRAL_BLOB_BUCKET` | required |
| `TETRAL_BLOB_ACCESS_KEY` | required |
| `TETRAL_BLOB_SECRET_KEY` | required |
| `TETRAL_BLOB_ENDPOINT` | optional, the AWS endpoints when empty; otherwise an `https` URL with a host, at most 4096 characters, with no credentials, query or fragment |
| `TETRAL_BLOB_ALLOW_INSECURE` | `true` permits an `http` endpoint, and only together with `TETRAL_BLOB_LOCAL_TEST_MODE=true` |
| `TETRAL_BLOB_LOCAL_TEST_MODE` | `true` marks a local or test process |
| `TETRAL_BLOB_TLS_CA_PATH` / `TETRAL_BLOB_TLS_SERVER_NAME` | the trust bundle and the DNS name the protected client verifies |
| `TETRAL_BLOB_DELETE_TIMEOUT_MS` | optional, default 30000; a positive integer of milliseconds bounding each delete |

Every value comes from the environment; no request populates a `Config`. A
validation failure is a `*ConfigError` whose message names the variable and
holds no value of the access key, the secret key or the endpoint.

`AssertProductionReady` is the start check that follows: it refuses
`TETRAL_BLOB_ALLOW_INSECURE` without `TETRAL_BLOB_LOCAL_TEST_MODE`.
`ParseDeleteTimeoutMS` is the delete bound's parser, shared with commands that
compose their configuration themselves.
