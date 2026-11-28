# Runtime pod

`tetral-runtime-pod` holds the Runtime's process: its config module, its
inbound servers and the levels that the entry constructs.

## Configuration

`parse_config` parses the process's settings from one table, which
`settings` lists with the name and the default of each row. A setting that is
missing, out of its bounds or of another form fails the parse with a
`ConfigError` that names its key and holds none of the supplied values.

| Setting | Default | Form |
| --- | --- | --- |
| `TETRAL_RUNTIME_POD_NAMESPACE`, `TETRAL_RUNTIME_POD_NAME`, `TETRAL_RUNTIME_POD_UID` | required | 1 to 253 bytes |
| `TETRAL_RUNTIME_POD_IP` | required | an IP address |
| `TETRAL_TRANSPORT_PROFILE` | `standard-routed` | `standard-routed` or `hardened` |
| `TETRAL_RUNTIME_POD_GRPC_PORT` | required | the profile's application port: 19090 under `standard-routed`, 9090 under `hardened` |
| `TETRAL_ROUTING_PROXY_REQUIRED` | `true` | `true` |
| `TETRAL_RUNTIME_POD_HTTP_ADDR` | required | a socket address |
| `TETRAL_DEPLOYMENT_ENVIRONMENT`, `TETRAL_SERVICE_VERSION` | required | 1 to 253 bytes |
| `TETRAL_RUNTIME_POD_GRPC_AUDIENCE` | required | `tetral-internal-grpc` |
| `TETRAL_INTERNAL_ALLOWED_SERVICE_ACCOUNTS` | required | Job Runner's service account, `<namespace>/<name>` |
| `KUBERNETES_API_SERVER_URL`, `KUBERNETES_API_CA_CERT_PATH`, `KUBERNETES_TOKEN_REVIEW_REVIEWER_TOKEN_PATH`, `TETRAL_RUNTIME_POD_OUTBOUND_GRPC_TOKEN_PATH` | required | 1 to 512 bytes |
| `TETRAL_BRIDGE_API_GRPC_ADDR`, `TETRAL_GATEWAY_GRPC_ADDR` | required | 1 to 512 bytes |
| `TETRAL_RUNTIME_REPORT_INTERVAL_MS` | 2000 | a positive integer of at most 2147483647 |
| `TETRAL_RUNTIME_PROCESS_FRESHNESS_MS` | 10000 | a positive integer of at most 2147483647 |
| `TETRAL_RUNTIME_MAX_LOCAL_SESSIONS` | 256 | a positive integer of at most 2147483647 |
| `TETRAL_BRIDGE_<METHOD>_TIMEOUT_MS`, `TETRAL_RUNTIME_REGISTER_TIMEOUT_MS`, `TETRAL_RUNTIME_REPORT_TIMEOUT_MS` | the row's `timeoutMs` in `bridge-method-policy.json` | a positive integer of at most 2147483647, for a `fixed` or a `size_scaled` row only |

The diagnostic variables of `tetral-observability` are parsed through the
library, and one that does not parse fails the parse with its name. Before the
process runner starts, `resource_identity` reads the version and the
environment through the same rows, so that the records of a start carry the
configured identity; a missing or invalid one leaves the library's default in
the records, and the parse then fails with its name.

The gRPC server listens on `0.0.0.0:19090` under `standard-routed` and on
`127.0.0.1:9090` under `hardened`. The report timeout is shorter than the
report interval, and the report interval is shorter than the freshness time,
so that a healthy process is never taken for a dead one.
