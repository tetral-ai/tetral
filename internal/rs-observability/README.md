# Shared Rust diagnostics

`tetral-observability` is the Rust half of Engine's observability library,
beside the Go library in `internal/workload` and the TypeScript library in
`internal/ts-observability`. It records by the Go library's
[recording rules](../workload/README.md#recording-rules) with the same record
fields, the same field allowlist, the same redaction, the same observability
tables and the same tracing rules, so a Rust service writes no third dialect of
records. It has no gRPC boundary code and no process runner; it writes the
record with which a process runner ends a command that failed.

The library installs a `tracing` subscriber. A Rust service records only
through `tracing` spans and events, `observe` and `write_failure`; it has no
other logger.

## Entry points

| Item | Use |
| --- | --- |
| `TelemetryOptions::new(service)` | Options: service, environment, version, `DiagnosticConfig`, the service's `Declarations`, the `UndeclaredPolicy`, the `RecordSink`, a `SpanExport` and the owned `tracing` target prefixes |
| `Telemetry::new(options)` | Starts the record writer and, when a span export is set, the span exporter; returns `InstallError::SpanExport` when the exporter cannot be built or started, as it returns an error for a malformed table |
| `Telemetry::install_global` / `install_scoped` | Makes the subscriber the process default, or the current thread's default until the guard drops |
| `DiagnosticConfig::from_process_env` / `from_env` | Reads the shared diagnostic variables, `DIAGNOSTIC_VARIABLES`; a `ConfigError` names its variable through `variable` |
| `Declarations::parse` / `Declarations::library` | A service's `observability.json`, and this library's own table |
| `observe(operation, fields)` / `observe_continuing(operation, fields, caller)` | Starts an `Observation`: one span, one duration sample and, on `end_handled`, one failure record |
| `Observation::end` / `end_handled` | Ends the observation with an outcome; `end_handled` also writes `<operation>.failed`, except for a rejection |
| `Rejection::new(point, cause)` / `CodedError::rejection` | Work that a pressure point refused: its outcome is `rejected`, as in Go and TypeScript, and it writes no failure record |
| `start_server_span(name, caller)` | A server span of the given name that continues the caller's trace, or starts one when the caller sent none, as Go's `StartServerSpan`; `set_string` and `set_failure` add attributes, and the span ends when it drops. Records written inside its `tracing` span carry its trace and span IDs |
| `start_root_span(name, link, fields)` / `start_child_span(name, fields)` | A `HeldSpan`: the first starts a new trace linked to the span of the given `Traceparent`, the second a child of the current span; the fields are its attributes and the context of the records written inside it. `in_scope` and `enters` run work inside it, `set` adds attributes, `traceparent` reads it, and `end` ends it at once though a task still holds it; otherwise it ends when its last holder drops. `in_current_span(future)` keeps the current span for a future that another task runs |
| `write_failure(event, code, cause, fields)` | The one entry that writes a failure record |
| `write_command_failure(failure)` | The record `workload.command_failed` of a process command that failed in a `ProcessPhase`, with the TypeScript library's fields and phase codes |
| `ServiceColdStart::begin(telemetry, started)` / `end_phase` / `fail` | The process's `service` cold start, with the TypeScript library's phases `config`, `dependencies` and `ready`: `cold_start.phase_started` and `cold_start.phase_completed` for each phase, one `cold_start.completed` with its outcome, and, when it completes, one sample of `cold_start_phase_seconds` for each phase and one `total` and one `engine` sample of `cold_start_seconds`. A failure records its code once; nothing changes the cold start after it ends |
| `write_command_defect(defect)` | The record `workload.command_failed` of a process command that a panic ended in a `ProcessPhase`: the code `panic`, the class `defect`, and the panic's source file and line as `code.file.path` and `code.line.number`; the panic's message is not written |
| `Cause::of(error)` / `NO_CAUSE` | A failure's shaped cause text |
| `Traceparent::parse` / `from_header_values` / `current_traceparent` | W3C trace context in and out |
| `Telemetry::registry` / `metrics_text` / `metrics` | The declared metric families and their Prometheus text, with the diagnostic counters and `process_rss_bytes`, read at each scrape through the one `/proc/self/status` the process holds open from `hold_process_status` or its first `Telemetry::new`, so a process that calls `hold_process_status` before it sandboxes itself still reads it; `metrics` gives a `Metrics` handle with the same `registry`, `samples`, `text` and `service`, which a task of the service may hold |
| `Telemetry::flush_records` / `flush_spans` / `shutdown` | Waits, within a budget, for queued records and spans |
| `redact_fields` | The shared field rules, applied to a list of fields |
| `RecordSink::stderr` / `writer` / `lines` | Where records go: standard error by default, any writer, or memory for tests |

## Design rules and their owners

| Rule | Owner |
| --- | --- |
| A record carries `time`, `level` in upper case, `event`, `msg` equal to `event`, the event's fields, `log.type`, `service.name`, `deployment.environment`, `service.version`, `service.instance.id`, `process.pid`, and `trace_id` and `span_id` inside a span | `Recorder` in `record.rs` |
| `time` is UTC with six fractional digits | `record_time` in `time.rs` |
| At most 64 fields, keys of at most 128 bytes, strings of at most 1,024 UTF-8 bytes, control characters replaced by spaces, fields outside the shared allowlist dropped, sensitive keys and token-shaped values redacted | `sanitize` in `fields.rs`, which reads the allowlist of the TypeScript library |
| A field keeps only a string, integer, number or boolean value, as Go keeps only a scalar kind; a value recorded with `?` or `%`, bytes and an error are written as `[REDACTED]` in the record and in the span, so record text as a `&str` or `String` | `FieldCollector` in `layer.rs` |
| The sensitive key and value patterns are the Go and TypeScript patterns written for Rust's `regex`; the shared redaction table holds both libraries to one output | `fields.rs` |
| An event, operation or metric family missing from the service's table, or from this library's table, is refused: under `UndeclaredPolicy::Panic` it panics, under `UndeclaredPolicy::Record` an event becomes `diagnostic.invalid_event` naming it, an operation is counted as `unknown_operation` and a family records nothing | `Tables` in `declarations.rs`, `Recorder`, `observe.rs`, `MetricRegistry` |
| A failure record is written only by `write_failure` or `end_handled`; its `error.class` and `error.message_safe` come from the code's declaration; a code outside the declaration, or an `ERROR` record or a record with error fields written outside the entry, becomes `diagnostic.invalid_event` | `Recorder::emit` in `record.rs`, `Shared::write_failure` in `observe.rs` |
| A cause keeps a URL's scheme, host and path, replaces control characters, replaces each credential by [Go's rule](../workload/README.md#failure-records) and is cut at 1,024 bytes | `shape_cause` in `failure.rs` |
| Records below the configured level are counted as filtered; repeated warnings and failures past the burst, the larger of `TETRAL_LOG_BURST` and the event's declared `burst`, are counted and summarized once per window as `diagnostic.suppressed`; a `recovery.event` closes its window early | `Recorder::limit` and `Recorder::admit` in `record.rs` |
| Records are queued, at most 64, and written by one writer; a full queue drops and counts | `Sink` in `sink.rs` |
| A metric family is created only from its declaration, with the declared type, label names, label values and buckets | `MetricRegistry` in `metrics.rs` |
| A gauge made by `MetricRegistry::oldest_wait` gives each of its series the age, on Tokio's clock, of the oldest wait that is open when the series is read, and 0 when none is. `OldestWait::begin` opens a wait and the `Wait` it returns closes it when dropped, so no caller computes or stores the age | `OldestWait` and `Wait` in `metrics.rs` |
| Spans are sampled parent-based with the configured ratio, queued at most 2,048, exported in batches of 256 every second over OTLP/gRPC with a 10-second timeout; a full queue drops and counts | `start_tracing` and `SpanQueue` in `spans.rs` |
| An `https` collector is reached over TLS that trusts the platform's roots, which `SSL_CERT_FILE` and `SSL_CERT_DIR` can name as Go's exporter reads them; an `http` collector over plaintext | `SpanExport::otlp` in `spans.rs` |
| The exporter is built before the export thread starts; an exporter that cannot be built, such as one for an `https` collector on a platform with no trusted root, fails the start and writes no record, where the Go library keeps its spans local; the export runtime is handed to its thread or shut down without blocking, so a caller on a Tokio task gets the same error as a synchronous caller | `SpanQueue::start` in `spans.rs`, `Telemetry::new` |
| A caller's trace continues only from exactly one valid `traceparent` value | `Traceparent::from_header_values` in `spans.rs` |
| Only events and spans whose `tracing` target starts with an owned prefix become records and spans; every other crate's are ignored | `RecordLayer::register_callsite` in `layer.rs`, `Shared::owns` in `telemetry.rs` |

## State owned

| State | Owner |
| --- | --- |
| The tables of the service and of this library | `Tables`, shared by the recorder, the layer and the registry |
| The limiter windows, at most 256, and the counts of emitted, dropped, filtered, suppressed and failed records | `Recorder` |
| The record queue and its writer thread `tetral-record-writer` | `Sink` |
| The span queue and its exporter thread `tetral-span-export` | `SpanQueue` |
| Each `tracing` span's fields and trace context | `SpanState`, kept in the span's extensions by `RecordLayer` |
| Metric series | `MetricRegistry` |
| The process's `service.instance.id`, one random ID drawn once and shared by every `Telemetry` of the process, as Go and TypeScript draw it once | `process_instance_id` in `telemetry.rs` |

## Threads, clocks and timers

`Telemetry::new` starts the thread `tetral-record-writer`, which writes queued
records and, every summary interval, writes the summaries of ended limiter
windows. When a span export is set, it builds the exporter in a
single-threaded Tokio runtime and then starts the thread `tetral-span-export`,
which runs that runtime with a one-second export timer and a ten-second export
timeout. The recorder reads the
wall clock for `time` and the monotonic clock for limiter windows; an
observation reads the monotonic clock for its duration. `wall_time` is that
one read of the wall clock, for a program whose own lints refuse the system
clock and which must state or read a time another process shares. `flush_records`,
`flush_spans` and `shutdown` block the caller for at most their budget.

## Where each concern lives

| File | Concern |
| --- | --- |
| `config.rs` | Diagnostic variables, their defaults and bounds; `OTEL_EXPORTER_OTLP_ENDPOINT` is refused unless it is a whole `http` or `https` URL with a host and, when it names one, a port of at most 65535; a host in brackets must be an IPv6 address and nothing but a port may follow it, as the TypeScript library's `URL` requires |
| `declarations.rs` | Observability tables and the undeclared-name policy |
| `fields.rs` | Field values, the allowlist and redaction |
| `failure.rs` | Cause text and its shaping |
| `record.rs` | Record rules, the failure entry and the limiter |
| `sink.rs` | Record queue and writer |
| `layer.rs` | The `tracing` layer that turns events into records and spans into trace spans |
| `observe.rs` | Observations and `write_failure` |
| `spans.rs` | Trace context, sampling, the span queue and export |
| `metrics.rs` | The metric registry and Prometheus text |
| `telemetry.rs` | Options, start, install, flush and shutdown |
| `time.rs` | Record time |
| `observability.json` | This library's own events, metric families and span template |
| `tests/` | The rules shared with the Go and TypeScript libraries, read from the shared tables in `internal/ts-observability/test-support`; the two rows of a gRPC call, a repeated `traceparent` and an undefined status number, are held at a server that receives the call, the Runtime's, in `services/agent-runtime/crates/testkit/tests/runtime_grpc_server.rs` |
