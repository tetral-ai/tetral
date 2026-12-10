# tetral

The `tetral` program belongs here: its commands, the assembly of the App
Server into one process, and the internal entry points that the App Server
runs as child processes of itself.

## Design rules

- Every command writes exactly one compact JSON object and a newline to
  stdout, and its records to stderr. It exits 0 with its result, or 1 with
  `{"error": {"code", "message"}}`; a message is fixed text, or names a path
  and the operating system's error, and never holds a key (`output`).
- Every command waits for its records to be written before it exits, at most
  `observe::EXIT_FLUSH_LIMIT`; after a shutdown, never past the shutdown's
  deadline, so that `tetral run` exits within it (`commands`, `server`).
- Run with `argv[0]` `codex-linux-sandbox`, it is Codex's sandbox helper
  (`codex_linux_sandbox::run_main`) and nothing else, decided before any
  argument is parsed: every sandboxed command runs this executable under that
  name. Before it starts `bwrap`, it refuses a `bwrap` on `PATH` that this
  user could have planted (`execution::isolation::planted_launcher`), with
  exit status 1 and the reason on stderr (`main`).
- Run with `argv[0]` `tetral-cwd-probe`, it is the App Server's directory
  probe and nothing else: it reads at most
  `session::probe_child::INPUT_MAX_BYTES` of stdin and writes the probe's one
  line to stdout (`main`).
- Run with `argv[1]` `__tetral-task`, it is a task's launcher entry inside
  the task's sandbox and nothing else, decided before any other argument is
  parsed (`execution::child`).
- `tetral --version` alone answers next, reading no environment variable and
  no file. Every other command runs the checks of `commands` in order (the
  arguments with the state root, `TETRAL_HOME` or else `.tetral` in `HOME`,
  the root checks of `state::private`, and an existing `config.toml` that
  must parse) before it does anything, and the first that fails
  ends it (`commands`).
- Its errors follow the error rule of `cli/README.md`.
- Its feature `test-seams` turns on `state/test-seams` and
  `execution/test-seams` for the builds of the cross-process tests and is
  never enabled in a release build (`Cargo.toml`). Under it, `argv[0]`
  `tetral-isolation-harness` runs one command through the isolation's check
  and launch (`execution::isolation::harness`) and writes its one answer
  line (`main`).

## Commands

- `tetral --version`: `{"cli_version":"<version>"}`, the package version.
- `tetral configure --from-stdin`: reads a bootstrap of at most
  65,536 bytes from stdin and checks it, creates a missing root and `run/`,
  takes the root's lock without waiting, removes the temporary files of
  interrupted replacements, migrates the legacy credential layout under the
  lock, and replaces
  `credentials/credentials.json`, then `config.toml`, which keeps its local
  options; it writes `{}`. It never reads `credentials/credentials.json`, so it replaces a
  missing or broken credential and a pair that disagrees. Conflicting legacy
  and current credential files require explicit resolution before configure.
- `tetral run [--idle-exit <duration>] [--from-stdin]`: with
  `--from-stdin`, first does what `configure --from-stdin` does; then runs the App
  Server in the foreground (`appserver`) until a shutdown, then writes the
  status as of its exit. It first raises its soft limit of open descriptors
  to the hard limit, at most 10,240, which its tool processes inherit; a
  failed raise is recorded as `server.descriptor_limit_not_raised` and the
  start goes on. Its records from the configuration phase on wait for
  the log file, which it opens once the start can no longer fail; one that
  cannot be opened is recorded as `log.file_open_failed`, and the App Server
  runs on. The command checks `--idle-exit`'s `<duration>`, a positive
  integer followed by `s`, `m` or `h`, with its other arguments; with it the
  App Server also exits once idle that long (`appserver::idle`), with exit
  code 0 and its status.
- `tetral run --container [--credentials-from-stdin] [--no-local-api]
  [--tool-user <uid>:<gid>]`, beside `--idle-exit`: Linux container mode, for a
  machine whose container a Computer Controller isolates. Tools run without
  bwrap, so a missing or replaced `bwrap` does not matter here, while
  without `--container` it still refuses every task with
  `sandbox_unavailable`. The ready says `isolation: "container_permissive"`
  with only the `direct` network mode, and every task whose `sandbox_policy`
  restricts anything is refused with `unsupported_policy`. The App Server
  makes itself undumpable before it reads any credential, so no tool
  process of its user that is not root reads its memory or traces it; tool
  processes get none of the App Server's `TETRAL_*` variables, none a task
  asks for and no descriptor beyond stdin, stdout and stderr, and
  `TETRAL_DRIVES` only when the mount is usable by the user they run as.
  Container mode needs one of two shapes that keep the credential from
  tools, or the argument check fails with `invalid_arguments`:
  - `--credentials-from-stdin`, for an on-demand container: the bootstrap is
    read from stdin as `configure` reads it and held only in memory. A
    missing root and `run/` are created; a root that holds a credential file
    fails with `invalid_configuration`, and an existing `config.toml` must
    name the bootstrap's `server_url` and `instance_id`. A renewal replaces
    the credential in memory only. `--no-local-api` then leaves the local
    API off: no socket directory and no socket are made, so `tetral status`
    and `tetral stop` find no App Server and SIGTERM stops it.
  - `--tool-user <uid>:<gid>`, for a persistent container that connected
    itself with `configure` or with `run --from-stdin`, which in container
    mode installs the bootstrap only after the App Server is undumpable: the
    App Server runs as root and keeps the private root and its credential,
    and every task drops to that user and group, other than root, with
    `no_new_privs`; its temporary directory is handed to that user and `T`
    gets mode `0711`. The FUSE mount is reachable
    only by the App Server's user, so the ready offers no mount and no task
    gets `TETRAL_DRIVES`.

  With an `http` `server_url` `tetral run` needs no CA certificate, in a
  container or outside one. With an `https` one it verifies Engine with the
  system's CA certificates, which in a container are the image's; where the
  system gives none, `tetral run` starts nothing and fails with `io_failed`,
  whose message names the CA certificates.

  `--credentials-from-stdin`, `--no-local-api` and `--tool-user` without
  `--container`, `--from-stdin` beside `--credentials-from-stdin`, since the
  one installs the bootstrap on disk and the other keeps it only in memory,
  `--container` on macOS, a `--tool-user` that is not two decimal IDs or
  names root, and `--tool-user` from a process that is not root fail the
  argument check with `invalid_arguments`.
- `tetral diag --output <path>`: writes a `tar.gz` with mode
  `0600` holding the root's log files (`logs/`), `config.toml`,
  `system.json` and the App Server's `status.json` and `metrics.txt`, or
  `status.json` `{"server_state": "not_running"}` alone when no App Server
  answers both within five seconds; it takes no lock, so it runs beside an
  App Server. Both current and legacy credential locations are read only for
  connection-key redaction, without migration. For each key,
  every entry is searched, also for `tetral_ck_`; a match fails with
  `io_failed` naming the entry and leaves no file. A relative or existing
  `--output` fails the argument check with `invalid_arguments`.
- `tetral status` and `tetral stop`:
  `GET /v1/status` and `POST /v1/shutdown` through the SDK, writing the status
  or `{}`; `server_not_running` when no App Server is listening. One five-second
  deadline covers connecting through receipt of the complete HTTP response,
  including its body; expiry returns `server_not_responding`. `stop`
  succeeds after receiving the complete `202` response. This confirms that
  shutdown was accepted; `tetral run` can still be finishing cleanup and
  holding the root lock when `stop` returns.
- `tetral drives enable`: see `src/drives.rs` below.
- `tetral mcp add <name> -- <program> [<argument>...]`, `tetral mcp add <name>
  --url <url>`, `tetral mcp remove <name>` and `tetral mcp list`: a name is 1
  to 64 ASCII letters, digits, `_` or `-`; the program an absolute path, it
  and its arguments in UTF-8; the URL `http` with the host `localhost`,
  `127.0.0.1` or `[::1]`; anything else fails the argument check with
  `invalid_arguments`. `add` and `remove` need `config.toml`
  (`invalid_configuration` without it), take the root's lock without waiting
  (`server_running` while an App Server or another command holds it), refuse
  a name already recorded or not recorded with `invalid_arguments`, and
  replace `config.toml` atomically, writing `{}`. `list` takes no lock and
  writes `{"servers": {<name>: {"command", "args"} | {"url"}}}`. The App
  Server reads the servers only when it starts.
- `tetral cache clean`: deletes every blob of `cache/blobs/`,
  the committed drive content cached on the machine, and writes
  `{"blobs_removed": <count>, "bytes_removed": <bytes>}`. With an App Server
  answering on the root's socket it sends `POST /v1/cache/clean` through the
  SDK, so the Content cache owner deletes them; an answer other than `200`
  fails with `io_failed` and the answer's message. With the socket missing
  or refusing, it takes the root's lock and deletes them itself, failing
  with `server_running` while another process holds the lock. Changes not
  yet committed are not in the cache and stay.

## Where things are

- `src/main.rs`: `main`, the sandbox helper's dispatch, and the entry points
  of the directory probe and of the isolation harness. Past
  `--version`, it first checks the test harness
  (`state::seams::check_harness`).
- `src/commands.rs`: the command line and the checks every command runs.
- `src/server.rs`: `run`, `status` and `stop`, and the codes of their
  failures.
- `src/diag.rs`: `diag`, its entries, the key search and the archive.
- `src/configure.rs`: `configure`, its commit with the barriers
  `configure.locked`, `configure.credentials_replaced` and
  `configure.config_replaced`, and the in-process tests of a commit stopped
  at each.
- `src/drives.rs`: `drives enable`, which takes the root's lock and on
  Linux changes nothing; on a Mac it mounts the test drive at
  `run/drives-enable`, has its child `tetral-drives-check` read the file
  until the read returns or a signal arrives, which kills the child,
  records `drives_enabled = true` only after a read that succeeds, and
  always force-unmounts the test drive.
- `src/mcp_servers.rs`: `mcp add`, `remove` and `list`.
- `src/cache.rs`: `cache clean`.
- `src/output.rs`: the error codes, `CommandError` and the one result object.
