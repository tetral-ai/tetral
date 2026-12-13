# Running Tetral Engine on a server

The operator's handbook: from an empty machine to a serving Engine, then
upgrade, rollback, backup and restore. The [README](../README.md) covers a
developer's machine; this covers one Linux server under systemd, which is the
only way the Engine is run in staging and production. The files it installs
are in [`deploy/`](../deploy); what each `tetral-server` command does is in
[`internal/launcher`](../internal/launcher/README.md).

## A release

`make release GIT_VERSION=v1.0.0 CLI_MINIMUM=0.1.0 CLI_RECOMMENDED=0.1.0`,
on a clean tree, builds every program stamped with that version and writes
`dist/tetral-engine-v1.0.0-linux-amd64.tar.gz`, printing its SHA-256. A
version named `dev` or `local`, or holding `test` or `dirty`, is refused. The
archive holds:

| Path | What |
| --- | --- |
| `bin/tetral-entry`, `bin/tetral-agent-controller`, `bin/tetral-agent-runtime`, `bin/tetral-script-host`, `bin/gateway.js` | the five processes; `gateway.js` runs on Bun |
| `bin/codex-code-mode-host` | the program the Script Host starts for each Session's scripts |
| `bin/tetral-server`, `bin/tetral-auth-policy` | the operator's commands |
| `deploy/` | the systemd units, the reverse-proxy templates, `promote.sh` and `rollback.sh` |
| `bootstrap.md` | this handbook |
| `MANIFEST.json` | the version, the platform, Bun's required version (1.4.5), the lowest CLI version served and the recommended one, every program and every file with its SHA-256 and size |
| `checksums.txt` | the same checksums and the manifest's, for `sha256sum -c` |

Bun is not in the archive: install Bun 1.4.5 on the server, on the `PATH` the
units name. `bin/tetral-server verify-install` checks an unpacked release
before anything is started from it: every file against its checksum, no file
the manifest does not name, each program's `--version` against the
release's, and Bun's version. The release that runs in production is the
archive that ran in staging, compared by its SHA-256, never a second build.

## The database

PostgreSQL 18, reachable from the server. The Engine connects as one ordinary
account that owns its database; every process refuses to start as a superuser
or a `BYPASSRLS` role, because the isolation between workspaces is row-level
security:

```sql
CREATE ROLE tetral LOGIN PASSWORD '…' NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE;
CREATE DATABASE tetral OWNER tetral;
```

With a managed PostgreSQL, use its direct address, not a transaction-pooling
one: the processes hold `LISTEN` connections and session-level advisory
locks, which a transaction pooler drops. Give `init` the CA with
`--database-ca` so that every connection verifies the server; the address
then names the host by the DNS name in its certificate. Leave room for the
connections of all five processes in `max_connections`: 56 with the defaults,
76 while the Gateway replaces its pool, plus the operator's own
([`internal/dbconnect`](../internal/dbconnect/README.md)).

## First installation

As root, once:

```bash
useradd --system --home-dir /var/lib/tetral --create-home --shell /usr/sbin/nologin tetral
install -d -o root -g tetral -m 0750 /etc/tetral
install -d -o root -g root /opt/tetral
tar -xzf tetral-engine-v1.0.0-linux-amd64.tar.gz -C /tmp
cp /tmp/tetral-engine-v1.0.0-linux-amd64/deploy/systemd/tetral.env.example /etc/tetral/tetral.env
cp /tmp/tetral-engine-v1.0.0-linux-amd64/deploy/systemd/*.service /tmp/tetral-engine-v1.0.0-linux-amd64/deploy/systemd/tetral.target /etc/systemd/system/
install -D -m 0644 /tmp/tetral-engine-v1.0.0-linux-amd64/deploy/systemd/journald-tetral.conf /etc/systemd/journald.conf.d/tetral.conf
systemctl restart systemd-journald
```

The journal is then held to 2 GiB and 14 days and leaves 4 GiB of its disk
free. Each unit carries its own budget:

| Unit | `MemoryHigh` / `MemoryMax` | `TasksMax` |
| --- | --- | --- |
| `tetral-entry`, `tetral-agent-controller`, each `tetral-agent-runtime@` | 512 MiB / 768 MiB | 1024 |
| `tetral-gateway` | 768 MiB / 1 GiB | 1024 |
| `tetral-script-host` (its script processes included) | 3 GiB / 4 GiB | 4096 |

A unit uses no swap, writes no core file, and its journal lines past 20000 in
30 s are dropped by journald. A unit at `MemoryMax` is ended by the kernel
and restarted by systemd; in the Script Host the kernel ends one script
process, whose sessions end as lost, and the service goes on
(`OOMPolicy=continue`). The limits a server is expected to tune are written out in
`tetral.env` with their defaults; each is described in the README of the
process that reads it, the disk and Workspace limits in
[`services/entry`](../services/entry/README.md).

Edit `/etc/tetral/tetral.env` (mode 0640, group `tetral`): the public address
clients and machines reach (`TETRAL_COMPUTER_HUB_SERVER_URL`), the object
store (`TETRAL_BLOB_*`, [`internal/blob`](../internal/blob/README.md)), and
the CLI versions. A setting for one process alone goes in
`/etc/tetral/<process>.env` (`entry`, `agent-controller`, `gateway`,
`script-host`, `agent-runtime`); only the settings the launcher passes on
reach a process. Then, with the database address in the environment only for
this command:

```bash
sudo -u tetral env TETRAL_DATABASE_URL='postgres://tetral:…@db.internal/tetral' \
  /tmp/tetral-engine-v1.0.0-linux-amd64/bin/tetral-server --home /var/lib/tetral init --database-ca /etc/tetral/db-ca.pem
systemctl daemon-reload
systemctl enable tetral.target tetral-agent-controller tetral-gateway tetral-script-host tetral-agent-runtime@runtime-1 tetral-entry
/tmp/tetral-engine-v1.0.0-linux-amd64/deploy/promote.sh tetral-engine-v1.0.0-linux-amd64.tar.gz <its SHA-256>
```

`init` writes the home `/var/lib/tetral`: `settings.json` with the database
address, the five keys in `secrets/`, and the first Runtime's file. Then the
accounts, as on a developer's machine: `workspace create`, `provider-key add`
for each model provider, a vault and its credentials through the API, and a
machine connected with the CLI ([README](../README.md#getting-started),
[`protocol/README.md`](../protocol/README.md)).

## The units

`tetral.target` groups five services; each runs one process as
`tetral-server exec NAME`, which becomes that process with the environment
`start` would give it. systemd owns restart (`Restart=on-failure` after 2 s,
at most 4 starts in 10 minutes), and the processes write to the journal
(`journalctl -u tetral-entry`), not to `logs/`.

| Unit | Starts after | `TimeoutStopSec` | The process's own limit |
| --- | --- | --- | --- |
| `tetral-agent-controller` | the network | 60 s | 45 s |
| `tetral-gateway` | Agent Controller | 60 s | 35 s |
| `tetral-script-host` | Agent Controller | 630 s | 600 s for running scripts (`TETRAL_SCRIPT_HOST_DRAIN_LIMIT_MS`) |
| `tetral-agent-runtime@ID` | the three above, and before the entry | 60 s | 45 s (`TETRAL_RUNTIME_DRAIN_TIMEOUT_MS`) |
| `tetral-entry` | all the others | 60 s | 35 s, 40 s at the longest stream window |

A unit counts as started when `tetral-server status --wait 120 NAME` sees
the process ready, and as failed as soon as the process has ended, so each
unit starts against ready dependencies and a release that cannot start is
known within seconds.
`systemctl stop tetral.target` (and a restart, and a shutdown) stops them in
the reverse order, each stage only after the one before it has ended: the
entry, then the Runtimes, then the Script Host and the Gateway, then Agent
Controller. A process is sent SIGKILL only after its `TimeoutStopSec`, which
is longer than the time the process gives its own work to finish: an idle
stop takes well under a second, a stop under load as long as the work needs,
up to those limits. Whoever raises a process's limit in its `.env` raises the
unit's `TimeoutStopSec` with a drop-in by the same amount.

One Runtime is one instance, `tetral-agent-runtime@runtime-1`, named by its
file in `/var/lib/tetral/runtimes/`; another file and another enabled
instance add a Runtime.

`tetral-server --home /var/lib/tetral status` says at any time whether the
schema and each process are ready. `start` and `stop` are for a developer's
machine; on a server only systemd starts and stops processes.

## The reverse proxy

The entry listens on `127.0.0.1:7700` in plain HTTP. `deploy/proxy/` holds a
Caddy and an Nginx template that put TLS in front of it and keep what the
API needs: no buffering of responses (event streams), no read timeout on a
stream, bodies up to 512 MB (drive uploads), and `X-Forwarded-For` set to
the address the proxy itself saw, replacing whatever the client sent.
`TETRAL_TRUSTED_PROXIES` names the proxy's own address to the entry
(`127.0.0.1,::1` when the proxy runs on the same server); the entry then
limits token exchanges by the address the proxy forwarded, and without it by
the proxy's address, so that every client shares one budget.
`TETRAL_COMPUTER_HUB_SERVER_URL` is the public `https://` address; the entry
hands it to machines, so that they connect through the proxy and not to the
listening address.

## Upgrade and rollback

```bash
deploy/promote.sh tetral-engine-v1.1.0-linux-amd64.tar.gz <the SHA-256 staging recorded>
```

checks the archive against that SHA-256 and changes nothing when it differs;
unpacks it to `/opt/tetral/releases/`; runs `verify-install`; runs the new
release's `migrate` while the old release still serves; stops the target in
its order; points `/opt/tetral/current` at the new release and
`/opt/tetral/previous` at the old one; starts the target and waits, up to
180 s, until every process is ready or systemd reports a unit failed. If they
are not ready, it puts the old release back and starts it. The service is away from the stop to the readiness of the new
processes. Run as root, it runs each `tetral-server` command as the user
`tetral` (`TETRAL_USER` names another), so that the home stays that user's.

```bash
deploy/rollback.sh
```

swaps `current` and `previous` the same way. Neither script changes the
schema back: a release serves the schema of the release after it
([`database/README.md`](../database/README.md)), so the old programs run on
the new schema. That holds for one release back; a rollback over two
releases restores a backup instead.

## Backup and restore

What is lost when the whole machine is lost, and the bounds this handbook is
written for:

| | |
| --- | --- |
| Data loss accepted | what was written since the last backup: at most 24 hours |
| Time to serve again | 4 hours from the decision to restore, on a prepared empty machine |
| Frequency | one backup every night; one before each upgrade |
| Kept | 14 nightly backups and 8 weekly ones |
| Owner | the operator named in `/etc/tetral/OWNER`, who also receives the alert when a backup fails or the newest one is older than 36 hours |
| Not backed up | uploads still in transit (`data/drive-upload-stage/`, `.put-*` files), the logs and the journal, `run/` |

A backup is one consistent point of four things, copied off the machine:

1. **The database.** `pg_dump --format=custom` of the Engine's database, or
   the managed service's snapshot: either is one transaction-consistent
   point. Record the time it began.
2. **The objects the database names.** Rows name objects in the store (drive
   contents, attachments). The live system deletes objects, so a copy of
   "the bucket now" taken later than the dump can lack an object the dump
   names. Keep deleted objects recoverable for at least the retention of the
   backups: object versioning on the bucket with noncurrent versions kept 15
   days or more, or a nightly copy to a second bucket that the Engine's
   credentials cannot write. A restore reads objects as of the dump's time.
3. **The settings.** `/etc/tetral/`, `/var/lib/tetral/settings.json` and
   `/var/lib/tetral/runtimes/`.
4. **The keys.** `/var/lib/tetral/secrets/`: `role.key`, `role.pub`,
   `binding.key`, `vault.key`, `page-token.key`. Without `vault.key` no
   stored provider key or credential can be read, ever. Keep the copy
   encrypted and apart from the database's backup, and never regenerate a key
   on a restored machine.

To restore on an empty machine: install the same release as above without
running `init`; create the role and an empty database and `pg_restore` the
dump into it; put the objects back, or point `tetral.env` at the bucket
restored to the dump's time; put back `/etc/tetral/` and the home's
`settings.json`, `runtimes/` and `secrets/` (0600, owner `tetral`); then

```bash
sudo -u tetral /opt/tetral/current/bin/tetral-server --home /var/lib/tetral verify-restore
```

It fails, naming each problem, when the schema is not one the release
serves, a key is missing, `role.pub` is not `role.key`'s other half,
`vault.key` does not open every stored secret, or an object the database
names is not in the store. Start the target only when it passes. After the
start: an old Session's events read, a stored credential still works against
its provider, a drive file's bytes match, a machine reconnects with the CLI,
and a new message is answered.
