# Running Tetral Engine on a server

The operator's handbook: from an empty machine to a serving Engine, then
upgrade, rollback, backup and restore. The [README](../README.md) covers a
developer's machine; this covers one Linux server under systemd, which is the
only way the Engine is run in staging and production. The files it installs
are in [`deploy/`](../deploy); what each `tetral-server` command does is in
[`internal/launcher`](../internal/launcher/README.md).

## A release

`make release GIT_VERSION=v1.0.0 CLI_MINIMUM=0.1.0-alpha.1 CLI_RECOMMENDED=0.1.0-alpha.1`,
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
cp /tmp/tetral-engine-v1.0.0-linux-amd64/deploy/systemd/*.service /tmp/tetral-engine-v1.0.0-linux-amd64/deploy/systemd/*.timer /tmp/tetral-engine-v1.0.0-linux-amd64/deploy/systemd/tetral.target /etc/systemd/system/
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
store (`TETRAL_BLOB_*`, [`internal/blob`](../internal/blob/README.md)). The
entry holds machines to the lowest and the recommended CLI versions of the
release's `MANIFEST.json`; `TETRAL_COMPUTER_HUB_MIN_CLI_VERSION` and
`TETRAL_COMPUTER_HUB_RECOMMENDED_CLI_VERSION`, set together, replace them. A
setting for one process alone goes in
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
address, the five keys in `secrets/`, and the first Runtime's file. The
accounts, the model keys and the first machine follow once the units serve
([The first Session](#the-first-session)).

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

## The first Session

Before the first real key, a rehearsal can run every step here with no model
costs through the free endpoint of
[the fake provider](../integration/fakeprovider/README.md#the-free-endpoint-of-a-releases-rehearsal).

With the units running and the proxy in front, one Session proves the server
from end to end. `$ENGINE` is the public address and `$KEY` the workspace's
API key, which every request carries as `X-Api-Key`.

1. **A workspace.** `sudo -u tetral /opt/tetral/current/bin/tetral-server --home /var/lib/tetral workspace create my-team`
   prints the workspace's first API key, once; it is stored nowhere readable.
2. **A model's key.** The platform key pool serves the platform-hosted
   providers (`anthropic`, `openai`, `deepseek`, `stepfun`, `minimax`) for every
   workspace. MiniMax's key is a pay-as-you-go API key of platform.minimax.cn,
   never a person's M Plan subscription key:
   `sudo -u tetral /opt/tetral/current/bin/tetral-server --home /var/lib/tetral provider-key add openai < openai-key.txt`.
   A workspace that brings its own key, which providers the platform does not
   host need, puts it in a vault:

   ```bash
   curl -s "$ENGINE/v1/vaults" -H "X-Api-Key: $KEY" -H 'Content-Type: application/json' \
     -d '{"display_name":"models"}'
   curl -s "$ENGINE/v1/vaults/$VAULT/credentials" -H "X-Api-Key: $KEY" -H 'Content-Type: application/json' \
     --data-binary @credential.json
   ```

   where `credential.json` is
   `{"display_name":"zai","auth":{"type":"provider_api_key","provider_id":"zai","access_mode":"user_api_key","token":"…"}}`,
   a file so that the key stays off the command line. The answer shows no
   secret, then or later. Such a key goes to the provider's standard API. A key
   of a coding plan is billed and served at another address: register that
   address as a [provider endpoint](#provider-endpoints) and name it in the
   credential's `auth.endpoint_id`.
3. **A computer.** `POST /v1/instances` with
   `{"name":"build-1","isolation":"sandboxed","credential":{}}` registers a
   machine and answers its `instance` and a `credential` whose
   `connection_key` it shows once. On the machine, the CLI reads the
   bootstrap `{"server_url","instance_id","credential_id","connection_key","expires_at"}`
   on its standard input, `server_url` being `TETRAL_COMPUTER_HUB_SERVER_URL`:
   `tetral run --from-stdin < bootstrap.json` keeps it and serves until
   stopped ([`cli/crates/tetral`](../cli/crates/tetral/README.md)). On Linux,
   `sandboxed` runs each command under the `bwrap` that the CLI's release
   carries beside `tetral` ([`cli/README.md`](../cli/README.md)).
4. **An Agent and a Session.** `POST /v1/agents` with
   `{"name":"first","model":"openai/gpt-6.2-sol"}`, then `POST /v1/sessions` with
   `{"agent":"<agent id>","vault_ids":[],"computers":[{"instance_id":"<instance id>"}]}`.
   A model of a provider the platform does not host needs
   `"vault_ids":["<vault id>"]` and `"providers":{"zai":{"credential_id":"<credential id>"}}`.
5. **A message.** `POST /v1/sessions/$SESSION/events` with
   `{"events":[{"type":"user.message","content":[{"type":"text","text":"Run uname -a and tell me the kernel."}]}]}`.
   `GET /v1/sessions/$SESSION/events` then lists the command's call and
   result, an `agent.message` and `session.status_idle`. A Session that does
   not reach idle is read as [below](#a-session-that-does-not-move).

## Provider endpoints

The operator may send the keys of chosen workspaces to an address of its own
in place of the provider's. It is off until `TETRAL_PROVIDER_ENDPOINTS_FILE`
in `/etc/tetral/tetral.env` names the file by its absolute path; the entry and
the Gateway both read it. Keep the file in `/etc/tetral/` (mode 0640, group
`tetral`), where the backup's settings include it. It holds addresses and
model names, never a key:

```json
{"endpoints": {"team-one": {
  "provider_id": "stepfun",
  "base_url": "https://models.example.internal/v1",
  "models": {"stepfun/step-5": "the-name-the-address-knows"},
  "allow": [{"workspace_id": "<workspace id>", "metadata": {"team": "one"}}]
}}}
```

- The ID is 1 to 64 lowercase letters, digits and hyphens and never a
  provider's ID. `base_url` has the form of the provider's own address in the
  Gateway's catalog, https, with no credentials, query, fragment or trailing
  slash. `models` maps each public model the address serves to the name sent
  there. Each `allow` rule is a workspace and the metadata pairs a credential
  must carry; a rule with no metadata admits the whole workspace. A file the
  entry or the Gateway refuses stops it at start; a reload of it changes
  nothing.
- An OpenAI endpoint needs the Responses API: a key bound to the base
  `https://models.example.test/team/v1` asks
  `https://models.example.test/team/v1/responses` and nothing outside
  `/team/v1`. `/v1` is added to a base that does not end in it. Kimi's coding
  address `https://api.kimi.com/coding/v1` speaks Messages and is the way to
  Kimi K3.2 Flash, which the standard API does not serve; GLM's is
  `https://api.z.ai/api/coding/paas/v4`. The effort a developer chose is sent to
  every endpoint alike.
- A workspace stores a key there with `auth.endpoint_id`. The credential's
  workspace and metadata must meet exactly one rule: the key is bound to that
  rule and to `base_url`, a rotation keeps both, and the credential's metadata
  can no longer drop or change a pair of the rule. A key never moves; another
  endpoint takes a new credential.
- A Session may use the key only in that workspace, with metadata that holds
  every pair of the rule, and only for models the endpoint maps; its metadata
  can no longer drop or change such a pair. The Gateway checks the same at each
  model request and sends the key only to `base_url`, never to the provider's
  own address and never a platform key in its place.
- After a change of the file's contents, have the entry and the Gateway take
  it, with no restart:

  ```bash
  systemd-run --wait --pipe --uid=tetral -p EnvironmentFile=/etc/tetral/tetral.env \
    /opt/tetral/current/bin/tetral-server --home /var/lib/tetral reload-endpoints
  ```

  It reads the file named in `tetral.env` as the units do and checks it. It
  signals nothing when the file is refused, or when a process does not answer,
  was started without the setting or is not the process of this home; it checks
  the entry, then the Gateway, and stops at the first that fails, also with
  `--check`. Otherwise it sends both a `SIGHUP` and succeeds only when both
  serve the bytes it read: `provider endpoints <digest> active in entry and
  gateway`. Any other outcome fails and names each process's endpoints. A
  process that serves other bytes, because it refused the file and kept its
  last one or read another file, is named with the risk it leaves, such as `the
  gateway still sends keys under endpoints <digest>: a rule the file no longer
  holds may still be used`. `--wait` (30 s) is the timeout of each request to a
  process and, after the signal, the window in which the command starts new
  requests until both confirm; a request still under way when that window ends
  can return and count, so the command can take longer. One that has not
  confirmed is named with the endpoints it last served, and what it serves then
  is unknown: its reload may still finish later. Fix the cause and run the
  command again until it succeeds. `--check` only reads: it signals nothing and
  says what each serves now. Under `tetral-server start`, run it with the
  environment the processes started with. The entry and the Gateway take
  `SIGHUP` as this reload, never as an end.
- A model request already sent finishes. Every later one, also the next one of
  the same turn, is checked under the endpoints the Gateway serves then, and a
  new key or Session under those the entry serves. Removing a key's rule,
  changing the rule's workspace or metadata, or changing the endpoint's
  `base_url` stops the key: its next model request ends the turn with
  `session.error` `credential_unavailable` and nothing is sent. Putting the
  rule and address back as they were makes it usable again. A Kimi Session with
  no effort of its own runs at the effort of its address, which the Engine knows
  only for Kimi's own: from an address of yours it can take another key of the
  same address and model name, but none of the new ones.
- Changing only the upstream name of a Kimi model at an address of yours stops,
  in the same way, the Sessions there that have no effort of their own: the
  Engine cannot tell whether the model of the new name runs at the same effort.
  New Sessions, those with an effort of their own and those created before
  efforts were stored are asked under the new name. To let the others go on, keep
  the old name in the file under a second endpoint ID and have them take a key of
  it, or put the name back.
- Turning endpoints on, setting `TETRAL_PROVIDER_ENDPOINTS_FILE` where it was
  unset, or changing the path it names takes one restart (`systemctl restart
  tetral.target`): a reload reads the path each process started with. A file of
  `{"endpoints": {}}` keeps them on with none configured, so that later
  changes take only a reload.
- The Approval Reviewer of such a Session uses the platform key pool, as every
  Reviewer does, so a review sends the transcript to the platform's provider.
- Turn endpoints on only once the release that brings them is current and
  serves, after its promotion succeeded. Every published release that serves
  the schema of that release knows endpoints, and alpha.4 serves no part of it:
  going back past it is the restore of the backup taken before that upgrade.
  The Gateway of a build without endpoints would find no key where it reads an
  ordinary one, so the key is never sent there; its entry would not keep a key's
  binding through a rotation, which is why such a build is no rollback target.

## Upgrade and rollback

```bash
deploy/promote.sh tetral-engine-v1.1.0-linux-amd64.tar.gz <the SHA-256 staging recorded>
```

checks the archive against that SHA-256, unpacks it into
`/opt/tetral/releases/`, runs `verify-install` and asks systemd which units
belong to `tetral.target`. A directory of the same name there is used only
when every file, link and mode in it is the archive's. If any of these checks
fails, the running release is not touched. Then the script:

1. **Stops every Engine unit and waits for it.** The stop names
   `tetral.target` and each member: the entry, every Runtime instance, the
   Script Host, the Gateway and Agent Controller, also one that runs without
   being enabled. The backup units are not among them. systemd keeps
   [the order above](#the-units). The script goes on only once each member is
   inactive or failed and has no process. If one is left, it exits with an
   error before the migration and leaves `current` as it was.
2. **Runs the new release's `migrate`** and points `/opt/tetral/current` at
   the new release.
3. **Starts the same units and checks which release runs.** Within 180 s
   `tetral-server status` must report the schema and every process ready, and
   each unit's process must run from the new release: `/proc/<pid>/exe` is
   the program in its `bin/`, and for the Gateway, which Bun runs, the
   command line names its `bin/gateway.js`. A process that is ready but
   belongs to another release fails the promotion at once, as does a unit
   that systemd reports failed.

The service is away from the stop to the readiness of the new processes. An
idle stop takes seconds. Under load the stop can take as long as the units'
`TimeoutStopSec` allow, 13.5 minutes in all with the values above.

When the migration or the check fails, the script stops the new processes the
same way and asks the release before, with its `tetral-server status schema`,
whether it serves the schema. If it does, the script puts it back, starts it and
checks it the same way. If it says the schema does not match it, as alpha.4 says
of a database the release after it migrated, the script leaves the new release
current and its units stopped: fix what kept it from becoming ready and promote
it again, or restore the backup taken before the upgrade. If the check gives no
answer, for example when the database cannot be reached, the script says so and
also leaves the new release current and stopped, since an unknown answer never
puts an older release back: once the check can run, `deploy/rollback.sh` puts
the release before back if it serves the schema. It exits with an error in each
case, even when that release serves again, and never restores a backup itself.
On a first installation there is no release to put back, and the units stay
stopped.

`/opt/tetral/previous` names the release to roll back to: after a promotion the
release that served before it while that release's own `tetral-server status
schema` accepts the database, after a failed one whose check gave no answer
that release, after any other failed one the `previous` it had, and no release
when the schema has moved past it. Run as
root, it runs each `tetral-server` command as the user `tetral`
(`TETRAL_USER` names another), so that the home stays that user's.

Promoting the release that is already current changes nothing. It succeeds
only when every unit is ready and runs from that release. Otherwise it lists
the units that do not and exits with an error.

```bash
deploy/rollback.sh
```

swaps `current` and `previous` with the same stop and the same check of the
processes, and changes nothing unless `previous` answers that it serves the
schema the database has: a refusal and a check that cannot run both leave
everything as it is. If the release it starts fails the check, the script leaves it
as the current one, with its processes as they are for inspection. Neither
script changes the schema back: a release serves the schema of the release
after it ([`database/README.md`](../database/README.md)), so the old programs
run on the new schema. That holds for one release back; a rollback over two
releases restores a backup instead. During the alpha one upgrade breaks it:
v0.1.0-alpha.4 does not serve the schema of the release after it, which
changes a constraint of its key table
([internal/storage](../internal/storage/README.md#platform-provider-keys)).
Take a backup just before that upgrade (`systemctl start tetral-backup`, and
wait for it to succeed); going back to alpha.4 afterwards is the
[restore](#backup-and-restore) of that backup, which loses what was written
since. A release's schema check covers its tables and constraints, not what a
later release keeps inside encrypted values, so only published releases are
rollback targets: a build of a commit between two of them can pass the check
without knowing such data, as with keys bound to
[provider endpoints](#provider-endpoints). The workflow `promote` runs either script
on a server over SSH when started by hand ([CI](testing.md#ci)).

### Before the upgrade that brings effort levels

| What changes at the upgrade | What to do |
| --- | --- |
| An OpenAI key bound to an endpoint of yours was refused by the Gateway of v0.1.0-alpha.6 before it was sent. It now works, so the Sessions that use it send their conversation to that address | review the OpenAI endpoints and their `allow` rules; take out those you do not want used |
| A new Kimi or GLM key with no `auth.endpoint_id` goes to the standard API, where it is billed apart from a coding plan | register the coding address for those who bring keys of a plan |
| Kimi and GLM keys stored before stay at the coding address, also after a rotation | nothing; a Session moves with a change of its credential |
| Such a key is no longer rotated by a request that repeats the provider's ID, `{"auth":{"endpoint_id":"moonshotai","token":"…"}}` or the same with `zai`. v0.1.0-alpha.6 took it; now the ID names the standard API, so it is refused with `400` "auth.endpoint_id is immutable and this credential has none: leave it out to change only the token". The old token stays in use at the coding address | before the upgrade, have clients rotate with the token alone, `{"auth":{"token":"…"}}`, which every release takes for every key. A key stored after the upgrade also takes its provider's ID |
| A Session on a key of an endpoint of yours, created before the upgrade with a Kimi model, cannot change to another key: no record says under which model name it was asked, and so at which effort | put the new key's token into the credential it has, or create a new Session |
| A new Kimi key with no `auth.endpoint_id` cannot pay for Kimi K3.2 Flash, which the standard API does not offer: such a Session is refused with `403` | register an address that offers it, and have the key name it |
| Answers of `/v1` have new fields: `model.effort` and `model_effort_source` of an Agent, `effort` and `default_effort` of a model, and `auth.endpoint_id` of a new Kimi or GLM key. Requests of before are taken as they were, but for the rotation and the Kimi keys above | update a client that refuses fields it does not know |
| The Approval Reviewer's requests carry `TETRAL_RUNTIME_APPROVAL_REVIEWER_EFFORT` in cases where it was left out: `max` on an OpenAI model, and `low`, `high` or `max` on a Kimi model. `none` is no longer sent to GPT-6.2 Astra or Sol, which do not take it | nothing with the default, GPT-6 Luna at `low`; else check the level you set |

Back on v0.1.0-alpha.6, that release serves what it can serve as it was asked
and sends nothing for the rest:

| Session | On v0.1.0-alpha.6 |
| --- | --- |
| every effort is the Engine's default and each key is one that release knows, also after a change of credentials | runs on, at the same address and effort |
| an effort of the Session's own, or a key whose address decided it | takes messages and leaves them queued; no model is asked |
| its Agent, or one it lists, has an explicit effort | refuses messages and new Sessions with `400`, naming the model |
| an OpenAI key on an endpoint | the turn ends with an error; nothing is sent |

Once the later release is current again, the queued messages are delivered at
the effort and address the Session has, and refused ones can be sent again.

### When the units do not all run the current release

The scripts name each unit that is down or runs another release. Read that
unit's journal first. Then restart the units on the release that `current`
names:

```bash
readlink /opt/tetral/current
systemctl reset-failed 'tetral-*'
systemctl restart tetral.target
```

`reset-failed` clears the limit on starts of a unit that failed too often.
The restart replaces the process of every unit that runs and starts the
enabled ones that are down. Then run `promote.sh` again with the archive of
the current release and its SHA-256. It changes nothing and succeeds only
when every unit is ready and runs from that release. Use the restart, not a
stop and a start: `systemctl stop tetral.target` alone returns before the
units have ended, and a start right after it can leave old processes running.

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

`tetral-backup.timer` runs `tetral-backup.service` every night between 03:00
and 03:30, and at the next start when the server was off. The service runs
`/etc/tetral/backup`, the operator's own executable that takes the four
things below and copies them off the machine, and after it, whatever its end,
`deploy/backup-mark.sh`, which writes the result for node_exporter
(`tetral_backup.prom`, below): the time of the run, whether it succeeded, and
the time of the last success. Enable the timer once the script is in place,
`systemctl enable --now tetral-backup.timer`; before an upgrade,
`systemctl start tetral-backup`.

A backup is one consistent point of four things, copied off the machine:

1. **The database.** `pg_dump --format=custom` of the Engine's database, or
   the managed service's snapshot: either is one transaction-consistent
   point. Record the time it began.
2. **The objects the database names.** Rows name objects in the store (drive
   contents, attachments). The live system deletes objects, so a copy of
   "the bucket now" taken later than the dump can lack an object the dump
   names, and an object deleted while the dump runs or just after it is one
   the dump names. Keep every deleted object recoverable for longer than the
   oldest kept backup can be: object versioning on the bucket with
   noncurrent versions kept 64 days or more, the 8 weekly backups and a week
   beside them. A restore reads objects as of the dump's time.
3. **The settings.** `/etc/tetral/`, `/var/lib/tetral/settings.json` and
   `/var/lib/tetral/runtimes/`.
4. **The keys.** `/var/lib/tetral/secrets/`: `role.key`, `role.pub`,
   `binding.key`, `vault.key`, `page-token.key`. Without `vault.key` no
   stored provider key or credential can be read, ever. Keep the copy
   encrypted and apart from the database's backup, and never regenerate a key
   on a restored machine. `init` records in the database a fingerprint of
   each key (an HMAC-SHA-256 keyed by the key, from which the key cannot be
   read back), so the database's backup says which keys belong to it.

To restore on an empty machine, as root, in this order, with the archive of
the release that made the backup and the SHA-256 staging recorded for it:

1. **The release, checked.** Run the commands of
   [First installation](#first-installation) up to
   `systemctl restart systemd-journald`, except the copy of
   `tetral.env.example`: put back the files of `/etc/tetral/` instead
   (`tetral.env` mode 0640, group `tetral`). Then check the archive and the
   release unpacked from it:

   ```bash
   echo '<its SHA-256>  tetral-engine-v1.0.0-linux-amd64.tar.gz' | sha256sum --strict -c -
   /tmp/tetral-engine-v1.0.0-linux-amd64/bin/tetral-server verify-install
   ```

2. **The database.** Create the role and an empty database as
   [above](#the-database) and `pg_restore` the dump into it.
3. **The objects.** Put them back into `/var/lib/tetral/objects/` (owner
   `tetral`), or point
   `tetral.env` at the bucket restored to the dump's time.
4. **The home.** Put back `settings.json`, `runtimes/` and `secrets/` into
   `/var/lib/tetral` (owner `tetral`, folders 0700, files 0600) and nothing
   else. Never run `init` on a restored machine: it would write a new key in
   place of a missing one. `logs/`, `run/` and `data/` are not in the backup;
   the release's `migrate` makes them, owner-only.
5. **Verify, before anything starts**, with the checked release's own
   program:

   ```bash
   systemd-run --wait --pipe --uid=tetral -p EnvironmentFile=/etc/tetral/tetral.env \
     /tmp/tetral-engine-v1.0.0-linux-amd64/bin/tetral-server --home /var/lib/tetral verify-restore
   ```

   It reads `tetral.env` as the units do, so it checks the bucket the
   restored processes will use; its last line names the bucket or folder it
   checked. It fails, naming each problem, when the schema is not one the
   release serves, a key is missing, `role.pub` is not `role.key`'s other
   half, a key is not the one whose fingerprint the database recorded,
   `vault.key` does not open every stored secret, a stored secret or an
   object's name cannot be read, or an object the database names is not in
   the store. It starts nothing and makes no `logs/`, `run/` or `data/`:
   correct what it names and run it again. Go on only when it passes.
6. **Migrate, switch, start.**

   ```bash
   systemctl daemon-reload
   systemctl enable tetral.target tetral-agent-controller tetral-gateway tetral-script-host tetral-agent-runtime@runtime-1 tetral-entry
   /tmp/tetral-engine-v1.0.0-linux-amd64/deploy/promote.sh tetral-engine-v1.0.0-linux-amd64.tar.gz <its SHA-256>
   systemctl enable --now tetral-backup.timer
   ```

   with one `tetral-agent-runtime@ID` for each file in `runtimes/`.
   `promote.sh` checks the archive again, runs `migrate`, which finds the
   dump's schema already the release's and makes `logs/`, `run/` and
   `data/`, points `/opt/tetral/current` at the release and starts the
   target, as on a first installation. The last line enables the nightly
   backup, with the `/etc/tetral/backup` put back in step 1, once the
   promotion has started the Engine; without it the restored machine takes
   no backup.

After the start: an old Session's events read, a stored credential still
works against its provider, a drive file's bytes match, a machine reconnects
with the CLI, and a new message is answered.

## Alerts

One channel tells the owner when the server needs a person: Prometheus,
Alertmanager and node_exporter on the same server (the Debian and Ubuntu
packages `prometheus`, `prometheus-alertmanager` and
`prometheus-node-exporter`), set up from `deploy/observability/`:

- `prometheus.yml` scrapes the five processes on `127.0.0.1` at the default
  port base 7700 (the entry's metrics port, Agent Controller, the Gateway,
  the Script Host and `runtime-1`) and node_exporter; a Runtime added later
  adds its HTTP address under the job `tetral`.
- `tetral-alerts.yml` goes to `/etc/prometheus/`;
  `promtool test rules tetral-alerts.test.yml` checks it.
- `alertmanager.yml` goes to `/etc/prometheus/alertmanager.yml` with the
  owner's address and the SMTP account, its password in the file it names.
- node_exporter reads `tetral_backup.prom` from its textfile directory,
  `/var/lib/prometheus/node-exporter` (`TETRAL_BACKUP_METRICS_DIR` of
  `tetral-backup.service` moves it).

An alert is mailed once, grouped with the others of its name, again every
12 hours while it holds, and once more when it ends. While a process is down
its consequences (not ready, stalled Sessions, internal errors) are held
back.

| Alert | When | First look |
| --- | --- | --- |
| `TetralProcessDown` | a process has not answered for 5 minutes | `systemctl status tetral-NAME`, `journalctl -u tetral-NAME -n 200`, `tetral-server --home /var/lib/tetral status` |
| `TetralProcessNotReady` | a Runtime or the Gateway answers but has not been ready for 5 minutes | `tetral-server status`, the unit's journal |
| `TetralSessionStalled` | a Session has owed work at every scan for 10 minutes | the next section |
| `TetralInternalErrors` | a developer was answered `internal error` in the last 15 minutes, by cause | `journalctl -u 'tetral-*' --since -1h -o cat \| grep session.internal_error` names the Session and the cause |
| `TetralDiskFilling` | a disk has been more than 80% full for 10 minutes | the entry refuses writes below `TETRAL_DISK_STOP_FREE_BYTES` ([`services/entry`](../services/entry/README.md)); free space or grow the disk first |
| `TetralDiskGrowthStopped` | the entry refuses what would store, because a disk it watches fell below `TETRAL_DISK_STOP_FREE_BYTES` and does not yet have one and a half times it free, whatever its size | `journalctl -u tetral-entry -o cat \| grep disk.growth` names the folder and its free bytes; free space or grow the disk, and the entry takes writes again once one and a half times the floor is free, or once the floor itself is free after the entry restarts |
| `TetralMemoryLow` | less than 10% of the memory has been available for 10 minutes | `systemctl status 'tetral-*'` shows each unit's memory against its budget above |
| `TetralBackupFailed` | the last backup failed | `journalctl -u tetral-backup`, then `systemctl start tetral-backup` |
| `TetralBackupStale`, `TetralBackupNeverTaken` | no backup has succeeded for 36 hours | `systemctl list-timers tetral-backup.timer` |

## A Session that does not move

Within two minutes of `TetralSessionStalled`, as root:

1. **Name it.**
   `journalctl -u tetral-agent-controller --since -1h -o cat | grep delivery.session.stalled`
   gives its `workspace.id` and `session.id`.
2. **Export it.**
   `sudo -u tetral /opt/tetral/current/bin/tetral-server --home /var/lib/tetral export SESSION > /root/SESSION.json`
   writes its threads, inputs, bindings and events without any text, tool
   input or output, or key, and
   `journalctl -u 'tetral-*' --since -1h -o cat | grep SESSION` its records
   (on a server they are in the journal, not in the export).
3. **Read it.** The alert counts a Session that owed work at every scan, which
   a busy Session given new work faster than it finishes does too. Export it
   again a minute later: if it holds more `committed` inputs or more events,
   it moves and is a backlog, not stalled; contain nothing and watch for
   `delivery.session.resumed`. A Session that waits for its developer is not
   stalled: its newest event is `session.status_idle` with `requires_action`,
   its inputs are `committed`, and the alert never names it. A stalled one has
   an input
   `queued` or `delivering`:
   - with no binding and `delivery.step` records that say `waiting`: no
     Runtime takes it; `tetral-server status` and the Runtimes' journal;
   - with `delivery_tries` rising and `delivery.step.failed` records: its
     calls fail, for the cause their `error.code` names; at 10 tries the
     input ends with `internal error` by itself;
   - with a thread whose `recovery_id` is set: its Runtime was lost and the
     recovery is what is owed.
4. **Contain it.** With a key of its workspace
   (`tetral-server api-key create WORKSPACE containment`, revoked after),
   interrupt it:
   `curl -X POST https://engine.example.com/v1/sessions/SESSION/events -H "x-api-key: KEY" -H "content-type: application/json" -d '{"events":[{"type":"user.interrupt"}]}'`.
   An interrupt goes ahead of every other work, and its last try ends the
   thread. Once the Session shows `idle`, an archive
   (`POST /v1/sessions/SESSION/archive`) stops it for good and voids the
   inputs it has not started. The interrupt waits too when no Runtime takes
   the Session; then the cause is the Runtimes, not the Session.
5. **See the others move.** At the next scan
   `tetral_agent_controller_stalled_sessions` is 0 and
   `delivery.session.resumed` names the Session, and
   `journalctl -u 'tetral-agent-runtime@*' --since -5min -o cat | grep -c run.completed`
   keeps rising: a Session has a worker of its own and holds a place only
   while a call of it is out
   ([delivery](../services/agent-controller/delivery/README.md)).
