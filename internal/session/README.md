# internal/session

Package session owns the durable Session control-plane domain and store.

OWNS:
- Rows in sessions, session_threads, and session_resources.
- The three status axes below plus the config_generation and
  installed_tools_json columns on the session row.
- Signed page tokens.
- Enqueue of the runtime_config_update queue job on a runtime-visible config change.

STATE MACHINE (three independent status axes on a session/thread):

LifecycleState — written by this package's store; new rows are created active:
```text
  active -> archiving -> archived   ArchiveSession; the archived step stamps
```
archived_at exactly once (COALESCE)
```text
  (non-deleted, non-archiving) -> deleted   DeleteSession (sets
```
delete_cleanup_id)
admitted and deleted are also defined values. A running session cannot be
archived; an archiving session cannot be deleted (409 conflict, a
transition is already in progress); running/rescheduling sessions cannot
be deleted.

Status (idle/running/rescheduling/terminated) — read as sessions.status
when that is rescheduling or terminated, otherwise as
session_runtime_status.status, the Session's status over all its threads.
This package only seeds both at create:
```text
  idle <-> running                  runtimecontrol.RefreshSessionStatusTx
  (idle|running) -> rescheduling    markPublicSessionReschedulingTx (package bridge)
  rescheduling   -> running         markPublicSessionRunningTx (package bridge)
  rescheduling   -> idle            markPublicSessionIdleTx (package bridge)
  (non-terminated) -> terminated    CommitRuntimeTermination (terminal)
```
the marks never overwrite a terminated row (WHERE status <> 'terminated').

ThreadStatus — 7 internal values (running, idle, requires_action,
closed_for_runtime, rescheduling, terminated, failed) projected to the 4-value
public Status by publicThreadStatus (fold table at that function).

INVARIANTS:
- config_generation starts at 1 and advances only when a Session update
  changes the Session's copy of the tools or MCP servers; each advance
  enqueues exactly one runtime_config_update job.
- archived_at is set exactly once, when LifecycleState reaches archived.
- The public Status is authored by the Runtime control paths in Bridge
  and Job Runner; this package seeds it to idle at create and never advances
  it thereafter. Operations allowed only while the Session is idle (computer
  addition, archive, resource mutation) check session_runtime_status.status
  under the Session's runtime mutation lock.

UPDATE-WITH:
- postgresql_store.go (CreateSession, ArchiveSession, DeleteSession, UpdateSession).
- services/bridge/bridge_api_events.go (markPublicSessionRunningTx,
  markPublicSessionIdleTx, markPublicSessionReschedulingTx).
- internal/runtimecontrol/session_status.go (RefreshSessionStatusTx) and
  termination.go (appendRuntimeTerminatedStatusTx).
- computers.go and internal/computer (the computers of Session creation
  and the add route).

## Design notes

### `session.go`

#### `GitHubRepositoryResource`

GitHubRepositoryResource is one repository of a cloud computer. MountPath
is the resolved clone path: RequestedMountPath when the request named one,
otherwise <working_directory>/<repository name>.

#### `publicThreadStatus`

publicThreadStatus collapses the 7 internal ThreadStatus values to the 4-value
public Status. The fold is many-to-one: three distinct internal states all
surface publicly as idle, so the public value alone cannot recover the internal
one. The internal meanings that justify the fold:

```text
internal ThreadStatus   meaning                                   public Status
---------------------   -------                                   -------------
running                 runtime is actively progressing it        running
rescheduling            runtime binding/rebinding in progress     rescheduling
terminated              ended normally                            terminated
failed                  ended in error                            terminated
idle                    admitted, no runtime activity             idle
requires_action         paused pending a required action          idle
closed_for_runtime      detached from its runtime pod             idle

```
The internal value is seeded idle here (CreatePrimaryThread) and advanced by the
runtime bridge (markPublicSessionRunningTx/IdleTx/ReschedulingTx,
runtime_termination). Reader of the fold: assembleThreadResponse.
UPDATE-WITH: session.go (validateThreadStatus), service.go (assembleThreadResponse).

### `postgresql_store.go`

#### `cancelSessionRuntimeCustodyForDelete`

cancelSessionRuntimeCustodyForDelete revokes every current Runtime delivery
authority while the delete owner holds the common Session arbitration lock.
Queue rows are locked before Inbox rows to preserve the cross-table order.

#### `nonStartingInputDedupePatterns`

nonStartingInputDedupePatterns are LIKE patterns matching the dedupe keys of
the Session's runtime_input jobs of kinds that never start a run, whose
runtime input IDs start with the kind and a colon. Such an input never makes
an idle Session look busy.

#### `nonNilMetadata`

nullableNullTime hands a nullable durable timestamp to the driver as either a
time value or SQL NULL, without a string detour that would carry the process
timezone into the column.

#### `LookupSession`

LookupSession, LookupThread and LookupResource each run one SELECT of the
canonical ID in a read-only workspace transaction. They state the workspace
predicate explicitly in addition to row-level security.

### `api.go`

#### `CreateRequest`

CreateRequest is a Session creation. Computers holds the computers entry
list when ComputersPresent; without it, EnvironmentID names the one cloud
computer. Drives are the Session's drive bindings. Idempotency is set when
the request carried an Idempotency-Key.

#### `GitIdentity`

GitIdentity is the repository-local Git commit identity declared on one
github_repository resource. It is configuration, not authentication
material: it supplies the default author and committer for ordinary
git commit operations inside that mount and is returned unredacted.

#### `SessionAgentResponse`

SessionAgentResponse is a Session's agent: its pinned Agent version with
the Session's copy of the tools and MCP servers, and the version's
multiagent block with each listed Agent's definition at its pinned version.

### `service.go`

#### `if`

A committed creation keeps its identity when creation-only dependencies
later change. The creation transaction still checks again to arbitrate
concurrent requests that both observe no record here.

#### `resolveRuntimeAgentConfigPatch`

resolveRuntimeAgentConfigPatch returns the Session's copy that an update
would result in: each sent field replaces the stored one whole, and the
result is validated as one Agent's tools and MCP servers. It returns nil
when the result equals the stored copy.

#### `validateProviderSelectors`

validateProviderSelectors checks a Session creation's providers against
the models that the Session may use: each entry names the provider of one
of them, and each model's provider has an entry or is platform-hosted. It
returns the entries in provider order.

#### `Archive`

Archive archives an idle Session under its runtime mutation lock, so no
thread starts while it is checked, and detaches its computers in the same
transaction (computer.DetachAll), so the archived Session lists none.

#### `Delete`

Delete deletes a Session that is not running under its runtime mutation
lock and detaches its computers in the same transaction
(computer.DetachAll).

#### `LookupSession`

LookupSession, LookupThread and LookupResource resolve only the canonical
identity a public mutation authorizes; they assemble no response and load no
usage, agent version or provider authentication. A lookup is not a lock: the
mutation rechecks eligibility in its own transaction.

LookupSession admits every Session except a deleted one, so archived and
archiving Sessions keep their handler-owned archive and conflict results.

#### `LookupSessionDeletion`

LookupSessionDeletion resolves a tenant-owned target without applying public
read visibility: an already deleted session still supports idempotent delete.
Delete owns lifecycle eligibility and rechecks the row in its transaction.

### `store.go`

#### `DriveBindings`

Drive bindings. Every writer runs under the Session's runtime mutation
lock; SetDriveBinding and DeleteDriveBinding run the idle check of
resource mutations.

### `runtime_agent_config.go`

#### `RuntimeAgentConfig`

RuntimeAgentConfig is the Session's copy of the Agent's tools and MCP
servers, persisted in the session row as installed_tools_json. Session
creation takes the copy from the pinned Agent version; changing the copy is
the only thing that advances config_generation and hands work to the runtime.

Runtime-visible config-update lifecycle (the session update path):

```text
stage   rule / effect                                      writer
-----   -------------                                      ------
admit   the session must be runtime-idle: runtime status   postgresql_store.go
        not 'running', no pending/leased runtime_input,    (rejectRuntimeConfigUpdateRaces)
```
runtime_config_update, or cleanup_session job, no
delivering/accepted inbox, no cleanup claim.
Any of these -> 409 conflict, no write.
```text
apply   a sent field replaces that field of the copy whole; service.go (Update,
        the resulting copy is validated as an Agent's       resolveRuntimeAgentConfigPatch)
```
tools and MCP servers are.
```text
commit  config_generation++ AND exactly one                postgresql_store.go
        runtime_config_update queue job enqueued IFF        (UpdateSession,
        the copy actually changes; an equal copy advances   enqueueRuntimeConfigUpdate)
```
neither the generation nor a job.

Job Runner reads config_generation + installed_tools_json to deliver the
change.

UPDATE-WITH: postgresql_store.go (UpdateSession, rejectRuntimeConfigUpdateRaces,
enqueueRuntimeConfigUpdate), service.go (Create, Update),
services/job-runner/runtime_delivery.go.
