# internal/session

Package session owns the durable Session control-plane domain and store.

OWNS:
- Rows in sessions, session_threads, and session_resources.
- The three status axes below plus the config_generation, approval_mode, and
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
- config_generation starts at 1 and advances only on a runtime-visible config
  change (approval_mode or the Tools/MCPServers overlay); each advance enqueues
  exactly one runtime_config_update job.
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

Package session pins each session's tetral_agent_toolset family and enforces it
across the session lifecycle; this file (service.go) holds that admission logic.

OWNS:
- The family lock: a session's tetral_agent_toolset family, fixed at create from
  the agent version and unchangeable by any later tools update.

STATE MACHINE (the toolset family across one session):

```text
create   Create resolves the agent version and requires its effective config to
```
carry exactly one tetral_agent_toolset (agent.TetralToolsetFamily); the
resolved Tools become the session's installed_tools_json, pinning the
family. Zero or duplicate tetral_agent_toolset -> 400.
```text
update   resolveRuntimeAgentConfigPatch treats a tools patch as a full replace but
```
requires the replacement to keep exactly one tetral_agent_toolset of the
pinned family (mismatch -> 400); mcp_toolset entries in the same array
replace freely.

INVARIANTS:
- Cardinality (exactly one tetral_agent_toolset; zero or duplicate rejected) is
  enforced by package internal/agent (TetralToolsetFamily,
  ValidateAndCanonicalizeConfig); this package adds the cross-update family lock
  that the agent layer alone does not express.
- The pinned family never changes for the life of the session.

UPDATE-WITH:
- internal/agent (TetralToolsetFamily, ValidateAndCanonicalizeConfig).
- service.go (Create, resolveRuntimeAgentConfigPatch).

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

### `service.go`

#### `if`

A committed creation keeps its identity when creation-only dependencies
later change. The creation transaction still checks again to arbitrate
concurrent requests that both observe no record here.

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

RuntimeAgentConfig is the per-session overlay (Tools + MCPServers, persisted in
the session row as installed_tools_json) that, together with approval_mode,
forms the runtime-visible agent config. Changing any of these three is the only
thing that advances config_generation and hands work to the runtime.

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
apply   approval_mode: empty normalizes to ask_for_approval service.go (Create seeds
        (normalizeApprovalMode); Create seeds it from the   from the agent version),
```
resolved agent version; an omitted approval_mode on postgresql_store.go
```text
        update preserves the currently stored value.        (UpdateSession)
commit  config_generation++ AND exactly one                postgresql_store.go
        runtime_config_update queue job enqueued IFF        (UpdateSession,
        approval_mode or the Tools/MCPServers overlay       enqueueRuntimeConfigUpdate)
```
actually changes; an effective no-op advances
neither the generation nor a job.

Job Runner reads config_generation + approval_mode + installed_tools_json
to deliver the change.

UPDATE-WITH: postgresql_store.go (UpdateSession, rejectRuntimeConfigUpdateRaces,
enqueueRuntimeConfigUpdate), service.go (Create, Update),
services/job-runner/runtime_delivery.go.
