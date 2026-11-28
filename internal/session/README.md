# internal/session

The durable Session control-plane domain and its store. It owns the rows of
`sessions`, `session_threads` and `session_resources`; the three status axes
below; the `config_generation` and `installed_tools_json` columns of the Session
row; the Session's drive bindings and provider credential bindings; and the
signed page tokens of its lists. It enqueues the `runtime_config_update` job of
a runtime-visible configuration change.

## Status axes

`LifecycleState` is written by this package's store; a new row is `active`.

| Transition | Operation |
| --- | --- |
| `active` → `archiving` → `archived` | `ArchiveSession`; the `archived` step sets `archived_at` once |
| not deleted and not archiving → `deleted` | `DeleteSession`, which sets `delete_cleanup_id` |

An archiving Session cannot be deleted (409, a transition is already in
progress), and neither can a running or rescheduling one (`409
invalid_request_error` `running or rescheduling sessions cannot be deleted`).
`admitted` is also a defined value.

## Archive

`Archive` answers a running or rescheduling Session `409
invalid_request_error` `running sessions cannot be archived`, and a Session
that owes an input `409 invalid_request_error` `sessions with unprocessed input
cannot be archived`: a mailbox row `queued`, `delivering` or `accepted` of a
kind that starts a run (a message, an interrupt, a client's answer, a
rejection, mail between threads or a task notification), or a queued
`runtime_recovery` job (`runtimecontrol.SessionOwesInputTx`). An archived
Session answers as it is and nothing is written again. The route resolves the
Session first, so a deleted one is answered `404 not_found_error`; the store's
own `409` for a deleted Session is met only when the deletion commits between
that lookup and the archive's lock.

The archive's transaction sets `archived` and `archived_at`, detaches the
computers, and for a Session with a binding sets `cleanup_after` to the archive
time (`runtimecontrol.MakeSessionCleanupDueTx`), so the next `cleanup` run
releases it. It ends each direct call that waits for the client's approval with
the no-effect result `Tool execution was cancelled because the session was
archived; the call took no effect.`, writes the idle of each such thread anew
(`requires_action` with the calls that still wait, else the stored error and
its stop reason, else `end_turn`) and then one `session.status_idle`
(`runtimecontrol.CloseOutArchivedApprovalsTx`).

`Status` reads `sessions.status` when it is `rescheduling` or `terminated`, and
otherwise `session_runtime_status.status`, the Session's status over all its
Threads. This package only seeds both, `idle`, at creation:

| Transition | Writer |
| --- | --- |
| `idle` ↔ `running` | `runtimecontrol.RefreshSessionStatusTx` |
| `idle` or `running` → `rescheduling` | `markPublicSessionReschedulingTx` (`services/bridge`) |
| `rescheduling` → `running` | `markPublicSessionRunningTx` (`services/bridge`) |
| `rescheduling` → `idle` | `markPublicSessionIdleTx` (`services/bridge`) |
| not terminated → `terminated` | `CommitRuntimeTermination` |

No mark overwrites a `terminated` row.

`ThreadStatus` has seven internal values that `publicThreadStatus`
(`session.go`) folds into the four public ones; the
[storage orientation](../storage/README.md#session_threads) states what each
value means.

## Design rules

- Every mutation that requires an idle Session (computer addition, archive,
  resource and drive binding changes) checks `session_runtime_status.status`
  under the Session's runtime mutation lock. Archive and delete detach the
  Session's computers in the same transaction (`computer.DetachAll`).
- A lookup (`LookupSession`, `LookupThread`, `LookupResource`, `service.go`)
  resolves only the identity that a public mutation authorizes; it is not a
  lock, and the mutation checks eligibility again in its own transaction.
  `LookupSession` admits every Session but a deleted one, so archived and
  archiving Sessions reach their handler's own archive and conflict answers.
  `LookupSessionDeletion` ignores public read visibility, so deleting a deleted
  Session stays idempotent.
- A committed creation keeps its identity when a dependency that only creation
  reads changes later. The creation transaction checks the idempotency record
  again, so two concurrent requests that both found none are arbitrated there.
- A creation's `providers` entries each name the provider of a model that the
  Session may use, and each such model's provider has an entry or is
  platform-hosted (`validateProviderSelectors`, `service.go`). Each entry
  becomes one `session_provider_auth` row.
- A repository's Git identity is commit configuration for that mount, not
  authentication material, and responses return it unredacted.
- Deleting a Session revokes its Runtime delivery authority under the Session
  arbitration lock, locking Queue rows before Inbox rows
  (`cancelSessionRuntimeCustodyForDelete`, `postgresql_store.go`).

## Configuration updates

`RuntimeAgentConfig` (`runtime_agent_config.go`) is the Session's copy of its
Agent's tools and MCP servers, stored as `installed_tools_json`. Creation takes
the copy from the pinned Agent version; `config_generation` starts at 1, and
only a change of the copy or of the drive bindings advances it. A drive change
queues its `runtime_config_update` job like an update does, and both admit
through the same check: an update or a drive change that follows it is
answered 409 `session has pending runtime config update` until that job is
delivered or completed.

| Stage | Rule | Owner |
| --- | --- | --- |
| admit | The Session must be runtime-idle: status not `running`; no pending or leased `runtime_input`, `runtime_config_update` or `cleanup_session` job; no delivering or accepted Inbox row; no cleanup claim. Otherwise 409 and no write. The one exception: an update that leaves the Session unchanged, while the only such job is the delivery of the Session's current `config_generation`, answers the unchanged Session. | `rejectRuntimeConfigUpdateRaces`, `RequireSessionUsableForUpdate` (`postgresql_store.go`) |
| apply | Each sent field replaces that field of the copy whole, and the result is validated as one Agent's tools and MCP servers. | `resolveRuntimeAgentConfigPatch` (`service.go`) |
| commit | When the copy changes, `config_generation` advances by one and exactly one `runtime_config_update` job is enqueued; an equal copy changes neither. Two copies are equal when each tool and MCP server is the same JSON value: object keys in any order, arrays in their order, numbers by their exact decimal value (`10.50` equals `10.5`, `1e2` equals `100`, and `12345678901234567890` differs from `12345678901234567891`; no number is rounded to a float). | `UpdateSession`, `enqueueRuntimeConfigUpdate` (`postgresql_store.go`), `runtimeAgentConfigEqual` (`runtime_agent_config.go`) |

The Job Runner delivers the text `runtimeconfig.BuildSessionConfigTx` builds
at delivery (`services/job-runner/runtime_delivery.go`).

## Drive bindings

A creation's drives are each valid and name no drive_id twice; an access is
`read_only` or `read_write`. Each stored binding locks its drive `FOR SHARE`
as a live drive of the workspace. The add, access-change and remove routes
change the bindings of an idle Session only, under the runtime mutation lock,
after the idle check of resource mutations; an access change to the access
already bound changes and sends nothing, and the last binding can be removed.
An addition or an access change is refused when an attached computer's
`session.prepare` would exceed its limit with the new bindings. Each change
sends the Session's bindings, in UTF-8 byte order of drive_id, to its prepared
machines in the same transaction.

## Where each concern lives

| Concern | File |
| --- | --- |
| Request and response types | `api.go`, `session.go` |
| Operations | `service.go` |
| Metadata, repository and Git identity checks | `validation.go` |
| Store interface and PostgreSQL statements | `store.go`, `postgresql_store.go` |
| Computers of a creation and of the add route | `computers.go`, `postgresql_computer_store.go` |
| Drive bindings | `drives.go`, `postgresql_drive_store.go` |
| The Session's copy of its tools | `runtime_agent_config.go` |
| The Session's usage | `usage.go` |
| Signed page tokens | `pagination.go` |
