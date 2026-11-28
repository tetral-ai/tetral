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

A running Session cannot be archived. An archiving Session cannot be deleted
(409, a transition is already in progress), and neither can a running or
rescheduling one. `admitted` is also a defined value.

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
