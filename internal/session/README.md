# internal/session

The durable Session control-plane domain and its store. It owns the rows of
`sessions` and `session_threads`; the three status axes
below; the `config_generation` and `installed_tools_json` columns of the Session
row; the Session's drive bindings and provider credential bindings; and the
signed page tokens of its lists. A configuration change that a Runtime must
learn of advances `config_generation`; nothing else is written for it.

## Status axes

`LifecycleState` is written by this package's store; a new row is `active`.

| Transition | Operation |
| --- | --- |
| `active` → `archiving` → `archived` | `ArchiveSession`; the `archived` step sets `archived_at` once |
| not deleted and not archiving → `deleted` | `DeleteSession`, which sets `delete_cleanup_id` |

A Session whose status is neither `idle` nor `terminated` cannot be deleted
(`409 invalid_request_error` `session must be idle or terminated to be
deleted`). `admitted` and `archiving` are defined values that no committed row
holds.

## Archive

**A Session that shows `idle` can be archived.** `Archive` refuses only by the
status the API itself shows: a Session whose status is neither `idle` nor
`terminated` is answered `409 invalid_request_error` `session must be idle or
terminated to be archived`. Nothing inside the Engine refuses it: an input the
Session has not processed, whether no Runtime has taken it yet or a Runtime
holds it, does not hold the archive back.

The archive voids what has not started, in its transaction
(`runtimecontrol.VoidSessionInputsTx`, the same write a deletion makes): every
mailbox row `queued`, `delivering`, `accepted` or `parked` becomes
`cancelled`, and a recovery set on a thread is cleared. A Runtime that held
such an input finds its row cancelled when it commits it and is refused; the
Session's binding is released by `upkeep`'s idle release, which the archive
makes due at once. The event of a voided `user.message` stays in the Session's
history with `processed_at` null.

An archived
Session answers as it is and nothing is written again. The route resolves the
Session first, so a deleted one is answered `404 not_found_error`; the store's
own `409` for a deleted Session is met only when the deletion commits between
that lookup and the archive's lock.

The archive's transaction sets `archived` and `archived_at`, detaches the
computers, and for a Session with a binding sets `cleanup_after` to the archive
time (`runtimecontrol.MakeSessionCleanupDueTx`), so the next `cleanup` run
releases it. It ends each direct call that waits for the client's approval, and
each one the client answered whose run has not started, with one result: the
no-effect result `Tool execution was cancelled because the session was
archived; the call took no effect.` for a call that is unanswered or allowed,
and the client's own denial text for a call it denied. No instruction goes to a
computer for such a call. It writes the idle of each such thread anew
(`requires_action` with the calls that still wait, else the stored error and
its stop reason, else `end_turn`) and then one `session.status_idle`
(`runtimecontrol.CloseOutArchivedApprovalsTx`).

`Status` reads `sessions.status` when it is `rescheduling` or `terminated`, and
otherwise `session_runtime_status.status`, the Session's status over all its
Threads. This package only seeds both, `idle`, at creation:

| Transition | Writer |
| --- | --- |
| `idle` ↔ `running` | `runtimecontrol.RefreshSessionStatusTx` |
| `idle` or `running` → `rescheduling` | `markPublicSessionReschedulingTx` (`internal/runtimeapistore`) |
| `rescheduling` → `running` | `markPublicSessionRunningTx` (`internal/runtimeapistore`) |
| `rescheduling` → `idle` | `WriteThreadIdleTx` (`internal/runtimecontrol/thread_idle.go`) |
| not terminated → `terminated` | `CommitRuntimeTermination` |

No mark overwrites a `terminated` row.

`ThreadStatus` has seven internal values that `publicThreadStatus`
(`session.go`) folds into the four public ones; the
[storage orientation](../storage/README.md#session_threads) states what each
value means.

## Design rules

- Every mutation that requires an idle Session (computer addition, archive
  and drive binding changes) checks `session_runtime_status.status`
  under the Session's runtime mutation lock. Archive and delete detach the
  Session's computers in the same transaction (`computer.DetachAll`).
- A lookup (`LookupSession`, `LookupThread`, `service.go`)
  resolves only the identity that a public mutation authorizes; it is not a
  lock, and the mutation checks eligibility again in its own transaction.
  `LookupSession` admits every Session but a deleted one, so archived and
  archiving Sessions reach their handler's own archive and conflict answers.
  `LookupSessionDeletion` ignores public read visibility, so deleting a deleted
  Session stays idempotent.
- A committed creation keeps its identity when a dependency that only creation
  reads changes later. The creation transaction checks the idempotency record
  again, so two concurrent requests that both found none are arbitrated there.
  A computer addition sent again under its Idempotency-Key answers the
  computer it recorded (`GetRecordedComputer`), also after that computer was
  removed and closed.
- A creation's `providers` entries each name the provider of a model that the
  Session may use, and each such model's provider has an entry or is
  platform-hosted (`validateProviderSelectors`, `service.go`). Each entry
  becomes one `session_provider_auth` row.
- A creation resolves the effort of the main Agent and of each listed version at
  the address its credential goes to and stores them in `model_efforts_json`
  (`resolveEfforts`, `model_settings.go`). Where the Engine knows no level for the
  address, the record holds the model, the address and the model name there
  instead, and the Gateway sends such a request only while both are the same. Reads,
  the Runtime's configuration and changes of credentials take the record, never
  the versions again. A Session without one was created before the column and
  reads by its versions.
- `needs_model_efforts` is true when a level of the record is one a release
  without efforts would leave out. The Session's binding repeats it in
  `sends_model_efforts` under a foreign key, so a release that writes no such
  column cannot bind the Session: its inputs stay queued, no model is asked, and
  the release that knows efforts delivers them once it runs again.
- A change of `providers` (`replaceProviders`, `model_settings.go`) runs under the
  runtime mutation lock. It asks `runtimecontrol.SessionHasUnfinishedWorkTx` in
  the statement order that makes a started run wait for the change or the change
  see the run, and admits the whole resulting selection by the rules of a
  creation. A level goes along; one the address decides stays with the recorded
  address and model name (`keptEffort`), else the whole update is refused. What
  the operator's endpoints say now is never taken for what they said at the
  creation. A Session without a record is known to have been at the coding
  address only when its key names no endpoint. An update without `providers`
  checks none of this.
- Deleting a Session, under its row lock, cancels its Runtime inputs
  (`runtimecontrol.VoidSessionInputsTx`) in the transaction that marks it
  deleted (`DeleteSession`, `postgresql_store.go`).

## The agent a thread runs as

`GET /v1/sessions/{id}/threads` gives each thread the agent it runs as
(`Service.threadAgent`, `service.go`). The main thread has no stored agent and
runs as the Session's agent with the Session's copy of its tools. A sub-agent's
row holds what its creation named, in `session_threads.agent_json`
(`internal/threadagent` writes and reads the text; the table requires it of a
sub-agent and forbids it elsewhere):

| Stored | Listed as |
| --- | --- |
| nothing (the main thread), or the Session's agent's ID and version (a copy of the main agent) | the Session's agent with the Session's copy of its tools, `type: agent` |
| any other agent version, with its ID and version; another version of the Session's agent is one | that version of that agent, read at the listing, with its own tools, `type: agent` |
| an inline agent: a name, and maybe a description and a system prompt | `type: inline` with the stored name and description, the stored system prompt or else the Session's agent's, the Session's agent's model with its context window limit, and the Session's copy of its tools and MCP servers |

An inline agent is no stored Agent, so its JSON holds no `id` and no `version`
key (`ThreadAgentResponse.MarshalJSON`, `api.go`); the API description states
the two forms as the union `SessionThreadAgent`.

`Stored.IsVersion` (`internal/threadagent`) is the one comparison of a stored
agent with the Session's agent. The load of a thread for the Runtime
(`setLoadedThreadAgentTx`, `internal/runtimeapistore/context.go`) asks it the
same question, so a thread is listed as the agent it runs as.

## Configuration updates

`RuntimeAgentConfig` (`runtime_agent_config.go`) is the Session's copy of its
Agent's tools and MCP servers, stored as `installed_tools_json`. Creation takes
the copy from the pinned Agent version; `config_generation` starts at 1, and
only a change of the copy or of the drive bindings advances it. No row beside
the Session records that a change is owed: Agent Controller's `delivery` finds
a bound Session whose generation is later than its binding's and tells the
Runtime, and a Session with no Runtime reads the generation at its next load.
A change is never refused because an earlier change, an input or a release is
still on its way inside.

| Stage | Rule | Owner |
| --- | --- | --- |
| admit | The Session is active, not terminated, and not `running` (`409 invalid_request_error`, `session must not be running`); a drive change requires it idle the same way. An update that leaves the Session unchanged answers the unchanged Session. | `rejectUnusableSession`, `rejectRunningSession`, `RequireSessionUsableForUpdate` (`postgresql_store.go`) |
| apply | Each sent field replaces that field of the copy whole, and the result is validated as one Agent's tools and MCP servers. | `resolveRuntimeAgentConfigPatch` (`service.go`) |
| commit | When the copy changes, `config_generation` advances by one and `delivery` is woken (`advanceConfigGeneration`, which a drive change uses too). The same statement sets `config_after_accept_order`: the latest `accept_order` of the Session's inputs when this change makes a bound Session owe one, the number already there when the binding had not caught up with an earlier change, and 0 for a Session with no binding; an equal copy changes nothing. Two copies are equal when each tool and MCP server is the same JSON value: object keys in any order, arrays in their order, numbers by their exact decimal value (`10.50` equals `10.5`, `1e2` equals `100`, and `12345678901234567890` differs from `12345678901234567891`; no number is rounded to a float). | `UpdateSession` (`postgresql_store.go`), `runtimeAgentConfigEqual` (`runtime_agent_config.go`) |

The Agent Controller delivers the text `runtimeconfig.BuildSessionConfigTx` builds
at delivery (`internal/deliverystore/store.go`).

## Drive bindings

A creation's drives are each valid and name no drive_id twice; an access is
`read_only` or `read_write`. Each stored binding locks its drive `FOR SHARE`
as a live drive of the workspace. The add, access-change and remove routes
change the bindings of an idle Session only, under the runtime mutation lock,
after the idle check of Session mutations; an access change to the access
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
| Efforts of a creation and changes of credentials | `model_settings.go` |
| Metadata checks | `validation.go` |
| Store interface and PostgreSQL statements | `store.go`, `postgresql_store.go` |
| Computers of a creation and of the add route | `computers.go`, `postgresql_computer_store.go` |
| Drive bindings | `drives.go`, `postgresql_drive_store.go` |
| The Session's copy of its tools | `runtime_agent_config.go` |
| The agent a thread runs as | `Service.threadAgent` (`service.go`), `ThreadAgentResponse` (`api.go`), `internal/threadagent` |
| The Session's usage | `usage.go` |
| Signed page tokens | `pagination.go` |
