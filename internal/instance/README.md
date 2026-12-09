# internal/instance

`internal/instance` owns CLI registrations (instances), their connection
credentials, the idempotency records of the issuing routes, the CLI
connections with their replay ledger, protocol-error reports and Session
instructions, and the tool lists of each instance's local MCP servers.
Computer-hub is the only current service writer; Auth resolves
connection keys through the security-definer lookup. Each state transition
has one writer here, running in its caller's Workspace-scoped transaction
(dbconnect.Client.WithWorkspaceTx).

## Owns

  - Table instances: one row per registration of a CLI with a Workspace.
    kind is persistent (name is its display label) or ephemeral (name is
    NULL; computer_id and session_id name the computer whose claim created
    it). isolation is sandboxed (a whole machine whose CLI confines each
    command in the machine's own sandbox) or permissive (its CLI runs
    commands unconfined); an ephemeral instance is always permissive.
    The row stays after deregistration as a tombstone, so an instance ID is
    never issued again. last_credential_reuse_* is the latest use of a
    credential that an activation revoked. unused is the instance object's
    unused, decided by internal/computer.RefreshUnused.
  - Table instance_credentials: one row per connection credential of an
    instance. A row stores only key_digest, the SHA-256 digest of its key,
    unique across every Workspace. delivery is response (the key is in the
    issuing response), stream (a live renewal of renewal_connection_id,
    replacing replaces_credential_id, whose key_digest stays NULL until
    its one fetch at fetched_at) or claim (in a Computer Controller's claim
    result, active for a new instance, pending for a wake); used_at is a pending
    credential's first authenticated use, which activated it.
  - Table instance_idempotency_records: one row per (principal credential,
    route, Idempotency-Key) of an issuing request, holding the canonical
    request fingerprint and the instance and credential it created.
  - Table instance_connections: one row per connection of an instance,
    kept after it ends; the latest one is the instance read's connection.
    It holds credential_id (the credential that opened it, or the renewal
    a resume activated), hub_replica (the Computer Hub replica holding the stream),
    the lease, stream_count, the accepted ready (its replay record, grant,
    os, arch, cli_version, capabilities) or the refused ready (its replay
    record and error), the latest accepted heartbeat (its replay record,
    sequence, time and grant), the end, last_issue_seq (the issue sequence
    of its latest Session instruction) and first_session_report_at.
    instances.cli_version is the latest ready's.
  - Table connection_upstream_messages: the replay ledger of a
    connection's accepted upstream messages other than ready and heartbeat,
    keyed by the SHA-256 of message_id, with route, fingerprint and the
    answer a replay returns; a credential fetch stores status 200 with no
    body, never the key, so its retry is checked again.
  - Table connection_protocol_errors: one row per accepted protocol-error
    report.
  - Table connection_instructions: one row per Session instruction issued
    on a connection, unique by message_id over all connections, with its
    issue_seq, type, exact envelope, trace_context, first_written_at and
    reported_at. The security-definer function
    tetral_computer_hub_instruction_pressure counts them across Workspaces
    (ReadInstructionPressure).
  - Table instance_mcp_tool_lists: one row per instance and local MCP
    server, from the report that last replaced it: its connection_id, seq,
    server_info, tools and error, and reported_at. computer-hub writes it
    (POST /v1/client/mcp-tools); an accepted ready deletes the rows of the
    servers it does not list.
  - The connection key format: KeyPrefix followed by the unpadded base64url
    encoding of 32 bytes from crypto/rand, KeyLength characters in all.
  - The instance event notice on EventChannel, and the connection notice on
    each Computer Hub replica's ConnectionNoticeChannel.

## States

```text
instances.registration_state: active, deregistered (deregistered_at set).
instance_credentials.state:   pending, active, revoked (revoked_at and
                              revocation_cause delete, deregistration,
                              pending_activation, new_claim_returned or
                              request_ended set). Expiry is never
                              stored: a credential
                              whose expires_at is not later than the
                              database clock reads as expired
                              (CredentialState).
instance_connections:         live (not ended, lease_expires_at later
                              than the database clock), lease passed,
                              ended (ended_at, end_cause lease_expired,
                              revoked, deregistered or disconnected). The
                              instance read shows registering, online or
                              offline (ConnectionState).

Transitions (writer; callers):
  (none) -> active persistent
    instance                          CreatePersistentInstance computer-hub
  (none) -> active ephemeral
    instance                          CreateEphemeralInstance internal/computer (claim)
  unused -> its new value, an unused
    event when it turns true          SetUnused            internal/computer (RefreshUnused)
  (none) -> active credential         IssueCredential      computer-hub
  (none) -> claim credential          IssueClaimCredential internal/computer (claim)
  pending -> revoked (request_ended)  RevokePendingCredentials internal/computer (wake claim)
  claim credential -> revoked
    (new_claim_returned, request_ended) RevokeClaimCredential internal/computer
  (none) -> pending stream renewal    IssueRenewal         computer-hub
  renewal unfetched -> fetched        FetchCredential      computer-hub
  pending -> active, the replaced
    credentials (a renewal's one, or
    every other for a claim's), unless
    expired, -> revoked
    (pending_activation)              ActivateCredential   computer-hub
  latest reuse -> newer one           RecordCredentialReuse computer-hub
  pending/active -> revoked (delete)  RevokeCredential     computer-hub
  active -> deregistered instance,
    its MCP tool lists -> (none),
    unrevoked -> revoked (deregistration) Deregister       computer-hub
  (none) or an older or another
    connection's MCP tool list ->
    the report's                      ReportMCPToolList    computer-hub
  MCP tool lists of servers the
    accepted ready does not list
    -> (none)                         AcceptReady          hubflow.AcceptReady
  (none) -> idempotency record        SaveIdempotencyRecord computer-hub
  stale record -> (none)              FindIdempotencyRecord computer-hub
  (none) -> live connection           CreateConnection     computer-hub
  ready unanswered -> accepted        AcceptReady          hubflow.AcceptReady
  ready unanswered -> refused         RefuseReady          computer-hub
  latest heartbeat -> newer one       AcceptHeartbeat      computer-hub
  not ended -> ended                  EndConnection        hubflow.EndConnection
  (none) -> ledger row                SaveUpstreamMessage  computer-hub
  ledger rows -> (none)               EndConnection        hubflow.EndConnection
  (none) -> protocol error            RecordProtocolError  computer-hub
  lease moved to another stream       ResumeConnection     computer-hub
  (none) -> issued instruction        IssueInstruction     internal/computer (preparation, close)
  unwritten -> written                MarkWritten          computer-hub
  unreported -> reported              MarkReported         computer-hub (session-status)
  no Session report -> first stored   MarkFirstSessionReport computer-hub (session-status)

Readers: ReadInstance, LockInstance, ShareInstance, KeyShareInstance,
LockInstanceNoKeyUpdate, ListInstances, ReadObjects,
ReadCredential, ReadInstanceCredential, ShareCredential, LockCredential,
ListCredentials, LiveCredentialID, PendingRenewals, FindIdempotencyRecord,
ReadUnendedConnection, LockUnendedConnection, LockLiveConnection, LockLiveConnectionOf,
LockExpiredConnection (`upkeep`'s computer phase), ShareOnlineConnection, ReadConnection, FindUpstreamMessage,
UnreportedInstructions, ReadInstructionPressure.
```

## Invariants

  - The plaintext of a key is never stored, logged or returned except in
    the one response that may hold it; ConnectionKey prints a placeholder
    under fmt and slog, IssueCredential writes only its digest, and
    idempotency records and audit records hold no key.
  - An instance holds at most CredentialLimit credentials that are pending
    or active and expire after the database clock: IssueCredential locks
    the instance row before it counts, so concurrent issuances on one
    instance run one at a time. No credential is revoked to make room.
  - An idempotency record is written in the transaction of its effect, so a
    request that fails writes none. Its primary key lets one of two
    concurrent identical requests commit; the other's transaction fails
    with IsIdempotencyRace and finds the record when it runs again. A record
    is honoured while its instance is registered and for
    IdempotencyRetention after deregistered_at.
  - Times are the database clock (Now); expiries are stored to the
    microsecond (ResolveExpiry).
  - Auth resolves a key only through the security-definer function
    tetral_auth_lookup_connection_key (auth.AuthorityResolver
    AuthenticateConnectionKey); computer-hub checks the credential's state,
    the registration and the connection on every request.
  - Every row function runs in a transaction scoped to the row's Workspace.
  - AuditCredentialOperation writes one record per issued, fetched,
    activated or revoked credential after the commit; a revocation that
    changes nothing writes none.
  - A stream renewal's key exists only from FetchCredential's one
    successful call; a pending credential never authenticates anything but
    the request that activates it, and only a use of a credential revoked
    with CausePendingActivation is recorded as a reuse. A renewal whose
    connection ends stays pending until it expires or is revoked.
  - An instance has at most one connection that has not ended (a partial
    unique index; IsConnectionRace reports the loser of two concurrent
    creations). Every lease and grant is the database clock plus at most
    LeaseGrant, capped by the connection credential's expires_at (Grant).
  - Every transaction that locks more than one of an instance's rows
    locks them in the order instance, credentials, connection, each at its
    first lock in the mode the transaction's writes to it need (FOR UPDATE
    or FOR NO KEY UPDATE), otherwise FOR SHARE, or FOR KEY SHARE for an
    instance that only a FOR UPDATE must wait for (a computer's add, whose
    insert takes that lock anyway), and never raises a share lock; of two
    credentials, a pending one, such as a renewal, comes before the other,
    and a client request's principal before its connection's credential; a
    fetch locks the credential it names only when that credential is
    pending and the fetch's principal is active.
    An UPDATE that finds its row itself takes that row's lock in the same
    order within this row family. The exception is a foreign-key insert's
    key share on the instance, which may follow a connection lock (the
    binding of a preparation Agent Controller issues for a call): such a transaction
    can deadlock with a stream credential renewal, which locks the instance
    and then the connection under no Session lock, and PostgreSQL ends one
    of them. These rows come after the runtime mutation locks of the
    Sessions the transaction changes and before a computer request's row
    (internal/hubflow states the whole order).
  - Only a report (ReportMCPToolList), an accepted ready (AcceptReady) or
    a deregistration (Deregister) changes an MCP tool list row. A ready
    whose local_mcp lists servers deletes the rows of every server it does
    not list (an empty list deletes all), one whose local_mcp has no
    servers member deletes none, and one without local_mcp deletes all. A
    lease expiry, an ended connection, a resume, an offline instance or a
    sleeping machine leaves the rows as they are. Each writer locks the
    instance row before a tool list row: a report FOR SHARE through its
    authorization, a ready FOR NO KEY UPDATE through its authorization, a
    deregistration FOR UPDATE.
  - A replay record is written in the transaction that accepts the
    message; a message refused by an earlier check records nothing. The
    connection row keeps the ready's record and the latest heartbeat's
    only; EndConnection deletes the ledger rows.
  - Every writer that changes what a connection's stream must write
    (IssueInstruction, IssueRenewal, MarkFirstSessionReport, EndConnection,
    hubflow.AcceptReady) notifies the replica named by hub_replica in its
    transaction, and ResumeConnection the replica that held the previous
    stream. The notice carries the Workspace, the connection and an
    issue_seq, the last_issue_seq the transaction read; the replica reads the
    rows itself and releases the instructions up to that issue_seq.
  - An instruction's issue_seq is the connection's last_issue_seq plus 1,
    taken under the connection row's lock in the issuing transaction, so a
    connection's sequences have no gaps and follow commit order. An
    instruction is never stored on an ended connection, and its envelope
    never changes after it is stored.

## Files

  - store.go: Instance and Credential rows and their plain reads.
  - instance.go: database clock, instance locks, creation, deregistration,
    lists and the instance object.
  - credential.go: issuance, stream renewals, fetch, activation, reuse
    records, revocation and the credential limit.
  - key.go: connection key format and generation.
  - idempotency.go: idempotency records and request fingerprints. Canonical
    ordering keeps scalar tokens in the input and emits once, avoiding
    repeated ancestor-value copies for deeply nested accepted JSON.
  - connection.go: connections, leases, grants, ready and heartbeat
    records, ends, resumes and connection notices.
  - ledger.go: upstream message replay ledger.
  - protocol_error.go: protocol-error reports.
  - instruction.go: Session instructions, writes, reports and pressure reads.
  - mcp_tool_lists.go: the local MCP servers' tool lists.
  - audit.go: credential operation audit records.

## Changed together with

```text
internal/storage/postgresql_instance_schema.go (tables, CHECK constraints,
  the lookup function and its auth_lookup policy, the pressure function
  and its instruction_pressure policies);
database/postgresql.json and database/roles.json (Workspace tables, the
  computer_hub role, Auth's and Computer Hub's execute grants);
internal/httpapi/errors.go (the API error types of this package's errors);
services/entry/computerhub/instance_routes.go and instance_stream.go (the
  routes over these writers and the EventChannel listener);
services/entry/computerhub/client_*.go, stream.go, dispatch.go and notice.go
  (the client routes, the streams, their instruction writes and the
  connection notice listener);
internal/hubflow (the steps that accept a ready and end a connection);
services/entry/observability/observability.json (AuditEvent);
internal/auth/authority_resolver.go (AuthenticateConnectionKey);
internal/auth/admission.go (the credential class rules at admission).
```
