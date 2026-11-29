# Tetral Helm chart

This chart installs the same Tetral platform objects as the canonical
manifests under `deploy/kubernetes`. Default values render those 109 objects
without adding Helm-specific labels or annotations to the templates.

## Prerequisites

Complete prerequisites 1–9 before running the install command. Database
preparation and workspace seeding run independently before any service starts.

1. **Create the two namespaces.** The default chart does not own namespaces:

   ```bash
   kubectl create namespace tetral-system
   kubectl create namespace tetral-agent-runtime
   ```

   `namespaces.create=true` is available for disposable clusters only.

   > **Destructive uninstall warning:** When the chart creates the namespaces,
   > `helm uninstall` deletes both namespaces and everything operators placed
   > in them, including all supplied Secrets and an in-namespace PostgreSQL.
   > This is why `namespaces.create` defaults to `false`.

2. **Make PostgreSQL reachable under the policy.** The default is an
   in-cluster pod in `tetral-system` labelled
   `app.kubernetes.io/name=tetral-postgres`: twelve NetworkPolicies select that
   label without a namespace selector. A database in another namespace, or one
   reachable at a stable address range, is admitted by overriding
   `network.databasePeers` — a `namespaceSelector` with a `podSelector`, or an
   `ipBlock`. Note the limit of the mechanism: a `NetworkPolicyPeer` cannot
   name a hostname, so a managed endpoint whose address is dynamic cannot be
   expressed as a CIDR that stays correct; those deployments need a policy
   engine with FQDN support alongside this chart. A `CiliumNetworkPolicy` is
   one, and it composes with what the chart ships — Cilium unions its allows
   with the Kubernetes policies — but a `toFQDNs` rule does nothing on its
   own: the same policy must also carry an L7 DNS visibility rule for those
   pods. The chart does not provide a managed-database FQDN policy.
   Match `network.databasePort` to the DSN as well; a peer alone does not
   admit a port the policy never names. The database address itself always
   comes from the DSN in the Secrets; the peer list only decides what the
   policy admits.

3. **Bind the API-server network path.** Portable defaults use standard
   NetworkPolicies and `cilium.enabled=false`. Set `network.apiServerPeers`
   and `network.apiServerPort` to the actual Kubernetes API destination and
   port. The chart preserves projected API audiences, TokenReview grants and
   Pod identity fences. Optional `cilium.enabled=true` adds the six
   API-server entity policies; their CRDs and supported CNI behavior are
   separate prerequisites. `cilium.gitProxyFQDNPolicy=true` additionally
   requires working L7 DNS interception. The known Cilium 1.19.6/k3s legacy
   host-routing limitation remains; do not enable that branch on an unverified
   DNS interception path.

4. **Install the public edge prerequisites separately.** Follow the
   [locked Envoy Gateway installation](../../envoy-gateway/README.md), including
   compatible Gateway API CRD ownership and the controller's patch-policy
   enablement. `edge.enabled=true` renders the application Gateway, routes and
   policies. Bind distinct concrete `edge.apiHost` and `gitProxyHost` values;
   wildcard, empty and identical hosts are rejected. Controller and data-plane
   ServiceAccounts are separate. Both routed profiles still require Istiod.

5. **Create all in-cluster Secrets.** The chart creates no Secret values.
   Create the following 13 Secrets with the keys referenced by the canonical
   manifests, using the names selected under `secrets`:

   ```text
   api-database
   api-secrets
   auth-bootstrap
   auth-database
   auth-internal-principal
   computer-hub-page-token
   gateway-web-blob
   gateway-web-keypool
   queue-database
   runtime-binding-token
   tetral-blob
   tetral-database
   tetral-event-stream-database
   ```

   When `edge.enabled=true`, supply separate public TLS Secrets selected by
   `edge.apiTLSSecretName` and `edge.gitTLSSecretName`. Their public issuer,
   DNS challenge credentials and renewal owner are operator-bound. Hardened
   native role leaves and public CA bundles have separate purposes; see the
   [native certificate prerequisite](../../cert-manager/README.md).

   Also create the `tetral-store-trust` ConfigMap selected by
   `transport.storeTrustConfigMap`, carrying the public `database-ca.crt` and
   `object-store-ca.crt`. Every PostgreSQL and object-store consumer mounts it;
   see [Internal routing and protected stores](#internal-routing-and-protected-stores).

6. **Label the public data-plane namespace.** The public NetworkPolicies are
   always rendered and admit business HTTP 8080 and Auth Check 9095 from explicitly selected edge peers. The default namespace selector requires:

   ```bash
   kubectl label namespace envoy-gateway-system \
     tetral.ai/network-role=public-ingress
   ```

   This is required even when the chart's edge objects are disabled, and it
   is required under the default `network.publicIngressPeers`: a deployment
   that replaces that value — with a load-balancer CIDR, for instance — admits
   its edge by that peer instead and needs no label. The two Tetral namespaces
   need no custom label; Kubernetes supplies their
   `kubernetes.io/metadata.name` labels.

7. **Prepare the database.** Use
   `go run ./cmd/tetral-db-prepare` with an administrative connection in
   `TETRAL_DATABASE_ADMIN_URL` and a JSON declaration on stdin containing the
   operator-chosen role names and passwords for every workload key in
   `database/roles.json`, plus `migration`. Run it before installing workloads.
   The command idempotently constructs the current schema, revokes public access,
   gives each serving workload only its declared tables and operations, and
   assigns schema objects to the separate migration owner. Put the API serving
   DSN in the `url` key of `api-database`. Keep administrative and schema-owner
   DSNs out of serving workload Secrets. All serving processes reject superuser and row-security
   bypass roles before readiness.

8. **Seed the bootstrap workspace.** Auth resolves
   `bootstrapWorkspaceID` against the `workspaces` table during startup.
   Set that value to the chosen ID, prepare the database, and run the
   one-shot `tetral-bootstrap` command before installing workloads. The default `existing-workspace-id` is
   a placeholder. Follow the complete
   [from-zero bootstrap sequence](../../../docs/bootstrap.md) for key
   generation, the Secret inventory and the seed command.

9. **Prepare preview transport.** The default enables best-effort previews.
   Install the separately pinned [Core NATS release](../../nats/README.md),
   supplying publisher and subscriber role Secrets before app startup.
   Hardened mode additionally requires the native issuer, public trust and
   separate role leaves described there. Set `preview.enabled=false` for a
   formal-only installation; PostgreSQL SSE and history remain active.

## Install

Copy `values.yaml`, replace every placeholder and operator-specific endpoint,
then install the local chart:

```bash
helm install tetral ./deploy/helm/tetral -f values.yaml
```

Published releases install from GHCR:

```bash
helm install tetral oci://ghcr.io/tetral-ai/charts/tetral \
  --version <version-without-leading-v> \
  -f values.yaml
```

Choose the version from GitHub Releases. If no `v0.1.0-alpha.N` release is
listed, no public Alpha is available. The release's Candidate Manifest names
the exact three image digests; use those values rather than moving tags.

Every object has an explicit namespace. `helm install -n another-namespace`
does not relocate the platform.

Choose exactly one ownership path per cluster. Helm does not adopt objects
created from `deploy/kubernetes`; migration between kubectl and Helm ownership
is outside this chart.

## Values

The chart parameterizes only axes already present in the canonical manifests:

- `image.registry` and the effective image tag select development images from a
  source checkout. An empty `image.tag` uses the Chart `appVersion`; an explicit
  value overrides it. `image.digests` selects the three release image families:
  `tetral`, `gateway`, and `agent-runtime`. A non-empty digest takes
  precedence for workload images. Published release values supply all three
  digests together.
- `secrets.*` selects the names of operator-created Secrets; no Secret content
  is rendered.
- `blob.*`, `web.*`, `gitProxyHost`, and
  `bootstrapWorkspaceID` select environment endpoints and placeholders.
  `gitProxyHost` drives the computer-hub config, git-proxy public URL, and edge
  host/TLS entry together.
- `network.*` carries the peers and the port for the dependencies whose
  location belongs to the cluster rather than to Tetral. Every peer list is a
  plain NetworkPolicy peer list accepting any peer shape that API allows —
  except `ciliumDNSEndpointSelectors`, which is a Cilium endpoint selector in
  Cilium's own label syntax. The defaults reproduce the canonical manifests
  exactly, and an empty list is refused at render time: Kubernetes reads an
  empty peer list as "match everything", so emptying one widens the policy
  instead of narrowing it.
  - `apiServerPeers` and `apiServerPort` — illustrative defaults
    `10.96.0.1/32` and `443`, in six ordinary NetworkPolicies. Runtime,
    Bridge, Provider Gateway, MCP and Web call TokenReview for inbound bearer
    authentication; Job Runner uses the API only for Runtime Pod and
    EndpointSlice visibility. Missing bearer credentials are rejected before
    TokenReview, and health endpoints do not use it. With Cilium disabled,
    standard NetworkPolicy evaluates the API server endpoint after Service
    translation, so set these values to that endpoint, typically the
    control-plane endpoint addresses and their port rather than the
    `kubernetes` ClusterIP; see prerequisite 3. A mismatch surfaces as stalled
    work, not as a failed install. On Cilium, the six entity policies
    described in prerequisite 3 carry this path instead.
  - `databasePeers` and `databasePort` — the in-cluster database pod label and
    `5432`, in twelve policies. The port must match the DSN in the Secrets;
    managed PostgreSQL often listens elsewhere, and a pooler in front of it
    often does.
  - `publicIngressPeers` — the labelled ingress namespace, in four policies.
    An edge that is not a pod, such as a cloud load balancer, is admitted by
    replacing this with the peer that describes it.
  - `dnsPeers` — `kube-system` plus `k8s-app=kube-dns`, in every workload
    NetworkPolicy, and
    `ciliumDNSEndpointSelectors` — the same dependency for the opt-in
    git-proxy FQDN policy. When `cilium.gitProxyFQDNPolicy=true`, that policy
    carries the L7 DNS rule that teaches Cilium the addresses behind its
    `toFQDNs` allowance; override both selectors together. One topology
    neither value reaches is NodeLocal DNSCache, where the resolver runs on
    the host network: an `ipBlock` for the link-local address expresses it
    under some CNIs and not under others.
  - `externalEgressPeers` and `externalEgressPorts` — outbound traffic for the
    workloads that reach operator-selected endpoints: API, Bridge, Job Runner
    and Web Connector blob storage; Provider Gateway model providers; MCP Connector remote MCP servers; Web
    Connector search and reader; and the git-proxy upstream. It is
    unrestricted by default because those endpoints are operator-chosen and
    resolve dynamically, on port 443 by default. If a provider, blob,
    MCP server or web endpoint URL carries an explicit port, list it in
    `externalEgressPorts`. NetworkPolicy is a union of allows, so a
    deployment that requires an egress gateway or a fixed provider range
    narrows the peer list here; adding a second, tighter policy cannot revoke
    what this one permits.
- `observability.deploymentEnvironment` and
  `observability.serviceVersion` drive every workload container. The other
  `observability` values are described in
  [Operational configuration and diagnostics](#operational-configuration-and-diagnostics)
  and [Observability exports](#observability-exports).
- `resources.*` carries the thirteen workload-container request/limit blocks.
  The remaining `resources:` mappings in the canonical YAML are fixed RBAC
  resource-name lists, not container budgets, so the chart has no values for
  them.
- `cilium.enabled` controls the six API-server Cilium objects.
  `cilium.gitProxyFQDNPolicy` adds the opt-in git-proxy Cilium policy and
  replaces its ordinary DNS and external-HTTPS NetworkPolicy branches with
  the FQDN restriction. `edge.enabled`, public TLS Secret references,
  `namespaces.create` and `observability.serviceMonitor.enabled` control the
  other explicitly enumerated optional objects.

By default, git-proxy uses `externalEgressPeers`:`externalEgressPorts` like
the other outbound workloads. Its GitHub-only guarantee is enforced in the
application layer: the upstream is hardcoded to `https://github.com`, only
git endpoint route shapes are accepted, and outbound requests honour
`HTTPS_PROXY` and `NO_PROXY`. Setting `cilium.gitProxyFQDNPolicy=true` restores the
network-layer FQDN restriction subject to the CNI limitation above.

Web egress-intent annotations derive search and reader hostnames from the same
non-secret values as its ConfigMap. Bridge, Job Runner, Web, Computer Hub and
cleanup-drives derive the object-store hostname from `blob.endpoint`.
Bridge, Job Runner, cleanup-drives and Web read their actual endpoint from Secrets
(`tetral-blob` key `endpoint`, `gateway-web-blob` key `TETRAL_BLOB_ENDPOINT`),
so their object-store annotation is advisory and correct only while
`blob.endpoint` names the same host. The api annotation remains an advisory
canonical literal. The chart cannot verify Secret values.

Queue lease wait times are logged at the default info level. Queue
notifications are wake hints: Job Runner reconnects its PostgreSQL listener and
retains timer polling as fallback, while Queue `LeaseJobRunnerJobs` remains the execution
authority.

The following remain deliberately fixed for the initial numbered Alpha line:

- `tetral-system` and `tetral-agent-runtime`, including every service FQDN,
  NetworkPolicy namespace selector, RBAC subject, and service-account
  allow-list.
- Git Proxy replicas and its HPA definition. The separated workload replicas
  and Provider HPA toggle are configurable as documented below; their existing
  autoscaling metrics and thresholds remain fixed.
- Repository names within the three image families and all other canonical
  security and topology literals.

`blob.deleteTimeoutMs` (default 30000) projects `TETRAL_BLOB_DELETE_TIMEOUT_MS`
to every object-store consumer. It bounds one exact-key DELETE including SDK
retries; earlier caller cancellation wins. A timeout retains the cleanup owner's
pending work for a later pass and does not certify server-side cancellation.
GET/PUT streaming and whole cleanup-run duration are unchanged; a full outage can
make a run take the per-key deadline repeatedly. Values must be positive integer
milliseconds.

### Notes on single values

- `network.databasePort` must match the port of the database DSN in the
  Secrets; managed PostgreSQL and a pooler in front of it often do not listen
  on 5432.
- `network.dnsPeers` is the cluster DNS. Every workload resolves names, so an
  override that does not match the cluster's DNS topology (another namespace,
  other Pod labels, NodeLocal DNSCache) breaks every service at once.
- `network.ciliumDNSEndpointSelectors` is the same DNS dependency for the
  opt-in git-proxy FQDN policy: with `cilium.gitProxyFQDNPolicy` enabled, its
  CiliumNetworkPolicy carries the L7 DNS rule behind the `toFQDNs` allowance,
  so the selector tracks `dnsPeers`.
- `network.externalEgressPeers` is the outbound HTTPS of the workloads that
  call operator-selected endpoints: blob storage of the API, Bridge, Job
  Runner, computer-hub and Web Connector; Provider Gateway model providers;
  MCP Connector remote MCP servers; Web Connector search and reader; and the
  git-proxy upstream. It is unrestricted by default because those endpoints
  are operator-chosen and resolve dynamically. NetworkPolicy is a union of
  allows, so a deployment that needs an egress gateway or a fixed provider
  range narrows this value; another policy cannot narrow it.
  `network.externalEgressPorts` must match the explicit ports of those
  endpoint URLs.
- `cilium.gitProxyFQDNPolicy` is the opt-in network-layer GitHub restriction
  of git-proxy. It needs a CNI whose L7 DNS interception works; on Cilium
  1.19.6 with k3s, VXLAN and legacy host routing (cilium/cilium#46284) it
  leaves git-proxy unable to resolve any name.
- `edge.apiHost` is the public API host; `https://<apiHost>` is also the
  `server_url` of the bootstraps that Controller claims return to CLIs.
- An empty `image.tag` is `0.0.0-dev` in a source checkout and the exact
  numbered version in a packaged release.
- `secrets.computerHubPageToken` names the Secret whose key `page-token-key`
  holds 32 bytes as 64 hexadecimal characters that sign computer-hub list page
  tokens; every hub Pod reads the same Secret.
- `gitProxyHost`: `https://<gitProxyHost>` is also the `git_proxy_url` of the
  git tickets that computer-hub issues to cloud computers.
- `observability.logLevel` and the other `observability.*` controls are shared
  by every application process and take effect on restart.
  `observability.traceSampleRatio` is quoted so that Helm renders `1.0` as
  written. `observability.otlpEndpoint` is an OTLP/gRPC endpoint such as
  `http://collector.observability:4317`; empty exports no trace; when set,
  `otlpPeers` name the collector Pods and `otlpPort` their port, which every
  workload NetworkPolicy then allows. `observability.metricsScrapePeers` are
  admitted to every workload's metrics port; empty adds no rule.
- `jobRunner.acceptNonStartingInputTimeoutMs` bounds one
  `AcceptNonStartingInput` call to a Runtime Pod.
- `runtime.sessionIdleCleanupMs` is the Session idle time: how long an idle
  Session keeps its Runtime Pod before it is released. Bridge and Job Runner
  read the same value, as `TETRAL_BRIDGE_SESSION_IDLE_CLEANUP_MS` and
  `TETRAL_BRIDGE_JOB_RUNNER_SESSION_IDLE_CLEANUP_MS`.
- `runtime.threadSweepIntervalMs` and `runtime.threadIdleMs` are given to the
  Runtime as `TETRAL_RUNTIME_THREAD_SWEEP_INTERVAL_MS` and
  `TETRAL_RUNTIME_THREAD_IDLE_MS`: every sweep interval a Runtime Pod removes
  from memory each thread whose last activity is at least the idle time old
  and that has nothing pending.
- `computerHub.autoscaling`: the HorizontalPodAutoscaler keeps between
  `minReplicas` and `maxReplicas` hub Pods at an average of
  `targetOpenStreamsPerPod` open client streams (`computerhub_open_streams`
  through prometheus-adapter); two Pods keep a serving hub while one restarts.
- `computerHub.maxCredentialLifetime` is the latest expiry an issued
  connection credential may have, as a Go duration after issuance, and the
  lifetime of a credential issued without one.
- `computerHub.minCLIVersion` and `recommendedCLIVersion` are semantic
  versions: a ready from an older CLI than the minimum is refused with
  `cli_upgrade_required`; an instance whose CLI is older than the recommended
  version reads `cli_update_available`. The recommended version is never lower
  than the minimum.
- `computerHub.streamMaxAge` and `streamDrainWindow` are Go durations: a
  stream lasts `streamMaxAge` plus up to a tenth of it before a stream-only
  disconnect; a stopping Pod spreads its streams' disconnects over
  `streamDrainWindow`, at most 15s.
- `drives.uploadBudgetBytesPerMinute` is the bytes per minute each Workspace
  may upload to its drives, one budget shared by the API and computer-hub; at
  least 65536, the least a request counts.
- `cleanup.requestClaimTimeout` and its sibling are Go durations: a claimed
  Controller request returns to pending this long after its claim, and a
  pending one expires this long after it was recorded.
  `cleanup.drives.schedule` is the schedule of the daily drive cleanup
  CronJob, `cleanup-drives`.
- `replicas.*`: each Deployment starts independently; enabled provider
  autoscaling keeps its floor of two. Event Stream distributes new SSE
  connections; an active stream stays on its Pod.
- `routing`: Istiod is installed separately; the workload routes are mandatory
  in both profiles and are no chart option. The revision must equal the locked
  Istio revision `1-31-1`; any other value is refused.
- `transport.storeTrustConfigMap` is operator-provided public trust; no
  workload receives an issuer signing key. `transport.databaseCapacity` is the
  aggregate server capacity, including rollout surge, both Bun generations and
  reserve.
- `preview`: Core NATS is an independently installed, pinned official-chart
  release. Disabling previews leaves PostgreSQL formal SSE active.
- `eventStream.*` are projections of Event Stream's typed defaults;
  `pollIntervalMs` is the round interval of the shared idle checks, not a
  per-viewer timer.
- `rollout` is resolved against each workload's replica or HPA bound in the
  connection ledger.
- `lifecycle.*`: application drains and cancellation joins are bounded inside
  each Pod's grace. `runtimeDrainMs` and its siblings are checked projections
  of the Runtime's typed phase defaults; the Pod grace adds a fixed 5s signal
  margin. `settlementAttemptTimeoutMs` caps one final settlement attempt,
  clipped to the method, the caller and the remaining phase; it is no further
  phase allocation.
- `nativeCertificates` is optional native leaf automation. The issuer is an
  operator-installed, separately scoped intermediate; signing material never
  enters the chart. Leaf lifetimes are fixed by the chart at 24h with an 8h
  renewal lead and a key rotation per renewal; they are a security contract,
  not a value.
- `authIssuerNetwork`: federation URLs, CA trust and private CIDRs are
  imported by `tetral-auth-policy` into Auth's durable registry. Only Auth
  makes the matching native HTTPS requests. Supply exact public CIDRs or
  private namespace and Pod peers.
- `imageStore.lifetimeSeconds` is how long an image or document attachment
  stays readable after it is stored; Bridge collects it afterwards.

### Notes on rendered objects

- Each internal route sets `timeout: 0s` and `retries.attempts: 0`: the
  application descriptor owns the configurable deadline of each method, and an
  independent proxy timer would shorten it.
- An `AuthorizationPolicy` names each caller by its full SPIFFE URI in the
  canonical inventory; the rendered principal drops the `spiffe://` prefix,
  which Istio adds. Probes and listeners other than the receiving port keep the
  `NetworkPolicy` of their owner.
- The daily drive cleanup is its own `CronJob`, apart from the per-minute
  cleanup, so a long drive run never delays a phase. Only the drive `CronJob`
  reaches the blob store; the per-minute cleanup keeps database, DNS and OTLP
  egress alone.
- With the preview enabled, the Provider Gateway sidecar excludes outbound port
  `4222`: the official NATS client owns its security and reconnect.
- The database connection ledger counts one Go pool for each named consumer,
  and two for the two Cleanup `CronJob`s, each never overlapping itself. Go
  replaces credentials on new connections in one pool; Bun keeps at most two
  generations of a pool per process, candidates included. Event Stream reads
  its DSN from its own environment name, not `DATABASE_URL`. The HPA limit
  bounds the Pods of an autoscaled workload and does not cap its separately
  declared initial Deployment; Queue stays at one replica.
- A Deployment's surge, absolute or a percentage, resolves against its replica
  bound. A duration value is read as the seconds of a Go duration that already
  passed the duration syntax, such as `1m30s`, since the template functions
  have no duration parser. JSON renders integral numbers in decimal where
  `printf` could use an exponent.
- The chart checks only the structure of a configured address, with no parser
  error that would echo the value; each workload validates the full URL. Queue
  retry and Runner lease settings are validated by their own workloads.
- Portable diagnostics settings are boot controls and never carry credentials
  or request content.

## Database preparation and compatible rollout

Database preparation is a separate deployment step. Run `tetral-db-prepare`
from the same immutable revision as the workloads, with administrative TLS
trust/name configuration and operator-selected roles. The command creates the
complete current schema only in an empty database. An exact current-schema
repeat is idempotent. A predecessor, partial or incompatible schema is rejected;
there is no incremental predecessor migration or old-binary fallback.

For a fresh installation, prepare the empty database and roles, seed bootstrap
state, then install matching workloads. All database consumers verify the exact
current schema and their scoped serving role before readiness. Runner uses the
separate `job_runner` role through `tetral-database/job-runner-url`; it cannot
inherit Bridge's process-registry writes. Provider Gateway and MCP Connector use
the separate `provider_gateway` and `mcp_connector` roles through
`tetral-database/provider-gateway-url` and `tetral-database/mcp-connector-url`;
MCP Connector cannot read provider session bindings or platform provider keys.

A future rollout requires independently demonstrated schema, protocol and
handoff compatibility. Preserve `maxUnavailable: 0`, bounded surge and the
aggregate connection ledger. Readiness before replacement retirement does not
replace application admission or direct-channel fencing. An incompatible
change requires coordinated maintenance and a separately designed data recovery
or forward change. `helm rollback` changes workloads, not database state; it
cannot make a predecessor binary compatible with the current schema. Do not
use `--atomic` as a database recovery mechanism. `--wait` observes workload
readiness and does not establish rollout or transport behavior.

## Ownership metadata

The chart does not add Helm labels. Helm writes release ownership metadata
server-side. The canonical manifests contain
`app.kubernetes.io/managed-by: kustomize` 20 times: 17 top-level labels on api,
auth, and event-stream objects are rewritten to `Helm` during installation,
while the three pod-template copies survive as `kustomize`. Selectors use only
`app.kubernetes.io/name`, so this does not change matching, but installed
objects are not byte-identical to the files.

## Registered follow-ups

Two follow-ups are intentionally outside this chart:

1. Parameterize the two fixed namespaces as one security-reviewed change.
2. Drop stale `kustomize` managed-by labels from the canonical manifests.

## Independent workload replicas and access

Bridge, Job Runner, Computer Hub, Provider Gateway, MCP Connector and Web Connector each own
one Deployment, ServiceAccount, Service and metrics/probe port. The chart
removes the former combined Gateway resources and the shared `gateway`
ServiceAccount; the database role contract likewise has no shared `gateway`
role.
Their declared Deployment replica defaults are one. Set `replicas.api`, `replicas.auth`, `replicas.bridge`,
`replicas.jobRunner`, `replicas.providerGateway`, `replicas.mcpConnector` or
`replicas.webConnector` independently to a positive integer.
A HorizontalPodAutoscaler scales computer-hub between
`computerHub.autoscaling.minReplicas` (default two, so a CLI keeps a serving
hub while one Pod restarts, and the Deployment's initial replicas) and
`computerHub.autoscaling.maxReplicas` (default ten) at an average of
`computerHub.autoscaling.targetOpenStreamsPerPod` (default 1,000) open client
streams per Pod, the `computerhub_open_streams` gauge through the
prometheus-adapter metric source Git Proxy's autoscaler uses; the connection
budget counts the maximum. A hub Pod has a 30-second termination grace period
in which it drains its streams.
`computerHub.minCLIVersion` and `computerHub.recommendedCLIVersion`, semantic
versions defaulting to `0.0.0`, set the oldest CLI whose ready the hub accepts
and the version below which instance reads report `cli_update_available`; the
recommended version must not be lower than the minimum.
`computerHub.streamMaxAge` (default `30m`) is a stream's age limit before a
stream-only disconnect, plus up to a tenth of it drawn per stream, and
`computerHub.streamDrainWindow` (default `10s`, at most `15s`) the time over
which a stopping hub Pod spreads its streams' disconnects; both are Go
durations. Cleanup returns a claimed Controller request to pending
`cleanup.requestClaimTimeout` (default `5m`) after its claim and expires a
pending one `cleanup.requestPendingExpiry` (default `10m`) after it was
recorded; both are Go durations. Cleanup is scheduled once per minute and
handles such requests in later runs; an attempt that fails leaves them for
a later run. The schedule is not a completion deadline: a run still in
progress, an unavailable database, contention or a backlog can delay the
transitions, and no maximum time after these limits is set.

`autoscaling.providerGateway.enabled` defaults to true and retains the existing
HPA: minimum two, maximum ten, CPU utilization target 70 percent. An enabled
`autoscaling.providerGateway.maxReplicas` must be at least two. The HPA controls
Provider Gateway replicas after reconciliation; `replicas.providerGateway` still
sets the initial Deployment count, which may exceed the HPA maximum. Set
autoscaling to false to use that replica count directly, including one replica.
It has no effect on MCP or Web replicas.
Internal Istiod/Envoy routing is mandatory, including a one-replica deployment.
Provider Gateway uses an ordinary ClusterIP Service without session affinity.
Scoped source proxies own per-RPC selection; the Runtime client retains its
channel without installing its own replica load-balancing policy. MCP and Web
also use ordinary ClusterIP Services.

Runner alone watches Runtime Pods and EndpointSlices and controls Runtime RPCs.
In both profiles its placement probes use Runtime TCP 8080, with egress scoped
to the Runtime namespace and pod selector. The same peer permits only the
profile-selected direct command port alongside that probe port.
Bridge alone serves its durable API and has no visibility watch grant. Separate
receiver identities hold TokenReview create permission; Runner has no inbound
TokenReview role. Internal RPC tokens use `tetral-internal-grpc`, while projected
Kubernetes API reviewer/watch tokens retain the API audience. Each database
workload is granted only its own serving DSN: Bridge, Job Runner, Provider
Gateway, MCP Connector, Cleanup and Git Proxy read their own
`tetral-database` keys, and API, Auth, Queue and Event Stream read their own
database Secrets.
Raw, service-owned and rendered Helm tests assert exact ports, selectors,
credential paths, RBAC and NetworkPolicy peers, including denied inherited access.

## Internal routing and protected stores

Install the [locked Istiod prerequisite](../../istio/README.md) before workloads.
Internal routing is not a chart option: the chart fixes the locked Istio release,
and a `routing.revision` other than the locked revision is rejected.
Runtime, Runner, Bridge, Provider Gateway and MCP Connector always
receive the locked proxy. Hardened mode also gives Queue and Web receiver
proxies. Source/destination route scopes are generated from
`files/internal-routing.json`: exact service-account URI identities, service
DNS, business port and permitted profile. Adding a caller requires changing
that inventory and its tests.

Each scoped HTTP/2 route selects `LEAST_REQUEST`, connects within one second,
and has no generic retry. Two consecutive local-origin failures eject an
endpoint for ten seconds; status-based ejection is disabled, max ejection is
100 percent and panic routing is disabled. All-unhealthy traffic fails within
its caller deadline. Bridge's exhaustive descriptor policy owns method
budgets. Its proxy routes have timeout zero so a valid configured application
budget is preserved; Queue routes retain their five-second envelope. A shorter
parent deadline still wins.

The default `transport.profile=standard-routed` exposes Runtime directly to
Runner on plaintext 19090, excluding exactly that port from mesh capture.
Hardened mode exposes TLS 19443 through the Runtime proxy and leaves the
Runtime's business listener only on 127.0.0.1:9090. It excludes exactly 19443 from capture,
requires TLS 1.3, full certificate verification and exact Runner/Runtime URI
SANs, and disables session resumption. The rendered filter adds one inbound
listener and one static single-loopback cluster. Runtime server leaf/private
key mount only in the proxy; Runner's native client owns its separate mounted
leaf. PodUID, process ID and binding fences remain enforced after TLS. There is
no endpoint/profile fallback or cross-Pod replay.

All deployed PostgreSQL and object-store consumers use native verified TLS.
Supply `transport.storeTrustConfigMap` with `database-ca.crt` and
`object-store-ca.crt`, and set the exact `databaseServerName` and
`blobServerName`. The deployed chart supplies both trust/name references;
explicit TLS construction validates them. Programmatic Bun SQL callers that
omit both explicit TLS options retain URL-selected transport. PostgreSQL URL
sslmode cannot downgrade explicit TLS, and protected Unix sockets are refused.
Protected object stores require HTTPS and use direct connections; environment
HTTP/CONNECT proxies do not own their TLS path. Ordinary store bytes,
create-only writes and database roles remain unchanged.

Go PostgreSQL consumers retain one pool and acquire a validated credential
snapshot for each new connection. A valid trust update closes idle sockets;
admitted transactions retain their connection until completion, then discard
retired connections before returning them to the pool. Object stores retain at
most two HTTP transport generations. Each admitted response body owns its
generation through EOF or Close; new operations use the active transport.
Retirement closes idle sockets immediately and bounds old response bodies to
20 seconds, then closes remaining old sockets. Further updates retain only the
latest mounted reference until the retired transport closes. Bun consumers validate a candidate SQL pool
before activation. Each actual store operation and entire transaction remains
inside one generation-owned `withSQL` callback, including lazy query execution,
issuer work and commit. Replacement owns at most two pools, including the
candidate and draining pool. While both exist, only the latest mount reference
is pending; it is re-read after old-pool closure. Malformed updates preserve
only previously valid material and emit bounded failure observations. Expired
material cannot admit a fresh connection. CA retirement requires bounded drain
of connections established with the retired generation. Shutdown first joins
application producers, then closes both SQL generations within the remaining
process deadline; it does not start a pending replacement.

For hardened direct TLS, supply `tetral-runtime-direct-trust` with `ca.crt`
and separate `tetral-runtime-direct-tls` and `tetral-runner-direct-tls` Secrets
with `tls.crt`/`tls.key`. The Runtime certificate has the configured
`runtimeServerName` DNS and exact Runtime URI SAN; Runner has its exact URI SAN.
CA and complete leaf/key generations are projected atomically by the operator.
The application cannot repair unavailable issuance by creating trust material.
Hardened startup also requires successful initial updates for both named SDS
leaf and validation resources. The chart retains those counters for the fixed
local admin readiness check; socket acceptance alone does not establish TLS
readiness.

Application drains are configured through `lifecycle.*Ms`. The chart passes the
owning parser's milliseconds environment values and rejects drains that exceed
Pod grace after cancellation, resource and proxy joins. Runtime projects the
existing typed phase defaults through `runtimeDrainMs=60000`,
`runtimeSettlementMs=15000`, `runtimeLocalJoinMs=5000` and
`runtimeProxyJoinMs=5000`; the actual Runtime proxy drain annotation follows the
configured proxy phase. `runtimeGraceSeconds=90` must cover all four phases plus
the fixed five-second scheduling/signal margin. These are shared phase deadlines,
not per-Session extensions or preStop sleeps. `settlementAttemptTimeoutMs=5000`
sets the final phase's per-Bridge-attempt cap through
`TETRAL_RUNTIME_SETTLEMENT_ATTEMPT_TIMEOUT_MS`. It accepts 1–2147483647
milliseconds and is clipped by the method, caller and remaining settlement
deadline. It can exceed the total settlement phase and adds no time to Pod grace.
Queue and Web receive the configured
`cancelJoinMs` through `TETRAL_CANCEL_JOIN_TIMEOUT_MS`. Queue and Web drain plus
join must each fit 25 seconds in both profiles, preserving a five-second
signal/proxy margin. Queue and
Web retain their typed drain maxima of 25 and 20 seconds respectively; a shorter
configured join can increase the Queue drain within those bounds.
Both retain a 30-second Pod grace. git-proxy's Pod grace is its drain grace
(`TETRAL_GIT_PROXY_DRAIN_GRACE_SECONDS`, 1800 seconds) plus a five-second
signal margin. Runner's default
30-second drain and five-second cancellation join fit its 45-second grace with
five seconds each for resource joins and proxy drain. Provider Gateway and MCP
retain separate 30-second business drains and configurable five-second forced
cancellation joins (`providerJoinMs`/`mcpJoinMs`); each drain plus join plus
five-second proxy margin must remain strictly below its 60-second Pod grace.
Their database close uses the remaining shared shutdown deadline after worker
join.

## PostgreSQL connection ledger

`tetral-database-connection-budget` records maximum owned pool slots, operator
reserve, server capacity and external consumers. Defaults leave capacity and
external consumers unknown and its status unresolved. These are required
operator bindings before deployment; an unknown shared consumer is not zero.
`databaseReserve=8` is a portable example reservation, not measured server
capacity. Bind every external/admin consumer and available server connections
after server-reserved slots using `transport.externalDatabaseConnections`,
`transport.databaseCapacity` and `transport.databaseReserve`.

The ledger counts the greater of initial Deployment replicas and an enabled
HPA maximum, then resolves absolute or percentage `rollout.maxSurge` against
that bound. Disabled autoscaling counts only initial replicas. Go processes
count one pool; Provider Gateway and MCP count
two generations throughout simultaneous rollout and trust replacement. API,
Auth, Computer Hub, Queue and Event Stream each count their replica plus surge; Git Proxy
uses its existing HPA maximum of ten plus surge. Cleanup counts two independently nonoverlapping CronJobs, ordinary cleanup
and drive cleanup; the two jobs may run together. Pool-backed listeners and worker
concurrency do not add another pool. Separately configured old/new release
cohorts require a combined ledger for both settings. A fully bound capacity
below the total is rejected at render time. The default owned maximum is 980
slots, before reserve and external consumers. Rendered subset fixtures prove
128/127 and 368/367 boundaries without claiming eagerly opened connections.

Regenerate raw/service projections with `python3 deploy/render-manifests.py`.
The default raw directory is the standard profile. The complete alternate raw
set in `deploy/kubernetes/profiles/hardened` replaces the default set; applying
both sets together is unsupported. The local TLS fixtures use controlled
certificates and Docker networks; issuing/policy/rollout behavior still needs
verification in the deployment's actual environment.

## Public previews and Event Stream bounds

`replicas.eventStream` controls independent SSE processes and contributes each
replica plus rollout surge to the PostgreSQL connection ledger. Every opted-in
process uses an ordinary Core NATS subscription, so cross-process viewers each
receive their own preview copy. Provider Gateway receives only publisher
credentials; Event Stream receives only subscriber credentials. The Runtime,
Runner, API, Auth and MCP Connector receive no NATS credentials. `preview.brokerAddress`
is a DNS name on 4222 without URL credentials. Standard routing uses
`nats://`; hardened native transport uses `tls://` with complete verified
trust/role certificate paths and excludes 4222 from Provider Gateway's mesh
capture.

`preview.gateway` (the Provider Gateway publisher) configures the bounded
publication queue, batch byte/frame limits, connect/flush deadlines, retry cap,
credential poll interval, and native NATS heartbeat settings. `preview.subscriber` configures the connect deadline,
the supervisor's fresh-connection retry interval and its own native NATS
heartbeat settings. `eventStream`
configures the shared idle-check round interval, heartbeat and write
deadlines, preview setup timeout, hub/viewer/subscription byte and frame
limits, and active request limit.
Defaults are projections of the typed service defaults. The chart rejects
nonpositive/out-of-range values, a viewer larger than its hub, and a publisher
batch that cannot fit the queue. Values use milliseconds where named `Ms`.
The two roles share environment key names but retain distinct client defaults:

| Helm role settings | `TETRAL_NATS_PING_INTERVAL_MS` | `TETRAL_NATS_MAX_PING_OUT` |
|---|---|---|
| `preview.gateway.pingIntervalMs` / `maxPingOut` | Default 1000; range 1–60000 ms | Default 1; range 1–16 |
| `preview.subscriber.pingIntervalMs` / `maxPingOut` | Default 120000; range 1–3600000 ms | Default 2; range 1–16 |

Provider Gateway's defaults bound detection of an idle lost publisher. Event
Stream keeps the pinned Go client's existing two-minute/two-outstanding-ping defaults; its
reconnect supervisor and projected timeout settings remain independent.
These operational limits do not change preview JSON or durable event identity.
Set `preview.enabled=false` to omit all broker credentials, network grants and
publisher policy variables; formal Event Stream bounds remain configured.


## Public edge transport and issuer access

The API edge calls the Auth-owned gRPC Check listener on 9095 before forwarding
protected routes. Only exact `POST /v1/oauth/token` bypasses Check. The API
route sends the path prefixes `/v1/client`, `/v1/instance_requests` and
`/v1/instances` to `computer-hub` in a rule ahead of the `/v1` rule for `api`,
under the same Check; connection keys authenticate only under `/v1/client/`.
Credential selection remains Auth's common API-key/Bearer domain; the proxy preserves raw
duplicate headers, generates a new request ID, removes caller identity and
forwarding metadata before authorization, and removes credentials afterward.
Git uses its own hostname and backend ticket boundary. Every other `X-Tetral-`
header and every `X-Original-` header is removed there; its exact Git ticket is
preserved only for Git Proxy. Public HTTP redirects without a business backend;
escaped slash/backslash requests are rejected before redirect or Check.

Standard routing uses plaintext edge-to-service HTTP and gRPC inside the
explicit network boundary. Hardened routing replaces those same business
listeners with native TLS; it opens no additional plaintext business port.
API/Auth/Event Stream/Git Proxy/Computer Hub require `TETRAL_HTTP_TRANSPORT=native-mtls` and
complete CA/leaf/key/exact edge URI configuration. Auth Check uses the separate
`TETRAL_AUTH_GRPC_*` configuration. Health and metrics remain restricted separate
listeners. The shared Go loader validates complete mounted generations and
retains only valid prior material after a malformed replacement. New handshakes
use fresh material; trust removal requires the owning connection-drain procedure.

Federation policy is imported before Auth starts with `tetral-auth-policy`,
including canonical issuer/endpoint URLs, public CA trust and any explicitly
allowed private CIDRs. Its durable registry is the sole configuration source.
The native verified HTTPS client ignores ambient HTTP proxy settings, rejects
redirects and mixed unsafe DNS answers, and caps discovery/JWKS requests and
cache refreshes. Enable `authIssuerNetwork` only with explicit destination CIDRs
or both namespace and Pod selectors, plus exact HTTPS ports. Ordinary
NetworkPolicy admits destinations and ports, not DNS names; imported rule trust
and origin checks remain independent. Auth alone receives these network grants.
Keycloak is a test dependency and is absent from the production application chart.

`deploy/managed/resource-inventory.json` lists exact portable application/profile
identities and independently owned prerequisites. Its removal entries require
both exact resource identity and the historical owner labels recorded for each
object. Retire all nineteen superseded Ingress, combined Gateway fleet, RBAC
and Sandbox workload objects before opening the new edge; preserve unrelated
controllers, CRD ownership, stores and applications. A fresh target starts with
a dedicated empty database and object namespace; initialization never performs
a predecessor migration or reverse data rewrite.


## Operational configuration and diagnostics

`observability` projects deployment environment, service version, log level,
maximum record bytes, summary interval, burst, trace sampling ratio, slow-query
threshold and, when set, the trace endpoint into every application process.
Log defaults are Info, 16384 bytes, 30000 milliseconds and one record per
failure window; the trace and slow-query values are described in
[Observability exports](#observability-exports). Changes take effect on
restart. `queue` exposes reclaim interval/batch and retry base/cap/attempts;
`jobRunner` exposes lease duration, heartbeat and batch.
Retry cap must cover its base and heartbeat must be shorter than lease. The
owning startup parsers also enforce transport and shutdown constraints and the
Job Runner's 5000-300000 millisecond lease duration range.

`deploy/managed/configuration-inventory.json` records each semantic family's
owner, defaults, units, unset/zero policy, constraints and portable projection
disposition. Domain protocol, cryptographic and durable policy constants remain
with their owners. Database capacity is independently checked across replicas,
HPA maxima, surge, scheduled processes and possible pool generations.

`deploy/managed/logging-inventory.json` maps actual sanitized application fields
and optional correlation to service, process, Session and request scopes. A
request joins the Auth Check record's `request.id` to the backend records'
`edge.request.id`, the signed request ID of the verified principal. Proxy access
logging is disabled for the public edge, including Git ticket traffic, and for
the internal routing sidecars; proxy failures surface in application records,
proxy statistics and vendor startup/control output. Kubernetes collection metadata
is external custody information; it is not an application Session identity.
Neither inventory prescribes a remote log backend or retention policy.

## Observability exports

Engine exports three signals and deploys no collector, Loki, Prometheus or
trace backend; the operator runs those and points Engine at them.

- **Records.** Every application process writes its records to stderr as
  newline-delimited JSON, which Kubernetes keeps as the container's log.
  [`deploy/observability/alloy.example.alloy`](../../observability/alloy.example.alloy)
  is a Grafana Alloy configuration that reads the Pods' logs, parses the
  records, sets only `cluster`, `namespace`, `service` and `env` as labels plus
  `log_type` from the record's `log.type`, keeps `trace_id` as structured
  metadata and pushes to the Loki URL the operator fills in.
- **Metrics.** Every workload except Cleanup serves Prometheus text on
  `/metrics` at its metrics port, listed below. Cleanup is a CronJob with no
  listener; it keeps its push exporter, `TETRAL_CLEANUP_METRICS_EXPORT_URL`.
- **Traces.** With `observability.otlpEndpoint` set, every process exports its
  spans over OTLP/gRPC to that endpoint, sampled at the trace's root. Without an
  endpoint no span leaves a Pod, and records still carry their trace ID.

| Value | Default | Accepted values | Effect |
|---|---|---|---|
| `otlpEndpoint` | `""` | empty, or an `http`/`https` URL with a host, such as `http://otel-collector.observability:4317` | `OTEL_EXPORTER_OTLP_ENDPOINT` in every workload; empty exports no trace |
| `otlpPeers` | `[]` | NetworkPolicy peers, each with a `namespaceSelector` or an `ipBlock`; required when `otlpEndpoint` is set | every workload NetworkPolicy allows egress to them on `otlpPort` |
| `otlpPort` | `4317` | a TCP port, 1 to 65535 | the collector Pods' port as NetworkPolicy sees it after Service translation |
| `traceSampleRatio` | `"1.0"` | a decimal from 0 to 1 | `TETRAL_TRACE_SAMPLE_RATIO`, the share of new traces sampled at their root; 0 samples none |
| `slowQueryMs` | `250` | a positive integer of milliseconds, at most `9223372036854` (representable by both Go durations and TypeScript safe integers) | `TETRAL_DB_SLOW_QUERY_MS`; a named database statement that takes longer records a `WARN` `db.query.slow` |
| `metricsScrapePeers` | `[]` | NetworkPolicy peers, each with a `namespaceSelector` or an `ipBlock` | every workload NetworkPolicy admits them on its metrics port; empty adds no rule |
| `serviceMonitor.enabled` | `false` | a boolean | one `monitoring.coreos.com/v1` ServiceMonitor per workload metrics Service |

All values are under `observability`. Numeric ranges and endpoint structure
(`http`/`https`, a nonempty hostname and an optional numeric port) are checked
at render time without echoing the supplied endpoint. Workloads perform complete
URL validation at startup. Integral YAML diagnostic values are emitted as decimal strings,
including values above one million; fractions and overflow are refused. The
default ratio is quoted because Helm renders an unquoted
`1.0` as `1`, which is equally valid. The workload NetworkPolicies live in
`tetral-system` and `tetral-agent-runtime`, so a peer needs a
`namespaceSelector` or an `ipBlock`: a `podSelector` alone would match only
Pods in each policy's own namespace. The endpoint's port and `otlpPort` usually
agree; they differ when the collector Service maps its port to another Pod
port.

| Workload | Namespace | Metrics port | Service and port name |
|---|---|---|---|
| `agent-runtime` | `tetral-agent-runtime` | 8080 | `agent-runtime`, `http` |
| `api` | `tetral-system` | 8081 | `api-metrics`, `metrics` |
| `auth` | `tetral-system` | 8081 | `auth-metrics`, `metrics` |
| `bridge` | `tetral-system` | 8080 | `bridge`, `http` |
| `computer-hub` | `tetral-system` | 8081 | `computer-hub-metrics`, `metrics` |
| `event-stream` | `tetral-system` | 8081 | `event-stream-metrics`, `metrics` |
| `git-proxy` | `tetral-system` | 8081 | `git-proxy`, `metrics` |
| `job-runner` | `tetral-system` | 8081 | `job-runner`, `metrics-job` |
| `mcp-connector` | `tetral-system` | 8081 | `mcp-connector`, `mcp-http` |
| `provider-gateway` | `tetral-system` | 8080 | `provider-gateway`, `http` |
| `queue` | `tetral-system` | 8080 | `queue`, `http` |
| `web-connector` | `tetral-system` | 9464 | `web-connector`, `web-metrics` |

With `serviceMonitor.enabled`, install the Prometheus Operator CRDs first. Each
ServiceMonitor lives in its workload's namespace with the labels
`app.kubernetes.io/name` and `app.kubernetes.io/part-of: tetral`; the
Prometheus resource's ServiceMonitor and namespace selectors must select them.
`honorLabels: true` keeps the `service` label that Engine metrics carry;
without it the Operator's own `service` target label, the Kubernetes Service
name, would replace it.

Without the Prometheus Operator, a plain Prometheus scrapes the same ports
through Pod discovery. Its service account needs to list and watch Pods in both
namespaces, and `metricsScrapePeers` must admit its Pods:

```yaml
scrape_configs:
  - job_name: tetral
    honor_labels: true
    kubernetes_sd_configs:
      - role: pod
        namespaces:
          names: [tetral-system, tetral-agent-runtime]
    relabel_configs:
      # Keep each workload's metrics port and no other container port.
      - source_labels: [__meta_kubernetes_pod_label_app_kubernetes_io_name, __meta_kubernetes_pod_container_port_number]
        regex: (agent-runtime|bridge|provider-gateway|queue);8080|(api|auth|computer-hub|event-stream|git-proxy|job-runner|mcp-connector);8081|web-connector;9464
        action: keep
      - source_labels: [__meta_kubernetes_namespace]
        target_label: namespace
      - source_labels: [__meta_kubernetes_pod_name]
        target_label: pod
```
