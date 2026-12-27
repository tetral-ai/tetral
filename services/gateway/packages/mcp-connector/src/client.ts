import { getEventListeners } from "node:events";
import { DiscoverySDKClient, McpDiscoveryError, MCP_DISCOVERY_TIMEOUT_MS } from "./discovery.js";
import type { DiscoveryFailureReason } from "./discovery.js";
import { StreamableHTTPClientTransport, StreamableHTTPError } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import type { FetchLike } from "@modelcontextprotocol/sdk/shared/transport.js";
import type { McpExecutionObservation } from "./logger.js";
import { mcpPhaseCompletedLogRecord } from "./logger.js";
import { causeOf, semanticErrorFields } from "@tetral/ts-observability";
import type { FailureCause } from "@tetral/ts-observability";
import { ErrorCode, McpError } from "@modelcontextprotocol/sdk/types.js";
import type { McpServerResolver, ResolvedMcpServer } from "./server-resolver.js";
import { validateAdapter } from "./adapters/registry.js";
import { UnauthorizedError } from "@modelcontextprotocol/sdk/client/auth.js";
import { McpConnectorError, mcpFailureCause } from "./errors.js";
import type { McpCallToolResult } from "./formatter.js";
import type { McpCredentialResolution, McpCredentialResolver } from "./credential.js";
import { createMcpFetch } from "./http-fetch.js";
import {
  MCP_EXECUTION_TIMEOUT_MS, MCP_CALL_TIMEOUT_MS, MCP_SESSION_IDLE_TIMEOUT_MS,
  MCP_CONNECT_TIMEOUT_MS,
  MCP_CREDENTIAL_RESOLUTION_TIMEOUT_MS,
  MCP_MAX_CONNECTIONS, MCP_MAX_CALLS,
} from "./phase-budgets.js";
import type { McpCallProgress, McpClient, McpClientTool, McpConnectorLogger, McpLogRecord, McpToolList } from "./service.js";
import type { CallToolResult, CompatibilityCallToolResult, ListToolsResult } from "@modelcontextprotocol/sdk/types.js";

export const MCP_CALL_TIMEOUT_SECONDS = MCP_CALL_TIMEOUT_MS / 1000;
export const MCP_SESSION_IDLE_SECONDS = MCP_SESSION_IDLE_TIMEOUT_MS / 1000;
export const MCP_RECONNECT_DELAYS_MS = [1000, 4000, 16000] as const;
export const MCP_RECONNECT_MAX_RETRIES = 3;
export const MCP_TOOL_NOT_AVAILABLE_MESSAGE = "tool not available";
export const MCP_TOOL_LIST_UNREADABLE_MESSAGE = "The MCP server's tool list could not be read.";
export const MCP_SERVER_UNREACHABLE_MESSAGE = "The MCP server could not be reached.";
export const MCP_CALLS_FULL_MESSAGE = "The MCP connector is running its limit of tool calls; the call was not sent. Call the tool again.";
export const MCP_CONNECTIONS_FULL_MESSAGE = "The MCP connector holds its limit of connections and every one is in use; nothing was sent. Call the tool again.";
export { MCP_DISCOVERY_MAX_PAGES, MCP_DISCOVERY_MAX_TOOLS, MCP_DISCOVERY_MAX_BYTES } from "./discovery.js";
export { MCP_CONNECT_TIMEOUT_MS, MCP_CREDENTIAL_RESOLUTION_TIMEOUT_MS } from "./phase-budgets.js";

type McpIdentity = {
  readonly workspaceId: string;
  readonly sessionId: string;
  readonly mcpServerName: string;
  readonly agentName?: string | undefined;
  readonly agentKey?: string | undefined;
};

type ToolsListChangedFailure = "refresh_failed";

export interface SDKClientLike {
  onerror?: ((error: Error) => void) | undefined;
  connect(transport: unknown, options?: { readonly timeout?: number; readonly signal?: AbortSignal }): Promise<void>;
  listTools(params?: unknown, options?: { readonly timeout?: number; readonly signal?: AbortSignal }): Promise<ListToolsResult>;
  callTool(
    params: { readonly name: string; readonly arguments?: Record<string, unknown> | undefined },
    resultSchema?: unknown,
    options?: { readonly timeout?: number; readonly signal?: AbortSignal },
  ): Promise<CallToolResult | CompatibilityCallToolResult>;
  getServerVersion?(): { readonly title?: string | undefined } | undefined;
  close(): Promise<void>;
}

export interface McpTransportInput {
  readonly url: URL;
  readonly token?: string | undefined;
  readonly requestHeaders?: Readonly<Record<string, string>> | undefined;
  readonly fetch?: FetchLike | undefined;
}

export interface McpSDKClientOptions {
  readonly credentialResolver: McpCredentialResolver;
  readonly serverResolver: McpServerResolver;
  readonly logger?: Pick<McpConnectorLogger, "error"> & Partial<Pick<McpConnectorLogger, "info">> | undefined;
  readonly createClient?: ((identity: McpIdentity, onToolsListChanged: () => void) => SDKClientLike) | undefined;
  readonly createTransport?: ((input: McpTransportInput) => unknown) | undefined;
  readonly fetch?: FetchLike | undefined;
  readonly monotonicNow?: (() => number) | undefined;
  readonly executionTimeoutMs?: number | undefined;
  readonly idleTimeoutMs?: number | undefined;
  readonly callTimeoutMs?: number | undefined;
  readonly credentialTimeoutMs?: number | undefined;
  readonly connectTimeoutMs?: number | undefined;
  readonly discoveryMaxPages?: number | undefined;
  readonly discoveryMaxTools?: number | undefined;
  readonly discoveryMaxBytes?: number | undefined;
  readonly discoveryTimeoutMs?: number | undefined;
  readonly maxConnections?: number | undefined;
  readonly maxCalls?: number | undefined;
  readonly setTimer?: ((callback: () => void, ms: number) => ReturnType<typeof setTimeout>) | undefined;
  readonly clearTimer?: ((timer: ReturnType<typeof setTimeout>) => void) | undefined;
}

type PhaseIdentity = McpIdentity & { readonly observers?: () => readonly (() => McpExecutionObservation)[] };
interface RefreshBudget { operationSpent: boolean; refreshTriggered: boolean; observer?: () => McpExecutionObservation; }
interface OpeningWaiter { deadline: number; budget: RefreshBudget; reject: (error: unknown) => void; }
interface ConnectionOpening { baseKey: string; key: string; endpoint: string; controller: AbortController; waiters: Set<OpeningWaiter>; handshakeSpent: boolean; operationSpent: boolean; promise: Promise<{entry: ConnectionEntry; opened: true}>; }
interface CachedListing { readonly list: McpToolList; readonly names: ReadonlySet<string>; readonly taskOnly: ReadonlySet<string>; }
interface ConnectionEntry {
  readonly endpoint: string;
  readonly baseKey: string;
  readonly key: string;
  readonly tokenHash: string;
  readonly vaultId: string;
  readonly credentialId: string;
  readonly client: SDKClientLike;
  readonly identity: McpIdentity;
  readonly offeredTools: readonly string[] | undefined;
  readonly inFlight: Set<InFlightCall>;
  holds: number;
  listing: CachedListing;
  relisting?: Promise<CachedListing> | undefined;
  stale: boolean;
  idleTimer?: ReturnType<typeof setTimeout> | undefined;
  closing?: Promise<void> | undefined;
  closed: boolean;
}

interface InFlightCall {
  settled: boolean;
  reject: (error: McpConnectorError) => void;
}

type ReadyConnection = { readonly entry: ConnectionEntry; readonly opened: boolean };

type CredentialMaterial = Extract<McpCredentialResolution, { readonly ok: true; readonly mode: "bearer" }>;

type OperationOptions = { readonly signal?: AbortSignal; readonly timeoutMs?: number; readonly executionObservation?: () => McpExecutionObservation; readonly progress?: McpCallProgress };

export class McpTransportError extends Error {
  constructor(options?: ErrorOptions) {
    super("the MCP server's HTTP exchange failed", options);
    this.name = "McpTransportError";
  }
}

export const MCP_RESPONSE_MAX_BYTES = 16 * 1024 * 1024;

export class McpResponseTooLargeError extends McpTransportError {
  constructor(readonly limit: number) {
    super();
    this.name = "McpResponseTooLargeError";
    this.message = `the MCP server's response is larger than ${limit} bytes`;
  }
}

export class McpSDKClient implements McpClient {
  readonly #connections = new Map<string, ConnectionEntry>();
  readonly #clientEntries = new Map<SDKClientLike, ConnectionEntry>();
  readonly #lifetime = new AbortController();
  readonly #closing = new Set<Promise<void>>();
  readonly #rawOperations = new Set<Promise<unknown>>();
  #calls = 0;
  readonly #openingClients = new Set<SDKClientLike>();
  readonly #clientClosures = new WeakMap<SDKClientLike, Promise<void>>();
  readonly #listChanges = new WeakMap<SDKClientLike, number>();
  #closed: Promise<void> | undefined;
  readonly #connectionOpenings = new Map<string, ConnectionOpening>();
  readonly #idleTimeoutMs: number;
  readonly #callTimeoutMs: number;
  readonly #credentialTimeoutMs: number;
  readonly #connectTimeoutMs: number;
  readonly #setTimer: (callback: () => void, ms: number) => ReturnType<typeof setTimeout>;
  readonly #clearTimer: (timer: ReturnType<typeof setTimeout>) => void;
  readonly #fetch: FetchLike;

  constructor(private readonly options: McpSDKClientOptions) {
    this.#idleTimeoutMs = options.idleTimeoutMs ?? MCP_SESSION_IDLE_SECONDS * 1000;
    this.#callTimeoutMs = options.callTimeoutMs ?? MCP_CALL_TIMEOUT_SECONDS * 1000;
    this.#credentialTimeoutMs = options.credentialTimeoutMs ?? MCP_CREDENTIAL_RESOLUTION_TIMEOUT_MS;
    this.#connectTimeoutMs = options.connectTimeoutMs ?? MCP_CONNECT_TIMEOUT_MS;
    this.#setTimer = options.setTimer ?? setTimeout;
    this.#clearTimer = options.clearTimer ?? clearTimeout;
    this.#fetch = guardedFetch(options.fetch ?? createMcpFetch());
  }

  async listTools(input: McpIdentity & { readonly refresh?: boolean | undefined }, options?: OperationOptions): Promise<McpToolList> {
    return await this.perform(input, options, true, async (ready, signal, timeout) => {
      if (input.refresh === true && !ready.opened) return (await this.relisted(ready.entry, signal, timeout)).list;
      return (await this.currentListing(ready.entry, signal, timeout)).list;
    }) as McpToolList;
  }

  async callTool(input: McpIdentity & { readonly sessionThreadId: string; readonly toolName: string; readonly input: Record<string, unknown> }, options?: OperationOptions): Promise<McpCallToolResult> {
    const progress: McpCallProgress = options?.progress ?? { sent: false };
    if (this.#calls >= (this.options.maxCalls ?? MCP_MAX_CALLS)) throw new McpConnectorError("mcp_connection_failed", MCP_CALLS_FULL_MESSAGE, "retrying");
    this.#calls += 1;
    try {
      return await this.called(input, options, progress);
    } finally {
      this.#calls -= 1;
    }
  }

  callCount(): number {
    return this.#calls;
  }

  private async called(input: McpIdentity & { readonly sessionThreadId: string; readonly toolName: string; readonly input: Record<string, unknown> }, options: OperationOptions | undefined, progress: McpCallProgress): Promise<McpCallToolResult> {
    return await this.perform(input, { ...options, progress }, false, async (ready, signal, timeout) => {
      const listing = await failedAt("list", (async () => {
        const current = await this.currentListing(ready.entry, signal, timeout);
        return current.names.has(input.toolName) ? current : await this.relisted(ready.entry, signal, timeout);
      })());
      if (!listing.names.has(input.toolName) || listing.taskOnly.has(input.toolName)) throw new McpConnectorError("mcp_invalid_input", MCP_TOOL_NOT_AVAILABLE_MESSAGE);
      signal.throwIfAborted();
      progress.sent = true;
      const result = await this.runConnectionOperation(ready.entry, () => ready.entry.client.callTool({name: input.toolName, arguments: input.input}, undefined, {signal, timeout}), signal, true);
      progress.answered = true;
      return "toolResult" in result ? {content: [], structuredContent: result.toolResult} : result;
    }) as McpCallToolResult;
  }

  private async perform(input: PhaseIdentity, options: OperationOptions | undefined, listing: boolean, operation: (ready: ReadyConnection, signal: AbortSignal, timeout: number) => Promise<unknown>): Promise<unknown> {
    const ceiling = listing ? this.options.discoveryTimeoutMs ?? MCP_DISCOVERY_TIMEOUT_MS : this.options.executionTimeoutMs ?? MCP_EXECUTION_TIMEOUT_MS;
    const total = Math.min(options?.timeoutMs ?? ceiling, ceiling);
    const deadline = this.now() + total;
    const parent = options?.signal === undefined ? this.#lifetime.signal : AbortSignal.any([options.signal, this.#lifetime.signal]);
    const budget: RefreshBudget = {operationSpent: false, refreshTriggered: false, ...(options?.executionObservation===undefined?{}:{observer:options.executionObservation})};
    input = {...input, agentName: input.agentName ?? "", observers: () => budget.observer === undefined ? [] : [budget.observer]};
    let held: ConnectionEntry | undefined;
    const hold = (entry: ConnectionEntry | undefined): void => {
      if (held !== undefined) held.holds -= 1;
      held = entry;
      if (held !== undefined) held.holds += 1;
    };
    try {
      return await withPhaseTimeout(async signal => {
       try {
        const server = await this.phase(input, "server_resolution", () => withPhaseTimeout(signal => this.ownOperation(this.options.serverResolver.resolve({...input, agentName: input.agentName ?? "", signal})), Math.min(this.#credentialTimeoutMs, this.remaining(deadline)), "MCP server resolution timed out.", signal));
        input = {...input, agentKey: server.agentKey};
        const credential = await this.resolveCredential(input, server, signal, deadline, budget);
        let ready: ReadyConnection = await this.connection(input, server, credential, budget, signal, deadline);
        hold(ready.entry);
        for (;;) {
          signal.throwIfAborted();
          try {
            const result = await this.phase(input, listing ? "discovery" : "tool_call", () => operation(ready, signal, Math.min(this.#callTimeoutMs, this.remaining(deadline))));
            signal.throwIfAborted();
            this.touch(ready.entry);
            return listing ? result : {...result as McpCallToolResult, refreshTriggered: budget.refreshTriggered};
          } catch (error) {
            if (!isAuthFailureError(error)) throw error;
            if (budget.operationSpent) throw authFailure();
            budget.operationSpent = true;
            if (options?.progress !== undefined) options.progress.sent = false;
            const refreshed = await this.refreshCredential(input, server, ready.entry, signal, deadline, budget);
            hold(undefined);
            await this.closeConnection(ready.entry);
            ready = await this.connection(input, server, refreshed, budget, signal, deadline);
            hold(ready.entry);
          }
        }
       } finally {
        hold(undefined);
       }
      }, total, "MCP operation timed out.", parent);
    } catch (error) {
      if (isTimeoutError(error) || error instanceof DOMException && error.name === "TimeoutError") throw new McpConnectorError("mcp_timeout", listing ? "MCP tool discovery timed out." : "MCP tool call timed out.");
      if (isAuthFailureError(error)) throw authFailure();
      if (error instanceof McpDiscoveryError) {
        try { this.options.logger?.error(mcpDiscoveryPaginationFailureLogRecord(input, error.reason, error.pages, error.toolCount)); } catch { }
        if (!listing) throw new McpConnectorError("mcp_connection_failed", MCP_TOOL_LIST_UNREADABLE_MESSAGE, "terminal", { cause: error });
      }
      const tooLarge = responseTooLarge(error);
      if (tooLarge !== undefined) {
        if (!listing && options?.progress?.sent === true) throw new McpConnectorError("mcp_result_too_large", `MCP tool result is too large: the server's response is larger than ${tooLarge.limit} bytes.`, "terminal", { cause: error });
        throw new McpConnectorError("mcp_connection_failed", MCP_TOOL_LIST_UNREADABLE_MESSAGE, "terminal", { cause: error });
      }
      if (isTransportError(error)) {
        throw new McpConnectorError("mcp_connection_failed", options?.progress?.sent === true && options.progress.answered !== true ? "The MCP connection closed before the tool answered." : MCP_SERVER_UNREACHABLE_MESSAGE, "terminal", { cause: error });
      }
      const retried = mcpConnectionFailureError(error);
      if (retried !== undefined) throw retried;
      const step = listing ? undefined : stepThatFailed(error);
      if (step !== undefined) {
        throw new McpConnectorError("mcp_connection_failed", step === "list" ? MCP_TOOL_LIST_UNREADABLE_MESSAGE : MCP_SERVER_UNREACHABLE_MESSAGE, "terminal", { cause: error });
      }
      if (isInvalidParamsError(error)) throw new McpConnectorError("mcp_invalid_input", "MCP server rejected the arguments.");
      throw error;
    }
  }

  closeAll(deadline = new Date(Date.now() + 5000)): Promise<void> {
    if (this.#closed !== undefined) return this.#closed;
    this.#lifetime.abort(new Error("MCP client shutting down"));
    this.#closed = (async () => {
      const joined = (async () => {
        await Promise.allSettled([
          ...[...this.#openingClients].map((client) =>
            this.closeClient(client),
          ),
          ...[...this.#connections.values()].map((entry) =>
            this.closeConnection(entry),
          ),
        ]);
        await Promise.allSettled([...this.#connectionOpenings.values()].map(opening => opening.promise));
        while (this.#rawOperations.size > 0 || this.#closing.size > 0) {
          await Promise.allSettled([...this.#rawOperations, ...this.#closing]);
        }
      })();
      let timer: ReturnType<typeof setTimeout> | undefined;
      try {
        await Promise.race([
          joined,
          new Promise<never>((_, reject) => {
            timer = setTimeout(
              () => reject(new Error("MCP client shutdown deadline exceeded")),
              Math.max(0, deadline.getTime() - Date.now()),
            );
          }),
        ]);
      } finally {
        if (timer !== undefined) clearTimeout(timer);
        await joined;
      }
    })();
    return this.#closed;
  }

  private ownOperation<T>(operation: Promise<T>): Promise<T> {
    this.#rawOperations.add(operation);
    void operation.then(
      () => this.#rawOperations.delete(operation),
      () => this.#rawOperations.delete(operation),
    );
    return operation;
  }

  private closeClient(client: SDKClientLike): Promise<void> {
    const existing = this.#clientClosures.get(client);
    if (existing !== undefined) return existing;
    const closing = Promise.resolve().then(() => client.close());
    this.#clientClosures.set(client, closing);
    this.#closing.add(closing);
    void closing.then(
      () => this.#closing.delete(closing),
      () => this.#closing.delete(closing),
    );
    return closing;
  }

  connectionCount(): number {
    return this.#connections.size;
  }

  pendingWaiterCount(): number { return [...new Set(this.#connectionOpenings.values())].reduce((count, opening) => count + opening.waiters.size, 0); }

  lifetimeListenerCount(): number { return getEventListeners(this.#lifetime.signal, "abort").length; }

  private changesOf(client: SDKClientLike): number { return this.#listChanges.get(client) ?? 0; }

  private async currentListing(entry: ConnectionEntry, signal: AbortSignal, timeout: number): Promise<CachedListing> {
    for (;;) {
      signal.throwIfAborted();
      const relisting = entry.relisting;
      if (relisting !== undefined) {
        try { await relisting; } catch { signal.throwIfAborted(); }
        continue;
      }
      if (!entry.stale) return entry.listing;
      await this.relist(entry, signal, timeout);
    }
  }

  private async relisted(entry: ConnectionEntry, signal: AbortSignal, timeout: number): Promise<CachedListing> {
    await this.relist(entry, signal, timeout);
    return await this.currentListing(entry, signal, timeout);
  }

  private relist(entry: ConnectionEntry, signal: AbortSignal | undefined, timeout: number): Promise<CachedListing> {
    const seen = this.changesOf(entry.client);
    const relisting = this.runConnectionOperation(entry, () => entry.client.listTools(undefined, {timeout, ...(signal === undefined ? {} : {signal})}), signal).then((listed) => {
      const listing = cachedListing(listed, entry.listing.list.serverTitle, entry.offeredTools);
      if (entry.relisting === relisting) {
        entry.listing = listing;
        entry.stale = this.changesOf(entry.client) !== seen;
      }
      return listing;
    });
    entry.relisting = relisting;
    void relisting.then(
      () => { if (entry.relisting === relisting) entry.relisting = undefined; },
      () => { if (entry.relisting === relisting) entry.relisting = undefined; },
    );
    return relisting;
  }

  private toolsListChanged(client: SDKClientLike): void {
    this.#listChanges.set(client, this.changesOf(client) + 1);
    const entry = this.#clientEntries.get(client);
    if (entry === undefined || entry.closed || this.#lifetime.signal.aborted) return;
    const timeout = this.options.discoveryTimeoutMs ?? MCP_DISCOVERY_TIMEOUT_MS;
    entry.stale = true;
    const refresh = new AbortController();
    const stop = (): void => refresh.abort(this.#lifetime.signal.reason);
    this.#lifetime.signal.addEventListener("abort", stop, {once: true});
    void this.ownOperation(this.relist(entry, refresh.signal, timeout)).catch((error: unknown) => {
      try {
        this.options.logger?.error(mcpToolsListChangedFailureLogRecord(entry.identity, "refresh_failed", mcpFailureCause(error)));
      } catch {
      }
    }).finally(() => this.#lifetime.signal.removeEventListener("abort", stop));
  }

  private async resolveCredential(identity: McpIdentity, server: ResolvedMcpServer, signal: AbortSignal, deadline: number, budget: RefreshBudget): Promise<CredentialMaterial> {
    const material = await this.phase(identity, "credential_resolution", () => withPhaseTimeout(signal => this.ownOperation(this.options.credentialResolver.resolve({...identity, resolvedServer: server, signal})), Math.min(this.#credentialTimeoutMs, this.remaining(deadline)), "MCP credential resolution timed out.", signal));
    if (!material.ok || material.mode !== "bearer") throw credentialFailure(material);
    if (material.refreshTriggered) budget.refreshTriggered = true;
    return material;
  }

  private async refreshCredential(identity: McpIdentity, server: ResolvedMcpServer, previous: Pick<CredentialMaterial, "tokenHash" | "vaultId" | "credentialId">, signal: AbortSignal, deadline: number, budget: RefreshBudget): Promise<CredentialMaterial> {
    budget.refreshTriggered = true;
    const material = await this.phase(identity, "credential_refresh", () => withPhaseTimeout(signal => this.ownOperation(this.options.credentialResolver.refresh({...identity, resolvedServer: server, vaultId: previous.vaultId, credentialId: previous.credentialId, previousTokenHash: previous.tokenHash, force: true, signal})), Math.min(this.#credentialTimeoutMs, this.remaining(deadline)), "MCP credential refresh timed out.", signal));
    if (!material.ok || material.mode !== "bearer") throw credentialFailure(material);
    return material;
  }

  private async connection(identity: McpIdentity, server: ResolvedMcpServer, credential: CredentialMaterial, budget: RefreshBudget, signal: AbortSignal, deadline: number): Promise<ReadyConnection> {
    signal.throwIfAborted();
    const baseKey = connectionBaseKey(identity);
    const key = connectionCacheKey(baseKey, credential);
    const admitted = this.#connectionOpenings.get(key);
    this.retireStaleOpenings(baseKey, admitted?.controller.signal.aborted === false ? admitted.key : key);
    const cached = this.#connections.get(key);
    if (cached !== undefined) {
      if (cached.endpoint === server.endpoint) { this.touch(cached); return {entry: cached, opened: false}; }
      await this.closeConnection(cached);
    }
    let opening = this.#connectionOpenings.get(key);
    if (opening?.controller.signal.aborted) opening = undefined;
    if (opening !== undefined && opening.endpoint !== server.endpoint) { opening.controller.abort(new Error("MCP installed endpoint changed.")); await opening.promise.catch(() => undefined); opening = undefined; }
    signal.throwIfAborted();
    if (opening === undefined) {
      this.makeRoom();
      const controller = new AbortController();
      opening = {baseKey, key, endpoint: server.endpoint, controller, waiters: new Set(), handshakeSpent: false, operationSpent: false, promise: undefined!};
      this.#connectionOpenings.set(key, opening);
      const ownedOpening = opening;
      opening.promise = this.ownOperation(Promise.resolve().then(() => this.establishConnection(identity, server, credential, ownedOpening)));
      void opening.promise.finally(() => { for (const [openingKey, pending] of this.#connectionOpenings) if (pending === ownedOpening) this.#connectionOpenings.delete(openingKey); }).catch(() => undefined);
    }
    if (opening.operationSpent && budget.operationSpent) throw authFailure();
    if (opening.operationSpent) budget.operationSpent = true;
    const owned = opening;
    let waiter!: OpeningWaiter;
    let abort!: () => void;
    const detached = new Promise<never>((_, reject) => {
      waiter = {budget, reject, deadline};
      abort = () => reject(signal.reason);
      signal.addEventListener("abort", abort, {once: true});
      if (signal.aborted) abort();
      else owned.waiters.add(waiter);
    });
    try {
      const ready = await Promise.race([owned.promise, detached]);
      if (ready.entry.tokenHash !== credential.tokenHash) budget.refreshTriggered = true;
      if (owned.operationSpent) budget.operationSpent = true;
      return ready;
    } finally {
      signal.removeEventListener("abort", abort);
      owned.waiters.delete(waiter);
      if (owned.waiters.size === 0) owned.controller.abort(new Error("MCP readiness has no waiters."));
    }
  }

  private makeRoom(): void {
    if (this.#connections.size + new Set(this.#connectionOpenings.values()).size < (this.options.maxConnections ?? MCP_MAX_CONNECTIONS)) return;
    for (const entry of this.#connections.values()) {
      if (entry.holds > 0 || entry.inFlight.size > 0 || entry.relisting !== undefined) continue;
      void this.closeConnection(entry).catch(() => undefined);
      return;
    }
    throw new McpConnectorError("mcp_connection_failed", MCP_CONNECTIONS_FULL_MESSAGE, "retrying");
  }

  private async establishConnection(identity: McpIdentity, server: ResolvedMcpServer, original: CredentialMaterial, opening: ConnectionOpening): Promise<{entry: ConnectionEntry; opened: true}> {
    const signal = AbortSignal.any([opening.controller.signal, this.#lifetime.signal]);
    const deadline = this.now() + (this.options.executionTimeoutMs ?? MCP_EXECUTION_TIMEOUT_MS);
    const scope: McpIdentity = Object.freeze({workspaceId: identity.workspaceId, sessionId: identity.sessionId, mcpServerName: identity.mcpServerName, agentName: identity.agentName ?? "", agentKey: identity.agentKey});
    identity = {...identity, observers: () => [...opening.waiters].flatMap(waiter => waiter.budget.observer===undefined?[]:[waiter.budget.observer])} as PhaseIdentity;
    let credential = original;
    for (;;) {
      signal.throwIfAborted();
      this.requireOpeningWaiters(opening);
      const baseKey = connectionBaseKey(identity);
      const key = connectionCacheKey(baseKey, credential);
      await this.closeStaleTokenConnections(baseKey, key);
      const client = this.createClient(scope);
      this.#openingClients.add(client);
      let phase: "connect" | "list" = "connect";
      try {
        validateAdapter(server.adapter);
        const transport = this.createTransport({url: new URL(server.endpoint), token: credential.token, requestHeaders: server.adapter.requestHeaders, fetch: this.#fetch});
        const connectTimeout = Math.min(this.#connectTimeoutMs, this.remaining(deadline));
        await this.phase(identity, "connect", () => withPhaseTimeout(signal => this.ownOperation(failedAt("connect", client.connect(transport, {timeout: connectTimeout, signal}))), connectTimeout, "MCP initialization timed out.", signal));
        this.requireOpeningWaiters(opening);
        phase = "list";
        const seen = this.changesOf(client);
        const readinessTimeout = Math.min(this.options.discoveryTimeoutMs ?? MCP_DISCOVERY_TIMEOUT_MS, this.remaining(deadline));
        const tools = await this.phase(identity, "readiness", () => withPhaseTimeout(signal => this.ownOperation(failedAt("list", client.listTools(undefined, {timeout: readinessTimeout, signal}))), readinessTimeout, "MCP readiness timed out.", signal));
        signal.throwIfAborted();
        const serverTitle = client.getServerVersion?.()?.title;
        const entry: ConnectionEntry = {endpoint: server.endpoint, baseKey, key, tokenHash: credential.tokenHash, vaultId: credential.vaultId, credentialId: credential.credentialId, client, identity: scope, inFlight: new Set(), holds: 0, offeredTools: server.adapter.offeredTools, listing: cachedListing(tools, typeof serverTitle === "string" ? serverTitle : "", server.adapter.offeredTools), stale: this.changesOf(client) !== seen, closed: false};
        this.#connections.set(key, entry);
        this.#clientEntries.set(client, entry);
        client.onerror = error => this.handleClientError(client, error);
        this.touch(entry);
        return {entry, opened: true};
      } catch (error) {
        await this.closeClient(client).catch(() => undefined);
        if (!isAuthFailureError(error)) throw error;
        if (phase === "connect") {
          if (opening.handshakeSpent || opening.operationSpent) throw authFailure();
          for (const waiter of [...opening.waiters]) if (waiter.budget.operationSpent) { opening.waiters.delete(waiter); waiter.reject(authFailure()); }
          if (opening.waiters.size === 0) throw authFailure();
          opening.handshakeSpent = true;
        } else {
          if (opening.operationSpent) throw authFailure();
          for (const waiter of [...opening.waiters]) {
            if (waiter.budget.operationSpent) { opening.waiters.delete(waiter); waiter.reject(authFailure()); }
            else waiter.budget.operationSpent = true;
          }
          if (opening.waiters.size === 0) throw authFailure();
          opening.operationSpent = true;
        }
        this.requireOpeningWaiters(opening);
        const refreshBudget: RefreshBudget = {operationSpent: opening.operationSpent, refreshTriggered: true};
        credential = await this.refreshCredential(identity, server, credential, signal, deadline, refreshBudget);
        signal.throwIfAborted();
        this.requireOpeningWaiters(opening);
        const replacementKey = connectionCacheKey(baseKey, credential);
        const replacementOpening = this.#connectionOpenings.get(replacementKey);
        if ((replacementOpening !== undefined && replacementOpening !== opening) || this.#connections.has(replacementKey)) {
          throw new McpConnectorError("mcp_connection_failed", "MCP credential-bound readiness was superseded.");
        }
        opening.key = replacementKey;
        this.retireStaleOpenings(baseKey, replacementKey);
        this.#connectionOpenings.set(replacementKey, opening);
        for (const waiter of opening.waiters) waiter.budget.refreshTriggered = true;
      } finally { this.#openingClients.delete(client); }
    }
  }

  private readonly phaseAttempts = new WeakMap<() => McpExecutionObservation, Map<string,number>>();
  private async phase<T>(identity: PhaseIdentity, phase: string, operation: () => Promise<T>): Promise<T> {
    const started = this.now(); let outcome = "failed";
    try { const value = await operation(); outcome = "completed"; return value; }
    catch (error) { outcome = isTimeoutError(error) ? "mcp_timeout" : isAuthFailureError(error) ? "mcp_authentication_failed" : "failed"; throw error; }
    finally {
      const observers = identity.observers?.() ?? [];
      if (observers.length===0) { try { this.options.logger?.info?.(mcpPhaseCompletedLogRecord({...identity,phase,outcome,durationMs:this.now()-started})); } catch {} }
      for (const observer of observers) { try {
        let attempts=this.phaseAttempts.get(observer);if(attempts===undefined){attempts=new Map();this.phaseAttempts.set(observer,attempts);}
        const attempt=(attempts.get(phase)??0)+1;attempts.set(phase,attempt);
        this.options.logger?.info?.(mcpPhaseCompletedLogRecord({...identity,...observer(),phase,outcome,durationMs:this.now()-started,attempt}));
      } catch { } }
    }
  }

  private now(): number { return (this.options.monotonicNow ?? (() => performance.now()))(); }
  private remaining(deadline: number): number { return remaining(deadline, this.now()); }
  private requireOpeningWaiters(opening: ConnectionOpening): void {
    for (const waiter of [...opening.waiters]) if (waiter.deadline <= this.now()) {
      opening.waiters.delete(waiter);
      waiter.reject(Object.assign(new Error("MCP deadline exceeded."), {code: ErrorCode.RequestTimeout}));
    }
    if (opening.waiters.size === 0) throw Object.assign(new Error("MCP deadline exceeded."), {code: ErrorCode.RequestTimeout});
  }

  private createClient(identity: McpIdentity): SDKClientLike {
    let created: SDKClientLike | undefined;
    const changed = (): void => { if (created !== undefined) this.toolsListChanged(created); };
    if (this.options.createClient !== undefined) {
      created = this.options.createClient(identity, changed);
      return created;
    }
    created = new DiscoverySDKClient(
      {
        name: "tetral-mcp-connector",
        version: "0.1.0",
      },
      {
        listChanged: {
          tools: {
            autoRefresh: false,
            debounceMs: 0,
            onChanged: changed,
          },
        },
      },
      {
        ...(this.options.discoveryMaxPages === undefined
          ? {}
          : { maxPages: this.options.discoveryMaxPages }),
        ...(this.options.discoveryMaxTools === undefined
          ? {}
          : { maxTools: this.options.discoveryMaxTools }),
        ...(this.options.discoveryMaxBytes === undefined
          ? {}
          : { maxBytes: this.options.discoveryMaxBytes }),
      },
    );
    return created;
  }

  private createTransport(input: McpTransportInput): unknown {
    if (this.options.createTransport !== undefined) {
      return this.options.createTransport(input);
    }
    return new StreamableHTTPClientTransport(input.url, streamableHTTPTransportOptions(input));
  }

  private touch(entry: ConnectionEntry): void {
    if (entry.closed || this.#connections.get(entry.key) !== entry) {
      return;
    }
    this.#connections.delete(entry.key);
    this.#connections.set(entry.key, entry);
    if (entry.idleTimer !== undefined) {
      this.#clearTimer(entry.idleTimer);
    }
    entry.idleTimer = this.#setTimer(() => {
      void this.closeConnection(entry).catch(() => undefined);
    }, this.#idleTimeoutMs);
    if (typeof entry.idleTimer === "object" && entry.idleTimer !== null && "unref" in entry.idleTimer) {
      (entry.idleTimer as { unref: () => void }).unref();
    }
  }

  private retireStaleOpenings(baseKey: string, replacementKey: string): void {
    for (const pending of new Set(this.#connectionOpenings.values())) {
      if (pending.baseKey !== baseKey || pending.key === replacementKey) continue;
      const error = new McpConnectorError("mcp_connection_failed", "MCP credential-bound readiness was superseded.");
      pending.controller.abort(error);
      for (const waiter of pending.waiters) waiter.reject(error);
      for (const [key, owner] of this.#connectionOpenings) if (owner === pending) this.#connectionOpenings.delete(key);
    }
  }

  private async closeStaleTokenConnections(baseKey: string, replacementKey: string): Promise<void> {
    const stale = [...this.#connections.values()].filter((entry) => entry.baseKey === baseKey && entry.key !== replacementKey);
    await Promise.all(stale.map((entry) => this.closeConnection(entry)));
  }

  private async closeConnection(entry: ConnectionEntry): Promise<void> {
    if (entry.closing !== undefined) {
      return await entry.closing;
    }
    entry.closed = true;
    if (entry.idleTimer !== undefined) {
      this.#clearTimer(entry.idleTimer);
      entry.idleTimer = undefined;
    }
    this.#connections.delete(entry.key);
    this.#clientEntries.delete(entry.client);
    entry.closing = this.closeClient(entry.client);
    this.#closing.add(entry.closing);
    try {
      return await entry.closing;
    } finally {
      this.#closing.delete(entry.closing);
    }
  }

  private async runConnectionOperation<T>(
    entry: ConnectionEntry,
    operation: () => Promise<T>,
    signal?: AbortSignal,
    closeOnAbort = false,
  ): Promise<T> {
    let call!: InFlightCall;
    const exhausted = new Promise<T>((_resolve, reject) => {
      call = {
        settled: false,
        reject: (error) => {
          if (call.settled) {
            return;
          }
          call.settled = true;
          reject(error);
        },
      };
    });
    entry.inFlight.add(call);
    const aborted = () => {
      if (closeOnAbort && entry.inFlight.size === 1) void this.closeConnection(entry).catch(() => undefined);
    };
    signal?.addEventListener("abort", aborted, {once: true});
    if (signal?.aborted) aborted();
    try {
      return await Promise.race([
        this.ownOperation(Promise.resolve().then(operation)),
        exhausted,
      ]);
    } catch (error) {
      if (closeOnAbort && !signal?.aborted && isTimeoutError(error) && entry.inFlight.size === 1) {
        await this.closeConnection(entry).catch(() => undefined);
      }
      throw error;
    } finally {
      call.settled = true;
      entry.inFlight.delete(call);
      signal?.removeEventListener("abort", aborted);
    }
  }

  private handleClientError(client: SDKClientLike, error: Error): void {
    if (!isReconnectExhaustedError(error)) {
      return;
    }
    const entry = this.#clientEntries.get(client);
    if (entry === undefined || entry.closed) {
      return;
    }
    const failure = new McpConnectorError("mcp_connection_failed", "MCP connection retries exhausted.", "exhausted");
    for (const call of [...entry.inFlight]) {
      call.reject(failure);
    }
    void this.closeConnection(entry).catch(() => undefined);
  }
}

export function streamableHTTPTransportOptions(input: Omit<McpTransportInput, "url">): {
  readonly requestInit: RequestInit;
  readonly fetch?: FetchLike;
  readonly reconnectionOptions: {
    readonly initialReconnectionDelay: number;
    readonly reconnectionDelayGrowFactor: number;
    readonly maxReconnectionDelay: number;
    readonly maxRetries: number;
  };
} {
  const headers: Record<string, string> = {};
  if (input.token !== undefined) {
    headers.Authorization = `Bearer ${input.token}`;
  }
  Object.assign(headers, input.requestHeaders ?? {});
  const requestInit: RequestInit = Object.keys(headers).length === 0 ? {} : { headers };
  return {
    requestInit,
    ...(input.fetch === undefined ? {} : { fetch: input.fetch }),
    reconnectionOptions: {
      initialReconnectionDelay: MCP_RECONNECT_DELAYS_MS[0],
      reconnectionDelayGrowFactor: MCP_RECONNECT_DELAYS_MS[1] / MCP_RECONNECT_DELAYS_MS[0],
      maxReconnectionDelay: MCP_RECONNECT_DELAYS_MS[2],
      maxRetries: MCP_RECONNECT_MAX_RETRIES,
    },
  };
}

export function guardedFetch(base: FetchLike, limit: number = MCP_RESPONSE_MAX_BYTES): FetchLike {
  return async (url, init) => {
    let response: Response;
    try {
      response = await base(url, init);
    } catch (error) {
      if (init?.signal?.aborted === true) throw error;
      throw new McpTransportError({ cause: error });
    }
    if (response.body === null) return response;
    const events = (response.headers.get("content-type") ?? "").toLowerCase().startsWith("text/event-stream");
    if (!events && Number(response.headers.get("content-length") ?? "") > limit) {
      await response.body.cancel().catch(() => undefined);
      throw new McpResponseTooLargeError(limit);
    }
    const measured = events ? largestEvent() : wholeBody();
    const reader = response.body.getReader();
    const body = new ReadableStream<Uint8Array>({
      async pull(controller) {
        let part: Awaited<ReturnType<typeof reader.read>>;
        try {
          part = await reader.read();
        } catch (error) {
          controller.error(init?.signal?.aborted === true ? error : new McpTransportError({ cause: error }));
          return;
        }
        if (part.done) {
          controller.close();
        } else if (measured(part.value) > limit) {
          await reader.cancel().catch(() => undefined);
          controller.error(new McpResponseTooLargeError(limit));
        } else {
          controller.enqueue(part.value);
        }
      },
      cancel(reason) {
        return reader.cancel(reason);
      },
    });
    return new Response(body, { status: response.status, statusText: response.statusText, headers: response.headers });
  };
}

function wholeBody(): (part: Uint8Array) => number {
  let size = 0;
  return (part) => {
    size += part.byteLength;
    return size;
  };
}

function largestEvent(): (part: Uint8Array) => number {
  let size = 0;
  let emptyLine = true;
  let afterReturn = false;
  return (part) => {
    let largest = 0;
    for (let index = 0; index < part.byteLength; index += 1) {
      const byte = part[index];
      if (byte === 10 && afterReturn) {
        afterReturn = false;
        continue;
      }
      afterReturn = byte === 13;
      size += 1;
      if (byte !== 10 && byte !== 13) {
        emptyLine = false;
        continue;
      }
      if (emptyLine) {
        if (size > largest) largest = size;
        size = 0;
      }
      emptyLine = true;
    }
    return size > largest ? size : largest;
  };
}

function responseTooLarge(error: unknown): McpResponseTooLargeError | undefined {
  for (let current = error, depth = 0; current !== undefined && current !== null && depth < 8; current = (current as { cause?: unknown }).cause, depth += 1) {
    if (current instanceof McpResponseTooLargeError) return current;
  }
  return undefined;
}

export function mcpToolsListChangedFailureLogRecord(identity: McpIdentity, failure: ToolsListChangedFailure, cause: FailureCause): McpLogRecord {
  return {
    event: `mcp_tools_list_changed_${failure}`,
    "event.kind": `mcp_tools_list_changed_${failure}`,
    operation: "mcp_manifest_refresh",
    component: "mcp-connector",
    "workspace.id": identity.workspaceId,
    "session.id": identity.sessionId,
    "mcp.server.name": identity.mcpServerName,
    ...semanticErrorFields({ errorCode: "mcp_connection_failed", cause }),
  };
}

export function mcpDiscoveryPaginationFailureLogRecord(
  identity: McpIdentity,
  reason: DiscoveryFailureReason,
  pages: number,
  toolCount: number,
): McpLogRecord {
  return {
    event: "mcp_discovery_pagination_failed",
    "event.kind": "mcp_discovery_pagination_failed",
    operation: "mcp_manifest_list",
    component: "mcp-connector",
    "workspace.id": identity.workspaceId,
    "session.id": identity.sessionId,
    "mcp.server.name": identity.mcpServerName,
    "mcp.discovery.failure_reason": reason,
    "mcp.discovery.pages": pages,
    "mcp.discovery.tool_count": toolCount,
    ...semanticErrorFields({ errorCode: "mcp_connection_failed", cause: causeOf(`MCP tool discovery failed (${reason}).`) }),
  };
}

function connectionBaseKey(identity: McpIdentity): string {
  return JSON.stringify([identity.workspaceId, identity.sessionId, identity.agentKey ?? "", identity.mcpServerName]);
}

function connectionCacheKey(
  baseKey: string,
  credential: Pick<CredentialMaterial, "vaultId" | "credentialId" | "tokenHash">,
): string {
  return JSON.stringify([baseKey, credential.vaultId, credential.credentialId, credential.tokenHash]);
}

function isTimeoutError(error: unknown): boolean {
  return typeof error === "object" && error !== null && "code" in error && (error as { readonly code?: unknown }).code === ErrorCode.RequestTimeout;
}

function isTransportError(error: unknown): boolean {
  for (let current = error, depth = 0; current !== undefined && current !== null && depth < 8; current = (current as { cause?: unknown }).cause, depth += 1) {
    if (current instanceof McpTransportError) return true;
  }
  return false;
}

async function withPhaseTimeout<T>(
  operation: (signal: AbortSignal) => Promise<T>,
  timeoutMs: number,
  message: string,
  parentSignal?: AbortSignal,
): Promise<T> {
  parentSignal?.throwIfAborted();
  const controller = new AbortController();
  let timer: ReturnType<typeof setTimeout> | undefined;
  let abort: (() => void) | undefined;
  const cancelled = new Promise<never>((_resolve, reject) => {
    abort = () => { controller.abort(parentSignal?.reason); reject(parentSignal?.reason); };
    parentSignal?.addEventListener("abort", abort, { once: true });
  });
  const expired = new Promise<never>((_resolve, reject) => {
    timer = setTimeout(() => {
      const error = Object.assign(new Error(message), { code: ErrorCode.RequestTimeout });
      reject(error);
      controller.abort(error);
    }, timeoutMs);
    if (typeof timer === "object" && timer !== null && "unref" in timer) {
      (timer as { unref: () => void }).unref();
    }
  });
  try {
    return await Promise.race([operation(controller.signal), expired, cancelled]);
  } finally {
    if (abort !== undefined) parentSignal?.removeEventListener("abort", abort);
    if (timer !== undefined) {
      clearTimeout(timer);
    }
  }
}

type StepBeforeTheCall = "connect" | "list";

const stepsThatFailed = new WeakMap<object, StepBeforeTheCall>();

async function failedAt<T>(step: StepBeforeTheCall, exchange: Promise<T>): Promise<T> {
  try {
    return await exchange;
  } catch (error) {
    const failure = typeof error === "object" && error !== null ? error : new Error(String(error));
    if (!stepsThatFailed.has(failure)) stepsThatFailed.set(failure, step);
    throw failure;
  }
}

function stepThatFailed(error: unknown): StepBeforeTheCall | undefined {
  return typeof error === "object" && error !== null ? stepsThatFailed.get(error) : undefined;
}

function isInvalidParamsError(error: unknown): boolean {
  return typeof error === "object" && error !== null && "code" in error && (error as { readonly code?: unknown }).code === ErrorCode.InvalidParams;
}

function mcpConnectionFailureError(error: unknown): McpConnectorError | undefined {
  if (error instanceof McpError) return undefined;
  const message = error instanceof Error ? error.message : String(error);
  if (isReconnectExhaustedError(error)) {
    return new McpConnectorError("mcp_connection_failed", "MCP connection retries exhausted.", "exhausted");
  }
  if (
    message.startsWith("Failed to reconnect SSE stream:")
    || message.startsWith("Failed to reconnect:")
    || message.startsWith("SSE stream disconnected:")
  ) {
    return new McpConnectorError("mcp_connection_failed", "MCP connection retrying.", "retrying");
  }
  return undefined;
}

function isReconnectExhaustedError(error: unknown): boolean {
  const message = error instanceof Error ? error.message : String(error);
  return /Maximum reconnection attempts \(\d+\) exceeded\./.test(message);
}

function isAuthFailureError(error: unknown): boolean {
  return error instanceof StreamableHTTPError && (error.code === 401 || error.code === 403) || error instanceof UnauthorizedError;
}
function remaining(deadline: number, now: number): number {
  const remaining = deadline - now;
  if (remaining <= 0) throw Object.assign(new Error("MCP deadline exceeded."), {code: ErrorCode.RequestTimeout});
  return Math.max(1, Math.ceil(remaining));
}
function cachedListing(all: ListToolsResult, serverTitle: string, offeredTools: readonly string[] | undefined): CachedListing {
  const listed = offeredTools === undefined ? all : {...all, tools: all.tools.filter(tool => offeredTools.includes(tool.name))};
  const tools = projectTools(listed);
  return {
    list: {serverTitle, tools},
    names: new Set(tools.filter(tool => tool.enabled !== false).map(tool => tool.name)),
    taskOnly: new Set(listed.tools.filter(tool => tool.execution?.taskSupport === "required").map(tool => tool.name)),
  };
}
function projectTools(listed: ListToolsResult): readonly McpClientTool[] {
  return listed.tools.map(tool => {
    const annotations = tool.annotations;
    const title = typeof tool.title === "string" ? tool.title : typeof annotations?.title === "string" ? annotations.title : "";
    return {
      name: tool.name,
      title,
      description: tool.description ?? "",
      inputSchema: tool.inputSchema,
      ...(tool.outputSchema === undefined ? {} : {outputSchema: tool.outputSchema}),
      ...(typeof annotations?.readOnlyHint === "boolean" ? {readOnlyHint: annotations.readOnlyHint} : {}),
      ...(typeof annotations?.destructiveHint === "boolean" ? {destructiveHint: annotations.destructiveHint} : {}),
      ...(typeof annotations?.idempotentHint === "boolean" ? {idempotentHint: annotations.idempotentHint} : {}),
      ...(typeof annotations?.openWorldHint === "boolean" ? {openWorldHint: annotations.openWorldHint} : {}),
      ...(typeof (tool as {enabled?: unknown}).enabled === "boolean" ? {enabled: (tool as {enabled?: boolean}).enabled} : {}),
    };
  });
}
function authFailure(options?: ErrorOptions): McpConnectorError { return new McpConnectorError("mcp_authentication_failed", "MCP authentication failed after refresh.", "terminal", options); }
function credentialFailure(material: McpCredentialResolution): McpConnectorError {
  const options = !material.ok && material.cause !== undefined ? { cause: material.cause } : undefined;
  return !material.ok && material.error === "credential_required" ? new McpConnectorError("mcp_credential_required", "MCP server requires a configured credential.", "terminal", options) : !material.ok && material.error === "refresh_unavailable" ? new McpConnectorError("mcp_connection_failed", "MCP credential refresh is temporarily unavailable.", "terminal", options) : authFailure(options);
}
