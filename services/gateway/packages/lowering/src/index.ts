/**
 * @packageDocumentation
 *
 * Request lowering produces `LoweredProviderRequest` with
 * `LoweredProviderMessage` values. Provider-gateway alone converts that
 * SDK-free plan to concrete AI SDK `ModelMessage` values.
 *
 * Pure transformer between the provider carrier and SDK-free request/stream
 * plans. It lowers provider context entries to intermediate provider messages, raises
 * package-defined Gateway stream parts to Gateway-private normalized fragments,
 * normalizes provider usage, and classifies provider errors. It runs no I/O of its own;
 * provider-gateway performs both concrete AI SDK adaptations.
 *
 * On the request side, the concrete output is an intermediate
 * `LoweredProviderRequest`, not an AI SDK `ModelMessage` array. The plan avoids
 * SDK runtime types while retaining the schema discriminator that the
 * provider-gateway adapter converts through the AI SDK.
 *
 * OWNS:
 * - ProviderContextEntry -> LoweredProviderMessage planning (request.ts:
 *   lowerProviderRequest) including media in place, cache-control marking,
 *   output-schema / provider-option assembly, and JSON-schema lowering.
 *   The concrete message records are this package's `LoweredProviderMessage`
 *   intermediate values; provider-gateway performs the final SDK conversion.
 * - GatewayStreamPart -> NormalizedProviderEvent raising and the terminal latch
 *   (stream.ts: ProviderStreamRaiser; normalized-stream.ts). Provider-gateway
 *   first maps concrete AI SDK stream parts into this package-owned union.
 * - Provider usage normalization across wire families (usage.ts:
 *   normalizeProviderUsage).
 * - Provider error classification and retryability (errors.ts).
 * - Per-provider lowering rules (rules/).
 * It owns no database tables, queues, RPCs, or network endpoints.
 *
 * STATE MACHINE (stream raise; full table lives in stream.ts):
 * - open -> terminal: writer ProviderStreamRaiser.map on a "finish" part.
 * - terminal -> (none): once terminal, any further part other than "raw" or
 *   "finish-step" throws.
 *
 * INVARIANTS:
 * - Pure and self-contained: performs no network, database, or runtime-
 *   environment access; the only dependency is the generated protocol types
 *   package @tetral/gateway-protocol.
 * - Media arrive already settled: callers pass one ResolvedRequestMedia per
 *   media reference of the request, in request order; this package never
 *   reads an attachment reference itself and fails the request when the two
 *   do not match one for one.
 * - No connector-protocol token appears anywhere in this package's source;
 *   provider lowering and the connector wire are separate packages.
 * - Lowering runs in a fixed order (media + message normalization, then
 *   cache-control marking, then output-schema / provider-option assembly);
 *   reordering is outbound-wire visible (see request.ts: lowerProviderRequest).
 * - Producer-side stream-contract enforcement (single terminal, stable fragment
 *   ids, tool-call name agrees with streamed tool input) is deliberately
 *   partial: only synthesized ids for id-less fragments are stable here.
 *   Gateway's ProviderBlockAssembler owns fragment lifecycle validation and
 *   complete-block assembly; Runtime validates the complete-frame protocol.
 * - SDK inputTokens is the cache-inclusive input total; uncached input is
 *   derived per wire family (see usage.ts).
 *
 * UPDATE-WITH:
 * - services/gateway/packages/provider-gateway/src/providers/clients.ts
 *   (constructs requests and raisers, assigns each model its usage wire family,
 *   and routes each provider to a client).
 * - services/gateway/packages/provider-gateway/src/providers/block-assembler.ts
 *   (ProviderBlockAssembler, the consumer that validates fragment lifecycles
 *   and assembles complete frames).
 * - services/gateway/packages/protocol/src (generated ProviderContextEntry,
 *   finish/error payload and RequestUsage shapes these transforms target).
 */
export {};
