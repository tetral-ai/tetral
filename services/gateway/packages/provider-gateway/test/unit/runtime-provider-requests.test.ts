import { describe, expect, test } from "bun:test";
import { readdirSync, readFileSync } from "node:fs";
import type { FetchFunction } from "@ai-sdk/provider-utils";
import { lowerProviderRequest } from "@tetral/gateway-lowering/src/request.js";
import type { LoweredProviderMessage, ResolvedRequestMedia } from "@tetral/gateway-lowering/src/request.js";
import { GatewayProviderRules } from "@tetral/gateway-lowering/src/rules/index.js";
import { validateProviderRequest } from "@tetral/gateway-protocol/src/bounds.js";
import { ProviderContextRole, ProviderRequest } from "@tetral/gateway-protocol/src/gen/tetral/provider_gateway/v1/provider_gateway.js";
import { ProviderClientRegistry } from "../../src/providers/clients.js";
import type { ResolvedProviderCredential } from "../../src/providers/credentials.js";

const vectors = new URL("../../../../../../testdata/provider-requests/", import.meta.url);

type ToolPair = {
	readonly id: string;
	readonly name: string;
	readonly input: unknown;
	readonly output: string;
	readonly isError?: true;
};
type Row = {
	readonly tools: readonly ToolPair[];
	readonly assistantText: readonly string[];
	readonly wire?: {
		readonly once?: string;
	};
};

const outcomeUnknown = "Tool execution outcome is unknown because the Thread was interrupted: the call may have run; check effects before retrying.";

const rows: Record<string, Row> = {
	"invalid-tool-repair-continued": {
		tools: [
			{
				id: "call_invalid_tool_repair_fixture",
				name: "exec_command",
				input: { command: "must not execute" },
				output: "disabled or unknown tool call: exec_command",
				isError: true,
			},
		],
		assistantText: ["continuing", "continued"],
		wire: {},
	},
	"mcp-five-tools-settled": {
		tools: [
			{
				id: "call_mcp_durable_claim",
				name: "create_issue",
				input: { body: "Details", title: "Bug" },
				output: "takeover claimant",
			},
			{
				id: "call_mcp_production_cancelled",
				name: "create_issue",
				input: { mode: "cancel-between" },
				output: outcomeUnknown,
				isError: true,
			},
			{
				id: "call_mcp_oauth_success",
				name: "create_issue",
				input: { mode: "oauth-success" },
				output: "oauth refreshed",
			},
			{
				id: "call_mcp_oauth_failure",
				name: "create_issue",
				input: { mode: "oauth-failure" },
				output: "MCP tool execution is unavailable.",
				isError: true,
			},
			{
				id: "call_mcp_production_cleanup",
				name: "create_issue",
				input: { mode: "cleanup" },
				output: "reacquired claimant",
			},
		],
		assistantText: [],
	},
	"multi-tool-settled-out-of-order": {
		tools: [
			{ id: "call_multi_a", name: "Read", input: {}, output: "A complete" },
			{ id: "call_multi_b", name: "Glob", input: {}, output: "B complete" },
		],
		assistantText: [],
	},
	"subagent-first-request-with-parent-prefix": {
		tools: [],
		assistantText: [],
		wire: { once: "safe parent prefix text" },
	},
};

function vectorNames(): string[] {
	return readdirSync(vectors)
		.filter((name) => name.endsWith(".json"))
		.map((name) => name.slice(0, -".json".length))
		.sort();
}

function runtimeRequest(name: string, providerId: string, modelId: string): ProviderRequest {
	const request = ProviderRequest.fromJSON(
		JSON.parse(readFileSync(new URL(`${name}.json`, vectors), "utf8")),
	);
	return { ...request, model: { providerId, modelId, variant: "" } };
}

describe("Runtime ProviderRequest vectors", () => {
	test("every vector has a row and every row a vector", () => {
		expect(vectorNames()).toEqual(Object.keys(rows).sort());
	});

	const lowering = Object.keys(rows).flatMap((name) =>
		GatewayProviderRules.map(
			(rules) => [name, `${rules.providerId}/${rules.modelId}`, rules] as const,
		),
	);
	test.each(lowering)("%s lowers for %s", (name, _model, rules) => {
		const row = rows[name] as Row;
		const request = runtimeRequest(name, rules.providerId, rules.modelId);
		expect(validateProviderRequest(request)).toMatchObject({ ok: true });
		const { messages } = lowerProviderRequest(request, rules, { modelOutputTokenLimit: 32_000 });

		const calls = partsOf(messages, "assistant", "tool-call");
		const results = partsOf(messages, "tool", "tool-result");
		expect(calls.map(({ part }) => part)).toMatchObject(
			row.tools.map((tool) => ({ toolCallId: tool.id, toolName: tool.name })),
		);
		expect(results).toHaveLength(row.tools.length);
		for (const tool of row.tools) {
			const call = calls.find(({ part }) => part.toolCallId === tool.id);
			const result = results.find(({ part }) => part.toolCallId === tool.id);
			expect(call?.part.input).toEqual(tool.input);
			expect(result?.part).toMatchObject({ toolName: tool.name });
			expect(result?.part.output).toEqual({ type: tool.isError === true ? "error-text" : "text", value: tool.output });
			expect(result?.message).toBeGreaterThan(call?.message ?? Number.POSITIVE_INFINITY);
		}
		const declared = [...row.assistantText];
		for (const { part } of partsOf(messages, "assistant", "text")) {
			expect(declared).toContain(part.text);
			declared.splice(declared.indexOf(part.text), 1);
		}
		const lowered = JSON.stringify(messages);
		for (const text of row.assistantText) expect(lowered).toContain(text);
	});

	const wire = Object.entries(rows).flatMap(([name, row]) =>
		row.wire === undefined ? [] : families.map((family) => [name, family.family, family] as const),
	);
	test.each(wire)("%s reaches the %s HTTP body", async (name, _family, family) => {
		const row = rows[name] as Row;
		const body = await httpBody(family, runtimeRequest(name, family.providerId, family.modelId));
		const encoded = JSON.stringify(body);
		const pairs = wireToolPairs(family.family, body);
		expect(pairs.calls.map(({ id, name, input }) => ({ id, name, input }))).toEqual(
			row.tools.map(({ id, name, input }) => ({ id, name, input })),
		);
		expect(pairs.results).toHaveLength(row.tools.length);
		for (const tool of row.tools) {
			const call = pairs.calls.find((candidate) => candidate.id === tool.id);
			const result = pairs.results.find((candidate) => candidate.id === tool.id);
			expect(result?.content).toEqual(tool.output);
			if (family.family === "anthropic") expect(result?.isError === true).toBe(tool.isError === true);
			expect(result?.index).toBeGreaterThan(call?.index ?? Number.POSITIVE_INFINITY);
		}
		for (const text of row.assistantText) expect(encoded).toContain(text);
		if (row.wire?.once !== undefined) {
			expect(encoded.split(row.wire.once)).toHaveLength(2);
		}
	});
});

describe("a tool result of parts", () => {
	const png = new Uint8Array([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]);
	const second = new Uint8Array([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x01]);
	const third = new Uint8Array([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x02]);
	const base64 = (data: Uint8Array) => Buffer.from(data).toString("base64");
	const note = "[This image is no longer visible. Do not make claims about its contents from memory. If needed, retrieve it again with an available tool or ask the user to attach it again.]";
	const call = (id: string, name: string) => ({ toolCall: { modelToolCallId: id, name, inputJson: "{}" } });
	const text = (value: string) => ({ text: value, media: undefined });
	const media = (attachmentRef: string) => ({ text: undefined, media: { attachmentRef, mime: "image/png" } });
	const request = (providerId: string, modelId: string): ProviderRequest => ({
		...runtimeRequest("subagent-first-request-with-parent-prefix", providerId, modelId),
		context: [
			{ role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_USER, content: [{ text: { text: "look" } }] },
			{
				role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_ASSISTANT,
				content: [
					call("call_seen", "view_image"),
					call("call_failed", "exec_command"),
					call("call_also", "view_image"),
					call("call_gone", "view_image"),
					{ toolResult: { modelToolCallId: "call_seen", isError: false, text: undefined, parts: [text("first"), media("att_seen"), text("tail")] } },
					{ toolResult: { modelToolCallId: "call_failed", isError: true, text: "boom", parts: [] } },
					{ toolResult: { modelToolCallId: "call_also", isError: false, text: undefined, parts: [media("att_also"), text("beside")] } },
					{ toolResult: { modelToolCallId: "call_gone", isError: false, text: undefined, parts: [media("att_gone")] } },
				],
			},
			{
				role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_ASSISTANT,
				content: [
					call("call_again", "view_image"),
					{ toolResult: { modelToolCallId: "call_again", isError: false, text: undefined, parts: [media("att_again")] } },
				],
			},
			{ role: ProviderContextRole.PROVIDER_CONTEXT_ROLE_USER, content: [{ text: { text: "continue" } }] },
		],
		tools: ["view_image", "exec_command"].map((name) => ({
			name,
			description: name,
			function: { inputSchemaJson: JSON.stringify({ type: "object" }), outputSchemaJson: undefined },
		})),
	});
	const settled: readonly ResolvedRequestMedia[] = [
		{ kind: "image", mediaType: "image/png", data: png },
		{ kind: "image", mediaType: "image/png", data: third },
		{ kind: "text", text: note },
		{ kind: "image", mediaType: "image/png", data: second },
	];
	const imageOf = (data: Uint8Array) => ({ type: "image", image: data, mediaType: "image/png" });

	test.each(GatewayProviderRules.map((rules) => [`${rules.providerId}/${rules.modelId}`, rules] as const))(
		"lowers for %s with each part at its place, or its media after the turn's results",
		(_model, rules) => {
			const built = request(rules.providerId, rules.modelId);
			expect(validateProviderRequest(built)).toMatchObject({ ok: true });
			const { messages } = lowerProviderRequest(built, rules, { modelOutputTokenLimit: 32_000, resolvedMedia: settled });
			const shape: unknown[] = messages
				.filter((message) => message.role !== "system")
				.map((message) => message.role === "tool"
					? { role: message.role, results: message.content.map((part) => [part.toolCallId, part.output]) }
					: message.role === "user"
						? { role: message.role, content: message.content.map((part) => part.type === "text" ? part.text : part) }
						: { role: message.role });
			const joined = rules.providerFamily === "openai-compatible";
			expect(shape).toEqual([
				{ role: "user", content: ["look"] },
				{ role: "assistant" },
				{
					role: "tool",
					results: [
						["call_seen", joined
							? { type: "text", value: "first\ntail" }
							: { type: "content", value: [{ type: "text", text: "first" }, imageOf(png), { type: "text", text: "tail" }] }],
						["call_failed", { type: "error-text", value: "boom" }],
						["call_also", joined
							? { type: "text", value: "beside" }
							: { type: "content", value: [imageOf(third), { type: "text", text: "beside" }] }],
						["call_gone", joined ? { type: "text", value: note } : { type: "content", value: [{ type: "text", text: note }] }],
					],
				},
				...(joined ? [{ role: "user", content: [imageOf(png), imageOf(third)] }] : []),
				{ role: "assistant" },
				{
					role: "tool",
					results: [["call_again", joined ? { type: "text", value: "" } : { type: "content", value: [imageOf(second)] }]],
				},
				...(joined ? [{ role: "user", content: [imageOf(second)] }] : []),
				{ role: "user", content: ["continue"] },
			]);
		},
	);

	test("reaches the anthropic HTTP body inside its tool result", async () => {
		const family = families[0] as Family;
		const body = await httpBody(family, request(family.providerId, family.modelId), settled);
		const results = (body.messages as { content: Record<string, unknown>[] | string }[])
			.flatMap((message) => Array.isArray(message.content) ? message.content : [])
			.filter((part) => part.type === "tool_result")
			.map((part) => ({ id: part.tool_use_id, content: part.content, isError: part.is_error }));
		const image = (data: Uint8Array) => ({ type: "image", source: { type: "base64", media_type: "image/png", data: base64(data) } });
		expect(results).toEqual([
			{ id: "call_seen", content: [{ type: "text", text: "first" }, image(png), { type: "text", text: "tail" }], isError: undefined },
			{ id: "call_failed", content: "boom", isError: true },
			{ id: "call_also", content: [image(third), { type: "text", text: "beside" }], isError: undefined },
			{ id: "call_gone", content: [{ type: "text", text: note }], isError: undefined },
			{ id: "call_again", content: [image(second)], isError: undefined },
		]);
	});

	test("reaches the openai HTTP body inside its tool result", async () => {
		const family = families[1] as Family;
		const body = await httpBody(family, request(family.providerId, family.modelId), settled);
		const results = (body.input as Record<string, unknown>[])
			.filter((item) => item.type === "function_call_output")
			.map((item) => [item.call_id, item.output]);
		const image = (data: Uint8Array) => ({ type: "input_image", image_url: `data:image/png;base64,${base64(data)}` });
		expect(results).toEqual([
			["call_seen", [{ type: "input_text", text: "first" }, image(png), { type: "input_text", text: "tail" }]],
			["call_failed", "boom"],
			["call_also", [image(third), { type: "input_text", text: "beside" }]],
			["call_gone", [{ type: "input_text", text: note }]],
			["call_again", [image(second)]],
		]);
	});

	test("reaches the openai-compatible HTTP body as text, with the turn's images in one user message after its results", async () => {
		const family = families[2] as Family;
		const body = await httpBody(family, request(family.providerId, family.modelId), settled);
		const image = (data: Uint8Array) => ({ type: "image_url", image_url: { url: `data:image/png;base64,${base64(data)}` } });
		const messages = (body.messages as Record<string, unknown>[])
			.filter((message) => message.role !== "system")
			.map((message) => message.role === "tool"
				? [message.role, message.tool_call_id, message.content]
				: message.role === "assistant" ? [message.role] : [message.role, message.content]);
		expect(messages).toEqual([
			["user", "look"],
			["assistant"],
			["tool", "call_seen", "first\ntail"],
			["tool", "call_failed", "boom"],
			["tool", "call_also", "beside"],
			["tool", "call_gone", note],
			["user", [image(png), image(third)]],
			["assistant"],
			["tool", "call_again", ""],
			["user", [image(second)]],
			["user", "continue"],
		]);
	});
});

function partsOf(
	messages: readonly LoweredProviderMessage[],
	role: LoweredProviderMessage["role"],
	type: string,
): { message: number; part: any }[] {
	return messages.flatMap((message, index) =>
		message.role === role && Array.isArray(message.content)
			? message.content
					.filter((part: { type: string }) => part.type === type)
					.map((part: unknown) => ({ message: index, part }))
			: [],
	);
}

type Family = {
	readonly family: "anthropic" | "openai" | "openai-compatible";
	readonly providerId: string;
	readonly modelId: string;
	readonly credential: ResolvedProviderCredential;
	readonly stream: URL;
};

function credential(
	providerId: string,
	supplyMode: string,
	accessMode: string,
): ResolvedProviderCredential {
	return {
		source: "session",
		authType: "provider_api_key",
		providerId,
		supplyMode,
		vaultId: "vlt_wire",
		credentialId: "cred_wire",
		accessMode,
		apiKey: `sk-wire-${providerId}`,
	} as ResolvedProviderCredential;
}

const families: readonly Family[] = [
	{
		family: "anthropic",
		providerId: "anthropic",
		modelId: "claude-opus-5-5",
		credential: credential("anthropic", "anthropic-api-key", "api_key"),
		stream: new URL("../golden/fixtures/anthropic-claude-opus-4-8-live-2026-07-03.sse", import.meta.url),
	},
	{
		family: "openai",
		providerId: "openai",
		modelId: "gpt-6.2-astra",
		credential: credential("openai", "openai-api-key", "user_api_key"),
		stream: new URL("../golden/fixtures/openai-gpt-5.5-responses-live-2026-07-06.sse", import.meta.url),
	},
	{
		family: "openai-compatible",
		providerId: "zai",
		modelId: "glm-5.3",
		credential: credential("zai", "zai-coding-api-key", "api_key"),
		stream: new URL("../golden/fixtures/zai-glm-5.2-live-2026-07-04.sse", import.meta.url),
	},
];

async function httpBody(
	family: Family,
	request: ProviderRequest,
	resolvedMedia?: readonly ResolvedRequestMedia[],
): Promise<Record<string, unknown>> {
	const recorded = readFileSync(family.stream, "utf8");
	const bodies: Record<string, unknown>[] = [];
	const fetchImpl = Object.assign(
		async (input: Parameters<FetchFunction>[0], init?: Parameters<FetchFunction>[1]) => {
			bodies.push((await new Request(input, init).json()) as Record<string, unknown>);
			return new Response(recorded.endsWith("\n\n") ? recorded : `${recorded}\n`, {
				status: 200,
				headers: { "content-type": "text/event-stream", "cache-control": "no-cache" },
			});
		},
		{ preconnect: () => {} },
	) satisfies FetchFunction;
	for await (const _event of new ProviderClientRegistry({ fetch: fetchImpl }).stream({
		request,
		credential: family.credential,
		resolvedMedia,
	})) {
	}
	expect(bodies).toHaveLength(1);
	return bodies[0] as Record<string, unknown>;
}

type WireCall = { id: unknown; name: unknown; input: unknown; index: number };
type WireResult = { id: unknown; content: string; isError?: unknown; index: number };

function wireToolPairs(
	family: Family["family"],
	body: Record<string, unknown>,
): { calls: WireCall[]; results: WireResult[] } {
	type Item = Record<string, unknown>;
	if (family === "anthropic") {
		const messages = body.messages as { role: string; content: Item[] | string }[];
		const parts = messages.flatMap((message, index) =>
			Array.isArray(message.content) ? message.content.map((part) => ({ index, part })) : [],
		);
		return {
			calls: parts
				.filter(({ part }) => part.type === "tool_use")
				.map(({ index, part }) => ({ id: part.id, name: part.name, input: part.input, index })),
			results: parts
				.filter(({ part }) => part.type === "tool_result")
				.map(({ index, part }) => ({
					id: part.tool_use_id,
					content: String(part.content),
					isError: part.is_error,
					index,
				})),
		};
	}
	if (family === "openai") {
		const items = (body.input as Item[]).map((item, index) => ({ index, item }));
		return {
			calls: items
				.filter(({ item }) => item.type === "function_call")
				.map(({ index, item }) => ({
					id: item.call_id,
					name: item.name,
					input: JSON.parse(String(item.arguments)),
					index,
				})),
			results: items
				.filter(({ item }) => item.type === "function_call_output")
				.map(({ index, item }) => ({ id: item.call_id, content: String(item.output), index })),
		};
	}
	const messages = (body.messages as Item[]).map((message, index) => ({ index, message }));
	return {
		calls: messages.flatMap(({ index, message }) =>
			Array.isArray(message.tool_calls)
				? (message.tool_calls as Item[]).map((call) => {
						const fn = call.function as Item;
						return { id: call.id, name: fn.name, input: JSON.parse(String(fn.arguments)), index };
					})
				: [],
		),
		results: messages
			.filter(({ message }) => message.role === "tool")
			.map(({ index, message }) => ({ id: message.tool_call_id, content: String(message.content), index })),
	};
}
