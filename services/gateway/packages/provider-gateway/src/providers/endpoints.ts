import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { isAbsolute } from "node:path";

import { GatewayModelCatalog, GatewayStandardRoutes, lookupGatewayModel } from "./catalog.js";

export const ProviderEndpointsSetting = "TETRAL_PROVIDER_ENDPOINTS_FILE";

export interface ProviderEndpoint {
  readonly providerId: string;
  readonly baseURL: string;
  readonly models: ReadonlyMap<string, string>;
  readonly allow: readonly EndpointRule[];
}

interface EndpointRule {
  readonly workspaceId: string;
  readonly metadata: Readonly<Record<string, string>>;
}

export type ProviderEndpoints = ReadonlyMap<string, ProviderEndpoint>;

export interface EndpointBinding {
  readonly endpoint_id?: unknown;
  readonly workspace_id?: unknown;
  readonly metadata?: unknown;
  readonly base_url?: unknown;
}

export interface EndpointRoute {
  readonly baseURL: string;
  readonly apiModelId: string;
}

export interface EndpointsStatus {
  readonly pid: number;
  readonly on: boolean;
  readonly sha256: string;
  readonly reloads: number;
  readonly refused: string;
}

// LiveProviderEndpoints holds the endpoints the Gateway serves; reload reads the
// file again and keeps them when the file is refused.
export class LiveProviderEndpoints {
  private endpoints: ProviderEndpoints;
  private state: EndpointsStatus;

  constructor(private readonly path: string | undefined) {
    const read = readProviderEndpoints(path);
    this.endpoints = read.endpoints;
    this.state = { pid: process.pid, on: path !== undefined && path !== "", sha256: read.sha256, reloads: 0, refused: "" };
  }

  get current(): ProviderEndpoints {
    return this.endpoints;
  }

  status(): EndpointsStatus {
    return this.state;
  }

  reload(): EndpointsStatus {
    let { sha256, refused } = this.state;
    if (this.state.on) {
      try {
        const read = readProviderEndpoints(this.path);
        this.endpoints = read.endpoints;
        ({ sha256 } = read);
        refused = "";
      } catch (error) {
        refused = error instanceof Error ? error.message : String(error);
      }
    }
    this.state = { ...this.state, sha256, refused, reloads: this.state.reloads + 1 };
    return this.state;
  }
}

// The Gateway checks the file apart from Entry, so that a file Entry would
// refuse never routes a key here either. A refusal names no value of the file.
function readProviderEndpoints(path: string | undefined): { readonly endpoints: ProviderEndpoints; readonly sha256: string } {
  if (path === undefined || path === "") {
    return { endpoints: new Map(), sha256: "" };
  }
  if (!isAbsolute(path)) {
    throw refusal("the path is not absolute");
  }
  let bytes: Buffer;
  let text: string;
  let file: unknown;
  try {
    bytes = readFileSync(path);
    text = bytes.toString("utf8");
    file = JSON.parse(text);
  } catch {
    throw refusal("the file cannot be read as JSON");
  }
  if (repeatsAKey(text)) {
    throw refusal("an object of the file repeats a key");
  }
  if (!isRecord(file) || Object.keys(file).some((key) => key !== "endpoints") || !isRecord(file.endpoints)) {
    throw refusal("the file is not an object of endpoints");
  }
  const providers = new Set(GatewayModelCatalog.map((entry) => entry.providerId));
  const endpoints = new Map<string, ProviderEndpoint>();
  for (const [n, [id, raw]] of Object.entries(file.endpoints).entries()) {
    const endpoint = parseEndpoint(raw);
    if (!/^[a-z][a-z0-9-]{0,63}$/.test(id) || providers.has(id) || endpoint === undefined) {
      throw refusal(`endpoint ${n + 1} is not valid`);
    }
    endpoints.set(id, endpoint);
  }
  return { endpoints, sha256: createHash("sha256").update(bytes).digest("hex") };
}

function refusal(problem: string): Error {
  return new Error(`${ProviderEndpointsSetting}: ${problem}`);
}

// JSON.parse keeps the last of two equal keys; the file is refused instead.
function repeatsAKey(text: string): boolean {
  const open: (Set<string> | undefined)[] = [];
  let atKey = false;
  for (let i = 0; i < text.length; i++) {
    const char = text[i];
    if (char === '"') {
      let end = i + 1;
      while (text[end] !== '"') end += text[end] === "\\" ? 2 : 1;
      const keys = open.at(-1);
      if (atKey && keys !== undefined) {
        const key = JSON.parse(text.slice(i, end + 1)) as string;
        if (keys.has(key)) return true;
        keys.add(key);
        atKey = false;
      }
      i = end;
    } else if (char === "{") {
      open.push(new Set());
      atKey = true;
    } else if (char === "[") {
      open.push(undefined);
      atKey = false;
    } else if (char === "}" || char === "]") {
      open.pop();
      atKey = false;
    } else if (char === ",") {
      atKey = open.at(-1) !== undefined;
    }
  }
  return false;
}

export function endpointRoute(
  endpoints: ProviderEndpoints,
  binding: EndpointBinding,
  request: {
    readonly providerId: string;
    readonly modelId: string;
    readonly workspaceId: string;
    readonly sessionMetadata: Readonly<Record<string, string>>;
  },
): EndpointRoute | undefined {
  const bound = stringRecord(binding.metadata);
  if (typeof binding.endpoint_id !== "string" || bound === undefined || binding.workspace_id !== request.workspaceId) {
    return undefined;
  }
  if (binding.endpoint_id === request.providerId) {
    const standard = GatewayStandardRoutes[request.providerId];
    const apiModelId = standard?.models[`${request.providerId}/${request.modelId}`];
    return standard === undefined || apiModelId === undefined || standard.baseURL !== binding.base_url || Object.keys(bound).length > 0
      ? undefined
      : { baseURL: standard.baseURL, apiModelId };
  }
  const endpoint = endpoints.get(binding.endpoint_id);
  if (
    endpoint === undefined ||
    endpoint.providerId !== request.providerId ||
    endpoint.baseURL !== binding.base_url ||
    !endpoint.allow.some((rule) => rule.workspaceId === request.workspaceId && sameRecord(rule.metadata, bound)) ||
    !holds(request.sessionMetadata, bound)
  ) {
    return undefined;
  }
  const apiModelId = endpoint.models.get(`${request.providerId}/${request.modelId}`);
  return apiModelId === undefined ? undefined : { baseURL: endpoint.baseURL, apiModelId };
}

function parseEndpoint(raw: unknown): ProviderEndpoint | undefined {
  if (!isRecord(raw) || Object.keys(raw).some((key) => !["provider_id", "base_url", "models", "allow"].includes(key))) {
    return undefined;
  }
  const { provider_id: providerId, base_url: baseURL, models, allow } = raw;
  if (typeof providerId !== "string" || typeof baseURL !== "string" || !validBaseURL(baseURL) || !Array.isArray(allow) || allow.length === 0) {
    return undefined;
  }
  const modelMap = stringRecord(models);
  if (modelMap === undefined || Object.keys(modelMap).length === 0) {
    return undefined;
  }
  for (const [model, upstream] of Object.entries(modelMap)) {
    const [provider, ...rest] = model.split("/");
    if (provider !== providerId || lookupGatewayModel(providerId, rest.join("/")) === undefined || upstream.length === 0 || characters(upstream) > 256) {
      return undefined;
    }
  }
  const rules: EndpointRule[] = [];
  for (const rule of allow) {
    if (!isRecord(rule) || Object.keys(rule).some((key) => key !== "workspace_id" && key !== "metadata") || typeof rule.workspace_id !== "string" || rule.workspace_id === "") {
      return undefined;
    }
    const metadata = rule.metadata === undefined ? {} : stringRecord(rule.metadata);
    if (
      metadata === undefined ||
      Object.keys(metadata).length > 16 ||
      Object.entries(metadata).some(([key, value]) => key.length === 0 || characters(key) > 64 || characters(value) > 512) ||
      rules.some((earlier) => earlier.workspaceId === rule.workspace_id && sameRecord(earlier.metadata, metadata))
    ) {
      return undefined;
    }
    rules.push({ workspaceId: rule.workspace_id, metadata });
  }
  return { providerId, baseURL, models: new Map(Object.entries(modelMap)), allow: rules };
}

function validBaseURL(value: string): boolean {
  let url: URL;
  try {
    url = new URL(value);
  } catch {
    return false;
  }
  return url.protocol === "https:" && url.username === "" && url.password === "" && url.search === "" && url.hash === "" &&
    !value.endsWith("/") && !value.includes("?") && !value.includes("#");
}

function holds(metadata: Readonly<Record<string, string>>, pairs: Readonly<Record<string, string>>): boolean {
  return Object.entries(pairs).every(([key, value]) => Object.hasOwn(metadata, key) && metadata[key] === value);
}

function sameRecord(a: Readonly<Record<string, string>>, b: Readonly<Record<string, string>>): boolean {
  return Object.keys(a).length === Object.keys(b).length && holds(a, b);
}

function stringRecord(value: unknown): Readonly<Record<string, string>> | undefined {
  if (value === null || value === undefined) {
    return {};
  }
  if (!isRecord(value) || Object.values(value).some((item) => typeof item !== "string")) {
    return undefined;
  }
  return value as Readonly<Record<string, string>>;
}

function isRecord(value: unknown): value is Readonly<Record<string, unknown>> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function characters(text: string): number {
  return [...text].length;
}
