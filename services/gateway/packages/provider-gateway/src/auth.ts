
import { readFile } from "node:fs/promises";
import { Metadata } from "@grpc/grpc-js";
import { withoutPath } from "@tetral/ts-observability";

const Audience = "tetral-internal-grpc";
const GatewayMethods = new Set([
  "/tetral.provider_gateway.v1.ProviderGatewayService/StreamProviderRequest",
]);

export interface ServiceAccountIdentity {
  readonly namespace: string;
  readonly name: string;
  readonly podUid: string;
}

export interface ServiceAccountTokenConfig {
  readonly tokenPath: string;
}

export interface GatewayCallerAuthInput {
  readonly metadata: Metadata;
  readonly method: string;
  readonly tokenReviewClient: GatewayTokenReviewClient;
  readonly allowedRuntimePod: Pick<ServiceAccountIdentity, "namespace" | "name">;
}

export interface GatewayTokenReviewClient {
  createTokenReview(input: { readonly token: string; readonly audiences: readonly string[] }): Promise<{
    readonly authenticated: boolean;
    readonly audiences: readonly string[];
    readonly username: string;
    readonly podUid: string;
  }>;
}

export interface KubernetesTokenReviewClientOptions {
  readonly apiServerUrl: string;
  readonly reviewerTokenPath: string;
  readonly apiServerCaCertPath: string;
  readonly fetchImpl?: (url: string, init: BunTokenReviewRequestInit) => Promise<Response>;
}

export type BunTokenReviewRequestInit = RequestInit & {
  readonly tls: {
    readonly ca: readonly Blob[];
  };
};

export type GatewayCallerAuthResult =
  | { readonly ok: true; readonly serviceAccount: ServiceAccountIdentity }
  | { readonly ok: false; readonly code: "Unauthenticated" | "PermissionDenied"; readonly message: string; readonly cause?: unknown };

export async function buildOutboundBearerMetadata(config: ServiceAccountTokenConfig): Promise<Metadata> {
  let token: string;
  try {
    token = (await readFile(config.tokenPath, "utf8")).trim();
  } catch (error) {
    throw new Error("service account token unavailable", { cause: withoutPath(error) });
  }
  if (token.length === 0 || /\s/.test(token)) {
    throw new Error("service account token unavailable");
  }
  const metadata = new Metadata();
  metadata.set("authorization", `bearer ${token}`);
  return metadata;
}

export async function authenticateGatewayCaller(input: GatewayCallerAuthInput): Promise<GatewayCallerAuthResult> {
  const token = bearerToken(input.metadata);
  if (token === undefined) {
    return unauthenticated();
  }
  let response: Awaited<ReturnType<GatewayTokenReviewClient["createTokenReview"]>>;
  try {
    response = await input.tokenReviewClient.createTokenReview({ token, audiences: [Audience] });
  } catch (error) {
    return { ...unauthenticated(), cause: error };
  }
  if (!response.authenticated || !response.audiences.includes(Audience)) {
    return unauthenticated();
  }
  const serviceAccount = serviceAccountFromUsername(response.username);
  if (serviceAccount === undefined) {
    return unauthenticated();
  }
  if (
    !GatewayMethods.has(input.method) ||
    input.allowedRuntimePod.namespace !== serviceAccount.namespace ||
    input.allowedRuntimePod.name !== serviceAccount.name
  ) {
    return { ok: false, code: "PermissionDenied", message: "permission denied" };
  }
  if (response.podUid === "") {
    return unauthenticated();
  }
  return { ok: true, serviceAccount: { ...serviceAccount, podUid: response.podUid } };
}

export class KubernetesTokenReviewClient implements GatewayTokenReviewClient {
  private readonly fetchImpl: (url: string, init: BunTokenReviewRequestInit) => Promise<Response>;

  constructor(private readonly options: KubernetesTokenReviewClientOptions) {
    this.fetchImpl = options.fetchImpl ?? fetch;
  }

  async createTokenReview(input: { readonly token: string; readonly audiences: readonly string[] }): Promise<{
    readonly authenticated: boolean;
    readonly audiences: readonly string[];
    readonly username: string;
    readonly podUid: string;
  }> {
    const reviewerToken = await readReviewerToken(this.options.reviewerTokenPath);
    let response: Response;
    try {
      response = await this.fetchImpl(`${this.options.apiServerUrl.replace(/\/$/, "")}/apis/authentication.k8s.io/v1/tokenreviews`, {
        method: "POST",
        tls: {
          ca: [Bun.file(this.options.apiServerCaCertPath)],
        },
        headers: {
          authorization: `bearer ${reviewerToken}`,
          "content-type": "application/json",
        },
        body: JSON.stringify({
          apiVersion: "authentication.k8s.io/v1",
          kind: "TokenReview",
          spec: {
            token: input.token,
            audiences: input.audiences,
          },
        }),
      });
    } catch (error) {
      throw withoutPath(error);
    }
    if (!response.ok) {
      throw new Error(`token review answered HTTP ${response.status}`);
    }
    const body = (await response.json()) as {
      readonly status?: {
        readonly authenticated?: boolean;
        readonly audiences?: readonly string[];
        readonly user?: {
          readonly username?: string;
          readonly extra?: Record<string, readonly string[]>;
        };
      };
    };
    return {
      authenticated: body.status?.authenticated === true,
      audiences: body.status?.audiences ?? [],
      username: body.status?.user?.username ?? "",
      podUid: body.status?.user?.extra?.["authentication.kubernetes.io/pod-uid"]?.[0] ?? "",
    };
  }
}

export async function validateKubernetesTokenReviewReviewerMaterial(
  options: Pick<KubernetesTokenReviewClientOptions, "reviewerTokenPath" | "apiServerCaCertPath">,
): Promise<void> {
  await readReviewerToken(options.reviewerTokenPath);
  await readNonEmptyFile(options.apiServerCaCertPath, "kubernetes api ca material unavailable");
}

function bearerToken(metadata: Metadata): string | undefined {
  const values = metadata.get("authorization");
  if (values.length !== 1 || typeof values[0] !== "string") {
    return undefined;
  }
  const trimmed = values[0].trim();
  const parts = trimmed.split(" ");
  if (parts.length !== 2 || parts[0]?.toLowerCase() !== "bearer" || parts[1] === "") {
    return undefined;
  }
  return parts[1];
}

function serviceAccountFromUsername(username: string): Pick<ServiceAccountIdentity, "namespace" | "name"> | undefined {
  const prefix = "system:serviceaccount:";
  if (!username.startsWith(prefix)) {
    return undefined;
  }
  const parts = username.slice(prefix.length).split(":");
  if (parts.length !== 2 || parts[0] === "" || parts[1] === "") {
    return undefined;
  }
  const namespace = parts[0];
  const name = parts[1];
  if (namespace === undefined || name === undefined) {
    return undefined;
  }
  return { namespace, name };
}

function unauthenticated(): Extract<GatewayCallerAuthResult, { readonly ok: false }> {
  return { ok: false, code: "Unauthenticated", message: "unauthenticated" };
}

async function readReviewerToken(path: string): Promise<string> {
  try {
    const token = (await readFile(path, "utf8")).trim();
    if (token.length === 0 || /\s/.test(token)) {
      throw new Error("empty token");
    }
    return token;
  } catch (error) {
    throw new Error("service account token unavailable", { cause: withoutPath(error) });
  }
}

async function readNonEmptyFile(path: string, message: string): Promise<void> {
  try {
    if ((await readFile(path, "utf8")).trim().length === 0) {
      throw new Error("empty file");
    }
  } catch (error) {
    throw new Error(message, { cause: withoutPath(error) });
  }
}
