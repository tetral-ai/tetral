import type { FetchFunction } from "@ai-sdk/provider-utils";

export const OpenAICodexOAuthClientId = "app_EMoamEEZ73f0CkXaXp7hrann";
export const OpenAICodexOAuthIssuer = "https://auth.openai.com";
export const OpenAICodexOAuthTokenEndpoint = `${OpenAICodexOAuthIssuer}/oauth/token`;
export const OpenAICodexResponsesEndpoint = "https://chatgpt.com/backend-api/codex/responses";
export const OpenAIOAuthDummyAPIKey = "tetral-openai-oauth-dummy-key";

export interface OpenAIOAuthFetchOptions {
  readonly fetchImpl: FetchFunction;
  readonly accessToken: string;
  readonly accountId?: string | undefined;
}

export function createOpenAIOAuthFetch(options: OpenAIOAuthFetchOptions): FetchFunction {
  const oauthFetch = async (input: Parameters<FetchFunction>[0], init?: Parameters<FetchFunction>[1]) => {
    const request = new Request(input, init);
    const headers = new Headers(request.headers);
    headers.delete("authorization");
    headers.delete("Authorization");
    headers.set("authorization", `Bearer ${options.accessToken}`);
    if (options.accountId !== undefined && options.accountId.length > 0) {
      headers.set("ChatGPT-Account-Id", options.accountId);
    }
    const url = rewrittenOpenAIURL(request.url);
    const body = request.method === "GET" || request.method === "HEAD" ? undefined : await request.text();
    return options.fetchImpl(new Request(url, {
      method: request.method,
      headers,
      ...(body !== undefined ? { body } : {}),
      signal: request.signal,
    }));
  };
  return Object.assign(oauthFetch, {
    preconnect: ((...args: Parameters<FetchFunction["preconnect"]>) => options.fetchImpl.preconnect(...args)) satisfies FetchFunction["preconnect"],
  }) satisfies FetchFunction;
}

function rewrittenOpenAIURL(url: string): string {
  const parsed = new URL(url);
  return parsed.pathname.includes("/v1/responses") || parsed.pathname.includes("/chat/completions")
    ? OpenAICodexResponsesEndpoint
    : url;
}
