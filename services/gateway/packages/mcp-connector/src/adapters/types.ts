export interface McpServerAdapter {
  readonly id: string;
  readonly endpoint: string;
  readonly requestHeaders: Readonly<Record<string, string>>;
  readonly offeredTools?: readonly string[];
}
