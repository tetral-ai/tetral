export class ResponseTooLargeError extends Error {
  constructor(readonly limit: number) {
    super(`the response body is larger than ${limit} bytes`);
    this.name = "ResponseTooLargeError";
  }
}

export async function readBoundedBody(response: Response, limit: number): Promise<Uint8Array> {
  if (response.body === null) return new Uint8Array(0);
  if (Number(response.headers.get("content-length") ?? "") > limit) {
    await response.body.cancel().catch(() => undefined);
    throw new ResponseTooLargeError(limit);
  }
  const reader = response.body.getReader();
  const parts: Uint8Array[] = [];
  let total = 0;
  for (;;) {
    const part = await reader.read();
    if (part.done) break;
    total += part.value.byteLength;
    if (total > limit) {
      await reader.cancel().catch(() => undefined);
      throw new ResponseTooLargeError(limit);
    }
    parts.push(part.value);
  }
  const body = new Uint8Array(total);
  let offset = 0;
  for (const part of parts) {
    body.set(part, offset);
    offset += part.byteLength;
  }
  return body;
}

export async function readBoundedJSON(response: Response, limit: number): Promise<unknown> {
  return JSON.parse(new TextDecoder().decode(await readBoundedBody(response, limit)));
}
