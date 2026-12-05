export const reviewerKey = "key-of-the-reviewer";
export const fields = ["outcome", "risk_level", "user_authorization", "rationale"];

export interface Shape {
  readonly strict?: unknown;
  readonly required?: readonly string[];
  readonly additionalProperties?: unknown;
  readonly tools?: readonly unknown[];
  readonly reasoning?: unknown;
}

export const command = (properties: readonly string[], name = "exec_command"): unknown => ({
  type: "function", name, parameters: { type: "object", properties: Object.fromEntries(properties.map((property) => [property, { type: "string" }])) },
});

export const reviewed = (texts: readonly string[], action: string): unknown => ({
  role: "user", content: [...texts.map((text) => ({ type: "input_text", text })), { type: "input_text", text: `[Action under review]\n${action}` }],
});

export const called = (id: string, cmd: string): unknown => ({ type: "function_call", call_id: id, name: "exec_command", arguments: JSON.stringify({ cmd }) });
export const resulted = (id: string, output: string): unknown => ({ type: "function_call_output", call_id: id, output });
export const decided = (outcome: string): unknown => ({ role: "assistant", content: [{ type: "output_text", text: JSON.stringify({ outcome }) }] });

export const review = (input: readonly unknown[], shape: Shape = {}): RequestInit => ({
  method: "POST",
  headers: { "content-type": "application/json", authorization: `Bearer ${reviewerKey}` },
  body: JSON.stringify({
    model: "a-reviewer-model",
    stream: true,
    input: [{ role: "developer", content: "You judge one action." }, ...input],
    text: { format: { type: "json_schema", name: "response", strict: "strict" in shape ? shape.strict : true, schema: {
      type: "object",
      properties: Object.fromEntries(fields.map((field) => [field, { type: "string" }])),
      required: shape.required ?? fields,
      additionalProperties: "additionalProperties" in shape ? shape.additionalProperties : false,
    } } },
    reasoning: "reasoning" in shape ? shape.reasoning : { effort: "low" },
    tools: shape.tools ?? [command(["cmd", "workdir", "yield_time_ms", "max_output_tokens"])],
  }),
});
