---
name: add-model
description: Add a model to Tetral Engine's lineup, or replace one. Use when a request names a model or a provider the Engine should offer.
---

# Add a model

Done means a developer can choose the model, its requests reach the right
address under the name the provider knows, and a conversation with tool calls
runs to its end.

## Ask when the request does not say

A wrong guess here passes every test.

- **Coding plan or pay-as-you-go API.** They can differ in address, key and the
  models they serve.
- **Who holds the key.** Each Session brings its own, or the platform hosts one.
- **Replace or keep.** When the provider already has a model here, the new one
  joins it or takes its place. A Session cannot start on a model that left.

Every other value, the default reasoning effort included, comes from the
provider's documentation. Record the page and the day in the source table of
[the Gateway README](../../../services/gateway/README.md#responsibilities), and
say there which values it does not state.

## What the code does not show

- A provider's next model can change the protocol. Check its thinking and
  effort fields, headers, structured output and media limits against the
  documentation before you reuse the rules of the last one.
- A new model in the API file is a contract change and needs an entry in
  [`api/approved-transitions.json`](../../../api/README.md#keeping-it-true).
- One model stands for each provider in the storm, the refusal journey and the
  release rehearsal. A new provider needs a row there, and so does the
  successor of a model that stood there. Search the tests for the old ID.
- A developer chooses the effort, so `internal/agent/effort.go` and the model's
  rules in the Gateway state the same levels and defaults. A provider with two
  addresses can have a default at each.
- The checks that run over every model take a row in their tables. A test file
  for one model only repeats them.
- A provider may answer a wrong model name with another model and no error, as
  Kimi documents. Only the model named in a real reply shows which one served.

## Evidence

`TestEachModelOfTheCatalogIsAskedUnderItsOwnNameAtItsProviderWithEachKeyTheDeveloperMayUse`
covers the whole path, but its provider is a stand-in. Put a real conversation
with tool calls in the pull request too: the model the replies name, the calls,
and whether the thinking went back. Keep the request bodies as they were sent,
since a reply does not show a field that was dropped. If the model supports
structured output, try it once. Without a key, write that it was not run.
