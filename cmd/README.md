# Commands

- `tetral-server`: the launcher (`internal/launcher`). `init` prepares a home
  folder and the schema, `start` and `stop` run the processes, `workspace
  create` makes a workspace and its first API key, `provider-key add` stores a
  model provider key. The root [README](../README.md) shows the order.

Serving programs are under `services/<service>/cmd`; they verify the schema
and apply none of it.
