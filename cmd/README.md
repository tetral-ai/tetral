# Commands

- `tetral-server`: the launcher (`internal/launcher`). `init` prepares a home
  folder and the schema, `start` and `stop` run the processes, `workspace
  create` makes a workspace and its first API key, `provider-key add` stores a
  model provider key. The root [README](../README.md) shows the order.
- `tetral-release`: packs a built release (`internal/release`, `make
  release`) into `MANIFEST.json`, `checksums.txt` and the archive.

These are a person's tools and write a failure as text on stderr. Serving
programs are under `services/<service>/cmd`; they verify the schema, apply
none of it, and record through `internal/workload`.
