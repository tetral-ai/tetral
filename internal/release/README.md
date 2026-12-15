# internal/release

What a release of the Engine is, how one is packed and how an unpacked one is
checked. `cmd/tetral-release` packs (`make release`); `tetral-server
verify-install` checks.

## The staged folder

`Pack` takes a folder that holds every program of `Programs()` under `bin/`
and whatever else ships (the `deploy/` templates, the handbook), and writes
two files into it:

- `MANIFEST.json`: `name`, `version`, `platform` (`linux/amd64`),
  `requires.bun` (the Bun version `gateway.js` runs on), `cli.minimum` and
  `cli.recommended` (the CLI versions the release was built to serve),
  `programs` (name, path, kind `service`, `companion` or `operator`, what it
  runs on, whether it answers `--version`, and for `tetral-server` its
  commands) and `files` (every regular file with its SHA-256 and size, sorted
  by path).
- `checksums.txt`: one `sha256  path` line per file and a last one for the
  manifest, the format `sha256sum -c` reads.

A version is one to 64 letters, digits, dots, pluses, dashes and underscores.
`dev` and `local`, and any version holding `dirty` or `test`, name a working
tree and are refused, and so is a folder that lacks one of the programs or
holds anything but regular files.

`Archive` writes the folder as a gzip tar under one top folder, files in path
order, with no owner, no time and mode 0755 or 0644, so the same folder gives
the same bytes each time.

## The check

`Verify` reads `MANIFEST.json` of an unpacked release and reports every
problem it finds, in words: a version that names a working tree; a file that
is missing, changed, or not named by the manifest; a `checksums.txt` that is
not the one the manifest gives; a program of `Programs()` the manifest does
not name; a program whose `--version` (asked with only `PATH` and `HOME` in
its environment, for at most 10 s) is not the release's; a manifest that
requires another Bun than this code runs on; and a `bun` on `PATH` of another
version. `codex-code-mode-host` is checked by its checksum only.
