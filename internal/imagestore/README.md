# internal/imagestore

Every image and document that a client posts or a tool returns, held as
attachments that callers keep only by reference.

## What it owns

- Table `session_attachments`: one row per stored attachment of a Session
  thread, with its media type, size and the SHA-256 of its bytes, and for a
  PDF `pdf_page_count`, the pages its admission counted. The table admits a
  PDF row only with a count of zero or more and any other row only without
  one. A row is live
  while `created_at`, the database clock of the storing transaction, plus the
  lifetime lies in the future; no read consumes it.
- Table `session_attachment_uploads`: one entry per upload whose caller has not
  committed its row, with the hash and `check_after`, one hour after the
  upload's database clock.
- The blob `attachments/<workspace_id>/<content_sha256>`: the bytes, stored once
  per Workspace and hash and kept while a row or an upload entry of that
  Workspace names the hash.
- The advisory lock of `(workspace_id, content_sha256)`, which `Upload` holds
  while it records its entry and every deleter of the blob holds while it
  checks the rows and entries and deletes it. `Store` takes none: its row and
  the deletion of its entry commit together, so a deleter sees one or the
  other.

Media types: `image/jpeg`, `image/png`, `image/gif`, `image/webp`,
`application/pdf` and `text/plain`. Callers check type and size before
`Upload`; uploading any other type is a defect. The caller of a PDF's `Upload`
states its page count, counted once at admission
(`internal/sessionevent`, with `pdfcount.Count`); `Upload` and `Store` refuse a
PDF without a count of zero or more and any other type with one.

## Writers

| Function | Effect |
| --- | --- |
| `Upload` | before the caller's transaction: in its own transaction under the content's lock, the upload entry, kept one hour after the database clock; then the bytes at their blob key, an existing object counting as stored. A failed put leaves the entry to the collection. |
| `Store` | in the caller's transaction, so the row commits with the caller's event or result row: the row, with a PDF's page count, and the deletion of the upload's entry, so the row takes over keeping the bytes. |
| `Release` | for an upload whose caller will not store it (its transaction failed, or answered without storing): in its own transaction under the content's lock, the deletion of the upload's entry and of the blob when no row and no other entry names the content. After a `Store` that committed it deletes nothing, so a caller that does not know whether its transaction committed may release. |
| `CollectExpired` | Agent Controller's collection: at most `limit` rows past the lifetime across Workspaces, and the blob of each content no row or upload entry of its Workspace names any more, one content per transaction of its Workspace under the content's lock, so a pass that stops midway leaves every unreleased blob still named; then at most `limit` upload entries past `check_after`, oldest first, the same way. It reads across Workspaces through the SELECT-only `attachment_gc` policies that the transaction setting `tetral.attachment_gc` enables, and counts deleted rows and the first failure. |
| `DeleteSession` | Agent Controller's Session deletion: every row of the Session and the blob of each content no other row or upload entry of the Workspace names, one content per transaction under its lock, so a deletion that stops midway leaves the rest for its retry. |

A blob is deleted only when one statement finds no row and no upload entry
naming it, so a `Store` committing meanwhile is seen either before, through its
entry, or after, through its row.

## Reader

`Resolve` reads, in the caller's transaction, an attachment of a Session while
its row is live, its bytes, and a PDF's page count from the row: no reader
counts a PDF's pages again. It is the path from stored bytes to a model
request (Agent Controller `ResolveAttachment`) and to a rendered event (the API and the
event stream, through `internal/eventstream`'s reader).

| Case | Result |
| --- | --- |
| a live row and its object | found, with the media type, the bytes and a PDF's page count |
| an unknown ID, another Session's attachment, or a row past the lifetime | not found: expired |
| the object is missing and, read again after the miss, the row is gone or past the lifetime | not found: expired; the collection deleted both |
| the object is missing while the row is still live | an error: a live row's bytes are never reported expired |
| any other store or database failure | that error |

## Change together with

`internal/storage/postgresql_schema.go` (`session_attachments` with its media
type and page count constraints, `session_attachment_uploads` and their `attachment_gc`
policies), `internal/schemaidentity`, `database/postgresql.json` and
`database/roles.json`; `internal/runtimeapistore/attachments.go`
(`ResolveAttachment` and the collection task) and
`internal/deliverystore/session_delete_cleanup.go` (Session deletion).
