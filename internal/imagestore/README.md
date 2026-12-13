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
- Table `session_attachment_objects`: one row per stored object, named by its
  own `object_id`. A Workspace holds at most one live object (`released_at`
  NULL) of a content; a released one waits for its remote delete.
- The blob `attachments/<workspace_id>/<content_sha256>/<object_id>`: the
  bytes of one object. A content uploaded again after its object was released
  gets a new object and so a new key, which is why a delete that is slow,
  repeated or resumed by a restarted process can only ever reach the released
  object.
- The advisory lock of `(workspace_id, content_sha256)`, which `Upload` holds
  while it records its entry and its object and every releaser holds while it
  checks the rows and entries and marks the object released. `Store` takes
  none: its row and the deletion of its entry commit together, so a releaser
  sees one or the other.

| Object | Named by a row or an upload entry | A read | The collection |
| --- | --- | --- | --- |
| live | yes | serves its bytes | leaves it |
| live | no (the last one is being removed) | cannot find its row | marks it released in that transaction |
| released | no | never reached: rows join the live object only | deletes the blob outside any transaction, then the row; a failed delete keeps the row for the next pass |
| none | a content uploaded again | serves the new object | — |

Media types: `image/jpeg`, `image/png`, `image/gif`, `image/webp`,
`application/pdf` and `text/plain`. Callers check type and size before
`Upload`; uploading any other type is a defect. The caller of a PDF's `Upload`
states its page count, counted once at admission
(`internal/sessionevent`, with `pdfcount.Count`); `Upload` and `Store` refuse a
PDF without a count of zero or more and any other type with one.

## Writers

| Function | Effect |
| --- | --- |
| `Upload` | before the caller's transaction: in its own transaction under the content's lock, the upload entry, kept one hour after the database clock, and the content's live object when it has none; then the bytes at that object's key, an existing blob counting as stored. A failed put leaves the entry to the collection. |
| `Store` | in the caller's transaction, so the row commits with the caller's event or result row: the row, with a PDF's page count, and the deletion of the upload's entry, so the row takes over keeping the bytes. |
| `Release` | for an upload whose caller will not store it (its transaction failed, or answered without storing): in its own transaction under the content's lock, the deletion of the upload's entry and the release of the object when no row and no other entry names the content; then, outside the transaction, the delete of the Workspace's released blobs. After a `Store` that committed it releases nothing, so a caller that does not know whether its transaction committed may release. |
| `CollectExpired` | Agent Controller's collection: at most `limit` rows past the lifetime across Workspaces, releasing the object of each content no row or upload entry of its Workspace names any more, one content per transaction of its Workspace under the content's lock; then at most `limit` upload entries past `check_after`, oldest first, the same way; then at most `limit` released objects, oldest first, each blob deleted with no transaction open and its row removed after, a blob already gone counting as deleted. It reads across Workspaces through the SELECT-only `attachment_gc` policies that the transaction setting `tetral.attachment_gc` enables, and counts deleted rows and the first failure. A pass that stops anywhere leaves either a named live object or a released row the next pass deletes. |
| `DeleteSession` | Agent Controller's Session deletion: every row of the Session, releasing the object of each content no other row or upload entry of the Workspace names, one content per transaction under its lock; then the delete of the Workspace's released blobs, whose failure fails the deletion so that its retry deletes them. |

An object is released only when one statement finds no row and no upload entry
naming its content, so a `Store` committing meanwhile is seen either before,
through its entry, or after, through its row. No remote call runs inside a
transaction of a writer.

## Reader

`Locate` finds, in the caller's transaction, an attachment of a Session while
its row is live, with its media type, a PDF's page count from the row (no
reader counts a PDF's pages again) and its live object; `Located.Read` then
reads the bytes with no transaction needed, within 30 seconds. Agent
Controller's `ResolveAttachment`, the path to a model request, locates in one
transaction, reads outside it and locates again only after a miss.

`Resolve` does both inside the caller's transaction, for a rendered event (the
API and the event stream, through `internal/eventstream`'s reader, whose list
is one snapshot). At most four such reads run at once in a process; a fifth
waits up to five seconds and then fails with `ErrStoreBusy`, so a store that
stops answering holds at most four database connections for at most 30
seconds each.

| Case | Result |
| --- | --- |
| a live row and its object | found, with the media type, the bytes and a PDF's page count |
| an unknown ID, another Session's attachment, or a row past the lifetime | not found: expired |
| the object is missing and, read again after the miss, the row is gone or past the lifetime | not found: expired; the collection deleted both |
| the object is missing while the row is still live | an error: a live row's bytes are never reported expired |
| any other store or database failure | that error |

## Change together with

`internal/storage/postgresql_schema.go` (`session_attachments` with its media
type and page count constraints, `session_attachment_uploads`,
`session_attachment_objects` and their `attachment_gc` policies), `internal/schemaidentity`, `database/postgresql.json` and
`database/roles.json`; `internal/runtimeapistore/attachments.go`
(`ResolveAttachment` and the collection task) and
`internal/deliverystore/session_delete_cleanup.go` (Session deletion).
