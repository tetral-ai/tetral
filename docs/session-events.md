# Reading a Session's events

This guide is for a client that shows a Session's conversation and must survive
a page reload or a dropped connection. Two operations serve the events:

- `GET /v1/sessions/{session_id}/events` lists the Session's stored events, in
  pages (`limit`, `page`, and `next_page` in each answer).
- `GET /v1/sessions/{session_id}/events/stream` sends events as Server-Sent
  Events while the connection is open.

## What each one returns

The list is the history: it returns the Session's stored events, and a client
that reloads or reconnects reads the history from the list.

The stream starts when the connection opens. It sends each event that is
stored after that moment, and an earlier event again when its stored state
changes after it. A model request's finished `agent.message` is sent when the
request ends, together with the request's end: a request that ends after the
stream opened has its `agent.message` sent on that stream, even when the
request started, and the message was stored, before the stream opened. Apart
from an earlier event whose stored state changes and such an `agent.message`,
no event from before the opening is sent; the list holds it. Live text previews
(`event_deltas[]=agent.message`, delivered as `event_start` and `event_delta`)
are sent only for model requests that start after the stream opened, so a
request that was already running shows no preview on that stream, only its
finished `agent.message`. A preview is not stored and is never sent again. The
finished `agent.message` arrives as an ordinary event, and the list holds it.

To miss nothing, open the stream before you read the list.

## The same event can arrive more than once

An event can arrive on the stream again when its stored state changes, and it
can arrive on both the stream and the list. It is the same event every time.
Keep one copy per event `id` and replace it with the newer one. For example, a
`user.message` that Engine has not finished handling holds
`processed_at: null`; when Engine has finished handling it, the same `id`
arrives again with `processed_at` set. The first copy a client reads can
already hold `processed_at`, when Engine finished the message before the client
read it. The list shows only the latest state of each event.

A `user.message` sent while the agent works is read during that work. It does
not cut the reply the agent is writing: the agent reads it with its next model
request, after the results of the commands that run, and that is when the
message gets its `processed_at`. The Session shows one
`session.status_running` and one `session.status_idle` for all of it. A message
that arrives just as the agent stops starts the next run instead. It also ends a
wait of the agent for a sub-agent or for a running script, and the sub-agent
and the script go on.

A message sent just before the agent stops to ask for something
(`session.status_idle` with `requires_action`) keeps `processed_at: null`
until every call it waits for is answered, and is then read after their
results. While the agent waits, a new `user.message` is refused with 409 and
nothing of the request is stored: answer the calls or send `user.interrupt`
first.

`processed_at` means that Engine has finished handling the event. It does not
mean that the agent read the message. Engine also finishes a message the agent
never takes up, in two cases: an interrupt cancels a message sent before it
that the agent had not yet read, also while the agent worked, and Engine gives
up a message whose deliveries to the agent run out. Such a message holds
`processed_at` and is not part of the agent's history.

A `user.message` or `user.custom_tool_result` too large to reach its thread
is refused when it is sent: the API answers 400 `invalid_request_error` and
stores nothing of the request. Its content, encoded as JSON with each
character JSON escapes counted at its escaped length, must stay under
4,194,304 bytes with room for Engine's own fields.

A `user.message` that Engine could not deliver to its thread at all arrives
again with `delivery_status: "undelivered"` beside `processed_at`. Engine keeps
the message, never adds it to the agent's history, and delivers the messages
before and after it in their order. No other event carries the field, and a
message that an interrupt cancelled or whose deliveries ran out does not.

## Images and documents

Engine stores an image or a document for a limited time, the attachment
lifetime. The API's setting `TETRAL_API_ATTACHMENT_LIFETIME_SECONDS` sets it
(`tetral-server start` keeps the default), and the default is one hour (3600
seconds), counted from when the attachment was stored.

- Within the lifetime, the list and the stream return the original block, with
  its bytes as a `base64` source (or a `text` source for a plain-text
  document).
- After the lifetime, the message is still in the list, and each such block is
  replaced by the text block `[image expired]` or `[document expired]`.
- If the store cannot be read for a while, for example because it is
  unreachable, the result is a read failure, not an expiry. A list page answers
  `200` with the events before the unreadable one and a `next_page` cursor that
  names it; the request that starts at the unreadable event fails with `500`,
  and the stream closes before it reaches that event. Once the store is
  readable again, a block within its lifetime comes back with its bytes.

A client tells the two apart by the answer: an expiry is a `200` answer whose
block holds the expiry note, and the note stays; a read failure is a failed
request, and no note is served for it. After a failed request, the client keeps
the events it has and asks the same request again later, from the same
`next_page` cursor; a closed stream is opened again, and the client reads the
list as it does after a reload. Each event read again is the same `id`, and
the client keeps one copy of it.

A product that promises to show an attachment for longer than the lifetime must
save the attachment's content itself within the lifetime. Saving the event ID
is not enough: after the lifetime, Engine returns only the expiry note for that
ID.

## Example: a message with an image, then a reload

1. The client opens the stream and sends a `user.message` with a text block and
   a PNG block (`POST /v1/sessions/{session_id}/events`). The answer holds the
   admitted event with its `id`.
2. The stream sends that `user.message` with the image. The client shows it.
   Its `processed_at` is `null` if Engine has not finished handling it yet.
3. If that copy holds `processed_at: null`, the stream sends the same `id`
   again with `processed_at` set once Engine has finished handling the
   message, and
   the client replaces its copy. Then the agent's
   events arrive.
4. The user reloads the page. The client opens a new stream and reads the list
   from its first page. Live previews from before the reload are gone. An
   `agent.message` whose request ended before the reload is in the list; if the
   request was still running at the reload, the new stream sends its
   `agent.message` when the request ends, with no preview of it.
5. Within the lifetime, the listed `user.message` holds the PNG. Two hours
   later, with the default lifetime, it holds the text block `[image expired]`
   in its place. If the product must still show the picture, it must have saved
   the picture during the first hour.
