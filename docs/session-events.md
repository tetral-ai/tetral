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
request started, and the message was stored, before the stream opened. No other
event from before the opening is sent; the list holds it. Live text previews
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
`user.message` arrives first with `processed_at: null`. When the agent has
processed the message, the same `id` arrives again with `processed_at` set.
The list shows only the latest state of each event.

## Images and documents

Engine stores an image or a document for a limited time, the attachment
lifetime. The deployment sets it (the Helm value `imageStore.lifetimeSeconds`),
and the default is one hour (3600 seconds), counted from when the attachment
was stored.

- Within the lifetime, the list and the stream return the original block, with
  its bytes as a `base64` source (or a `text` source for a plain-text
  document).
- After the lifetime, the message is still in the list, and each such block is
  replaced by the text block `[image expired]` or `[document expired]`.
- If the store cannot be read for a while, for example because it is
  unreachable, the result is a read failure, not an expiry. The list request
  fails, and the stream closes before it reaches that event. Once the store is
  readable again, a block within its lifetime comes back with its bytes.

A product that promises to show an attachment for longer than the lifetime must
save the attachment's content itself within the lifetime. Saving the event ID
is not enough: after the lifetime, Engine returns only the expiry note for that
ID.

## Example: a message with an image, then a reload

1. The client opens the stream and sends a `user.message` with a text block and
   a PNG block (`POST /v1/sessions/{session_id}/events`). The answer holds the
   admitted event with its `id`.
2. The stream sends that `user.message` with the image and `processed_at:
   null`. The client shows it.
3. The agent processes the message, and the stream sends the same `id` again
   with `processed_at` set. The client replaces its copy. Then the agent's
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
