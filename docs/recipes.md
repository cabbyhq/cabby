# Recipes

Two patterns for pages that use history: what to do when a catch-up fails, and how to tell a
message the page already shows. The examples use [`@cabby/web`](https://github.com/cabbyhq/cabby-web)
and [`cabby-rails`](https://github.com/cabbyhq/cabby-rails); the wire messages are the ones the
server sends to any client that speaks the extended Action Cable protocol. Both need a broker
(`--broker=memory`, `--presets=broker`, or the SQLite, Redis, NATS or PostgreSQL broker).

## Recipe 1: reload after a failed history catch-up

After a reconnect, `@cabby/web` asks the server for the messages the page missed. When the server
cannot send them, the subscription emits `history` with `{ ok: false }`, and the page has to load
its state again: the missed messages are not coming.

### When it happens

The client asks for a stream from the last position it saw: the stream, its epoch and the offset
of the last message (and optionally `since` in Unix seconds). On a non-restored reconnect, the
same `history` object travels inside the `subscribe` command instead of a separate `history`
command:

```json
{"command":"history","identifier":"{\"channel\":\"ChatChannel\",\"room\":1}","history":{"since":1734249600,"streams":{"chat_1":{"epoch":"glju","offset":42}}}}
```

The server answers with the messages after that offset, each one with its place in the stream, and
then confirms:

```json
{"identifier":"{\"channel\":\"ChatChannel\",\"room\":1}","message":{"id":43,"text":"hi"},"stream_id":"chat_1","epoch":"glju","offset":43}
{"type":"confirm_history","identifier":"{\"channel\":\"ChatChannel\",\"room\":1}"}
```

or refuses:

```json
{"type":"reject_history","identifier":"{\"channel\":\"ChatChannel\",\"room\":1}"}
```

The server refuses when:

- **the epoch is unknown**: the stream got a new epoch since the page saw it. That happens when
  the server restarted on the memory broker, after an unclean shutdown of the
  [SQLite broker](zero-redis.md#running-it), or when a Redis broker lost its state;
- **the offset is no longer kept**: the page was offline longer than `--history_ttl` (300 seconds
  by default), or more than `--history_limit` messages (100 by default) arrived meanwhile;
- **the broker failed** to read the history.

`@cabby/web` also reports `{ ok: false }` when the server does not answer within `historyTimeout`
(5 seconds by default). Every refusal counts in `rejected_history_requests_total`
([`metrics.md`](metrics.md)), so a restart that makes many clients reload at once shows there.

For a subscription made with `since` (a page rendered on the server), the first request is
reported as `{ ok: false, initial: true }`. `initial` is absent after a reconnect.

Here `chat_1` is the stream the channel streams from (`stream_from "chat_#{params[:room]}"`).

### The recipe

On `{ ok: false }`, fetch the state from your app and replace what the page shows with it. A
fetch cannot loop, so it is safe on `initial` too:

```js
import { createClient } from "@cabby/web";

const cabby = createClient("wss://ws.example.com/cable");
const chat = cabby.channel("ChatChannel", { room: 1 });

let reloading = false;
async function reload() {
  if (reloading) return;
  reloading = true;
  try {
    const response = await fetch("/rooms/1/messages.json", { credentials: "same-origin" });
    if (response.ok) renderAll(await response.json()); // replace, do not append
  } finally {
    reloading = false;
  }
}

chat.on("history", ({ ok }) => {
  if (!ok) reload();
});
```

With Turbo Streams, each `turbo_stream_from` element reports the same event on the document as
`cabby:history`, with the subscription's event as `detail`. Replace the part of the page that the
stream keeps up to date:

```js
document.addEventListener("cabby:history", async ({ detail }) => {
  if (detail.ok) return;
  const html = await (await fetch(location.href)).text();
  const fresh = new DOMParser().parseFromString(html, "text/html");
  document.querySelector("#messages").replaceWith(fresh.querySelector("#messages"));
});
```

If you would rather reload the whole page, do it only after a reconnect. A failed first request
(`initial: true`) tends to fail again after a reload, on a server without a broker for example,
and a reload would repeat:

```js
document.addEventListener("cabby:history", ({ detail }) => {
  if (!detail.ok && !detail.initial) location.reload();
});
```

### Details

- **Nothing else to reset.** The client takes the stream's new epoch from the next message it
  receives, so the following reconnect asks from the new position.
- **Messages keep arriving while the fetch runs.** Live messages are delivered as they come.
  Give each message an id, as in [recipe 2](#recipe-2-message-ids-with-to_others), and skip one
  the fetched state already contains.
- **Many clients at once.** After a server restart on a broker that lost its state, every page
  reloads together. Wait a random time before the fetch to spread them:
  `await new Promise((r) => setTimeout(r, Math.random() * 2000))`.
- **What `since` cannot promise** and the other limits of the catch-up are in the
  [`@cabby/web` README](https://github.com/cabbyhq/cabby-web#server-rendered-pages-since).
- Clients that do not use history (`@rails/actioncable`, Pusher clients) get no such answer: load
  the state again after a reconnect yourself.

## Recipe 2: message IDs with `to_others`

A page that sends a message usually shows it at once, from the response to its own request. The
broadcast that follows should reach everyone else, not the sender, who would otherwise show the
message twice. `to_others: true` does that, and message ids cover what it does not.

### Why an id is still needed

The exclusion applies when the broadcast is delivered. The server still stores the message in the
stream's history, so a client that reconnects and asks for what it missed gets that message back,
the one it sent included. This is how it looks on the wire: the sender is excluded, a second
client receives the broadcast, and the sender's history request returns it.

```text
broadcast  {"stream":"chat_1","data":"{\"id\":\"msg-1\",\"text\":\"hi\"}","meta":{"exclude_socket":"<sender's session id>"}}
sender:    (nothing)
others:    {"message":{"id":"msg-1","text":"hi"},"stream_id":"chat_1","epoch":"…","offset":2,…}
sender, after a reconnect and a history request from offset 1:
           {"message":{"id":"msg-1","text":"hi"},"stream_id":"chat_1","epoch":"…","offset":2,…}
           {"type":"confirm_history",…}
```

So the page needs to recognize a message it already shows. The offset does not do it: the sender
never received that offset live, and offsets restart with a new epoch. Put an id of your own in
the message: the database id, or a UUID the client makes and sends with the request.

### On the server (Rails)

`to_others: true` skips the browser whose session id came with the request, in the
`X-Socket-ID` header; `cabby-rails` reads it for every request. Put the id in the payload:

```ruby
class MessagesController < ApplicationController
  def create
    message = @room.messages.create!(message_params.merge(user: current_user))
    payload = { id: message.id, text: message.text, user: current_user.name }

    ActionCable.server.broadcast("chat_#{@room.id}", payload, to_others: true)
    render json: payload, status: :created
  end

  private

  def message_params = params.expect(message: %i[text])
end
```

`ChatChannel.broadcast_to(room, payload, to_others: true)` and
`Cabby.broadcast(stream, payload, exclude_socket: id)` take the same options. Code that runs
outside the request, such as a job, has no session id: pass it, and skip with `exclude_socket:`.

```ruby
NotifyRoomJob.perform_later(room, message.id, message.text, socket_id: Cabby::Rails.current_sid)
# in the job
ActionCable.server.broadcast("chat_#{room.id}", { id: id, text: text }, exclude_socket: socket_id)
```

Any other backend sends the same thing to the HTTP broadcast endpoint, with the broadcast key
(derived from `--secret`, or `--broadcast_key`) as a bearer token. `data` is a JSON string, and
`meta.exclude_socket` is the session id:

```sh
curl -X POST http://myapp-cabby:8090/_broadcast \
  -H "Authorization: Bearer $CABBY_BROADCAST_KEY" -H 'Content-Type: application/json' \
  -d '{"stream":"chat_1","data":"{\"id\":\"msg-1\",\"text\":\"hi\"}","meta":{"exclude_socket":"<session id>"}}'
```

It answers `201`. Keep this port off the public network
([`zero-redis.md`](zero-redis.md#running-it)).

### In the page

Send the bare session id (`cabby.sessionId`, without any `--<restore-token>` suffix from a
resumable welcome) with your own requests, and show each message once:

```js
const shown = new Set();

function show(message) {
  if (shown.has(message.id)) return;
  shown.add(message.id);
  if (shown.size > 1000) shown.delete(shown.values().next().value); // oldest first
  render(message);
}

chat.on("message", show);

async function send(text) {
  const headers = {
    "Content-Type": "application/json",
    "X-CSRF-Token": document.querySelector('meta[name="csrf-token"]').content,
  };
  if (cabby.sessionId) headers["X-Socket-ID"] = cabby.sessionId;

  const response = await fetch("/rooms/1/messages", { method: "POST", headers, body: JSON.stringify({ message: { text } }) });
  show(await response.json());
}
```

With `@cabby/web/turbo`, Turbo's own requests to your origin carry `X-Socket-ID` already
(`startTurboStreams(cabby)`), so a controller that broadcasts a Turbo Stream with `to_others: true`
needs nothing more. For a replayed `append` or `prepend`, Turbo removes any existing element with
the same DOM id (Rails' `dom_id` partials have one) and inserts the new element at the end or
start — which avoids duplicates but can change the order if later messages already arrived. Use
`replace` or `update` when position matters, or skip elements whose id is already in the DOM
before rendering.

### Laravel and Pusher clients

`broadcast(new MessageSent($message))->toOthers()` does the same: Echo sends the socket id with
your requests, Laravel passes it to the Pusher REST API as `socket_id`, and Cabby skips that
connection. Ordinary Pusher channels have no stream history, so there is no replay to deduplicate;
with opt-in [cache channels](pusher.md#cache-channels) (`--pusher_cache_channels`), a later
subscription — including the excluded sender reconnecting — still receives the channel's last
event, so an id in the payload still helps a page that shows the message from its own response and
also from a reconnect or cached replay.
