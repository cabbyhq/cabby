# Pusher clients

For setup and SDK examples, see [Migrating from Pusher or Soketi](migrating-from-pusher.md).

With `--pusher_app_id`, `--pusher_app_key` and a secret (`--pusher_secret`, or `--secret`), Cabby
serves Pusher clients (pusher-js, Laravel Echo) at `/app/<app_key>` and the Pusher REST API at
`/apps/<app_id>/...` (or on `--pusher_api_port`). Public channel names:
[Pusher public channels](configuration.md#pusher-public-channels). Presence and the broker:
[Presence and the broker](configuration.md#presence-and-the-broker).

If both the application id and key are set, Cabby requires a secret at startup. With an empty
secret the verifier rejects signatures for private channels, presence, user sign-in and the
REST API (D-066).

## REST API

Sign each request as the [Pusher HTTP API](https://pusher.com/docs/channels/library_auth_reference/rest-api/)
defines. Use the application key as `auth_key`, `1.0` as `auth_version` and an `auth_timestamp` within
600 seconds of the server's clock. The single `auth_signature` covers the method, decoded path and
all other query parameters, including `filter_by_prefix` and `info` (lowercase keys, sorted by key,
unescaped). A `POST` also requires a signed `body_md5`. A failed check or a query that does not parse
returns `401`. Cabby checks for the digest before reading the body.

### Channel queries

- `GET /apps/<app_id>/channels` lists occupied Pusher channels. Use `filter_by_prefix` to select
  names that start with a given string. Without `info`, each channel maps to an empty object,
  as in `{"channels":{"orders":{}}}`.
- `GET /apps/<app_id>/channels/<channel>` always returns `occupied`, including
  `{"occupied":false}` for an unknown channel.
- `GET /apps/<app_id>/channels/<channel>/users` lists the user IDs on a presence channel.

The first two queries accept `info=subscription_count`, `info=user_count` or both separated by
a comma. `occupied` and `subscription_count` reflect Pusher subscriptions on every node with the
[Redis broker](#several-nodes), and on the answering node with any other broker.
Other subscriptions to the same stream are excluded. `user_count` counts distinct users in the
configured broker's presence data. For example, two sockets for one user can give
`{"occupied":true,"subscription_count":2,"user_count":1}`. Because the presence of a disconnected
user expires after `--presence_ttl`, a channel can report `{"occupied":false,"user_count":1}` for
that long. An unfiltered `GET /apps/<app_id>/channels` lists every occupied channel, so prefer
`filter_by_prefix` when there are many.

To query `user_count`, the channel name or the list's `filter_by_prefix` must start with
`presence-`. Otherwise the response is `400`. Reading presence without a broker that supports
it returns `501`.

### Several nodes

With `--broker=redis`, the nodes on one Redis with one key prefix keep their channel counts there,
in every topology (standalone, Sentinel, Redis Cluster). There is nothing else to set. Every node
gives the same answer to a query, and to `info` on an event: the sum over all nodes.

- A subscription is counted as soon as its node has told Redis, usually within milliseconds. A node
  waits up to one second for its own latest changes before it answers.
- Counting a subscription never makes the client wait for Redis. Joining a presence channel does,
  as with any subscription that has presence: the broker stores the member and reads the member
  list for the reply.
- A node that shuts down is no longer counted. One that stops without a shutdown is counted until
  its lease ends, `--presence_ttl` seconds (default 15) after its last contact with Redis, or
  `--redis_broker_timeout` + 3 seconds if that is longer. Another node then removes its counts,
  within about 5 seconds.
- When Redis loses its data or goes back to older data (a restart from a snapshot, a failover),
  every node reports its counts again within seconds. Until then the counts can be too low.
- While Redis is unavailable, `GET .../channels` and `GET .../channels/<channel>` return `500`, and
  `GET .../channels/<channel>/users` returns `400`, as it does for any failed read. An event that was
  published returns without the attributes that could not be read; the others are still there.
- When the client of a query disconnects, Cabby stops reading. A published event is always sent.

Give every node the same Pusher, presence and Redis broker settings, with Pusher enabled on all of
them. A node of an earlier version is not counted, so finish an upgrade before relying on the sums.

Every other broker counts the answering node's subscriptions only.

### Publishing events

- `POST /apps/<app_id>/events` accepts up to 100 target channels. Add `info` to the event body
  to receive the requested attributes for each distinct target, including unoccupied channels.
  For example, `"info":"subscription_count"` can return `{"channels":{"orders":{"subscription_count":0}}}`.
- `POST /apps/<app_id>/batch_events` accepts up to 10 events. If any event requests attributes,
  the response contains a `batch` array in request order. An event with `info` may name at most
  one channel. An event without a target or requested attributes contributes `{}`.

Both endpoints return `{}` when all `info` fields are absent or empty. The same two attributes
are available as for channel queries. Only `presence-` targets include a requested `user_count`.
Cabby checks the entire request before broadcasting. Unknown attributes, empty segments in a
comma-separated list and exceeded event or channel limits return `400`. A request that needs
unsupported presence returns `501`. If a count can't be read after events have already been
broadcast, Cabby logs the error and omits the attribute rather than returning `500`.

### Users

- `POST /apps/<app_id>/users/<user_id>/events` sends `{"name": "...", "data": "..."}` to the
  connections [signed in](#user-authentication) as the user. A missing or empty `name` returns `422`.
- `POST /apps/<app_id>/users/<user_id>/terminate_connections` closes them, on every node. The
  body is not used, but still needs a signed `body_md5`.

Both return `{}`, also when the user has no connection. The path holds the user id percent-encoded
or as it is; a slash in it is part of the id. An id that is not valid UTF-8 returns `400`. A
termination returns `503` when the broker could not keep it: send it again. A `200` does not tell
that every other node [got it](#terminating-a-users-connections).

`sendToUser` of pusher-http-node posts to `/events` with the channel `#server-to-user-<user_id>`
instead, and has the same effect.

Other paths return `404`.

## Private and presence subscriptions

A `private-` or `presence-` subscription carries the application's signature (`auth`) of
`<socket_id>:<channel>`, and for a presence channel `<socket_id>:<channel>:<channel_data>`, with
`channel_data` exactly as the client sends it: the same member written with other spacing, or with
`"10"` for `10`, needs its own signature.

A subscription with a missing or bad signature is answered on the connection with

```json
{"event":"pusher:error","data":{"message":"rejected","code":4009}}
```

The socket stays open and keeps its other subscriptions; the channel is not subscribed. pusher-js
reports this frame as an `error` of the connection (`pusher.connection.bind('error', ...)`), not
as the channel's `pusher:subscription_error`, so Laravel Echo's `.error()` callback does not run
for it. `pusher:subscription_error` comes from the client when the application's authorization
endpoint refuses the subscription (a 403, for example), before anything reaches Cabby, and from
Cabby for a [cache channel](#cache-channels) when they are off, or a per-connection limit.

## Cache channels

A [cache channel](https://pusher.com/docs/channels/using_channels/cache-channels/) gives each new
subscriber the channel's last event. Its name starts with `cache-`, `private-cache-`,
`private-encrypted-cache-` or `presence-cache-`. Turn cache channels on with
`--pusher_cache_channels` (deviation D-252) and a [broker that keeps
history](configuration.md#pusher-cache-channels):

```sh
cabby --broker=memory --history_ttl=1800 --pusher_cache_channels \
  --pusher_app_id=123 --pusher_app_key=demo-key --pusher_secret=demo-secret
```

Right after `pusher:subscription_succeeded`, the subscriber gets one of these:

- the last event published to the channel, with its own name and data, as live subscribers got it;
- `pusher:cache_miss`, without data, when there is no event to send. Load the state from your
  application then.

```js
const channel = pusher.subscribe('cache-orders');
channel.bind('updated', (order) => render(order));
channel.bind('pusher:cache_miss', () => fetchOrders().then(render));
```

- **Authorization:** `private-cache-`, `private-encrypted-cache-` and `presence-cache-` channels
  need the same signature as other [private and presence channels](#private-and-presence-subscriptions).
  `cache-` channels are public, `cache-private-` and `cache-presence-` names included, and follow
  [`--pusher_public_channel_prefix`](configuration.md#pusher-public-channels).
- **Encrypted channels:** Cabby replays the encrypted payload, and the client decrypts it.
- **Presence:** `presence-cache-` channels need a broker with presence (memory, SQLite or Redis),
  like other presence channels.
- **How long an event is kept:** `--history_ttl` seconds (default 300). An older event is a miss.
  The memory broker loses its history when Cabby restarts.
- **What is kept:** the last message of the channel's history. Client events are not kept. If the
  last message is a broadcast without a Pusher event name, as sent to Action Cable clients of the
  same stream, the answer is `pusher:cache_miss`.
- **Excluded sockets:** `socket_id` (Laravel's `toOthers()`) keeps an event from its sender when it
  is published. A later subscription gets it as the last event, the sender's too.
- **Events published while a client subscribes** arrive once and in order. The last event is read
  before the confirmation is sent: later events follow it, and those up to it are not sent again,
  even when they reach the server late. A subscriber that stays connected also gets every event
  after the broker dropped the channel's idle stream, or after its NATS stream was deleted.
- **Broker failures:** if the broker cannot be read, the subscription stands, the client gets
  `pusher:cache_miss` and Cabby logs a warning. No webhook is sent.

Add `cache_miss` to `--pusher_webhook_events` to receive a [webhook](#webhooks) for each miss, and
publish the channel's state in response.

Cabby's cache channels differ from Pusher's in these ways:

- `info=cache` is not supported on the channel queries: `GET /apps/<app_id>/channels/<channel>?info=cache`
  answers `400`.
- Every subscription that finds no last event sends a `cache_miss` webhook. When many clients
  subscribe to an empty channel at once, the application gets one for each of them.
- With `--broker=nats`, a channel name with a dot, such as `cache-orders.42`, does not work:
  JetStream refuses the name. The REST API answers `200`, but Cabby logs an error and the event
  is neither kept nor delivered. Subscribers get `pusher:cache_miss`. Use another separator, such
  as `cache-orders-42`.

Without `--pusher_cache_channels`, the default, a subscription to one of these names is refused,
signed or not (deviation D-204), with

```json
{"event":"pusher:subscription_error","data":"{\"type\":\"UnsupportedChannel\",\"error\":\"cache channels are not supported\",\"status\":400}","channel":"cache-orders"}
```

pusher-js emits it on the channel (`channel.bind('pusher:subscription_error', ...)`, Laravel Echo's
`.error()`); the channel is not subscribed. Events sent over the REST API to a cache channel name are
accepted and reach no one, as no client can subscribe to it.

## Presence user ids

`user_id` in `channel_data` is a string or a JSON number. A number is the user whose id is the
number's text: `10` and `"10"` are one member, whichever sockets join with which, and the member
list, `member_added` and `member_removed` carry `"10"`. The text keeps the number's digits and
sign as written, trailing zeros included: `1.50` is `"1.50"`, another member than `1.5`; `10.0` is
not `10`, and `-0` is not `0`. An exponent is written as `e` followed by its sign (`1E3` and
`1e+3` are both `"1e+3"`). A `user_id` that is missing, `null` or `""`, or of another type
(`true`, an array, an object), fails the subscription, and the client is sent nothing.

## User authentication

A client signs in with `pusher.signin()`. The application's user authentication endpoint returns
`user_data`, a JSON object with a non-empty string `id`, and `auth`, its signature of
`<socket_id>::user::<user_data>` (`authenticateUser` in the server libraries). Cabby verifies the
signature, subscribes the connection to the user's events and answers `pusher:signin_success` with
the same `user_data`. No setting is needed.

```js
const pusher = new Pusher("app-key", { userAuthentication: { endpoint: "/pusher/user-auth" }, /* ... */ });
pusher.signin();
pusher.user.bind("invoice-paid", (data) => { /* ... */ });
```

Events for a user reach every connection signed in as that user, on every node, from the
[REST API](#users). They are not kept in the stream history: a client that is not connected
misses them. Their frames name the channel `#server-to-user-<user_id>`, which pusher-js uses for
`pusher.user`. Only the connections signed in as the user can subscribe to it. Its stream has an
internal name (starting with `_cabby_pusher_user:`), which the REST API refuses as an event target
(`400`). Both prefixes are reserved: no client can subscribe to a stream with such a name over
Action Cable, SSE, Durable Streams or GraphQL.

A sign-in that is malformed or whose signature does not verify gets a `pusher:error` with the
reason, and Cabby closes the connection with code 4009. pusher-js does not reconnect after it.
When the [broker](configuration.md#presence-and-the-broker) cannot tell whether the user's
connections were terminated, Cabby closes the connection with code 1000, and pusher-js connects
and signs in again.

```json
{"event":"pusher:error","data":{"message":"Connection is unauthorized: invalid signature","code":4009}}
```

A connection has one user. Signing in again as the same user is confirmed again; as another user
it is refused in the same way.

Under the [per-connection limits](configuration.md#per-connection-limits), being signed in holds
one subscription. When a connection that holds `--max_subscriptions_per_session` signs in, it gets
`pusher:error` with `Connection is unauthorized: too many subscriptions` and a close with code
4009: pusher-js waits for an answer to its sign-in, so the connection does not stay open without
one. A connection's first sign-in costs no command token, and neither does the subscription to the
user's channel that pusher-js makes after each sign-in. Signing in again costs one; without a token
left it gets `pusher:subscription_error` with status 429 on the user's channel, and the connection
stays open.

### Presence channels of a signed-in client

A signed-in client can subscribe to a presence channel without `channel_data`, with a signature of
`<socket_id>:<channel>` only, as for a private channel (`authorizeChannel(socketId, channel)` in
pusher-http-node). It joins as its user: the `id` of `user_data` is the member's `user_id`, and
`user_info`, if there is one, its `user_info`. When `channel_data` is given, it says who joins and
is part of the signature, signed in or not.

### Terminating a user's connections

A termination is a [remote disconnect](configuration.md#remote-disconnects) of the user. The
user's connections get `pusher:error` and a close with code 4009, so pusher-js does not reconnect
by itself. Connections that are not signed in, or are signed in as another user, are unaffected.

A connection opened before the termination that signs in as the user after it is closed too, for
as long as Cabby keeps remote disconnects. A connection opened later can sign in: to keep the user
out, have the authentication endpoint refuse them before you terminate their connections.

What the answer tells depends on the node:

- **The node asked** closes the user's connections to it and writes the termination to the broker
  before it answers, whether pub/sub works or not. They get no event sent after the answer. When the broker does not keep it,
  the answer is `503`: the connections to this node end all the same, so repeat the request.
- **Other nodes** get the termination over pub/sub, as they get events. That is best
  effort: a `200` does not tell that they got it, and while pub/sub is down the user's connections
  to them stay open. Those not signed in yet cannot sign in, since a node also asks the broker
  whenever a client signs in unless its own record already refuses it with 4009. This needs a broker that the nodes share: Redis, Postgres or NATS.

A termination that reaches a node late ends only the connections opened before it was asked for.
Nodes compare their clocks for this. A connection to another node opened within one second after
the termination, which may have come before it, is closed with code 1000 instead: pusher-js
connects again, and can then sign in.

## Client events

A `client-*` event on a `private-` or `presence-` channel the socket is subscribed to reaches the
channel's other subscribers, never the sender. Client events are always on for these channels.
A client event on a public channel, or on a channel the socket is not subscribed to, is dropped,
and the sender gets no reply.

## Socket ids

The server chooses every socket id, in Pusher's format (`<digits>.<digits>`), and
`pusher:connection_established` carries it. `--request_id_as_session_id` does not apply to Pusher
connections. The WebSocket establishment and completion logs show the socket id as `sid`
and a [valid request id](configuration.md#session-ids) as `request_id`.

## Leaving a presence channel

A socket that unsubscribes leaves at once: when it was the user's last socket on the channel, the
other subscribers get `member_removed`. A socket that disconnects stays a member until its
presence expires: the disconnect is its last touch, so the others get `member_removed` about
`--presence_ttl` seconds (default 15) after it.

## Webhooks

Set `--pusher_webhook_url=https://example.org/hooks/pusher` to receive events from Cabby. An empty
URL disables delivery. With the Redis broker, channel and member events cover
[all nodes](#webhooks-from-several-nodes). With any other broker, each node reports its own
subscriptions.

By default Cabby sends four events. Each event includes `name` and `channel`.

- `channel_occupied` reports the first Pusher subscription to a channel.
- `channel_vacated` reports the last Pusher unsubscribe or disconnect.
- `member_added` includes `user_id` when a user's first socket joins a presence channel.
- `member_removed` includes `user_id` when that user's last socket leaves or its presence
  [expires](#leaving-a-presence-channel).

To choose events, set `--pusher_webhook_events` to a comma-separated list. Include
`client_event` explicitly to forward accepted client events. For example,
`--pusher_webhook_events=member_added,member_removed,client_event` selects three events.
Include `cache_miss` to learn when a subscriber of a [cache channel](#cache-channels) found no
last event; it has only `name` and `channel`, and each such subscription sends one.
A client event includes `event`, `socket_id` and `data`. Only presence channels include
`user_id`. String data passes through unchanged. Other values become JSON text, with an
empty string for null or missing data.

### Webhooks from several nodes

With `--broker=redis`, one node sends each event, whichever nodes the clients are on:

- `channel_occupied` for the first subscription on any node, and `channel_vacated` once no node has
  one. When the last node with subscribers stops without a shutdown, another node sends
  `channel_vacated` after [its lease](#several-nodes).
- `member_added` when a user's first socket joins on any node, and `member_removed` when the user's
  last socket on any node leaves or expires.
- `client_event` from the node the client is connected to.
- `cache_miss` from the node the subscribing client is connected to (one per subscription that finds
  no last event).

Set the same webhook options on every node, since any of them can be the one that sends an event. A
node without Pusher on the same Redis keys, or one embedded with the Rust library, which has no Pusher
endpoint, can expire a user's presence for the others, and then no `member_removed` is sent.

Nodes send their batches independently, so use the state from a query when the order of events
matters. A channel's `channel_vacated` can arrive before the `member_removed` of its users, whose
presence expires later.

Every change is reported, also when a channel or a user comes and goes several times in a moment,
unless Redis loses its data (see below). Changes wait in memory while Redis does not answer. Only when
more than 16,384 come at once, or more than 100,000 are waiting, a node sends just the latest state of
a channel. The `channel_occupied` and `channel_vacated` events this leaves out count in
`pusher_webhook_dropped_total`, as an estimate.

The first nodes on an empty Redis, and all nodes after Redis lost its data, first wait for each other:
`channel_occupied` and `channel_vacated` are kept back for `--redis_broker_timeout` + 1 second plus the
time between two contacts (a fifth of the lease, at most 5 seconds). That is 9 seconds by default. The
counts are not held back, and member events do not wait. After the wait:

- Channels that stayed occupied are not reported again. Those that were left meanwhile get their
  `channel_vacated`.
- A node that comes back only after that time counts as new: a channel that no other node had gets
  another `channel_occupied`. When clients on the other nodes were on it too and left before that,
  its `channel_vacated` was sent already.
- The same goes for a node that was cut off from Redis for longer than its lease while others were
  not: they send `channel_vacated` for the channels only it had, and it sends `channel_occupied` when
  it is back.
- If a node stops before it has reported its counts again, the channels only it had get no
  `channel_vacated`.
- `member_added` can repeat for users who are still present.

The counts are right again after any complete loss of data, however many there are, once every node
has reported its own. The events that are still kept back are not as safe. If Redis loses its data
before it has handed out all of them, also during the first wait on an empty Redis:

- The rest is dropped, without a count in `pusher_webhook_dropped_total`. A channel can then get a
  `channel_vacated` without a `channel_occupied` before it, or two of the same in a row.
- A change that Redis had not confirmed to its node yet is sent again, maybe in another order with
  those of other nodes. Its event can repeat. Other events that were handed out before a complete
  loss do not.

If Redis instead rolls back to an older snapshot (for example after an RDB/AOF restore or an
asynchronous-replication failover to a stale replica):

- Another node that contacts Redis before the node that had already drained kept-back events can
  receive and emit those restored events again, so previously handed-out occupancy webhooks can
  repeat.
- If Redis returns to a former epoch that a live node had already left, that node registers under a
  new generation and its counts can temporarily include both generations until the stale generation's
  lease expires and is swept, after which the counts are right again.

When your application needs the state after such a loss or rollback, query the channels.

An event is not sent again when its node stops before delivering it.

#### Channels shared with other clients

Presence belongs to the stream, whatever protocol a client speaks. When a user is on the same
`presence-*` stream with a Pusher socket and with another client (an Action Cable session, for
example), under the same user ID, they are one member:

- If the other client joined first, the Pusher socket's join sends no `member_added`, and so there is
  no `member_removed` for that user either.
- If the Pusher socket joined first, `member_removed` comes when the last of both has left, not with
  the last Pusher socket.

`subscription_count` and `channel_occupied` only follow Pusher subscriptions, while `user_count` and
`/users` include every member. To keep them apart, use different stream names or user IDs.

### Verifying a request

Cabby sends a JSON `POST` with `Content-Type: application/json`, `User-Agent: Cabby`,
`X-Pusher-Key` and `X-Pusher-Signature`. Check the key against your application key.
Before parsing JSON, compute HMAC-SHA256 over the exact request body bytes with the Pusher
secret. Compare its lowercase hexadecimal encoding with the signature using a constant-time
comparison. Reformatting JSON changes the signed bytes.

A batch looks like this. The timestamp is in milliseconds since the Unix epoch.

```json
{"time_ms":1734400000000,"events":[{"name":"channel_occupied","channel":"orders"},{"name":"member_added","channel":"presence-room","user_id":"42"}]}
```

### Delivery and retries

The worker waits up to 50 ms by default and sends up to 100 events or 256 KiB per request.
A 2xx response acknowledges the batch. Network errors, timeouts, HTTP 429 and 5xx responses
cause up to three retries by default, with randomized exponential delays capped at 30 seconds.
Each retry uses the same signed body. Handle duplicates as for at-least-once delivery, since
a response can be lost after processing. Cabby never follows redirects.

The queue is in memory. New events are dropped when it fills, and events too large to fit
a batch are skipped. On shutdown Cabby waits up to one second (within the remaining shutdown
deadline) to flush queued batches; unsent events can be lost after that or after retries run out.
Without the Redis broker, membership tracking for `member_added` and `member_removed` also lives in
memory, so presence carried across a restart in an external broker does not emit
`member_removed`. With any broker, sharing a `presence-*` stream name with other clients
[changes the member events](#channels-shared-with-other-clients).
The [webhook counters](metrics.md#pusher-webhooks) track successful batches
(`pusher_webhook_sent_total`), failed batches (`pusher_webhook_failed_total`) and dropped
events (`pusher_webhook_dropped_total`).

Private, loopback and link-local IP addresses are blocked by default. If any address for the
destination is blocked, Cabby skips the request. Set `--pusher_webhook_allow_private_ips` for
local development. See [Pusher webhook settings](configuration.md#pusher-webhooks) for all limits.
