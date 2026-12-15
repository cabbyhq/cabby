# Pusher clients

With `--pusher_app_id`, `--pusher_app_key` and a secret (`--pusher_secret`, or `--secret`), Cabby
serves Pusher clients (pusher-js, Laravel Echo) at `/app/<app_key>` and the Pusher REST API at
`/apps/<app_id>/...` (or on `--pusher_api_port`). Public channel names:
[Pusher public channels](configuration.md#pusher-public-channels). Presence and the broker:
[Presence and the broker](configuration.md#presence-and-the-broker).

If both the application id and key are set, Cabby requires a secret at startup. With an empty
secret the verifier rejects signatures for private channels, presence, user sign-in and the
REST API (D-066).

## REST API

The REST API serves three endpoints: `POST /apps/<app_id>/events`,
`POST /apps/<app_id>/batch_events` (at most 10 events) and
`GET /apps/<app_id>/channels/<channel>/users` (presence channels; `501` without a broker that keeps
presence). Any other path is `404`. A request is signed as the
[Pusher HTTP API](https://pusher.com/docs/channels/library_auth_reference/rest-api/) defines and
the official server libraries do: `auth_key` is the application key, `auth_version` is `1.0`,
`auth_timestamp` is within 600 seconds of the server's clock, every query parameter is signed
(keys lowercased, sorted, unescaped) by the one `auth_signature`, and a `POST` carries `body_md5`;
a request that fails a check, or whose query does not parse, is `401`, and a `POST` without
`body_md5` is refused before its body is read. An event names at most 100 channels; more is `400`
and nothing is broadcast. `info` in an events body is accepted and ignored: the answer is always
`{}`. `GET /apps/<app_id>/channels`, `GET /apps/<app_id>/channels/<channel>` and
`POST /apps/<app_id>/users/<user_id>/terminate_connections` are not served.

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
Cabby for a [cache channel](#cache-channels) or a per-connection limit.

## Cache channels

Cabby does not keep the last event of a channel, so it has no
[cache channels](https://pusher.com/docs/channels/using_channels/cache-channels/). A subscription
to a name starting with `cache-`, `private-cache-`, `private-encrypted-cache-` or `presence-cache-`
is refused, signed or not, with

```json
{"event":"pusher:subscription_error","data":"{\"type\":\"UnsupportedChannel\",\"error\":\"cache channels are not supported\",\"status\":400}","channel":"cache-orders"}
```

pusher-js emits it on the channel (`channel.bind('pusher:subscription_error', ...)`, Laravel Echo's
`.error()`); the channel is not subscribed. Use other names for these channels. Events sent over
the REST API to a cache channel name are accepted and reach no one, as no client can subscribe to
it.

## Presence user ids

`user_id` in `channel_data` is a string or a JSON number. A number is the user whose id is the
number's text: `10` and `"10"` are one member, whichever sockets join with which, and the member
list, `member_added` and `member_removed` carry `"10"`. The text keeps the number's digits and
sign as written, trailing zeros included: `1.50` is `"1.50"`, another member than `1.5`; `10.0` is
not `10`, and `-0` is not `0`. An exponent is written as `e` followed by its sign (`1E3` and
`1e+3` are both `"1e+3"`). A `user_id` that is missing, `null` or `""`, or of another type
(`true`, an array, an object), fails the subscription, and the client is sent nothing.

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
