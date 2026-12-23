# Configuring Cabby

Cabby takes the AnyCable server's settings, under its own names. Every setting can come from a
command-line flag, an environment variable or a TOML configuration file. What each setting means
is described in the [AnyCable server documentation](https://docs.anycable.io/anycable-go/configuration)
and at [docs.cabbyhq.com](https://docs.cabbyhq.com/configuration); `cabby --help` lists the flags.

See [Stability at 1.0.0](stability.md) for the configuration and protocol compatibility commitments.

## Precedence

From lowest to highest:

1. built-in defaults;
2. the configuration file;
3. environment variables;
4. command-line flags.

Presets (`--presets`, or detected on Fly.io and Heroku) fill in settings that are still at their
defaults after that.
`--print-config` prints the configuration before presets apply, so it does not show what
they change (as in AnyCable).

**Fly.io.** With `FLY_APP_NAME`, `FLY_ALLOC_ID` and `FLY_REGION` set, the `fly` preset is
detected: it listens on `0.0.0.0`, takes HTTP broadcasts on the server port, and turns on
embedded NATS to cluster the Machines. Embedded NATS runs a `nats-server` executable, which the
Docker image does not include. Without one, the detected preset leaves embedded NATS (and NATS
pub/sub and broadcasts) off, logs a warning and starts: each Machine then runs alone. Install
`nats-server` or set `CABBY_NATS_SERVER_BIN` to form the cluster, set `--pubsub=none` to run
alone without the warning, or `--presets=none` to turn the preset off. `--presets=fly` or
`--embed_nats` without `nats-server` stops the server (deviation D-139).

With `--secret`, the Fly preset derives separate credentials for embedded NATS clients and
cluster routes. Explicit credentials take precedence. Use the same secret on each Machine.
See [embedded NATS peer credentials](enats.md#peer-credentials).

## Checking a configuration

`cabby doctor [flags]` reads the configuration as the server does, checks each service it uses
(RPC, Redis, PostgreSQL, NATS, the SQLite path) and prints the startup warnings, without starting
the server. `doctor` comes before the flags. It exits with 1 if a check fails. See
[`doctor.md`](doctor.md).

## Configuration file

`--config-path <file>` names the file. Without it, Cabby loads the first of these that exists:

1. `./cabby.toml`
2. `/etc/cabby/cabby.toml`
3. `./anycable.toml`
4. `/etc/anycable/anycable.toml`

A Cabby-named file always wins over an AnyCable-named one, wherever each is. Only one file is
loaded; the others are ignored, and with `--debug` Cabby logs each one:
`DBG configuration file ignored path=./anycable.toml used=/etc/cabby/cabby.toml context=config`.
`--ignore-config-path` skips the search. The format and keys are the same for every name;
`cabby --print-config` prints the current configuration in that format, under a header that
points to [docs.cabbyhq.com/configuration](https://docs.cabbyhq.com/configuration) (D-135).
It holds the secrets as they are set (`--secret` and the other keys, passwords in URLs), so that
it loads back: keep the printed file as private as the settings, and leave it out of logs and
issue reports, or remove the secrets first.

Cabby reserves the top-level TOML key `apps` for future multi-app configuration. A file
containing `[apps]`, `[[apps]]`, `[apps.x]` or an assignment such as `apps = {}` fails to load
with or without `--strict-config`. The existing `[app]` section remains available.

The printed file loads back to the same settings. String values are TOML basic strings: `"` and
`\` are escaped, and so are control characters (`\n`, `\t`, `\u0007`) and other characters
that Go does not print as they are (` `). A metrics tag key that is not a bare TOML key is
quoted, so `tags."a.b"` stays one key. A value with nothing to escape prints exactly as AnyCable
prints it (D-102). Some settings print commented out, or as an example, until another setting is
set: for example `cluster_name` without `cluster_addr`, and the `statsd.*` settings without
`statsd.host`.

## Environment variables

Unless marked Cabby-only, each flag `--<name>` reads `CABBY_<NAME>`, then `ANYCABLE_<NAME>`
(the name upper-cased, `-` becoming `_`). `--port` also reads `PORT`, and `--redis_url` also reads `REDIS_URL`, after both
prefixed names. The first variable that is set wins, and a flag on the command line beats all of
them. An empty value counts as set and hides the names after it: `CABBY_SECRET=` means an empty
secret whatever `ANYCABLE_SECRET` says, an empty number keeps the default, and an empty boolean
means `false`.

| Flag | Variables, in order |
|---|---|
| `--secret` | `CABBY_SECRET`, `ANYCABLE_SECRET` |
| `--port` | `CABBY_PORT`, `ANYCABLE_PORT`, `PORT` |
| `--redis_url` | `CABBY_REDIS_URL`, `ANYCABLE_REDIS_URL`, `REDIS_URL` |
| `--strict-config` | `CABBY_STRICT_CONFIG`, `ANYCABLE_STRICT_CONFIG` |
| `--sqlite_path` | `CABBY_SQLITE_PATH` only |
| `--redis_broker_key_prefix`, `--redis_broker_timeout` | `CABBY_REDIS_BROKER_KEY_PREFIX`, `CABBY_REDIS_BROKER_TIMEOUT` only |
| `--redis_pubsub_channel_prefix` | `CABBY_REDIS_PUBSUB_CHANNEL_PREFIX` only |
| `--redis_sentinel_tls` | `CABBY_REDIS_SENTINEL_TLS` only |
| `--api_host` | `CABBY_API_HOST` only |
| `--ws_max_pending_size` | `CABBY_WS_MAX_PENDING_SIZE`, `ANYCABLE_WS_MAX_PENDING_SIZE` |
| `--http_broadcast_host` | `CABBY_HTTP_BROADCAST_HOST` only |
| `--metrics_namespace` | `CABBY_METRICS_NAMESPACE` only |
| `--rpc_dynamic_concurrency` | `CABBY_RPC_DYNAMIC_CONCURRENCY` only |
| `--rpc_min_concurrency` | `CABBY_RPC_MIN_CONCURRENCY` only |
| `--rpc_max_concurrency` | `CABBY_RPC_MAX_CONCURRENCY` only |
| `--request_id_as_session_id` | `CABBY_REQUEST_ID_AS_SESSION_ID` only |
| `--idle_timeout` | `CABBY_IDLE_TIMEOUT` only |
| `--stream_stall_timeout` | `CABBY_STREAM_STALL_TIMEOUT` only |
| `--max_subscriptions_per_session`, `--client_command_*`, `--whisper_rate`, `--whisper_burst` | `CABBY_MAX_SUBSCRIPTIONS_PER_SESSION`, `CABBY_CLIENT_COMMAND_*`, `CABBY_WHISPER_RATE`, `CABBY_WHISPER_BURST` only |
| `--pusher_public_channel_prefix` | `CABBY_PUSHER_PUBLIC_CHANNEL_PREFIX` only |
| `--pusher_cache_channels` | `CABBY_PUSHER_CACHE_CHANNELS` only |
| `--postgres_url`, `--postgres_*` | `CABBY_POSTGRES_URL`, `CABBY_POSTGRES_*` only |

Two settings aren't flags and follow the same order: `CABBY_FILTER_LOGS` / `ANYCABLE_FILTER_LOGS`
(set to `false` to log sensitive values unmasked) and `CABBY_FLY_RPC_APP_NAME` /
`ANYCABLE_FLY_RPC_APP_NAME` (the Fly.io preset's RPC application).
With filtering on, the default, log lines mask sensitive values: the user info and query values of
URLs, and the token of a `cabby-token.<jwt>` or `anycable-token.<jwt>` subprotocol in the debug
line `no subprotocol negotiated`, which keeps the first and last two characters
(`client="actioncable-v1-json, cabby-token.ey***Iz"`).

### Cabby-only settings

Settings the AnyCable server doesn't have read only their `CABBY_*` name. Today those are
`--sqlite_path` (`CABBY_SQLITE_PATH`, the SQLite broker, deviation D-065): `ANYCABLE_SQLITE_PATH`
does nothing. The same goes for the Redis broker's `--redis_broker_key_prefix` and
`--redis_broker_timeout` (`CABBY_REDIS_BROKER_KEY_PREFIX`, `CABBY_REDIS_BROKER_TIMEOUT`,
`[redis_broker]`, deviation D-069; see [`redis-broker.md`](redis-broker.md)), and for Redis
pub/sub's `--redis_pubsub_channel_prefix` (`CABBY_REDIS_PUBSUB_CHANNEL_PREFIX`, `channel_prefix`
in `[redis_pubsub]`; see
[Two applications on one Redis](redis-broker.md#two-applications-on-one-redis)), and for
`--redis_sentinel_tls` (`CABBY_REDIS_SENTINEL_TLS`, `sentinel_tls` in `[redis]`, deviation D-115;
see [Sentinel and TLS](redis-broker.md#sentinel-and-tls)), and for `--metrics_namespace`
(`CABBY_METRICS_NAMESPACE`, `namespace` in `[metrics]`, deviation D-133; see
[Metrics names](#metrics-names)), and for `--request_id_as_session_id`
(`CABBY_REQUEST_ID_AS_SESSION_ID`, `request_id_as_session_id` in `[server]`, deviation D-137; see
[Session ids](#session-ids)), for `--idle_timeout` (`CABBY_IDLE_TIMEOUT`, `idle_timeout` in
`[server]`; see [Idle keep-alive connections](#idle-keep-alive-connections)), for
`--stream_stall_timeout` (`CABBY_STREAM_STALL_TIMEOUT`, `stream_stall_timeout` in `[server]`,
deviation D-202; see
[Clients that read slowly or stop reading](#clients-that-read-slowly-or-stop-reading-sse-durable-streams)), for
`--shutdown_drain_window` (`CABBY_SHUTDOWN_DRAIN_WINDOW`, `shutdown_drain_window` in `[app]`; see
[Shutdown](#shutdown)), and for
`--whisper_compat_0_5` (`CABBY_WHISPER_COMPAT_0_5`, `whisper_compat_0_5`
in `[app]`; see [Whispers](#whispers)), for the per-connection limits (`--max_subscriptions_per_session`,
`--client_command_rate` and the others, keys in `[app]`; see
[Per-connection limits](#per-connection-limits)), for `--pusher_public_channel_prefix`
(`CABBY_PUSHER_PUBLIC_CHANNEL_PREFIX`, `public_channel_prefix` in `[pusher]`; see
[Pusher public channels](#pusher-public-channels)), and for `--pusher_cache_channels`
(`CABBY_PUSHER_CACHE_CHANNELS`, `cache_channels` in `[pusher]`, deviation D-252; see
[Pusher cache channels](#pusher-cache-channels)).
The [GraphQL](#graphql-subscriptions), [HTTP long polling](#http-long-polling),
[Pusher webhook](#pusher-webhooks) and [debug console](#debug-console) settings also use only
their `CABBY_*` names.
So do the `--postgres_*` settings of the PostgreSQL adapters (`CABBY_POSTGRES_URL` and
the others, the `[postgres]` section, deviations D-070 and D-071; see
[`postgres.md`](postgres.md)). In a configuration file, their keys work under any of the four file names.

### When both names are set

If `CABBY_X` and `ANYCABLE_X` are both set to different values, Cabby uses `CABBY_X` and logs one
warning per setting, naming the variables but never their values:

```text
WRN both CABBY_SECRET and ANYCABLE_SECRET are set; using CABBY_SECRET context=config
```

Equal values, unprefixed aliases such as `PORT`, the Docker image's own defaults (see
[below](#the-docker-images-defaults)), and settings given as a flag on the command line (which
overrides both variables) never warn. A warning usually means a
half-finished migration: remove the `ANYCABLE_*` variable.

`--help` lists only the `CABBY_*` names and the unprefixed aliases, and ends with a reminder that
every `CABBY_*` variable can also be set as `ANYCABLE_*`, except the Cabby-only ones.

## Secrets and `none`

`none` turns off a single secret, even when `--secret` is set. It applies to exactly these
settings (and to their variables and configuration keys); for any other setting `none` is an
ordinary value. The value is compared exactly: `None` or `NONE` is a secret like any other.

| Setting | With `none` |
|---|---|
| `--http_rpc_secret` | RPC calls carry no secret (and none is derived from `--secret`) |
| `--jwt_secret` | No JWT key: tokens are not verified, connections go to the application |
| `--streams_secret` | No key for `$pubsub` signed streams: signed names are rejected |
| `--broadcast_key` | The HTTP broadcast endpoint takes broadcasts without authorization |
| `--pusher_secret` | No Pusher secret: mounting Pusher stops the server at startup (D-066) |
| `--turbo_streams_secret` | Turbo Streams names are rejected: Cabby still handles `Turbo::StreamsChannel` (with `--turbo_streams`), with no fallback to `--streams_secret` or `--secret` |
| `--cable_ready_secret` | CableReady names are rejected in the same way (with `--cable_ready`) |
| `--api_secret` | Refused: the server stops at startup with `--api_secret is "none": the API would take requests without authorization. Set a secret for it (or --secret), or remove the setting`, since an API without a key takes every request |
| `--debug_console_secret` | Refused when the [debug console](#debug-console) is enabled: it always requires a secret (D-248) |
| `--secret` | Treated as not set, with a warning (below) |

The application secret itself (`--secret`, `CABBY_SECRET`, `ANYCABLE_SECRET`, `secret` in the
configuration file) set to `none` is treated as not set: Cabby runs as without an application
secret, and no other secret is derived from it. `cabby --print-config` writes `secret = "none"`
when no secret is set, so a printed configuration loads this way. Cabby logs one warning at
startup:

```text
WRN the application secret is "none": treated as not set, and no other secret is derived from it. Remove the setting to silence this warning context=config
```

Remove the setting to run without an application secret and without the warning. A
`SecretBase = "none"` key under `[rpc]`, `[http_broadcast]` or `[api]` in a configuration file is
treated as not set too, with a similar warning. AnyCable 1.6.23 treats the application secret
`none` and the `[rpc]` and `[http_broadcast]` keys the same way, without a warning; AnyCable
1.6.21 used `none` as the application secret (deviation D-086).

## Endpoints without a secret

Without a secret, the HTTP broadcast endpoint (`--broadcast_adapter=http`, port 8090 by default)
takes broadcasts to any stream and remote disconnect commands from anyone who can reach it, and
the API (mounted with `--api_port`, or in the public mode) also answers presence requests. Cabby
then announces them at warn level:

```text
WRN Accept broadcast requests at http://127.0.0.1:8090/_broadcast (no authorization): anyone who can reach it can broadcast to any stream and disconnect clients; set --broadcast_key or --secret to require authorization context=broadcast provider=http
INF The HTTP broadcast endpoint has no secret, so it accepts requests from this host only; set --broadcast_key or --secret, or --http_broadcast_host to listen on other addresses context=broadcast provider=http
WRN Handle API requests at http://localhost:8080/api (no authorization): anyone who can reach it can broadcast to any stream, disconnect clients and read presence; set --api_secret or --secret to require authorization context=api
```

Set `--secret` (or `--broadcast_key` and `--api_secret`) to require authorization, or make sure
only your application can reach these ports. With authorization the lines are logged at info
level and end in `(authorization required)`.

A nonzero `--api_port` different from `--port` gives the API a dedicated port. Set
`--api_host` (`CABBY_API_HOST`, `host` under `[api]`) to choose its address. The default is
an empty string. In that case the API listens on `127.0.0.1` without a secret and inherits
`--host` with an API secret or application secret. In Docker, loopback limits access to the
container. On the main port (`--api_port=0` or equal to `--port`), an empty API host keeps
the main listener's address. The API and HTTP broadcast endpoint can share the same
loopback address and port. If a loopback API without a secret is given the same port as
another endpoint listening on a different host (such as `--metrics_port`, `--pusher_api_port`,
or a secured `--http_broadcast_port` on `--host=0.0.0.0`), Cabby refuses to start until you
set `--api_secret`, `--api_host`, or use a different port.

Set `--http_broadcast_host` (`CABBY_HTTP_BROADCAST_HOST`, `host` under `[http_broadcast]`) to
choose the HTTP broadcast address. By default, a secured endpoint listens on `--host` and
shares the main port. Without a secret, it defaults to `127.0.0.1:8090` (deviation D-211).
For this IPv4 address, use `127.0.0.1` in the URL your application posts to. If your
application uses IPv6 loopback, set `--http_broadcast_host=::1`.

When HTTP broadcasts share a listener with the main server, API, Pusher API or metrics
endpoint, an explicit `--http_broadcast_host` must match that listener's host. Without a
secret or an explicit host, broadcasts can share only a loopback listener, including
`localhost`. Startup and `cabby doctor` reject a conflict before any listener starts.

For example, with `--host=0.0.0.0 --metrics_http=/metrics --metrics_port=8090`, choose
a separate `--http_broadcast_port` or secure broadcasts with `--broadcast_key` or `--secret`.
To accept unsecured broadcasts on that listener, explicitly set
`--http_broadcast_host=0.0.0.0` and restrict access to your application. Cabby selects the
host after applying presets, so `--print-config` writes `host` only when it is set.

## Allowed origins

`--allowed_origins` (`CABBY_ALLOWED_ORIGINS`, `allowed_origins` under `[server]`) is a
comma-separated list of the origins whose pages may open WebSocket connections and get CORS
headers from SSE, Durable Streams, and with `--http_broadcast_cors` the HTTP broadcast endpoint
and the Pusher REST API. Empty, the default, allows every origin. `cors_hosts` under `[api]` takes the
same entries for the API's CORS headers.

A WebSocket upgrade, an SSE request or a Durable Streams read whose `Origin` the list does not
allow gets `403 Forbidden`, before the application is called (deviation D-207). `Origin: null`
is refused whenever the list is set, `*` included. A page's `POST` to the SSE path carries its
`Origin` even from the site's own pages, so when the list names only other origins, add your
site's origin too. SSE and Durable Streams requests without `Origin`, as clients other than
browsers send them, are served whatever the list says, except that with the list set, one a
browser marks `Sec-Fetch-Site: cross-site` (an image or another `no-cors` request from another
site) is refused too. Refusals count as `disconnects_total{reason="origin"}`.

A browser sends the user's cookies with a WebSocket connection whatever page opens it. If your
application authenticates connections with cookies, as Rails applications usually do, a page on any
site the user visits can then open a connection as that user, unless `allowed_origins` turns it
away. Rails' own Action Cable server turns other sites' pages away by default; Cabby accepts every
origin until you set the list. When the WebSocket endpoint accepts every origin (the setting
empty, or an entry `*` or `https://*`), Cabby logs at startup:

```text
WRN allowed_origins allows every origin: pages on any site can open WebSocket connections in a user's browser, with the user's cookies. Set allowed_origins (--allowed_origins, CABBY_ALLOWED_ORIGINS) to your application's origins to silence this warning context=config
```

When the configuration serves endpoints that get their CORS headers from the setting, the first
sentence names them, for example with `--sse --ds`:

```text
WRN allowed_origins allows every origin: pages on any site can open WebSocket connections in a user's browser, with the user's cookies, and read SSE and Durable Streams responses, without them. Set allowed_origins (--allowed_origins, CABBY_ALLOWED_ORIGINS) to your application's origins to silence this warning context=config
```

The list may name HTTP long polling (with `--poll`), SSE (with `--sse`), Durable Streams (with `--ds`), and with
`--http_broadcast_cors` HTTP broadcast (when the `http` broadcast adapter is in use) and the
Pusher REST API (when Pusher is configured). With `--poll`, the warning also notes that other sites
can send HTTP long polling requests with the user's cookies unless `--allowed_origins` is set.

With `--public`, the public mode warning says it instead:
`WRN Server is running in the public mode; allowed_origins allows every origin, so pages on any
site can open WebSocket connections too (set allowed_origins to limit them)`. An entry takes one of two forms, compared
case-insensitively:

| Entry | Matches | Doesn't match |
|---|---|---|
| `example.com` (host pattern) | `http://example.com`, `https://example.com` | `https://example.com:443`, `https://app.example.com` |
| `localhost:8000` | `http://localhost:8000` | `http://localhost` |
| `*.example.com` | `https://app.example.com` | `https://example.com` |
| `*example.com` | `https://example.com`, `https://app.example.com` | `https://otherexample.com` |
| `*` | any origin | `null`, an empty `Origin` |
| `https://app.example.com` (full origin) | `https://app.example.com`, `https://app.example.com:443` | `http://app.example.com`, `https://app.example.com:8443` |
| `http://localhost:8000` | `http://localhost:8000` | `http://localhost`, `https://localhost:8000` |
| `https://*.example.com` | `https://app.example.com` | `http://app.example.com`, `https://example.com` |

A host pattern is compared with the origin's host and port as written, whatever the scheme, as in
AnyCable. A full origin (`http` or `https`) needs the same scheme and host; without a port it
matches the scheme's default port (443, 80) whether the origin writes it or not, and with a port
only that port. A trailing slash (`https://app.example.com/`) is ignored. For an origin with
another scheme, such as `capacitor://localhost` from a mobile app, use a host pattern
(`localhost`). AnyCable compares every entry with the host, so a full origin never matches there
(deviation D-128).

CORS responses allow credentials (`Access-Control-Allow-Credentials: true`) only for an origin
that an entry names: a host pattern such as `app.example.com` or `*.example.com`, or a full
origin. An origin allowed only through `*` or `https://*` gets `Access-Control-Allow-Origin`
without credentials, and an empty setting answers `Access-Control-Allow-Origin: *`. A page on
such an origin that asks for credentials (`EventSource` with `withCredentials: true`, `fetch`
with `credentials: "include"`) may still have its browser send a simple request, such as a GET,
with the user's cookies, but it cannot read the response, and a request that needs a preflight is
not sent. Requests without credentials work as before. To let a page on another origin read SSE,
Durable Streams, the HTTP broadcast endpoint, the API or the Pusher REST API with credentials,
put its origin in the list (`cors_hosts` for the API). A named entry counts even when the list
also has `*` (deviation D-186).

Preflights let a page send SSE requests (`GET`, `POST`) with `Last-Event-ID` and `X-JID`, and
Durable Streams reads (`GET`, `HEAD`) with `X-Signed`, `Last-Event-ID`, `If-None-Match` and
`X-JID`; a page's script can read the Durable Streams headers `Stream-Next-Offset`,
`Stream-Cursor`, `Stream-Up-To-Date` and `ETag`. With `cors_headers`, the API's presence endpoint
gets the CORS headers too. A token header named by another `--jwt_param` is not in the list: pass
the token in the query string instead (deviation D-208).

An entry that can never match is ignored, and Cabby logs one warning for it at startup:

```text
WRN allowed_origins entry "https://app.example.com/path" never matches and is ignored: it has a path, query or fragment. Fix or remove the entry to silence this warning context=config
```

The other reasons are a scheme other than `http` or `https`, an empty host, whitespace inside the
entry, and a host or port that no origin has. `cabby --print-config` prints the setting as written.

## Action Cable WebSocket formats

Select the format with `Sec-WebSocket-Protocol` when opening the socket. Cabby uses the
first protocol in the table that the client offers, regardless of the order in the request.
JSON remains the default. To request binary frames, offer the desired binary protocol on its own.

| Protocol in server preference order | WebSocket frames | JavaScript encoder |
|---|---|---|
| `actioncable-v1-json` | Text | Default JSON |
| `actioncable-v1-ext-json` | Text | Default JSON |
| `actioncable-v1-msgpack` | Binary | `MsgpackEncoder` from `@anycable/msgpack-encoder` |
| `actioncable-v1-ext-msgpack` | Binary | `MsgpackEncoder` from `@anycable/msgpack-encoder` |
| `actioncable-v1-protobuf` | Binary | `ProtobufEncoder` from `@anycable/protobuf-encoder` |
| `actioncable-v1-ext-protobuf` | Binary | `ProtobufEncoderV2` from `@anycable/protobuf-encoder` |

MessagePack uses the same command and reply fields as JSON, with unique string map keys.
Cabby accepts up to 128 nested containers and 262,144 decoded values and map keys per
MessagePack input. Binary strings become arrays of byte values, with each byte counting toward
the limit. Extension types, duplicate map keys and non-finite numbers are unsupported. The
128-level nesting limit also applies to outgoing binary frames.

Both Protobuf variants take `action_cable.Message` commands. The base protocol returns
`action_cable.Message` and the extended protocol returns `action_cable.Reply`. The
`message` bytes contain a MessagePack value, including the timestamp on a ping.
Send an action's `data` as a JSON string. For presence commands, use JSON or MessagePack.
The Protobuf schema has no presence fields or command codes.

The `-ext-` protocols support [session restore](#session-restore) and stream positions
with a broker that keeps history. After a restore, request missed messages with a
`history` command for each restored subscription, using the last received stream
epoch and offset.

## GraphQL subscriptions

[GraphQL subscriptions](graphql.md) use `graphql-transport-ws` on the main listener (D-249).
The route exists only when enabled. The same origin checks and WebSocket size limits as
`/cable` apply. Use `cabby doctor` to check the path and limits. With `--norpc`, it also warns
when neither JWT authentication nor `--noauth` is enabled, or when anonymous connections are
enabled without a stream signing secret.

| Flag | Environment variable | Key in `[graphql]` | Default | Meaning |
| --- | --- | --- | --- | --- |
| `--graphql` | `CABBY_GRAPHQL` | `enabled` | `false` | Mount the WebSocket endpoint |
| `--graphql_path` | `CABBY_GRAPHQL_PATH` | `path` | `"/graphql"` | Exact path starting with `/`, distinct from other routes |
| `--graphql_channel` | `CABBY_GRAPHQL_CHANNEL` | `channel` | `"GraphqlChannel"` | Backend channel for RPC operations |
| `--graphql_init_timeout` | `CABBY_GRAPHQL_INIT_TIMEOUT` | `init_timeout` | `10` | Seconds to receive `connection_init`, from 1 to 300 |
| `--graphql_ping_interval` | `CABBY_GRAPHQL_PING_INTERVAL` | `ping_interval` | `30` | Seconds between server pings, 0 disables them. `--pong_timeout` sets the JSON pong deadline |
| `--graphql_max_subscriptions` | `CABBY_GRAPHQL_MAX_SUBSCRIPTIONS` | `max_subscriptions` | `100` | Active IDs per connection, from 1 to 10000 |

## HTTP long polling

Enable `--poll` to let Action Cable clients such as `@anycable/long-polling` send commands and
receive replies over HTTP when a WebSocket upgrade is unavailable. Cabby serves this endpoint
on the main listener. It is disabled by default. All five settings are Cabby-only (D-245).

| Flag | Environment variable | Key in `[poll]` | Default | Meaning |
|---|---|---|---|---|
| `--poll` | `CABBY_POLL` | `enabled` | `false` | Mount the endpoint |
| `--poll_path` | `CABBY_POLL_PATH` | `path` | `"/lp"` | Exact path starting with `/` (no `*`, distinct from other routes on the main listener) |
| `--poll_interval` | `CABBY_POLL_INTERVAL` | `interval` | `5` | Maximum wait in seconds for an empty poll, at least 1 |
| `--poll_session_ttl` | `CABBY_POLL_SESSION_TTL` | `session_ttl` | `15` | Idle seconds between requests before disconnect, at least 1 |
| `--poll_max_body_size` | `CABBY_POLL_MAX_BODY_SIZE` | `max_body_size` | `1048576` | Bytes per POST. Set to 0 for unlimited. Negative values are invalid |

Send a `POST /lp` without a poll ID to authenticate. Authentication runs before reading the
request body. The response carries the welcome and the same random 256-bit token in
`X-Anycable-Poll-ID` and `X-Cabby-Poll-ID`. Send either header on each subsequent POST (duplicate
or conflicting poll ID headers return `400`). Treat the token as a bearer credential. Use HTTPS
and keep it out of proxy logs; Cabby never forwards poll ID headers to application RPCs. A signed
`?sid=` can restore a cached session on a new opening POST. Each opening gets a fresh poll ID.
An unknown or expired ID returns `401`.

Each POST can carry up to 256 non-empty JSON commands, one per line. Requests that carry commands
return promptly with any queued replies; empty polls wait up to `--poll_interval` for replies.
Responses contain newline-delimited JSON frames in order. An empty `200` means no frames were
available before the wait ended. A new request replaces the waiting request, so a client can abort
an idle poll to send commands (because the protocol has no per-frame acknowledgements, aborting a
request after the server has already written frames into the response body can lose those frames;
clients should avoid aborting once response headers arrive). An active poll stays alive even when
the interval exceeds the session TTL. The idle timer starts again when the poll finishes or is
aborted. WebSocket ping and pong timers are disabled.

**Use sticky sessions** in a cluster. Route the opening request and all later polls to
the same node, even with a shared broker. Set the proxy read timeout above the poll interval.
`--max_conn` limits both open sockets on the listener and active poll sessions (new openings
beyond the cap return `503`). A POST over `--poll_max_body_size` gets `413`.
`--max_message_size` applies per command line, at most 256 commands are accepted per POST, and
`--ws_max_pending_size` bounds queued replies between polls (0 disables that limit). Exceeding
those limits disconnects the session with `invalid_frame` or `too_slow`, respectively.

`--allowed_origins` applies to POST and OPTIONS. Disallowed origins get `403`. Set
`--allowed_origins` in production so other sites cannot open poll sessions or send commands with
the user's cookies. A successful preflight returns `204` and allows both poll ID headers, `X-JID`,
`Authorization` and the standard request headers. CORS exposes both poll ID headers. To send
cookies across origins, list the page's origin explicitly. Wildcard access never grants credentials.

## Session ids

The server generates a session id of 21 ASCII letters and digits for each WebSocket, HTTP
long polling, SSE or Durable Streams session. Pusher connections get a socket id in Pusher's format (`<digits>.<digits>`). A
session id is chosen by the server and belongs to one connection. The application gets it in its
RPC calls (`sid`), and the client in the welcome message when the application or the protocol
sends it there.

Cabby logs a proxy's `X-Request-ID` as `request_id` alongside the session id when a connection
opens and closes. The header must contain 1 to 128 ASCII letters, digits or `._:=+/-`.

```text
DBG WebSocket session established nodeid=xbRhtB sid=NsH9e59GkJgF3cO1IsQyv request_id=4b1f0a7c-req
```

An invalid header is ignored. To pass the header to the application, add it to `--headers`
(`--headers=cookie,x-request-id`).

`--request_id_as_session_id` (`CABBY_REQUEST_ID_AS_SESSION_ID=true`, or
`request_id_as_session_id = true` under `[server]`) makes a valid `X-Request-ID` the session
id, for setups that rely on it; then nothing more is logged, since the header is the `sid`. It
does not use a header containing `--` as a session id. In that case Cabby generates an id and
logs the header as `request_id`. It does not apply to Pusher connections, whose socket id the server always chooses (D-206). It is a
Cabby-only setting, off by default, and has no `ANYCABLE_*` name (deviation D-137). Session restore
(`X-Cabby-Restore-Sid`, `X-AnyCable-Restore-Sid`, `?sid=`) works the same with the setting on or
off.

## Session restore

With any [extended protocol](#action-cable-websocket-formats) and a broker that keeps sessions, the
welcome carries a signed `sid` of the form `<session-id>--<restore-token>`. Keep the whole value
private and send it back on reconnect. Prefer a restore header when possible, since proxies can
log query strings. Application RPCs and socket exclusions use the bare session id; Cabby strips a
signed `sid` query parameter from the request URL sent to the application and withholds the
`X-AnyCable-Restore-Sid` and `X-Cabby-Restore-Sid` headers even if they are listed in `--headers`.

A successful restore skips the application's `connect` and sends a new signed `sid`. Each value
can be used once. If the previous connection is still open, its next cache write or keepalive
closes it with reason `session_moved` and `reconnect: true`. A missing or incorrect token leaves
the entry unchanged and the new connection authenticates through the application. If the new
connection drops after the move but before its welcome, the next attempt also authenticates
through the application.

SQLite keeps unexpired sessions across clean restarts. After an unclean shutdown, Cabby
deletes all cached SQLite sessions before accepting connections. A crash can interrupt a
queued deletion, so every client authenticates again even if its token was unused.

When Cabby authenticates a JWT with an `exp` claim, every restore keeps the original expiration
in Unix seconds. At or after that second, a reconnect authenticates afresh and leaves the old
entry unchanged, even within `--sessions_ttl`. This check applies on reconnect. It does not
close a live connection. RPC sessions, JWTs without expiration and older entries without
`expires_at` retain their existing restore behavior. Older servers ignore the field and can
drop it when rewriting the entry.

Upgrade every node together. Clients with an older, unsigned `sid` authenticate once on their
first reconnect and can restore with the new welcome from then on.

### Remote disconnects

A remote disconnect (`{"command":"disconnect","payload":{"identifier":...}}`, broadcast to the
HTTP endpoint, the API or a broadcast adapter) closes the identifiers' sessions and refuses the
restore of every session of those identifiers authenticated before it, or within 1 s after it. The
servers' clocks must agree within that second: a server whose clock runs more than 1 s ahead of the
one that recorded the disconnect may restore a session authenticated just before it. A refused
restore is not a lockout: the client gets a new session through the application's `connect`. A
session authenticated later restores as usual (D-084).

A connection whose `connect` call is in flight when a remote disconnect of the identifiers it
gets arrives on its server is closed as soon as the application accepts it: the client gets the
application's transmissions (its welcome), then the remote disconnect (`reason` `remote`, with
the command's `reconnect`), and the session counts in `disconnects_total{reason="remote"}`. When
the server's record of remote disconnects is full (16,384 identifiers) and only its overflow
record refuses the session, `reconnect` is `true`, so the application decides. An SSE request
gets these events in a `200` response that then ends, without subscribing; a Durable Streams read
is answered `401` without data. A connection whose `connect` call starts after the remote
disconnect arrived is accepted (D-213).

The refusal lasts `--sessions_ttl` and 30 s, and a broker that keeps sessions (Redis, Postgres,
SQLite, NATS) keeps it across restarts and across servers. The memory broker keeps none: its
sessions go with the server.

- Each server keeps the remote disconnects it has seen. A restore that this record refuses is
  refused without asking the broker. Otherwise the server checks the broker after verifying the token and
  before accepting the restored session. The later of the two times decides.
- When the broker cannot tell (it does not answer, or what it keeps is not a time), the restore is
  refused and the client authenticated again. `failed_session_restores_revocation_store_total`
  counts these refusals. The SQLite broker reads its remote disconnects from the file when it
  starts: one kept with something other than a time refuses every restore of its identifiers, as a
  remote disconnect (logged at start), and a file it cannot read stops the start.
- A remote disconnect sent to the HTTP broadcast endpoint or the API is written to the broker before
  the endpoint answers 201. A write that fails is made once more; when that fails too, it is counted
  in `failed_revocation_writes_total` (the server's own writes, as it handles the command and after
  a cache write that raced with it, count apart), delivered all the same, and the endpoint answers
  503: the sessions are disconnected now, every server records the disconnect and writes it again,
  but it is not kept across restarts. A server that restarts before one of those writes succeeds
  restores the sessions again.
- A remote disconnect that arrives through a broadcast adapter (Redis, Redis Streams, NATS,
  Postgres) is written by every server that handles it: the server queues the write, then
  disconnects the sessions. The write keeps the later time, so the repeats are harmless. These
  writes are best effort: a write that fails is made once more, and when that fails too it is
  logged at warn level (`failed to keep a remote disconnect`) and counted in
  `failed_revocation_writes_total`; the servers that saw the command still refuse the restores
  until they restart.
- A cache write that raced with a remote disconnect (a session's write that was on its way when
  the command arrived) makes the server refuse that session's restores for `--sessions_ttl` and
  30 s from the write; when that is more than a second longer than the server's last write of the
  remote disconnect to the broker, the server writes it to the broker again, so the broker keeps
  it as long (the sessions of one identifiers written together make one write). That write is made
  once more after a failure too, and counted in `failed_revocation_writes_total` when that fails.

Every broker keeps a remote disconnect under the SHA-256 of the identifiers (hex), so identifiers
of any length fit:

- **Redis:** the key `<prefix>:rev:<sha256>`, written by a script that keeps the later time
  ([`docs/redis-broker.md`](redis-broker.md#what-it-stores)). The master acknowledges the write.
  A failover to a replica that had not received it, or a restart from an RDB snapshot taken
  before it, loses it.
- **Postgres:** the table `<prefix>revocations` ([`docs/postgres.md`](postgres.md)). Like the
  sessions table it is `UNLOGGED` by default (`--postgres_unlogged`), so a crash of the database
  server empties it together with the sessions it covers.
- **SQLite:** the table `revocations` of the file, written and synced (`synchronous=FULL`, with
  `fullfsync` on macOS) before the call returns, rather than through the write queue, and swept
  with expired sessions. The file keeps schema version 1, so Cabby 0.6 still opens it.
- **NATS:** the key-value bucket `_cabby_revocations_` (its TTL `--sessions_ttl` and 30 s), each
  write made at the revision it read. Cabby creates the bucket with one replica and JetStream's
  default sync interval, so a crash of the NATS server can lose the writes of its last interval,
  and on a NATS cluster the bucket lives on one server. On a cluster, raise its replicas with the
  NATS tools (`nats stream edit KV__cabby_revocations_ --replicas 3`): Cabby keeps the bucket's
  settings, and a new `--sessions_ttl` changes its TTL in place, keeping the remote disconnects in
  it (D-214). That change needs the permission to update the bucket's stream
  ([docs/nats.md](nats.md#the-nats-brokers-buckets)); without it, a bucket that keeps its
  entries at least as long keeps its TTL, and a shorter one stops the server from starting. The
  session bucket `_anycable_` is created again when its TTL changes.

## Direct stream subscriptions

The built-in `$pubsub` channel accepts signed stream names and, with `--public_streams`, public
names. Two switches control new subscriptions. Both default to false.

| Flag | Environment | Under `[streams]` in TOML | Effect |
|---|---|---|---|
| `--no_streams_whisper` | `CABBY_NO_STREAMS_WHISPER=true` or `ANYCABLE_NO_STREAMS_WHISPER=true` | `no_whisper = true` | Public and signed subscriptions can neither send nor receive whispers, even with `--streams_whisper`. Presence is unchanged. |
| `--no_pubsub_channel` | `CABBY_NO_PUBSUB_CHANNEL=true` or `ANYCABLE_NO_PUBSUB_CHANNEL=true` | `pubsub_channel = ""` | Removes the built-in route, including a custom channel name. Turbo Streams, CableReady and application channels remain available. |

For example, a server that handles only Turbo Streams can use `--turbo_streams` with
`--no_pubsub_channel`. With the built-in route off, WebSocket subscriptions to `$pubsub` go to the
application like other unregistered channels; SSE requests naming `stream` or `signed_stream` and
live Durable Streams reads (`live=long-poll`, `live=sse`) are answered `400`, while non-live
Durable Streams history and `HEAD` reads still verify stream names separately.
Restoring a session retains its cached subscriptions and channel state.

## Public streams

`--public_streams` (`CABBY_PUBLIC_STREAMS`, `public` under `[streams]`) lets a client subscribe
to an unsigned stream name: `{"channel":"$pubsub","stream_name":"..."}` over WebSocket, `?stream=`
with SSE, a Durable Streams URL without a signed name. `--public` turns public streams on too,
along with accepting every connection and taking broadcasts without a key.

A public stream is readable by anyone who can name it. There is one namespace of stream names:
a public subscriber of `chat_42` receives everything broadcast to `chat_42`, whatever channel or
signed name the stream was meant for (a Turbo Streams name, an application channel's stream),
live and from its history. Public subscribers can join a stream's presence under any id and
info they choose unless `--streams_presence=false` (D-219). They can whisper to each other
unless `--no_streams_whisper`. Cabby and `cabby doctor` warn when public streams allow whispers.
A whisper reaches only the stream's subscriptions that take whispers (see [Whispers](#whispers)), so it
does not reach a Turbo Streams or CableReady subscriber or an application channel without
whispers on that stream.

What is refused: with the Pusher endpoint configured (`--pusher_app_id` and `--pusher_app_key`),
public names that start with `private-` (which includes `private-encrypted-`) or `presence-`, the
channels Pusher subscribers need a signature for; the subscription is rejected (WebSocket and SSE)
or answered `401` (Durable Streams). A signed name of that form is accepted, and without the
Pusher endpoint such names are public streams like any other. Use public streams only for data
every client may read and write; sign stream names otherwise.

## One key for `$pubsub`, Turbo Streams and CableReady

Turbo Streams names are verified with `--turbo_streams_secret` and CableReady names with
`--cable_ready_secret`; without them, with the `$pubsub` key (`--streams_secret`, or `--secret`).
With one key for all three, a Turbo Streams or CableReady signed name is also a `$pubsub` signed
name: a client that has one can subscribe to the same stream through `$pubsub`, and gets what a
signed `$pubsub` subscription gets. So a page that renders such a name (`turbo_stream_from`, a
CableReady stream) lets its viewer:

- join the stream's `$pubsub` presence under any id and info it chooses, and read the stream's
  members (presence is on for `$pubsub` streams by default; `--streams_presence=false` turns it
  off, for public streams too);
- with `--streams_whisper` and without `--no_streams_whisper`, send and receive whispers on
  the stream.

The Turbo Streams and CableReady subscribers of the stream still receive no whispers (see
[Whispers](#whispers)). When the application uses `$pubsub` presence or whispers, give Turbo
Streams and CableReady keys of their own, `--turbo_streams_secret` (`CABBY_TURBO_STREAMS_SECRET`,
`turbo_secret` under `[streams]`) and `--cable_ready_secret` (`CABBY_CABLE_READY_SECRET`,
`cable_ready_secret` under `[streams]`), and have the application sign those names with them.
At startup, Cabby warns when one of these keys is the `$pubsub` key while signed `$pubsub`
streams have presence or whispers:

```text
WRN Turbo Streams signed names are also accepted by $pubsub (the same key verifies them), where they give presence on their stream; set --turbo_streams_secret to a key of its own context=config
```

## Pusher public channels

Startup and `cabby doctor` warn when Pusher is enabled alongside RPC or signed streams with
an empty `--pusher_public_channel_prefix` and `--public_streams` off. Startup continues. A
server with `--public_streams`, or a public-only server with `--norpc` and no signing keys,
needs no prefix warning.

A Pusher public channel (a name without `private-` or `presence-`) is a stream. A client that
knows the application key can subscribe to any public channel name, without a signature, and
public channel names share the stream names that Action Cable channels, signed streams and Turbo
Streams use. So a stream that an Action Cable channel protects (one it streams from only after
checking who the user is, such as `user_1`) is readable as the public Pusher channel `user_1`:
the Pusher client receives the stream's broadcasts that carry an `event` name, which is the form
of a Pusher event, and the joins and leaves of the stream's presence.

`--pusher_public_channel_prefix` (`CABBY_PUSHER_PUBLIC_CHANNEL_PREFIX`, `public_channel_prefix`
under `[pusher]`) keeps Pusher clients to the streams meant for them. With it set, a
`pusher:subscribe` to a public channel whose name does not start with the prefix is refused as a
private channel with a bad signature is, with
`{"event":"pusher:error","data":{"message":"rejected","code":4009}}`, and logged at debug level:

```text
DBG pusher authorization failed context=node sid=... err="public channel \"user_1\" does not start with \"public-\""
```

For example, with `--pusher_public_channel_prefix=public-` the application broadcasts its Pusher
events to `public-...` streams (`public-orders`), and a Pusher client can subscribe to
`public-orders` but not to `user_1`. `private-` and `presence-` channels are unaffected (they need
a signature), and so are broadcasts, the Pusher REST API and Action Cable clients. Empty, the
default, allows every public channel name. It is a Cabby-only setting with no `ANYCABLE_*` name,
and `--print-config` writes `# public_channel_prefix = ""` when it is empty.

For subscriptions, client events and presence, see [`pusher.md`](pusher.md).

## Pusher cache channels

`--pusher_cache_channels` (`CABBY_PUSHER_CACHE_CHANNELS`, `cache_channels` under `[pusher]`)
accepts subscriptions to `cache-`, `private-cache-`, `private-encrypted-cache-` and
`presence-cache-` channels and sends each new subscriber the channel's last event. It is off by
default, and these subscriptions are then refused.

The last event comes from the broker's history. When Pusher is enabled, startup and `cabby doctor`
refuse the setting without all of these:

- a broker that keeps history: `--broker=memory`, `sqlite`, `redis`, `postgres` or `nats` (an
  application that embeds Cabby with its own broker, `RunnerOption::Broker`, cannot use it)
- `--history_limit` of at least 1
- `--history_ttl` of at least 1 second; an event older than that is no longer sent

```toml
[broker]
adapter = "memory"
history_ttl = 1800

[pusher]
cache_channels = true
```

See [Cache channels](pusher.md#cache-channels) for authorization and what clients receive.

## Pusher webhooks

These settings use only `CABBY_*` environment variables. Startup and `cabby doctor` check
them when Pusher is enabled and `webhook_url` is set. See [Webhooks](pusher.md#webhooks) for
the event fields and signature verification. With the Redis broker, give every node the same
values: [any of them](pusher.md#webhooks-from-several-nodes) can be the one that sends an event.

| Flag | Environment variable | Key in `[pusher]` | Default | Meaning |
|---|---|---|---|---|
| `--pusher_webhook_url` | `CABBY_PUSHER_WEBHOOK_URL` | `webhook_url` | `""` | HTTP or HTTPS URL with a host and no user information or fragment. Empty disables delivery. |
| `--pusher_webhook_events` | `CABBY_PUSHER_WEBHOOK_EVENTS` | `webhook_events` | `""` | Comma-separated names. Empty selects `channel_occupied,channel_vacated,member_added,member_removed`. Include `client_event` explicitly to forward client data, and `cache_miss` to report [cache channel](pusher.md#cache-channels) misses. |
| `--pusher_webhook_timeout` | `CABBY_PUSHER_WEBHOOK_TIMEOUT` | `webhook_timeout` | `5` | Positive timeout in seconds per attempt, including name resolution and connection setup. |
| `--pusher_webhook_batch_window` | `CABBY_PUSHER_WEBHOOK_BATCH_WINDOW` | `webhook_batch_window` | `50` | Milliseconds to collect events. Zero sends immediately. |
| `--pusher_webhook_max_queue` | `CABBY_PUSHER_WEBHOOK_MAX_QUEUE` | `webhook_max_queue` | `1000` | Positive number of events the queue can hold. |
| `--pusher_webhook_max_retries` | `CABBY_PUSHER_WEBHOOK_MAX_RETRIES` | `webhook_max_retries` | `3` | Retries after the first attempt. Zero disables retries. |
| `--pusher_webhook_max_rate` | `CABBY_PUSHER_WEBHOOK_MAX_RATE` | `webhook_max_rate` | `100` | Requests per second including retries, with a burst of up to one second's allowance. Zero is unlimited. |
| `--pusher_webhook_allow_private_ips` | `CABBY_PUSHER_WEBHOOK_ALLOW_PRIVATE_IPS` | `webhook_allow_private_ips` | `false` | Allow private, loopback and link-local destinations for local development. |
| `--pusher_webhook_max_client_event_size` | `CABBY_PUSHER_WEBHOOK_MAX_CLIENT_EVENT_SIZE` | `webhook_max_client_event_size` | `10240` | Positive limit in bytes for forwarded client event data. Larger events are skipped. |

## Debug console

`--debug_console` (`CABBY_DEBUG_CONSOLE`, `enabled` in `[debug_console]`) serves a page with the
node's counters, active streams, presence and recent events, at `http://127.0.0.1:8091/_debug` by
default. It is off by default (deviation D-248) and requires `--debug_console_secret`
(`CABBY_DEBUG_CONSOLE_SECRET`): it does not use `--secret`, and `--public` and `--noauth` do not
turn its sign-in off. See [The debug console](debug-console.md) for every setting, how to reach it
from another machine and its HTTP API.

```toml
[debug_console]
enabled = true
secret = "a-long-random-value"
```

## Whispers

A whisper reaches the subscriptions that take whispers on its stream, and never the client that
sent it. A subscription takes whispers on the stream that its channel state names as its whisper
stream, which is also what lets it whisper there:

- unless `--no_streams_whisper` is set, a `$pubsub` subscription to a public stream or to a
  signed stream with `--streams_whisper`;
- an application channel that enables whispers on a stream (`stream_from name, whisper: true` in
  cabby-rails and anycable-rails);
- a Pusher `private-` or `presence-` channel (client events).

Other subscribers of the same stream do not receive whispers: a Turbo Streams or CableReady
subscription of that name, an application channel that streams from it without enabling whispers,
or a Pusher public channel. SSE and Durable Streams readers subscribe through `$pubsub` and follow
the same rule.

With several servers, a whisper travels between them as the remote command `whisper`, whose
payload is the whisper's stream message, on the stream's pub/sub channel (so it keeps its order
with the stream's other messages from the same server), and each server delivers it by the same
rule. A Cabby
0.5 server ignores the command. While 0.5 servers share the pub/sub with newer ones, whispers sent
through a newer server do not reach the clients of 0.5 servers, and whispers sent through a 0.5
server reach every subscriber of the stream on every server, because a 0.5 server publishes a
whisper as a transient broadcast that skips the sender's socket, which no server can tell from
such a broadcast by the application.

`--whisper_compat_0_5` (`CABBY_WHISPER_COMPAT_0_5=true`, or `whisper_compat_0_5 = true` under
`[app]`) is for upgrading from Cabby 0.5. A server with it publishes a whisper in the form 0.5
servers deliver, a broadcast to the stream that skips the sender's socket, so the clients of 0.5
servers receive it (there, every subscriber of the stream does). The broadcast carries
`"whisper": true` in its metadata, which 0.5 servers ignore and newer servers read: with or
without the setting, a newer server delivers it as any whisper, only to the subscriptions that
take whispers, never to a Turbo Streams or CableReady subscriber. Set it on the newer servers
while 0.5 servers are still running, and remove it once the last one is replaced. It is a
Cabby-only setting, off by default, and has no `ANYCABLE_*` name.

## Passwords in Redis URLs

Logs and error texts leave out the password of `--redis_url` and `--redis_sentinels`. When a
password holds characters that end its part of the URL (an `@`, a comma, a `/`, `?` or `#`), the
URL may read differently than meant, and the hosts that may hold part of it are shown as `***`
in the `Starting Redis …` records (deviation D-093). How the URL connects does not change.

In a list, a URL with credentials but no scheme after another URL with credentials may be the end
of the first one's password: everything before it is hidden. `:pw@h1:26379,:pw@h2:26379` is logged
as `[*** h2:26379]`; write the scheme on each entry to keep every host shown:

```sh
cabby --redis_sentinels='redis://:pw@h1:26379,redis://:pw@h2:26379' ...
```

Escape such characters in a password (`%40` for `@`, `%2C` for a comma) and the URL reads as
meant; Cabby then shows every host.

The same holds for `--postgres_url`: when an `@` in the password is followed by a `/` or `?`, or
sits in a `password=` value, Postgres records and errors name the server as `***` (deviation D-210).
`--rpc_host` is shown as the RPC start record shows it in `Debug` output and errors too, and a gRPC
address with a user name or password (`grpc://user:password@host:50051`) stops the server at
startup: gRPC RPC takes none.

## Redis TLS

With `rediss://` (or `valkeys://`) in `--redis_url` or in the first of `--redis_sentinels`,
Cabby connects to Redis over TLS and verifies the server's certificate: it must be signed by a CA
of the system trust store, or of `--redis_tls_ca_cert_path` when that is set, and be valid for
the host in the URL. This applies to Redis pub/sub, the `redis` and `redisx` broadcasters, the
Redis broker and, with `--redis_sentinel_tls`, the Sentinel nodes. An adapter's own Redis section
in a configuration file (`[redis_pubsub.Redis]`, `[redis_stream_broadcast.redis]`,
`[redis_pubsub_broadcast.redis]`) verifies too unless it says `tls_verify = false`.

| Setting | Flag | Variables | Configuration key | Default |
|---|---|---|---|---|
| Verify the certificate | `--redis_tls_verify` | `CABBY_REDIS_TLS_VERIFY`, `ANYCABLE_REDIS_TLS_VERIFY` | `tls_verify` under `[redis]` | `true` |
| CA certificates (PEM) | `--redis_tls_ca_cert_path` | `CABBY_REDIS_TLS_CA_CERT_PATH`, `ANYCABLE_REDIS_TLS_CA_CERT_PATH` | `tls_ca_cert_path` under `[redis]` | system trust store |
| Client certificate and key (PEM) | `--redis_tls_client_cert_path`, `--redis_tls_client_key_path` | `CABBY_REDIS_TLS_CLIENT_CERT_PATH`, `CABBY_REDIS_TLS_CLIENT_KEY_PATH` (and `ANYCABLE_*`) | `tls_client_cert_path`, `tls_client_key_path` under `[redis]` | none |

A certificate that is not accepted is logged on each connection attempt, for example
`ERR failed to connect to Redis nodeid=Q4Zm-E context=pubsub error="invalid peer certificate: UnknownIssuer"`,
or `certificate not valid for name ...` when the certificate is issued for other names; with
`--broker=redis` the server stops at startup. Give the CA with `--redis_tls_ca_cert_path` and
use a host name the certificate is issued for, or turn the check off with
`--redis_tls_verify=false`, which logs at startup:

```text
WRN Redis server TLS certificate is not verified; set --redis_tls_verify=true to enable verification
```

`skip_verify` in the URL whose scheme turns TLS on (`rediss://redis:6380?skip_verify=true`, in the
first of `--redis_url` or of `--redis_sentinels`) turns the check off as well, whatever
`--redis_tls_verify` says; startup then logs `WRN Redis server TLS certificate is not verified;
remove skip_verify from the Redis URL to enable verification` (`from the first of --redis_sentinels`
when that URL decides; `set --redis_tls_verify=true and remove skip_verify from ...` when
`--redis_tls_verify` is off too; deviation D-223).

With Sentinel, `--redis_url=rediss://mymaster --redis_sentinels=redis://sentinel:26379`
uses TLS to the master and plaintext to Sentinel. When both URLs request TLS, the master
URL decides `skip_verify`.

With Sentinel, the master's certificate is accepted when it is valid for the address the
Sentinel gives for the master, or for the host of the first `--redis_sentinels` address; see
[Sentinel and TLS](redis-broker.md#sentinel-and-tls). The client certificate is presented whether
verification is on or off.
Turn on `--redis_sentinel_tls` as well when the Sentinel nodes support TLS: the master's address
then comes over a verified connection too.

With a Redis Cluster, the certificate of every node is checked and the client certificate goes to
every node. A node given in `--redis_url` needs a certificate valid for the host there; a node the
cluster names in its slot map or in a `MOVED` redirect needs one valid for the address it announces:
its IP address, or its host name with `cluster-preferred-endpoint-type hostname`. A certificate
issued only for the name in `--redis_url` is therefore refused for nodes that announce IP
addresses. A refused node is named; at startup the connection fails with it (with `--broker=redis`
the server stops):

```text
Redis Cluster node 10.0.0.7:6380: invalid peer certificate: certificate not valid for name "10.0.0.7"; certificate is only valid for DnsName("redis.internal"); its certificate must be valid for 10.0.0.7, the address the node announces
```

A node that is refused later, for example when a slot moves to it, is logged once while the other
nodes keep serving; commands for its slots fail (the Redis broker answers those broadcasts with
501):

```text
ERR Redis Cluster node refused nodeid=Q4Zm-E context=redis node=10.0.0.7:6380 error="invalid peer certificate: ..."
```

AnyCable does not verify Redis certificates unless `--redis_tls_verify` is set; Cabby verifies
them unless it is set to `false` (deviation D-138). `cabby --print-config` writes
`tls_verify = true` or `tls_verify = false`.

## RPC concurrency

By default, each Cabby process allows up to `--rpc_concurrency` simultaneous calls (28).
Enable `--rpc_dynamic_concurrency` to use that value as the starting limit and let Cabby
adjust it as the application responds. For example, to start at 28 and cap growth at 48,
set the following in `cabby.toml`.

```toml
[rpc]
concurrency = 28
dynamic_concurrency = true
min_concurrency = 2
max_concurrency = 48
```

| Flag | Key under `[rpc]` | Default | Meaning |
|---|---|---|---|
| `--rpc_dynamic_concurrency` | `dynamic_concurrency` | `false` | Adapt the concurrency limit for gRPC and HTTP RPC |
| `--rpc_min_concurrency` | `min_concurrency` | `2` | Lowest allowed limit, at least 1 |
| `--rpc_max_concurrency` | `max_concurrency` | `0` | Highest allowed limit. Zero selects the larger of 100 and twice the starting limit |

In dynamic mode, startup and `cabby doctor` check that the starting limit falls between the
minimum and maximum, inclusive. A nonpositive `--rpc_concurrency` still falls back to 28.

Cabby adapts the limit over windows of at least 1 s and 8 completed RPC attempts using a
short-term vs long-term latency average (8-sample and 100-sample EWMAs, with running-mean
warm-up and faster decay on recovery). It increases the limit by 10%
(at least 1) when calls use at least 75% of the available slots with zero overload failures
and a latency gradient (`long / short`) of at least 0.85. It reduces the limit by 12.5%
(at least 1) when at least 25% of completed attempts fail with overload/transport errors
(excluding local session cancellations and application-level 400/401/403/404 statuses) or when
loaded calls slow down past a 0.5 gradient. gRPC `ResourceExhausted` and HTTP `429 Too Many
Requests` trigger an immediate 25% reduction, at most once per second. In dynamic mode, HTTP
429 follows the same retry schedule as `ResourceExhausted`, and the HTTP RPC idle connection
pool scales up to the effective maximum (capped at 512). Calls already running keep their slots.
Waiting calls enter in order as slots become available. See [RPC metrics](metrics.md#rpc)
for the current limit and queue size.

## RPC over TLS

An `https://` `--rpc_host` (HTTP RPC) always uses TLS, and follows `--rpc_tls_verify` and
`--rpc_tls_root_ca` whether `--rpc_enable_tls` is set or not: `--rpc_tls_verify=false` calls an
application whose certificate is not trusted. An `http://` host with RPC TLS on
(`--rpc_enable_tls`, or `--rpc_tls_root_ca`) stops the server at startup, since its calls would
be sent without TLS:

```text
--rpc_host is an http:// URL, but RPC TLS is on (--rpc_enable_tls or --rpc_tls_root_ca): the calls would be sent without TLS. Use an https:// URL, or turn RPC TLS off
```

Use an `https://` URL, or remove the TLS settings (deviation D-209).

## Request body limits

Request bodies of the HTTP broadcast endpoint and of the API are limited to 1 MiB by default;
a larger body is answered `413`. `0` turns the limit off. As in AnyCable 1.6.23:

| Setting | Flag | Variables | Configuration key | Default |
|---|---|---|---|---|
| HTTP broadcast body | `--http_broadcast_max_body_size` | `CABBY_HTTP_BROADCAST_MAX_BODY_SIZE`, `ANYCABLE_HTTP_BROADCAST_MAX_BODY_SIZE` | `max_body_size` under `[http_broadcast]` | `1048576` |
| API body | `--api_max_body_size` | `CABBY_API_MAX_BODY_SIZE`, `ANYCABLE_API_MAX_BODY_SIZE` | `max_body_size` under `[api]` | `1048576` |

The meaning of zero depends on the endpoint.

- `http_broadcast.max_body_size <= 0` and `api.max_body_size <= 0` allow unlimited request bodies.
- `ws.max_message_size <= 0` allows unlimited WebSocket message sizes.
- `pusher.max_body_size <= 0` sets a zero-byte limit. The Pusher REST API returns `413`
  for a nonempty body. Set this limit under `[pusher]` in TOML.

## Connections

A request's head (the request line and headers) may take up to 1 MiB + 4 KiB. After a request
whose head is over 64 KiB, the response says `Connection: close` and the server closes the
connection; WebSocket upgrades are not affected (D-150).
A request whose `Host` header is not `host[:port]` (a name, an IPv4 address or a bracketed IPv6
address, then an optional port up to 65535) is answered `400 Bad Request: malformed Host header`
and the connection is closed, before any endpoint sees it (D-187).
Accepted connections have TCP keep-alive: the first probe after 15 s without traffic, then one
every 15 s, and the connection is closed after 9 unanswered probes.

### Listening on all interfaces

`--host=0.0.0.0` (the Docker image's default, and the host the `fly` and `heroku` presets set)
listens on IPv4 and IPv6: one socket on the IPv6 wildcard address that takes IPv4 connections
too. An empty host does the same. It applies to every listener given that host: the main port,
the HTTP broadcast, API and Pusher REST API ports when they have their own port, and the metrics
server with `--metrics_host=0.0.0.0`. To keep IPv4 only, listen on one IPv4 address, turn IPv6 off
for the container or host (`net.ipv6.conf.all.disable_ipv6=1`), or filter IPv6 at the firewall.

On a host without IPv6 sockets (Linux started with `ipv6.disable=1`), or whose IPv6 sockets
cannot take IPv4 connections, the listener takes IPv4 only, and once it listens Cabby logs one
line at startup for each such listener, with the address it listens on (deviation D-197):

```
INF IPv6 is not available, listening on IPv4 only context=http addr=0.0.0.0:8080 error="Address family not supported by protocol (os error 97)"
```

With IPv6 turned off on the interfaces only (`net.ipv6.conf.all.disable_ipv6=1`), the socket
still listens and serves IPv4 clients, and nothing is logged. Any other failure to listen stops
the server: the port being in use, also when another program holds it on `[::]` only, or listens
on it at `0.0.0.0` or `127.0.0.1` (on every platform but Windows, macOS included). Other
hosts are listened on as given: an IPv4 address (`127.0.0.1`) on IPv4 only, `::1` on IPv6 only,
`::` on IPv4 and IPv6, a name on its first IPv4 address. Startup lines and `--print-config` show
the host as configured (`Handle WebSocket connections at http://0.0.0.0:8080/cable`).

An IPv4 client of a socket that takes both reaches it as an IPv4-mapped address
(`::ffff:192.0.2.1`); Cabby reports it by its IPv4 address (`192.0.2.1`) in `REMOTE_ADDR`, the
header RPC gets. `--max-conn` counts IPv4 and IPv6 clients against one cap, and `--idle_timeout`
and TLS apply to both alike.

### Idle keep-alive connections

An HTTP keep-alive connection that waits longer than `--idle_timeout` seconds for its next request
is closed (`CABBY_IDLE_TIMEOUT`, `idle_timeout` under `[server]`). The default is `620`; `0` keeps
idle connections open until the client closes them. The setting applies to every
listener: the main port and the HTTP broadcast, API and Pusher REST API ports. The dedicated
metrics server (`--metrics_host`) closes idle connections after 60 s whatever the setting. The
time runs only while a connection waits between requests: a request being read or answered, a
streamed response (SSE, Durable Streams), a long poll and a WebSocket connection are never closed
by it. It is a Cabby-only setting, with no `ANYCABLE_*` name.

- **Behind a load balancer**, keep the value above the load balancer's idle timeout for backend
  connections, so the load balancer closes an idle connection before Cabby does. Otherwise a
  request can arrive just as Cabby closes the connection, and the client gets a `502`. AWS ALB and
  nginx `upstream` keep-alive use 60 s by default, Google Cloud load balancers 600 s; the default
  620 is above all three. If yours keeps connections longer, raise the setting above that.
- **With `--max-conn`**, an idle connection holds its slot until it is closed. A lower value frees
  slots sooner when clients make a request and then go quiet, for example `--idle_timeout=30`
  when Cabby faces clients directly. At the cap a new connection waits for a free slot, health
  checks on the main port included, so a health check can time out while the server is full.

### Per-connection limits

Three Cabby-only limits apply to each client connection over Action Cable (WebSocket or HTTP
long polling), Pusher and SSE. Polls with the same ID share the limits. Each SSE request has
its own connection. Durable Streams reads, one subscription a request, are not limited. All are off by default (`0`); each reads only
its `CABBY_*` variable, and takes a key under `[app]` in a configuration file (deviation D-200).

| Flag | Variable | Limits |
|---|---|---|
| `--max_subscriptions_per_session` | `CABBY_MAX_SUBSCRIPTIONS_PER_SESSION` | the subscriptions a connection holds at once |
| `--client_command_rate`, `--client_command_burst` | `CABBY_CLIENT_COMMAND_RATE`, `CABBY_CLIENT_COMMAND_BURST` | the commands a connection sends: per second, and at once |
| `--whisper_rate`, `--whisper_burst` | `CABBY_WHISPER_RATE`, `CABBY_WHISPER_BURST` | the whispers and Pusher client events a connection sends: per second, and at once |

The two rates are token buckets: a connection starts with `burst` tokens, gets `rate` tokens a
second back, and keeps at most `burst`. A burst of `0` is the rate. A reconnected client, restored
or not, starts with full buckets; the subscriptions a restored session gets back cost nothing, and
count toward its cap. If the cached subscription count exceeds the current cap, Cabby refuses
the whole restore, increments `failed_session_restores_total` and authenticates the connection
afresh. A presence joined before the client reconnected is not one joined over this
connection: a `leave` of it is charged as any command, and can be refused; unsubscribing the
subscription is never refused, and still ends the presence. Each operation costs one token:

| Operation | Costs |
|---|---|
| `subscribe` (`pusher:subscribe`), a `pusher:signin` of a connection signed in already: each one, also each command of an SSE batch; a history request in it costs nothing more | a command token |
| `message`, `history`, `presence`, `join`, a command the server does not know; `unsubscribe` of a subscription the connection does not hold, `leave` with no presence its client joined | a command token |
| `unsubscribe` (`pusher:unsubscribe`) of a subscription the connection holds, `leave` of a presence its client joined over this connection | a command token when there is one: they free what the connection holds, and are never refused |
| `whisper`, a Pusher `client-*` event | a whisper token |
| `ping`, `pong`, `pusher:ping`, `pusher:pong`; the first `pusher:signin` of a connection, and the subscription to the user's channel that pusher-js makes after each sign-in | nothing |
| a message that needs a decode deeper than 128 levels (a value nested that deep in its `data`, say), whatever its command | a command token before it is decoded, which its command uses: a deep `message` or `subscribe` costs one token in all, a deep `ping` one, a deep `whisper` one with its whisper token; without one it is dropped before the decode (D-216) |

What a client gets when a limit refuses an operation:

- **Action Cable:** a subscription gets `reject_subscription`. Another command, a whisper included,
  gets nothing and counts in `failed_client_msg_total`.
- **Pusher:** a subscription gets `pusher:subscription_error` on its channel, with the data
  `{"type":"LimitReached","error":"too many subscriptions","status":429}` (`"rate limited"` when
  out of tokens); one whose signature does not verify gets `pusher:error` with code 4009, as with
  no limit. A client event gets `pusher:error` with code 4301 and counts in
  `failed_client_msg_total`. A first sign-in over the subscription cap gets `pusher:error` with
  code 4009 and the connection is closed
  ([User authentication](pusher.md#user-authentication)).
- **SSE:** a subscription gets `reject_subscription`, and the request goes on with its other
  subscriptions; once the refusals disconnect it (below), the rest of its batch is not
  subscribed, and it is answered `429 Too Many Requests` with what it got, the disconnect last.
  A request closed during its batch by something else (a remote disconnect, the server stopping)
  subscribes nothing more either, and is answered `200` with what it got.

A connection refused `3 × burst` times by one bucket within 10 s of its first refusal there is
disconnected: it gets the disconnect message with reason `rate_limited` and `reconnect: true`
(over Pusher, `pusher:error` with code 4200), and counts once in
`disconnects_total{reason="rate_limited"}` ([Disconnect metrics](#disconnect-metrics)).

At start-up, the server warns of a setting that is no limit though it looks set: a negative value,
a rate over 1000000000 a second, or a burst without its rate.

### Clients that read slowly or stop reading (SSE, Durable Streams)

The session write queue limit applies to WebSocket, HTTP long polling, SSE and Durable Streams sessions.
`--ws_max_pending_size` overrides `CABBY_WS_MAX_PENDING_SIZE`, which overrides
`ANYCABLE_WS_MAX_PENDING_SIZE`. Either variable overrides `max_pending_size` under
`[ws]`. Values are bytes, with a default of 1 MiB and `0` for unlimited.

Each SSE or Durable Streams response queues up to 1 MiB for its client, and its session keeps up
to `--ws_max_pending_size` (1 MiB) more. By default a live stream (an SSE read or a Durable
Streams SSE read) has no time limit for a client that takes no bytes (deviation D-202):

- **A client that keeps reading has no time limit.** One that reads more slowly than its stream
  sends still falls behind, and is cut at the pending limit: a client reading 8 KiB/s of a stream
  carrying 64 KiB/s, after about 40 s.
- **A client that stops reading is disconnected as too slow** once what waits for it passes the
  session's 1 MiB. Once the stream is live (its history sent), its socket has a 64 KiB send
  buffer, so that takes about 35 minutes for a stream carrying 1 KiB/s of events, about 39 s for
  64 KiB/s. The cap also means a live stream sends at most 64 KiB per network round trip (about
  640 KiB/s at 100 ms). The next request on the connection gets the socket's size back if it was
  larger; on Linux, where setting a send buffer ends its automatic sizing, it keeps the size it had
  when capped (at most twice `net.core.wmem_max`). A Linux connection usually starts below 64 KiB,
  so later requests on a connection that served a live stream, such as a catch-up read, usually
  keep the 64 KiB send buffer and its limit per round trip.
- **With `--ws_max_pending_size=0`** (no pending limit) and no `--stream_stall_timeout`, a live
  stream is closed like a finished response, after 15 s with no bytes taken while data waits, so
  what waits for a client that stops reading stays bounded. The server warns of this at start-up.

Durable Streams long polls and catch-up reads, and streams their handler finished, are closed when
the connection takes no bytes of them for 15 s (three write timeouts) while data waits. Once an SSE
stream's session closes (a disconnect, `sse_ttl`, more refused events than
`--ws_max_pending_size`), what is left of its response has 5 s from then; at shutdown, so does what
is left of every stream response, long polls and catch-up reads included. The session counts
`timeout_server_msg_total`, `failed_server_msg_total` and a `too_slow` disconnect, and the
connection is closed.

`--stream_stall_timeout=<seconds>` (`CABBY_STREAM_STALL_TIMEOUT`, `stream_stall_timeout` under
`[server]`) closes a live stream that takes no bytes for that long while data waits, as a slow
client. `0`, the default, is no limit. A negative value (no limit) and a value below 5 are warned
about at start-up. A client's system opens its receive window again only after the application has
read a step of its buffer (up to about 240 KB on Linux and about 500 KiB on macOS with the default
buffers), so a limit also cuts steady readers slower than about one step per limit. Measured with
300 s readers, and a client that stops reading with a 4 KiB receive buffer (Linux):

| `--stream_stall_timeout` | Slowest steady reader kept, Linux | macOS | Stopped reader, 1 KiB/s of events | 64 KiB/s of events |
|---|---:|---:|---:|---:|
| `15` | 12 KiB/s | 32 KiB/s | 53-70 s | 16 s |
| `30` | 6-8 KiB/s | 20 KiB/s | 79-85 s | 31 s |
| `60` | 3 KiB/s | 10 KiB/s | 109-115 s | 39 s |
| `0` (default) | every rate | every rate | about 35 min | 39 s |

At 64 KiB/s the session's 1 MiB fills within 39 s whatever the limit. With `--ws_max_pending_size=0`
and no limit set, the stopped reader (Linux, as above) was disconnected after 53-70 s at 1 KiB/s and
after 16 s at 64 KiB/s, as with `15`.

- **Behind a proxy**, the bytes the proxy accepts count as taken, and Cabby cannot see them: the
  time runs from when the proxy's buffer is full, and what the proxy holds does not count toward
  the session's limit.
- **A stream of pings only** fills a stopped client's receive buffer slowly (Linux grows it to
  several MiB as data arrives), so such a client can stay connected for hours, until the server
  has data waiting for it.

## Shutdown

On `SIGTERM` or `SIGINT` the server shuts down within `--shutdown_timeout` seconds (30 by
default). All steps share that deadline, including broker writes and pub/sub drains. A second
signal stops the wait immediately. Either cutoff can leave writes or deliveries unfinished.

| From | Until | What happens |
|---|---|---|
| the signal | `--shutdown_delay` | New connections are still accepted. The health endpoint answers `503 Service Unavailable` (`Shutting down`), so a load balancer stops sending clients |
| `--shutdown_delay` | `+ --shutdown_drain_window` | The main port's listener closes, so new connections to it are refused, health checks included. Each open session closes at a uniformly random time within the window: GraphQL sockets close with code 1001, Action Cable clients, waiting polls and SSE clients get the `server_restart` disconnect message with `reconnect: true`, Durable Streams responses end (`410` for a long poll). Each counts one `server_restart` in [`disconnects_total`](#disconnect-metrics). A session closes on schedule; it is then detached from the server, with its Disconnect call, on at most `--shutdown_pool_size` (16 by default) sessions at a time, so a slow application delays the calls, not the closing. From the start of the window every Disconnect call is made at once rather than through the rate-limited disconnect queue, including those of clients that close on their own, which the [RPC concurrency limit](#rpc-concurrency) bounds |
| the end of the drain: the end of the window, or sooner once every session it closes has closed and been detached | `--shutdown_timeout` | Long-running responses still open end, sessions still open are closed, and the Disconnect calls finish: the queued ones and the ones already in progress. They get the time left, at least `shutdown_timeout - shutdown_delay - shutdown_drain_window`; once it is over, sessions still open get no `server_restart` and no Disconnect call, and their connections end with the server |

`--shutdown_drain_window` (`CABBY_SHUTDOWN_DRAIN_WINDOW`, `shutdown_drain_window` under `[app]`)
is a Cabby-only setting, in seconds, and 0 by default: every session closes at once when the delay
ends, and the listener closes then too. With a window, the clients of a server being replaced
reconnect to the other servers spread over it, and so do the authentication calls those servers
make to the application: about N / W connections per second for N clients and a window of W
seconds, instead of N at once.

The listener that closes is the main port's: `/metrics`, the API and the Pusher HTTP API stop
accepting connections with it unless `--metrics_port`, `--api_port` or `--pusher_api_port` is set,
and so does the HTTP broadcast endpoint when it uses the main port, which it does with a broadcast
secret and no `--http_broadcast_port` (without a secret it listens on `127.0.0.1:8090`). The
servers of `--api_port` and `--pusher_api_port`, and the HTTP broadcast endpoint on a port of its
own, keep serving through the delay and the drain, and stop right after the main port's server,
before the server closes the sessions left and stops its broker. Each waits for its open requests
within what is left of `--shutdown_timeout`, which the steps after it then do not have. An endpoint
on one of those ports stops with it: `/metrics` on the port of `--api_port` or
`--pusher_api_port`, for one. The API servers answer the requests they take while they stop. The
server of `--metrics_port` stops last; an HTTP broadcast endpoint on that port stops after the
server has closed the sessions left and before the broker, waiting for its open requests, and
stops `/metrics` with it. In an embedded server the HTTP broadcast endpoint stops first, whatever
its port.

The drain closes the sessions open when it starts. A client still connecting then (its connect
call to the application, or a session restore, in progress) or an upgrade accepted just before
the listener closed joins later, and is closed with the sessions still open at the end of the
drain.

A reconnect can move a draining session to another server as soon as the session is
cached. A late write from the draining server cannot replace the moved entry.

The delay and the window together must leave at least 20 % of `--shutdown_timeout`, and at least
5 s, for the last step: with `--shutdown_timeout=40` they may take 32 s. A longer total stops the
server at startup with an error naming the three values. Without a window, the delay is not
checked.

Behind a load balancer, set the delay to at least the time the load balancer takes to take a
server out (its health check interval times its unhealthy threshold), then the window to spread
reconnects: `--shutdown_delay=10 --shutdown_drain_window=20 --shutdown_timeout=40`. Give the
container at least `--shutdown_timeout` to stop (`stop_grace_period` in Compose,
`terminationGracePeriodSeconds` on Kubernetes).

## Cabby's names for request and response headers

Each name AnyCable uses on the wire has a Cabby name next to it. The AnyCable names work as before.

| AnyCable name | Cabby name | Where |
|---|---|---|
| `X-AnyCable-Restore-Sid` | `X-Cabby-Restore-Sid` | session to restore on a WebSocket upgrade or opening poll (D-129) |
| `X-Anycable-Poll-ID` | `X-Cabby-Poll-ID` | opening response and subsequent poll requests (D-245) |
| `anycable-token.<jwt>` | `cabby-token.<jwt>` | a `Sec-WebSocket-Protocol` entry carrying the JWT (D-130) |
| `x-anycable-version` (`1.6.23`) | `x-cabby-version` (Cabby's version) | response header of the WebSocket upgrade, HTTP long polling, SSE and Durable Streams; both are sent (D-131) |
| `x-anycable-meta-<key>` | `x-cabby-meta-<key>` | HTTP RPC request headers (`sid`, `protov`); both are sent (D-132) |

When a request has both, the Cabby name wins, unless its value (or token) is empty. gRPC RPC
metadata keys (`sid`, `protov`) have no prefix and are the same for both servers.

## Metrics names

Prometheus metric names start with `anycable_go_`, and the StatsD prefix is `anycable_go.`, as in
AnyCable. `--metrics_namespace=cabby` (`CABBY_METRICS_NAMESPACE=cabby`, or `namespace = "cabby"`
under `[metrics]`) names them `cabby_clients_num` and `cabby.clients_num`; a `--statsd_prefix`
other than the default is kept. `anycable_go` and `cabby` are the only values; another one stops
the server at startup (deviation D-133). [`metrics.md`](metrics.md) lists every metric.

## Recovery metrics

Seven counters show how clients recover what they missed, through stream history and session
restores (deviation D-145). They are named like the other metrics (`anycable_go_history_requests_total`,
or `cabby_history_requests_total` with `--metrics_namespace=cabby`) and start at 0.

| Metric | Counts | Moves when |
|---|---|---|
| `history_requests_total` | Client requests for stream history | A WebSocket, HTTP polling or SSE subscription asks for history (`history` in the `subscribe` command; SSE's `history_since` or `Last-Event-ID`), a client sends the `history` command, or a Durable Streams read starts from an offset other than `now` (catch-up, long-poll or SSE) |
| `rejected_history_requests_total` | History requests that could not be served | The client gets `reject_history` (WebSocket, HTTP long polling, SSE) or `410 Gone` (Durable Streams): an unknown epoch, an offset no longer kept, a broker error |
| `history_msg_total` | Messages sent from history | A history request is answered, by the number of messages it sends (none for a Durable Streams `304 Not Modified`, or a long-poll that finds none and waits) |
| `restored_sessions_total` | Sessions restored from the session cache | A client that gives a previous session ID gets its session back (`welcome` with `"restored":true`) |
| `failed_session_restores_total` | Restores asked for that did not happen | A client gives a previous session ID and is not restored: the session is not in the cache (expired, never cached, or restored already), has an invalid restore token, exceeds the subscription cap, was disconnected remotely (D-084) or cannot be read, or the cache read fails. The client is then authenticated as a new one. A client that leaves during the restore is not counted |
| `failed_session_restores_revocation_store_total` | Restores refused because the broker could not tell its remote disconnects | Of `failed_session_restores_total`: the broker did not answer the read of the session's remote disconnects, or what it keeps is not a time, so the client was authenticated again (D-084). On SQLite, a kept value that is not a time refuses as a remote disconnect instead |
| `failed_revocation_writes_total` | Failed writes of a remote disconnect to the broker | A write failed twice (it is made once more after a failure). The HTTP broadcast endpoint and the API write a disconnect they take, and each server writes it again as it handles the command and after a cache write that raced with it, so one disconnect counts once per path that fails on each server. The server still refuses the restores itself until it restarts (D-084, D-215) |

Each request counts once, on the node that serves it. Pusher clients have no stream history or
session restore, so they move none of these counters.

## Disconnect metrics

`disconnects_total` counts the client connections the server refuses or closes, with a `reason`
label (deviation D-199). The ten reasons below are exposed from start-up, at 0, and no other value
ever appears, so the counter always has ten series. A connection counts once, for the first
reason the server had; one the client closes, or that is lost, does not count.

| `reason` | The server refuses or closes the connection when |
|---|---|
| `origin` | the WebSocket handshake (Action Cable, GraphQL or Pusher), the HTTP poll, the SSE request or the Durable Streams read comes from an origin `--allowed_origins` does not allow; the client gets `403` |
| `max_conn` | the server refuses a WebSocket connection because it is at capacity. No source yet: the server never refuses for capacity, and `--max-conn` makes new connections wait for a free slot |
| `auth_failed` | the application rejects authentication or returns an error, the RPC call fails, a GraphQL operation arrives before acknowledgement, or Durable Streams denies access to a stream (`401`) |
| `too_slow` | the client falls `--ws_max_pending_size` behind or does not take a frame within the write timeout. GraphQL closes with code 1013 when the pending byte limit is reached. Action Cable sends the `too_slow` disconnect message |
| `no_pong` | the client stops answering pings. A native pong or a GraphQL JSON pong clears the corresponding deadline until the next ping (`--pong_timeout`) |
| `invalid_frame` | the GraphQL client violates the handshake or operation protocol, a poll command exceeds `--max_message_size` or the client sends an invalid WebSocket frame (protocol error, oversized message or invalid UTF-8) |
| `rate_limited` | the client is refused `3 × burst` times within 10 s by one of its [per-connection limits](#per-connection-limits) (it gets the `rate_limited` disconnect message, free to reconnect) |
| `server_restart` | the server shuts down: GraphQL sockets close with code 1001, Action Cable clients, waiting polls and SSE clients get the `server_restart` disconnect message, Durable Streams responses end (`410` for a long-poll) |
| `remote` | a remote disconnect names the session's identifiers |
| `session_moved` | a previous connection's session was restored on another connection |

Not counted: a disconnect the application asks for in a command's reply, a session closed because
its handshake did not finish in time (`Idle Timeout`), and a Durable Streams response that ends on
its schedule (the long-poll interval, `--ds_sse_ttl`).

`rejected_clients_total` counts the connections refused before a session started: the
`origin` and `max_conn` disconnects.

In Prometheus each reason is one sample with the default tags and `reason`, labels sorted by name
(`reason` replaces a default tag of that name):
`anycable_go_disconnects_total{reason="no_pong"} 3`. StatsD sends a reason's count for the
interval when it is not 0, each reason as its own metric, `disconnects_total.<reason>`
(`disconnects_total.no_pong:3|c`), with the default tags as any metric
(`disconnects_total.no_pong:3|c|#env:prod` with `--metrics_tags=env:prod` and `datadog`): adding a
default tag keeps the names. In a default tag, a character the `--statsd_tags_format` uses to end a
tag, the tags or the line is sent as `_` (D-220).
The metrics log line and a
`--metrics_log_formatter` script name each reason `disconnects_total.<reason>`
(`disconnects_total.no_pong=3`); `--metrics_log_filter=disconnects_total` keeps all nine.

## Reserved names

`CABBY_NATS_SERVER_BIN` (or its older spelling `CABBY_NATS_SERVER`) names the `nats-server`
executable for embedded NATS; it is the only server variable that isn't a flag, apart from
`CABBY_IMAGE_DEFAULTS`, which the Docker image sets (see below). Cabby's test
harness uses `CABBY_TEST_*`, `CABBY_BENCH_*`, `CABBY_BACKEND` and `CABBY_GO_*`; no flag reads
those names.

## The Docker image's defaults

The image (`ghcr.io/cabbyhq/cabby`) sets two defaults with the `ANYCABLE_*` names:
`ANYCABLE_HOST=0.0.0.0` (so it can be reached from outside the container, over IPv4 and, where
the container has an IPv6 address, IPv6; see [Listening on all interfaces](#listening-on-all-interfaces)) and
`ANYCABLE_BROADCAST_ADAPTER=http` (so it runs without Redis). Without a secret, the HTTP broadcast
endpoint on port 8090 listens on `127.0.0.1` inside the container, so it answers only processes in
the container, and a published `-p 8090:8090` reaches nothing; add `--http_broadcast_host=0.0.0.0`
(or `-e CABBY_HTTP_BROADCAST_HOST=0.0.0.0`) to take broadcasts from outside it, or set a secret
(see [Endpoints without a secret](#endpoints-without-a-secret)). Override either default with `-e` and
either name, `CABBY_*` or `ANYCABLE_*`, or with the flag. The image lists the two defaults in
`CABBY_IMAGE_DEFAULTS="ANYCABLE_HOST=0.0.0.0 ANYCABLE_BROADCAST_ADAPTER=http"`: an `ANYCABLE_*`
variable that still holds the value listed there is the image's default, so a `CABBY_*` override
logs no conflict warning. An `ANYCABLE_*` value you set yourself, next to a different `CABBY_*`
one, still warns (deviation D-134). If a Redis URL is set but no broadcast adapter
reads from Redis, Cabby logs `WRN Redis is configured but broadcasts are HTTP only; set
CABBY_BROADCAST_ADAPTER to add redis or redisx`. With the Redis broker (`--broker=redis`), which
stores history in Redis but doesn't read broadcasts from it, the warning is `WRN broadcasts are
HTTP only; the Redis broker does not read broadcasts from Redis (set CABBY_BROADCAST_ADAPTER to
add redisx)`.

With a broker that keeps history (`memory`, `sqlite`, `nats`, `redis`, `postgres`), broadcasts through the
`redis` (PUBLISH) and `nats` adapters are delivered live but not stored in history, as in the
AnyCable server; when you set the broadcast adapters (flag, variable or configuration file) to
include them, Cabby logs `WRN broadcasts through the redis adapter are delivered live and not
stored in history; use http or redisx to keep history` (naming the adapters in use). With the
default list or a preset's, the same line is logged at debug level.

## Memory after backend outages (`MALLOC_ARENA_MAX`)

The image and the `linux-gnu` archives use glibc's allocator. glibc gives threads their own
memory arenas, up to eight per CPU the host reports, and never frees an arena, returning little
of its memory after its threads exit. While Redis, NATS or the RPC endpoint is unreachable,
commands wait and more of them run at once, so more arenas fill; the memory stays with the
process after the backend is back, and each later outage adds a little. `MALLOC_ARENA_MAX=4`
caps glibc at four arenas. The image does not set it: pass `-e MALLOC_ARENA_MAX=4`, or add it
to the deployment's environment. Hosts with fewer CPUs have a lower limit and gain less.

Measured with Redis: six 30-second freezes, two minutes apart, 500 clients and 50 broadcasts/s,
on an 18-CPU host (`--cpus 4` limits CPU time, not the arena limit, which was 144). RSS in MiB
60 s after each freeze ends; median and range of 3 runs unset, both runs with the cap; arenas
holding more than 256 KiB at the end, the main one included:

| `MALLOC_ARENA_MAX` | before | after the first freeze | after the sixth | freezes 4 to 6 add | arenas |
|---|---|---|---|---|---|
| unset | 23.9 (23.5-24.6) | 36.0 (35.2-36.1) | 44.4 (43.6-44.5) | +2.9 (2.9-3.5) | 17-22 of 144 |
| `4` | 21.7, 22.0 | 28.7, 28.8 | 31.5, 31.6 | +0.5, +0.7 | 4 |

Under steady load (1,900 clients, 500 broadcasts/s, 3 minutes, 5 runs each) total CPU and
latency stay within run-to-run range, and the run ends with less memory:

| `MALLOC_ARENA_MAX` | total cores | p50 | p99 | RSS at the end |
|---|---|---|---|---|
| unset | 0.601 (0.588-0.608) | 0.39 ms (0.39-0.41) | 0.78 ms (0.74-0.81) | 37.9 MiB (37.5-38.9) |
| `4` | 0.601 (0.588-0.611) | 0.41 ms (0.39-0.41) | 0.78 ms (0.74-0.78) | 35.7 MiB (35.5-36.5) |

## Presence and the broker

Presence (Action Cable's `join`, `leave` and `presence` commands, Pusher presence channels and
the users endpoints) is kept by the broker (`--broker`), and its reach depends on it:

| Broker | Presence |
|---|---|
| `redis` | one member list per stream for every server on the same Redis and key prefix: each user listed once, one join and one leave in the cluster (deviation D-143, [`redis-broker.md`](redis-broker.md#presence)) |
| `memory`, `sqlite` | per server: each server lists the members connected to it (SQLite keeps presence in memory only) |
| `nats`, `postgres`, none | not supported: the `presence` command answers with an error, Pusher `presence-` subscriptions fail, the users endpoints answer `501` |

`--presence_ttl` (seconds, default 15) is how long a session's presence outlives its last touch;
sessions touch every `presence_ttl / 2`. With the Redis broker, give every server the same value.

## Migrating from AnyCable

Nothing has to change: an `anycable.toml` and `ANYCABLE_*` variables keep working. When
convenient, rename the file to `cabby.toml` and the variables to `CABBY_*`; clients and the RPC
application can move to the Cabby header names above, and `--metrics_namespace=cabby` renames the
metrics. To use a valid `X-Request-ID` as the session id, set `--request_id_as_session_id` (see
[Session ids](#session-ids)). If Redis is
reached over TLS with a certificate that the system trust store does not accept or that is issued
for other names, give its CA with `--redis_tls_ca_cert_path` or set `--redis_tls_verify=false`
(see [Redis TLS](#redis-tls)). Rename all of a
deployment's variables at once, or remove the old ones, so that no stale `ANYCABLE_*` value is
left behind the warning above.
