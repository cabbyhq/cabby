# Changelog

All notable changes to Cabby are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and Cabby uses
[Semantic Versioning](https://semver.org/). Starting at 1.0.0, external configuration,
wire protocols, Prometheus metric names and storage schemas follow the 1.x compatibility
commitment in [`docs/stability.md`](docs/stability.md).

Differences from the AnyCable Go server are listed by ID in
[`compat/deviations.md`](compat/deviations.md).

## [1.4.0] - 2026-12-26

Cabby 1.4.0 is a multi-node broker, pub/sub, and multi-core contention release covering Redis,
PostgreSQL, NATS, the in-memory broker, and core server hot paths. Configuration, wire protocols,
Prometheus metrics, and storage schemas remain 1.x compatible.

### Changed

- **Redis Streams (`--broadcast_adapter=redisx`):** handled entries are acknowledged (`XACK`) and
  removed (`XDEL`) in adaptive batches up to 1,000 entries with a ~10 ms background flush timer
  (D-109, D-188). On two dedicated `c-8` machines over a private network, draining a 10,000-entry
  backlog increased from 6,038 to 122,909 entries/s (20.4×). At shutdown, if the reader has not
  finished within the shutdown budget, consumer removal is skipped with an error log (D-188).
- **Redis broker and pub/sub:** single-node instance refreshes run one at a time for broadcasts
  and history reads, Redis Cluster scripts validate stored identities and compare replication IDs
  with a single `INFO` call (D-069), presence touches are grouped per stream with individual
  fallback, and pub/sub reconciliation diffs only changed channels with pipelined `SUBSCRIBE`
  batches and numbered `PING` alignment on `UNSUBSCRIBE`.
- **PostgreSQL broker, pub/sub, and outbox:** limit trimming inspects only streams written since
  the previous completed pass's oldest open transaction (falling back to a full pass after a
  restart, reconnect, or negative/incomparable transaction age; D-071), `cabby_streams` gets
  `fillfactor = 70` unless an operator already set one, history reads return native binary arrays
  from a single pass (100 × 2 KB `/ds` reads over a private network increased from 1,018 to 1,724
  req/s, p50 6.90 → 3.64 ms, p99 18.27 → 10.05 ms), `peak` reads a single row, connections use a
  fixed-slot prepared statement cache, inline `pg_notify` batches distinct runs (D-070), and the
  outbox claimer sets its idle-in-transaction timeout once per session.
- **Memory broker, NATS broker, and catch-up:** the memory broker shards stream and session maps
  64 ways with `ArcSwap` epoch reads, compact serialized presence state (−71% RAM per member),
  a dense deadline table, batched `touch_sessions`, and shrinking stream buffers. The NATS broker
  runs a once-a-second background sweep to evict idle JetStream consumers outside the tracker lock
  with retirement fencing (D-152) and issues up to 64 concurrent `STREAM.INFO` position requests
  in input order on a drop-cleaned batch inbox (D-146). Catch-up seeds use a `BinaryHeap` with
  FIFO tie-breaking.
- **Multi-core contention:** hot counters spread across 16 padded slots behind an `ArcSwap`
  generation with cached handles on `Node`, `Session`, and `rpc::Controller`; the hub shards
  registered sessions 16 ways with per-identifier membership tracking for `find_session()`; `Node`
  collaborators use `ArcSwap`; RPC fixed barriers fast-path `try_acquire()` before touching
  `rpc_pending_num`; and `Revocations` uses ordered indexes for O(log N) expiry and eviction.

### Fixed

- With `--broker=redis`, non-transient broadcasts are stored on Redis 6.2 with
  `lua-replicate-commands no`. The broadcast script did not replicate its commands, so Redis
  refused its writes and each non-transient broadcast failed with
  `Write commands not allowed after non deterministic commands`. Redis 7 and later, and Redis 6.2
  with the default `lua-replicate-commands yes`, were not affected (D-069).
- With `--broker=nats`, idle JetStream consumers are now evicted and deleted by a background
  sweep even when no new cache misses arrive, and in-flight consumer creation and deletion
  requests are bounded and tracked through shutdown (D-152).

## [1.3.0] - 2026-12-23

Cabby 1.3.0 adds clustered Pusher channel queries and deduplicated webhooks across Redis nodes
(D-250), Pusher user authentication (`pusher:signin`), server-to-user events and cross-node
connection termination (D-251), and opt-in Pusher cache channels (`--pusher_cache_channels`,
D-252). Configuration, wire protocols, Prometheus metrics, and storage schemas remain 1.x
compatible.

### Added

- With `--broker=redis`, the Pusher channel queries (`GET /channels`, `GET /channels/<channel>`) and
  the `info` attributes of `POST /events` and `POST /batch_events` cover the subscriptions of every
  node (D-250). A node that shuts down is no longer counted; one that stops without a shutdown is
  removed after its lease. Other brokers count the answering node's subscriptions, as before. No new
  settings. The Redis user needs no additional commands.
- Pusher [user authentication](docs/pusher.md#user-authentication) (D-251): clients sign in with
  `pusher:signin` and receive the events sent to their user through
  `POST /apps/<app_id>/users/<user_id>/events` or `sendToUser` of the server libraries. A
  signed-in client can join presence channels without `channel_data`, as its user.
- `POST /apps/<app_id>/users/<user_id>/terminate_connections` closes the connections signed in as
  a user on every node (D-251).
- [Pusher cache channels](docs/pusher.md#cache-channels) with `--pusher_cache_channels`
  (`CABBY_PUSHER_CACHE_CHANNELS`, `cache_channels` in `[pusher]`), off by default (D-252). A new
  subscriber of a `cache-`, `private-cache-`, `private-encrypted-cache-` or `presence-cache-`
  channel gets the channel's last event from the broker's history right after the confirmation,
  or `pusher:cache_miss`. Add `cache_miss` to `--pusher_webhook_events` to receive a webhook for
  each miss. It requires a broker that keeps history. Without the setting these subscriptions are
  refused as before (D-204).
- For embedders, `Broker::latest_message` returns the newest unexpired message of a stream, which
  need not be subscribed to. The default implementation reads it from `history_since`. It fails
  on a broker without a history. `Broker::stream_incarnation` tells a stream from a later one of
  the same name in the same epoch; the default leaves it to the epoch.

### Changed

- With `--broker=redis`, one node sends each `channel_occupied`, `channel_vacated`, `member_added`
  and `member_removed` webhook, for the first and last subscription or user on any node (D-250).
  Before, each node reported its own. Set the same webhook options on every node. On an empty Redis,
  the first `channel_occupied` and `channel_vacated` wait until every node had time to report, 9
  seconds by default.
- When a subscription count can't be read from Redis, a channel query returns `500`, and a published
  event returns without the attribute.
- `POST /batch_events` reads only the attributes each event asks for, and one that can't be read no
  longer leaves out those of other channels. A query stops reading when its client disconnects.
- A Pusher connection that Cabby closes for good (a remote disconnect with `reconnect: false`)
  gets close code 4009 instead of 1000, so pusher-js does not reconnect (D-251).
- `pusher:signin` was an unsupported event: its decode error stopped Cabby from processing the
  connection's later commands. It now signs the client in, or closes the connection with 4009 when
  it does not verify or the connection has no subscription left under
  `--max_subscriptions_per_session` (D-251).
- Stream names starting with `_cabby_pusher_user:` or `#server-to-user-` are reserved: no client
  can subscribe to them by name over any protocol, and events sent to them are not kept in history.
  The Pusher REST API refuses the first as channels (D-251).

### Fixed

- `member_removed` is sent when a user joined on one node and the last socket left on another
  (Redis broker).

## [1.2.0] - 2026-12-21

Cabby 1.2.0 halves per-connection memory (`57.5 MB` for 10,000 idle connections, `4.5 KB` per
extra connection on Linux x86_64), bounds WebSocket read buffers after large frames, removes
DOM parsing on the broadcast hot path, and reduces allocations and lock holds across RPC,
Pusher, SSE, Durable Streams, disconnect queues, timers, and the SQLite broker. Configuration,
wire protocols, Prometheus metrics, and storage schemas remain 1.x compatible.

### Changed

- Release builds now enable full link-time optimization (`lto = "fat"`) and strip debug info
  (`strip = "debuginfo"`), reducing Linux binary size by ~8% and baseline RSS by ~1.2 MB while
  preserving panic unwinding.
- Reduce allocations in RPC calls, Pusher events and presence subscriptions, SSE and
  Durable Streams delivery, and HTTP broadcast and API requests.
- Queued Disconnect calls keep only what the call sends (session ID, request environment,
  identifiers and channels) instead of the whole session, so many sessions disconnecting at
  once take less memory. A queued call reports the session as it was when it disconnected.
- SQLite broker: large history expiries are deleted in batches to reduce write-lock hold
  times; free pages are returned incrementally in proportion to the freelist size; repeated
  writes of a session, and history beyond `history_limit`, within a batch are coalesced; and
  the write queue gives back its memory after a burst. The storage schema is unchanged.
- An idle WebSocket connection takes about half the memory: 4.5 KB per extra connection on
  Linux x86_64 (`57.5 MB` for 10,000 idle Action Cable clients, down from `112 MB` in 1.0) and
  4.9 KiB of heap instead of 10.2 KiB on macOS without TLS.
- A WebSocket connection gives back the memory of a large message once it is read. It kept a
  read buffer of up to 64 KiB until it was closed. A fragmented message whose combined size
  exceeds `ws.max_message_size` now closes with 1009 as soon as the offending fragment's
  header arrives.
- For embedders: a `node::SessionReader` is used through an `Arc`, `node::ReadPermit` is a type
  made from any `Box` instead of a `Box<dyn Send>`, and the methods of `ws::InboundHandler` take
  `self: Arc<Self>`.
- Broadcast data is checked, and re-encoded when needed, as JSON text in one pass instead of
  being parsed into a value. Data that is already the compact JSON Cabby writes is sent as it
  is, and the encoded data is shared by all the subscriptions a broadcast reaches.
- Cabby no longer builds `serde_json` with `arbitrary_precision`. Numbers in broadcast data,
  Pusher `user_id`s, GraphQL payloads and debug console test events keep the text they were
  written with, as before. A number outside the range of a 64-bit float (`1e999`) is still
  kept in broadcast data; other JSON that holds one is refused when it is read. Objects keyed
  with `serde_json`'s internal `$serde_json::private::Number` / `RawValue` markers are now
  treated as ordinary objects, matching Go.
- Server pings to non-blocking sessions (WebSocket, SSE, Durable Streams and long polling) are
  sent from the timer thread instead of the task pool, and timers are kept in a sharded wheel,
  so idle connections use fewer threads. JSON sessions pinged within the same second share one
  ping frame, and one frame answers every client ping.

## [1.1.0] - 2026-12-20

Cabby 1.1.0 adds two opt-in features: a built-in live debug console (`--debug_console`) and
GraphQL subscriptions over `graphql-transport-ws` (`--graphql`). Both are off by default and
keep existing 1.0.0 behavior unchanged.

### Added

- [GraphQL subscriptions](docs/graphql.md) over `graphql-transport-ws` (D-249). Enable
  `--graphql` for Apollo Client and other GraphQL WebSocket clients. Operations can run
  through a backend channel or receive results from signed or public streams.
- Enable a built-in [debug console](docs/debug-console.md) with `--debug_console` to watch a
  node's counters, active streams, presence and events live, and to send test events. It is off
  by default, listens on `127.0.0.1:8091` and always requires its own
  `--debug_console_secret`.

### Changed

- For embedders, `Hub::observe_subscriptions` can be called more than once: each observer
  receives every transition. `Hub::remove_session` returns whether the session was registered.

## [1.0.0] - 2026-12-18

Cabby 1.0.0 is the first stable release under the 1.x [Semantic Versioning](docs/policy.md) and
[interface stability](docs/stability.md) commitment. It locks the configuration, Action Cable
(WebSocket JSON/MessagePack/Protobuf and HTTP long polling `/lp`), Pusher v7 (REST Query API and
opt-in signed webhooks), Server-Sent Events, Durable Streams, Prometheus metric names and
SQLite/PostgreSQL v1 storage schemas across the 1.x line.

### Added

- [Migrating from Laravel Reverb](docs/migrating-from-reverb.md) and
  [Migrating from Socket.IO](docs/migrating-from-socketio.md) migration guides.
- [Resumable LLM token streaming](docs/llm-streaming.md) guide for Node.js and TypeScript over
  Durable Streams and SSE.

### Changed

- Refreshed the 5-round [benchmarks](docs/benchmarks.md) on a DigitalOcean c-16 (Xeon Platinum
  8358) against Action Cable 8.1.4.1, AnyCable 1.6.23, Soketi 1.6.1 and Laravel Reverb 1.14.0.
- Updated `compat/scripts/bench-charts.py` so the one-core ceiling chart excludes
  generator-saturated runs consistently with `compat/scripts/bench-summary.py`.

## [0.10.0] - 2026-12-18

Cabby 0.10.0 adds single-node Pusher HTTP channel queries, `info` responses on Pusher event
publishes, opt-in signed Pusher webhooks with bounded retries and destination checks, official
Pusher Node.js SDK end-to-end tests, and a five-minute migration guide for Pusher and Soketi
deployments.

### Added

- [Migrating from Pusher or Soketi](docs/migrating-from-pusher.md) covers Laravel, Node.js,
  Ruby, Python and Go. The Pusher client tests now exercise channel queries, publishing and
  signed webhooks with the official Node.js server SDK.
- Optional [Pusher webhooks](docs/pusher.md#webhooks) for a single node (D-247). Set
  `--pusher_webhook_url` to receive signed batches of channel and presence changes.
  Client events require an explicit `client_event` selection.
- Pusher REST API channel queries (D-246): `GET /apps/<app_id>/channels` (with optional
  `filter_by_prefix` and `info`) and `GET /apps/<app_id>/channels/<channel>` (with `occupied` and
  optional `info` for `subscription_count` and `user_count`), plus `info` attribute responses on
  `POST /apps/<app_id>/events` and `POST /apps/<app_id>/batch_events`.

### Changed

- Pusher REST API requests reject duplicate or non-lowercase recognized query parameters
  (`auth_key`, `auth_timestamp`, `auth_version`, `body_md5`, `filter_by_prefix`, `info`) with `401`
  (D-246).

## [0.9.0] - 2026-12-16

Cabby 0.9.0 is the pre-1.0 freeze release. It adds opt-in adaptive RPC concurrency, MessagePack
and Protobuf WebSocket wire formats, and bidirectional HTTP long polling; pins external
configuration, wire, metric and storage contracts; adds wire-parser fuzzing with stable CI corpus
replay; adds SQLite and Postgres upgrade/rollback suites from 0.3.0 onward; cleans up embedded
shutdown reference cycles; enables native Linux arm64 CI; hardens session restores, embedded NATS
peer authentication, Redis Sentinel TLS, HTTP broadcast port isolation, and shutdown/queue bounds;
and publishes security and stability policies.

### Added

- Enable [HTTP long polling](docs/configuration.md#http-long-polling) with `--poll` for
  Action Cable clients that cannot open a WebSocket. The optional `POST /lp` endpoint
  accepts commands and returns newline-delimited JSON replies.
- Enable [adaptive RPC concurrency](docs/configuration.md#rpc-concurrency) with
  `--rpc_dynamic_concurrency` to adjust the call limit as load, latency and error rates
  change. Set the range with `--rpc_min_concurrency` and `--rpc_max_concurrency` and monitor
  the current limit with `rpc_capacity_num`. The default limit stays fixed at 28.
- Action Cable WebSocket clients can negotiate [MessagePack or Protobuf](docs/configuration.md#action-cable-websocket-formats)
  in both the base and extended protocols. The extended formats support signed session
  restore and stream history. JSON retains first preference.
- `--api_host` and `CABBY_API_HOST` select the dedicated API listener address.
- [Stability at 1.0.0](docs/stability.md) describes compatibility for configuration, wire
  protocols, Prometheus metric names and storage schemas.
- `Node::weak_presenter` and `Node::weak_subscriber_handler` helpers for embedders wiring
  brokers and subscribers without keeping an `Arc<Node>` alive past shutdown.
- SQLite, Postgres and session-cache upgrade and rollback tests covering schemas from `0.3.0`
  through `0.8.0`, plus [rollback guidance for 0.8 to 0.7.2](docs/upgrading-to-0-8.md#rolling-back-to-072).
- The [security policy](SECURITY.md) explains private reporting and supported versions.
  The [versioning and compatibility policy](docs/policy.md) covers Cabby's external
  interfaces and compatibility with AnyCable.
- Fuzz targets for the parsers that read client and HTTP input: URLs and allowed origins,
  JSON nesting, WebSocket frames, JWTs, signed messages, the Pusher protocol and REST API,
  SSE and Durable Streams ([`fuzz/README.md`](fuzz/README.md)). CI replays the committed
  seed and regression inputs on every change, and a weekly workflow runs each target for a
  bounded time (`compat/scripts/fuzz-smoke.sh`).
- Startup and `cabby doctor` warn when embedded NATS cluster or gateway listeners accept
  anonymous connections on non-loopback addresses. They also warn when Pusher public channels
  share names with RPC or signed streams without `--pusher_public_channel_prefix`.
- The Helm chart includes a configurable `startupProbe` allowing about 90 seconds for startup
  by default, including Postgres schema preparation.

### Changed

- A dedicated API port without a secret now listens on `127.0.0.1` by default. Set
  `--api_host` to choose another address.
- Startup and `cabby doctor` now refuse to share a port between the HTTP broadcast endpoint
  and a listener on another host (or a dedicated `--metrics_host` listener on the same port).
  Set `--http_broadcast_host` to match the shared host, set `--broadcast_key`/`--secret`, or
  use a separate `--http_broadcast_port`.
- `--ws_max_pending_size` now overrides `CABBY_WS_MAX_PENDING_SIZE`, then
  `ANYCABLE_WS_MAX_PENDING_SIZE`, then the TOML value under `[ws]`.
- Configuration files using the reserved top-level key `apps` fail to load even without
  `--strict-config`.
- Embedded NATS routes and gateways use URL credentials or separate passwords derived from
  `--secret` or client credentials. Clusters whose nodes used different `--enats_addr` tokens
  without `--secret` will no longer connect to each other unless they share `--secret` or
  configure matching credentials on `--enats_cluster` / `--enats_cluster_routes`.
- The Fly preset derives client credentials from `--secret` when `--enats_addr` has none.
  External NATS clients publishing to the embedded server on Fly with `--secret` set now need
  credentials (set an explicit token in `--enats_addr` or broadcast over HTTP;
  [details](docs/enats.md#peer-credentials)).
- With Redis Sentinel, `rediss://` and `valkeys://` in `--redis_url` now enable TLS to the
  discovered data nodes (deployments whose data nodes do not accept TLS should use `redis://`).
  `--redis_sentinel_tls` still controls the Sentinel connections.
- Releases now require the Rust unit, conformance and NATS broker tests to pass on
  both native Linux amd64 and arm64 runners. CI runs the PostgreSQL upgrade and rollback tests
  against a live database on both Linux architectures and fails if the database URL is missing.
- Final releases require the Helm chart's `appVersion` to match the workspace version.
  Dry runs warn on a mismatch.

### Fixed

- Rust debug output masks configuration secrets, signing keys and Redis credentials.
  The API authenticator keeps its bearer token private. `--print-config` still includes secrets.
- Shutting down an embedded `Node`, `Runner`, or `HttpServer` now releases internal
  references (session and Pusher executors, drained sessions, touch queue, rate-limited
  disconnect queue, pending revocation writes, and the port server registry) so dropping the
  caller's handles frees `Arc<Node>`.
- A `DisconnectQueue` shutdown that reaches its timeout now cancels an in-flight Disconnect
  RPC call and any slot wait instead of leaving the call running (D-230).
- The server stops waiting for shutdown steps at `--shutdown_timeout` or on a second
  termination signal, even when an adapter stalls.
- After an unclean shutdown, SQLite discards cached sessions so a consumed restore token
  cannot be reused. Clean restarts still preserve unexpired sessions.
- A reconnect authenticates afresh if the cached subscriptions exceed the current
  `--max_subscriptions_per_session`.
- Session restore honors the original JWT `exp` across reconnects. At expiry the connection
  authenticates afresh. Existing cache entries without an expiration still restore.
- Each native pong clears the outstanding pong deadline until the next ping, and command
  processing resets an armed deadline to one timeout from receipt instead of accumulating
  extra time.
- NATS now limits each incoming and outgoing queue to 64 MiB. Pub/sub catch-up shares
  a 64 MiB limit across the streams of each subscriber.
- Postgres schema preparation now validates `schema_version` before running DDL or table checks
  and rejects non-numeric or non-positive values instead of ignoring or overwriting them.
- `allowed_origins` no longer allows an `Origin` with a control character (such as CR, LF
  or a tab) in its path, query or user info. AnyCable refuses these origins.
- Client messages, replies and identifiers with a field Cabby does not read, nested more
  than 10,000 levels deep, are now refused as AnyCable refuses them. They were decoded.

## [0.8.0] - 2026-12-15

Cabby 0.8.0 updates compatibility to AnyCable 1.6.23, adds signed single-use session restore
credentials with `session_moved` disconnects across all five brokers, and expands distribution
with Intel macOS archives, Debian packages with a systemd unit, a Homebrew formula generator, a
Kubernetes Helm chart, Render/Railway/Kamal deployment guides, a zero-Redis single-node guide,
and client history/`to_others` recipes.

### Added

- `--no_streams_whisper` turns off whispers on public and signed streams, even with
  `--streams_whisper`. `--no_pubsub_channel` removes the built-in channel for direct stream
  subscriptions. Both are off by default. Cabby and `cabby doctor` warn when public streams
  allow whispers ([configuration](docs/configuration.md#direct-stream-subscriptions), D-231).
- Releases now include an Intel macOS archive and Debian packages for amd64 and arm64
  with a systemd service, and release binaries strip symbols. The release script also
  generates a Homebrew formula.
- A [Helm chart](deploy/helm/cabby) for Kubernetes, [Render and Railway deployment
  guides](docs/deploy.md) and updated [Kamal examples](docs/deploy-kamal.md).
- A guide to running Cabby on one node without Redis, with the SQLite broker and HTTP broadcasts:
  a Docker Compose trial with a Grafana dashboard, then Rails 8 with Kamal and Laravel coming
  from Reverb or Pusher ([`docs/zero-redis.md`](docs/zero-redis.md)).
- Two recipes for pages that use history: reloading the state when a catch-up reports
  `{ ok: false }`, and message ids with `to_others`
  ([`docs/recipes.md`](docs/recipes.md)).

### Changed

- Cabby now supports AnyCable 1.6.23. Resumable connections receive a signed `sid` in the
  welcome. Restoring it moves the session once. A previous connection still open receives
  `session_moved` with `reconnect: true` on its next cache write or keepalive.
- With `--request_id_as_session_id`, Cabby logs a request id containing `--` and generates
  a separate session id.
- Generated session ids now use 21 ASCII letters and digits. Cabby accepts 1 to 128 ASCII
  letters, digits or `._:=+/-` in `X-Request-ID` for logging and for the optional
  `--request_id_as_session_id` setting (D-137). Pusher keeps its numeric socket id format.

### Upgrading

Upgrade every node together. Restore requires the full signed `sid`. Clients with an old id
authenticate through the application on their first reconnect after the upgrade. Store the
new welcome's `sid` for subsequent reconnects.

### Fixed

- Pusher WebSocket establishment and completion logs now show the socket id sent to the client.
- An RPC interrupted by the session closing counts as cancelled even when the transport
  returns a status error. A failed attempt before a retry still counts as a failure
  ([RPC metrics](docs/metrics.md#rpc), D-232).

## [0.7.2] - 2026-12-13

Cabby 0.7.2 answers requests on a port only once every route on it is mounted, so nothing there
gets a `404` while the server starts; starts fewer pool threads during bursts on a busy CPU; and
ends the shutdown at its timeout even while Disconnect calls are still queued. Redis pub/sub now
bounds the received messages waiting for the server, and Redis and Postgres pub/sub read the
messages they drop back from the history when all servers share it. Small fixes follow for the
SQLite drop counters, `cabby doctor` and the Redis TLS startup warnings. Nothing changes in
configuration; the new `redis_dropped_total` metric has an alert rule,
`CabbyRedisPubsubMessagesDropped`, in [`docs/monitoring`](docs/monitoring).

### Fixed

- The ports served by the server for their port (`--port`, and `--api_port`, `--pusher_api_port`
  and `--metrics_port` without a host of their own) now take requests once every route on them is
  mounted, when the main server starts (D-228): a connection made while the server starts waits
  and gets its answer once the server is up, and is closed unanswered if the start fails. Before,
  an endpoint that started its port's server early answered for the others there: with
  `--http_broadcast_port` equal to one of those ports, WebSocket upgrades, health checks and the
  metrics, SSE, Durable Streams, API and Pusher API paths on it answered `404` until their routes
  were mounted, for as long as the RPC controller took to start, and briefly so with
  `--pusher_api_port` equal to `--port` or `--api_port`. The API, Pusher API and metrics endpoints
  on such ports of their own now accept from the same moment as the main server; an HTTP broadcast
  endpoint on a port of its own still accepts as soon as it starts.
- `sqlite_dropped_total` and its per-kind counters now also count the writes the SQLite writer
  held when it panicked (the batch it was writing, or retrying after a failed write). Before, only
  the writes still queued were counted ([`docs/metrics.md`](docs/metrics.md)).
- `cabby doctor` follows a chain of links to a missing SQLite database link by link, each
  relative target taken from its own link's directory, and checks the directory of the first
  missing target, where SQLite creates the file; a loop (or more than 40 links in a row) fails the
  check. Before, it followed only the first link, so a link to a link to nothing was checked
  against the wrong file and directory.
- When a Redis certificate file (`--redis_tls_ca_cert_path`, the client certificate or key) cannot
  be read, the startup warnings about Redis TLS and the note that the Sentinel nodes are reached
  without TLS follow the URLs as they do when the files can be read: the warning that the
  certificate is not verified also follows `skip_verify` in the URL that decides TLS, and the
  warning that connections do not use TLS and the Sentinel note are given again. Before, the first
  followed `--redis_tls_verify` only, and the other two were left out.
- The command, task and hub pools start fewer threads during bursts on a busy CPU: a task queued
  while a worker woken for an earlier one has not run yet starts a thread only when the queued
  tasks outnumber the workers already woken. Before, such a task started a thread whenever no
  other worker was idle, so peak thread counts rose during broadcast fan-out on a capped CPU. A
  woken worker is also unparked once the pool's lock is released, so it no longer wakes up only to
  wait for that lock.
- The shutdown now stops waiting for the Disconnect calls still queued in the rate-limited
  disconnect queue (including that of a session a worker holds for its rate tick) at the shutdown
  timeout or a second signal (D-230), also while one of them does not return or waits for a free
  RPC slot (`--rpc_concurrency`): it goes on to its next steps, the calls after that one are not
  made, and the calls not made, that one included, are reported (`had no time to invoke Disconnect
  calls: ~<n>`). Before, such a call held the shutdown past its timeout, and a second signal did
  not end it.
- The shutdown's drain step (`--shutdown_delay` and `--shutdown_drain_window`) now fails when a
  second signal or the shutdown timeout cuts the delay or the drain short; the steps after it still
  run. A drain cut short logs `WRN drain cut short with sessions left to close or detach` with the
  sessions not closed yet, the closed ones left to detach and the calls in progress, instead of
  `drain window over with closed sessions left to detach` (D-201), and `Node::drain` returns how
  the drain ended. Before, the step returned `Ok` however it ended.
- Redis pub/sub (the subscriber and the `redis` broadcast adapter) bounds the received messages
  waiting for the server: at most 8192 messages and 64 MiB when the subscriber reads dropped
  messages back from a broker whose history all servers share (Redis, NATS, Postgres), and 64 MiB
  only otherwise (the memory and SQLite brokers, the `redis` broadcast adapter), so that a burst of
  small messages arrives late rather than lost; before, they queued without limit. Messages that
  do not fit are dropped, counted in the new `redis_dropped_total` and logged at most once a
  second. The subscriber then reads the streams whose channels they came on from the history,
  together, at most one such catch-up starting each second: while the history still holds the
  dropped messages, clients get every message once, in order; otherwise they get what is left, in
  order. The warning that a stream held too many messages while it was read is logged at most once
  a second, with `releases=<count>`, the streams let go of since the last one (those within the
  second are counted in the next line, at the latest with the catch-up's line).
- Postgres pub/sub reads back from the history the messages it dropped because the server was not
  keeping up (for the streams of the shards they came on, once the notifications received before
  the drops are delivered), and those of overflow rows that expired or could not be read, which
  now count in `postgres_dropped_total`; before, they were only counted and logged. Its queue
  holds at most 8192 notifications and 64 MiB (64 MiB only without a shared history, and for
  direct `NOTIFY` broadcasts). The warning for dropped messages is logged at most once a second,
  with their count, instead of at the 1st, 2nd, 4th, 8th, ... drop.
- Postgres pub/sub reads messages stored in the overflow table up to 8 at a time, off the
  notification path: a shard's notification waits only for the reads of earlier notifications on
  its shard, and a remote command for every read before it; before, each row was read in turn and
  every notification after it waited.
- After a pub/sub outage (D-146), a stream that got a new epoch meanwhile gets the messages it held
  from its old epoch before those read from the new one, and its position stays in the new epoch;
  before, they came after them, and a later catch-up could deliver the new epoch's messages again.
  A stream that had no message when its position was read, and whose first messages are no longer
  in the history when it is read, is reported as such (`some messages missed ... are no longer in
  the history`) and gets the messages received before the read first. A stream that dropped
  messages while the server stops no longer starts holding its live messages, which then were
  never handed over.

## [0.7.1] - 2026-12-13

Cabby 0.7.1 fixes what the 0.7.0 24-hour soak found: worker threads started during a slow RPC app
or broker now exit once the burst is over, and the `LISTEN` connection of the Postgres pub/sub and
broadcast adapter comes back within about a second of Postgres answering again. Large request
bodies are also held in memory once while they are read. Nothing changes in configuration.

### Fixed

- Idle worker threads of the command, task and hub pools now exit after a burst while traffic
  continues: work goes to the worker that went idle last, so the others reach their 30 s idle
  timeout. Before, idle workers took turns, so a pool that grew during a slow RPC app or broker
  kept its threads for as long as more than a few commands a second arrived.
- After Postgres could not be reached, the `LISTEN` connection of `--pubsub=postgres` and
  `--broadcast_adapter=postgres` now comes back within about a second of Postgres answering
  again; before, it waited for its next scheduled attempt, often several seconds later. While it
  waits more than a second after a failed connection attempt, it checks once a second whether
  Postgres takes a connection and answers `SELECT 1`; a check that gets no answer within the
  second closes its connection.
- Reading a large request body (broadcasts, the API, Pusher and SSE requests) no longer keeps all
  of its parts until the end and then copies them into a new buffer: each part is copied into one
  buffer as it arrives and freed. The buffer grows with what has arrived, up to the
  `Content-Length`, so a body that arrives in full ends in a buffer of its size. A 1 MiB body
  briefly took about 2.8 to 3.2 MB; it now takes about 1.9 to 2.1 MB.

## [0.7.0] - 2026-12-12

Cabby 0.7.0 adds per-connection limits on subscriptions, commands and whispers, a drain window that
spreads reconnects over a rolling replacement, `disconnects_total{reason}`, and `cabby doctor`,
which checks a configuration and the services it uses. With the Redis, Postgres, SQLite and NATS
brokers, remote disconnects are written to the broker, so once the write succeeds a server that
restarts does not restore the sessions they closed. Every metric is documented, with a Grafana
dashboard and Prometheus alert rules in [`docs/monitoring/`](docs/monitoring/README.md). Some
behavior changes: without a broadcast secret the HTTP broadcast endpoint listens on `127.0.0.1`
only, a server on `0.0.0.0` accepts IPv6 connections too, SSE and Durable Streams requests from an
origin `--allowed_origins` does not allow get `403`, and the Pusher REST API serves only its event,
batch and users paths. The new limits and the drain window are off by default. The entries marked
**Breaking** say who is affected and what to change, and the **Upgrade step** entry says what to
create first with the Postgres broker and `--postgres_auto_migrate=false`.

### Added

- [`docs/metrics.md`](docs/metrics.md) lists every metric with its type, labels, unit and
  meaning. [`docs/monitoring/`](docs/monitoring/README.md) has a Grafana dashboard and Prometheus
  alert rules (RPC errors, broker reconnect loops and errors, failed remote disconnect writes,
  disconnect spikes, clients dropping to zero), with unit tests. CI checks them with `promtool` and
  checks that every metric they use is exported and that every exported metric is documented.
- `cabby doctor [flags]` reads the configuration as the server does (flags, variables, the
  configuration file, presets), runs the checks the server runs before it starts (adapters, log
  and metrics settings, TLS certificate, Postgres names, disconnect rate), checks each service it
  uses and prints the startup warnings, without starting the server: the RPC application (gRPC:
  each backend's HTTP/2 answer within 5 s; HTTP: the status of a `HEAD` within the request
  timeout, a 5xx status failing; no call), Redis (single, Sentinel or Cluster, `PING`),
  PostgreSQL (`SELECT 1`), NATS (`PING`; servers that are the embedded server are not probed, but
  their credentials are read), the embedded NATS settings and its `nats-server` executable, and
  the SQLite database path (the file and its journal and lock files readable and writable, the
  directories they go in writable, a link followed as SQLite follows it; `:memory:` fails). One
  line per check (`ok` or `fail` with the reason; no credentials, the RPC host without its
  query), then a `warn` line for each warning the server logs at startup; exit code 1 when a
  check fails. The checks run at the same time. `doctor` comes first; `--help` lists it
  ([`docs/doctor.md`](docs/doctor.md)).
- [`docs/nats.md`](docs/nats.md#the-nats-brokers-copy-of-the-history) says that the NATS broker
  does not delete JetStream streams (`_ac_<stream>` stays, empty, after its history expires) and
  how to delete unused ones.
- [`docs/pusher.md`](docs/pusher.md) describes Pusher clients: a bad subscription signature gives
  `pusher:error` 4009 on the connection, which stays open; a client event that is not delivered
  gets no reply; unsubscribing leaves a presence channel at once, disconnecting after
  `--presence_ttl`.
- The configuration guide and the Kamal guide describe `MALLOC_ARENA_MAX=4` for glibc builds (the
  image and the `linux-gnu` archives) that see backend outages: across six Redis freezes, RSS
  after the sixth was 31.5-31.6 MiB with the cap and 44.4 MiB without, and freezes 4 to 6 added
  0.5-0.7 MiB instead of 2.9 MiB; under steady load total CPU and latency stayed within
  run-to-run range. The image does not set it.
- Fault scenarios: `compat/scripts/faults.sh` runs `cabby-bench soak --fault-schedule` in bounded
  containers (a Redis freeze, a Postgres sever, a Sentinel failover, the RPC application down or
  answering 500s, clients that stop reading), with the limits that `cargo xtask stress limits`
  checks. Each fault window reports its losses during and after the fault, its recovery time,
  server counters, RSS, tasks and backend connections; RSS after the fault is judged against a
  run without the fault, with the same binary, load and seed, made in the same invocation
  (`RSS_CONTROL=0` skips it for quick runs). The exit code, `fault_result` and `fault_summary`
  share one verdict for the whole run: pass, fail, or interrupted (exit code 130) for a run
  stopped before it completed
  ([`docs/stress-testing.md`](docs/stress-testing.md#fault-scenarios)).
  `compat/scripts/services.sh start sentinel` also starts the Redis Sentinel set they use.
  Development tooling; the server is unchanged.
- `disconnects_total{reason}` counts the client connections the server refuses or closes, by
  reason: `origin`, `max_conn`, `auth_failed`, `too_slow`, `no_pong`, `invalid_frame`,
  `rate_limited`, `server_restart` or `remote`. All nine series exist from start-up, at 0, and no
  other appears; a connection counts once, for the first reason, and one the client closes or that
  is lost does not count. `max_conn` has no source yet. StatsD sends each reason as the metric
  `disconnects_total.<reason>`, with the default tags as any metric, so adding a default tag keeps
  the names; the metrics log line names each series the same way (D-199,
  [`docs/configuration.md`](docs/configuration.md#disconnect-metrics)).
- `--shutdown_drain_window` (`CABBY_SHUTDOWN_DRAIN_WINDOW`, `shutdown_drain_window` under
  `[app]`, in seconds; Cabby-only, no `ANYCABLE_*` name) spreads the end of a shutdown: after
  `--shutdown_delay` the listener closes and each open session closes at a uniformly random time
  within the window (WebSocket and SSE clients get `server_restart` with `reconnect: true`,
  Durable Streams responses end), so clients reconnect to the other servers, and those servers
  authenticate them, spread over the window instead of all at once. Sessions close on
  schedule, and are detached with their Disconnect calls on at most `--shutdown_pool_size` (16 by
  default) sessions at a time. From the start of the window every Disconnect call is made at once
  rather than through the rate-limited disconnect queue; the calls left get the time left of
  `--shutdown_timeout`. The default, 0, closes every session at once, as before.
  With a window, the delay and the window must leave at least 20 % of `--shutdown_timeout` (and
  at least 5 s); a longer total stops the server at startup, naming the three values (D-201,
  [`docs/configuration.md`](docs/configuration.md#shutdown)).
- Rolling replacement: `compat/scripts/rolling.sh` runs `cabby-bench rolling` (a server replaced
  behind a load balancer while clients keep arriving) with and without a drain window, in bounded
  containers, and checks the peak of authentications on the server that takes the clients over,
  their reconnects, the Disconnect calls of the server that stops and its exit time
  ([`docs/stress-testing.md`](docs/stress-testing.md#rolling-replacement)). Development tooling.

- Per-connection limits, all off by default: `--max_subscriptions_per_session` caps the
  subscriptions a connection holds; `--client_command_rate` and `--client_command_burst` limit its
  commands (one token each; an unsubscribe of a subscription held and a leave of a presence joined
  take a token when there is one and are never refused), and `--whisper_rate` and
  `--whisper_burst` its whispers and Pusher client events, with token buckets of one token per
  operation. Each has a `CABBY_*` variable only and an `[app]` key. The limits apply to Action
  Cable, Pusher and SSE connections, an SSE request being bounded on its own; Durable Streams
  reads are not limited. A refused subscription gets `reject_subscription`, or
  `pusher:subscription_error` with status 429; an SSE request goes on with its other
  subscriptions, and one disconnected mid-batch subscribes nothing more and is answered 429 (200
  when something else, such as a remote disconnect, closed it). Other
  refused commands get nothing and count in `failed_client_msg_total`; a refused Pusher client
  event gets `pusher:error` 4301. `3 × burst` refusals by one bucket within 10 s disconnect the
  client with `rate_limited`, free to reconnect, counted in
  `disconnects_total{reason="rate_limited"}`. Settings that are no limit though they look set are
  warned of at start-up (D-200,
  [`docs/configuration.md`](docs/configuration.md#per-connection-limits)).
- `--stream_stall_timeout=<seconds>` (`CABBY_STREAM_STALL_TIMEOUT`, `stream_stall_timeout` under
  `[server]`; Cabby only, no `ANYCABLE_*` name) closes an SSE or Durable Streams live stream whose
  client takes no bytes for that long while data waits, as a slow client (D-202). `0`, the
  default, is no limit; a negative value (no limit) and a value below 5 are warned about at
  start-up. A limit also cuts steady
  readers slower than about one receive-window step per limit: with 15 s, Linux clients reading
  12 KiB/s and macOS clients reading 32 KiB/s were kept, slower ones were not. See "Clients that
  read slowly or stop reading" in [`docs/configuration.md`](docs/configuration.md).

### Changed

- The help texts of `sqlite_dropped_total` and its per-kind counters name every drop they count:
  queue overflow, writes that arrive once the writer has stopped (shutdown or a panic), writes still
  queued after a writer panic, and a final write that did not finish;
  `sqlite_dropped_session_commit_total` counts session deletes too
  ([`docs/metrics.md`](docs/metrics.md)).
- `--help` describes `--print-config` as `Print configuration, secrets included, and exit`: the
  printed file holds the secrets as set, so that it loads back
  ([`docs/configuration.md`](docs/configuration.md#configuration-file)).
- **Breaking:** `--streams_presence=false` turns presence off for public `$pubsub` streams too: a
  `join` or a `presence` command on one is then answered as on a signed stream without presence.
  Public streams always take whispers. `--print-config` writes `presence = true` or
  `presence = false` under `[streams]`, so that either loads back.
  Affected: servers with `--streams_presence=false` whose clients use presence on public streams;
  remove the setting (presence is on by default) to keep it (D-219).
- Settings the server refuses when it builds its parts stop it before it starts anything, with
  their error and without the start-up lines: an unsupported `--broker`, `--pubsub` or
  `--broadcast_adapter` name, `--broker=sqlite` without a path, a `--disconnect_rate` out of
  range, a `--postgres_schema`, `--postgres_table_prefix` or `--postgres_channel` that is not a
  valid name (with a Postgres adapter), and an `--ssl_cert` and `--ssl_key` that can't be loaded
  (deviation D-222).
- `doctor` comes first: after a flag (`cabby --config-path=cabby.toml doctor`, also
  `cabby --help doctor`) it is an error, `put doctor first` (deviation D-221).
- With Pusher enabled, the warning that WebSocket compression is not supported is logged once.
- Errors of HTTP RPC calls to a `--rpc_host` URL whose password holds a `/`, `?` or `#` name no
  host or port in their connection reasons (`dial tcp: …`, `tls: the handshake failed`), and say
  to percent-encode those characters.
- The embedded NATS server's `nats-server` is looked up on `PATH` among the files this process's
  user may run.
- **Breaking:** credentials in a `--nats_servers` URL that can't be read, an escape that isn't one
  (`%zz`), escapes that don't decode to UTF-8 text, a tab or a line break, stop the start, with an
  error that names the server without them. Before, credentials were ignored, and such a URL
  connected without any. Affected: a URL with such credentials; percent-encode the character, or
  remove them.
- **Breaking:** embedded NATS requires the credentials in `--enats_addr` of its clients
  (`nats://<token>@host:port`, or `<user>:<password>@`), Cabby's own among them; routes and gateways
  are unaffected. Before, credentials in the address were ignored. Affected: anyone with credentials
  in `--enats_addr` whose other NATS clients connect without them: the application's broadcaster,
  other Cabby nodes, or a `--nats_servers` set without them. Give those clients the same
  credentials, or remove them from the address. Cabby's clients that are refused log a warning at
  most once a minute. These stop the start: credentials that can't be read (characters not
  percent-encoded, a `,`, or credentials Cabby's clients would read otherwise from the address),
  an empty token, a password with an empty user, or a token or password that begins like a bcrypt
  hash (`$2a$10$…`); percent-encode the character, or choose another token or password. A start on
  an address another process listens on, a server of the same name included, says so. A service
  address other hosts may reach without credentials is logged at start-up. The credentials reach
  `nats-server` in a private configuration file, removed once read, never its command line; logs,
  error texts, the default server name and `Debug` output of NATS settings leave them out (D-217,
  [`docs/enats.md`](docs/enats.md#client-credentials)).
- With `--client_command_rate`, a client message that needs a decode deeper than 128 levels (a
  ping whose `data` nests that deep, say) takes a command token before it is decoded on a
  deep-nesting thread, whatever its command; its command uses that token, so a deep perform still
  costs one, and a deep ping costs one. Without a token it is dropped before the decode, counted in
  `failed_client_msg_total`. Other pings stay free
  (D-216, [`docs/configuration.md`](docs/configuration.md#per-connection-limits)).
- **Breaking:** a connection whose `connect` call is in flight when a remote disconnect of its
  identifiers arrives is closed once the application accepts it: the client gets its welcome, then
  the remote disconnect (`reason` `remote`, with the command's `reconnect`, or `true` when the
  server's record of remote disconnects is full), and the session counts in
  `disconnects_total{reason="remote"}`; the application gets the session's Disconnect call as
  usual. An SSE request gets these events in a `200` response that then ends; a Durable Streams
  read is answered `401`. A connection whose `connect` starts after the remote disconnect is
  accepted. Affected: clients that connect while their identifiers are being disconnected; they
  reconnect as after any remote disconnect, and nothing needs to change (D-213).
- **Breaking:** with Redis, NATS or Postgres pub/sub, a stream's channel (Redis channel, NATS
  subject, Postgres shard channel) carries only the messages and whispers of its streams. A message
  for another stream, or a remote command, that arrives on it is dropped, logged at debug level and
  counted in `failed_broadcast_msg_total`; the internal channel (`__anycable_internal__`, Postgres
  `<channel>_cmd`) carries remote commands and messages for any stream. Affected: tools that
  publish straight to the pub/sub service with a stream name that differs from the channel, or
  send remote commands on a stream's channel; publish each message on its stream's channel and
  remote commands on the internal channel (D-212).
- **Breaking:** The Pusher REST API serves only `POST /apps/<app_id>/events`,
  `POST /apps/<app_id>/batch_events` and `GET /apps/<app_id>/channels/<channel>/users`; other paths
  answer `404`. A request answers `401` unless `auth_key` is the application key, `auth_version`
  is `1.0` and every query parameter is signed by exactly one `auth_signature`, as the Pusher HTTP
  API defines; a query pair that does not parse (a `;` or a bad escape), and a `POST` without
  `body_md5` (refused before its body is read), are also `401`. An event names at most 100
  channels (`400` above). Affected: REST clients that post to other paths (now `404`), or that sign
  with another key or version, leave a query parameter unsigned, send more than one
  `auth_signature` or `POST` without `body_md5` (now `401`); sign with the application key as
  `auth_key`, `auth_version=1.0` and every query parameter with one `auth_signature`, send
  `body_md5` with every `POST`, and post events to `/events` or `/batch_events`. The official
  Pusher server libraries need no change (D-205).
- **Breaking:** `--request_id_as_session_id` no longer applies to Pusher connections: their socket
  id is always one the server generates, and a valid `X-Request-ID` is logged as the session's
  `request_id`. Affected: setups that chose Pusher socket ids through `X-Request-ID`; read the
  socket id from `pusher:connection_established` instead (D-206).
- **Breaking:** Pusher subscriptions to cache channels (names starting with `cache-`,
  `private-cache-`, `private-encrypted-cache-` or `presence-cache-`) are refused with
  `pusher:subscription_error` on the channel (`{"type":"UnsupportedChannel","error":"cache channels
  are not supported","status":400}`), signed or not: Cabby keeps no last event to replay to new
  subscribers. Affected: applications whose Pusher clients use such names; rename the channels
  (D-204).
- **Breaking:** without a broadcast secret, the HTTP broadcast endpoint (port 8090 by default) now
  listens on `127.0.0.1` only and logs so at startup; with a secret it listens on `--host` as
  before. The new `--http_broadcast_host` (`CABBY_HTTP_BROADCAST_HOST`, `host` under
  `[http_broadcast]`) sets the address; on a port another endpoint uses (the main port, or the API,
  the Pusher API or metrics without a host of their own) the endpoint keeps listening on `--host`.
  Affected: setups that broadcast over HTTP without a secret from another host or container, the
  Docker image included. Set a secret (`--broadcast_key` or `--secret`), or
  `--http_broadcast_host=0.0.0.0` (D-211).
- An `https://` HTTP RPC host now follows `--rpc_tls_verify` and `--rpc_tls_root_ca` without
  `--rpc_enable_tls`; before, it always verified against the system trust store (D-209).
- **Breaking:** an `http://` `--rpc_host` with `--rpc_enable_tls` or `--rpc_tls_root_ca` now stops
  the server at startup with an error; before, it started and sent the RPC calls without TLS.
  Affected: configurations that set RPC TLS with an `http://` RPC URL. Set an `https://` URL, or
  remove the TLS settings (D-209).
- CORS responses of SSE now allow `GET` and `POST` with `Last-Event-ID` and `X-JID`, and those of
  Durable Streams allow `GET` and `HEAD` with `X-Signed`, `Last-Event-ID`, `If-None-Match` and
  `X-JID`, and expose `Stream-Next-Offset`, `Stream-Cursor`, `Stream-Up-To-Date` and `ETag` to
  scripts. With `cors_headers`, the API's presence endpoint now answers preflights and sends CORS
  headers, as the publish endpoint does (D-208).
- **Breaking:** SSE requests (`GET`, and `POST` with any body type) and Durable Streams reads with
  an `Origin` that `--allowed_origins` does not allow now get `403`, as WebSocket upgrades do,
  before the application is called; they count as `disconnects_total{reason="origin"}`. With
  `--allowed_origins` set, so are those without `Origin` that a browser marks `Sec-Fetch-Site:
  cross-site`. Other requests without `Origin` and preflight requests are answered as before.
  Affected: a site's own pages that `POST` to the SSE path when the list names only other origins;
  requests with `Origin: null`, also with `*`; other clients that set `Origin`. Add the origin to
  `--allowed_origins` (D-207).
- The health endpoint answers `503 Service Unavailable` with the body `Shutting down` from the
  shutdown signal until the listener closes, that is through `--shutdown_delay`, after which health
  checks are refused with the other connections; before, it answered `200` until the listener
  closed. A load balancer that checks health now stops sending clients as soon
  as the shutdown starts (D-201).
- At shutdown, the Disconnect calls already in progress on the disconnect queue's workers are
  waited for (within `--shutdown_timeout`), as the queued ones were; before, the server could stop
  while one was in progress (D-201).
- The project now lives at [github.com/cabbyhq](https://github.com/cabbyhq), and the image is now
  `ghcr.io/cabbyhq/cabby`; `ghcr.io/danig2k/cabby` is still published for 0.7.x.
- `rejected_clients_total` now counts the connections refused before a session started (a
  WebSocket handshake from an origin that is not allowed), and its description reads `The total
  number of client connections refused before a session started`. Before, it stayed at 0 (D-199).
- A remote disconnect is now kept across restarts and across servers by every broker that keeps
  sessions (D-084): a server that restarts, or another server, refuses the restore of the
  identifiers' sessions authenticated before it, and the client is authenticated again. Before,
  only the servers running when the command arrived refused them. A restore reads the broker
  (only when the server's own record does not already refuse it), and a broker that cannot answer
  refuses the restore, counted by the new `failed_session_restores_revocation_store_total`. The
  HTTP broadcast endpoint and the API write a remote disconnect to the broker before answering
  201. When the write fails they still disconnect the sessions and answer **503**: disconnected
  now, not kept across restarts. Remote disconnects that arrive through a broadcast adapter are
  written, best effort, by every server that handles them; one that names no identifiers writes
  nothing. The brokers keep them for
  `--sessions_ttl` and 30 s under the SHA-256 of the identifiers: Redis in `<prefix>:rev:<sha256>`,
  Postgres in the new table `cabby_revocations`, SQLite in a new table of the file (which keeps
  schema version 1, so 0.6 still opens it), NATS in the KV bucket `_cabby_revocations_`. See
  [`docs/configuration.md`](docs/configuration.md#remote-disconnects) for what each broker's 201
  survives.
- **Upgrade step (Postgres with `--postgres_auto_migrate=false`):** create `cabby_revocations` and
  its index before upgrading (the statements are in
  [`docs/postgres.md`](docs/postgres.md#creating-the-tables-yourself)), and grant the role Cabby
  runs as `SELECT`, `INSERT`, `UPDATE` and `DELETE` on it. A start without the table stops with an
  error naming it. With `--postgres_auto_migrate` (the default) the first start creates it.
- A Pusher presence subscription whose `channel_data` has a number as `user_id` (as Laravel signs
  `$user->id`) now succeeds: the member's id is the number's text, so `10` and `"10"` are one
  member across sockets (D-198). Before, the subscription failed and the client got no answer.
  The signature is still checked on `channel_data` exactly as sent.
- **Breaking:** A server listening on `0.0.0.0` (`--host=0.0.0.0`, the Docker image's default,
  the `fly` and `heroku` presets, or `--metrics_host=0.0.0.0`) now accepts IPv6 connections too:
  it listens on one socket for IPv4 and IPv6. Existing deployments on `0.0.0.0` become reachable
  over IPv6 wherever the host has an IPv6 address; to keep IPv4 only, listen on one IPv4 address,
  turn IPv6 off for the container or host (`net.ipv6.conf.all.disable_ipv6=1`), or filter IPv6 at
  the firewall. Such a server now fails to start if another program holds the port on `[::]`
  (IPv6-only), where 0.6.2 started; on macOS it also fails when another program listens on the
  port at `127.0.0.1`, where 0.6.2 started and that program got the IPv4 loopback clients. On a
  host without IPv6 the server listens on IPv4 only and, once listening, logs `INF IPv6 is not
  available, listening on IPv4 only` with the address it listens on, once for each listener
  (D-197). An empty host used to fall back to IPv4 on any error listening on IPv6, and now does
  so only without IPv6; on macOS it now also fails to start when another program listens on the
  port at `0.0.0.0` or `127.0.0.1`, where 0.6.2 started. Other hosts listen as before.
- At shutdown the Redis Streams broadcaster removes its consumer with one `EVAL` script that
  checks for pending entries and removes the consumer only when there are none, keyed by the
  stream so that it runs on the stream's node of a Redis Cluster; before, `XPENDING` and
  `XGROUP DELCONSUMER` were two commands, and an entry that came between them was dropped with
  the consumer. A Redis user restricted by ACL needs `EVAL` (with `XPENDING` and
  `XGROUP DELCONSUMER`, which the script runs); when Redis refuses the script, the consumer is
  kept and `failed to remove Redis stream consumer` is logged. The script replicates its
  commands, so the removal also works on Redis 6.2 with `lua-replicate-commands no`. The warning
  `removed Redis stream consumer had pending entries` is gone (D-188,
  [`docs/redis-broker.md`](docs/redis-broker.md#redis-acl)).
- A client that presents the session ID of a session still connected no longer gets a new session
  when the old connection has gone without the server knowing, as when a phone moves to another
  network: the server pings that connection and, if nothing comes within 1 s of the ping being
  written, disconnects the old session and restores it for the new connection, about 1 s after it
  connected. A connection that answers, sends anything (even part of a message), or is busy with a
  message of the client's keeps its session, and the new connection gets a new one, as before;
  the session is then not pinged again for `--sessions_ttl` (at least 60 s). A connection not
  decided on when the new connection stops waiting (1.3 s) keeps its session too: the old session
  is never disconnected after the new connection got a new one. With the Redis, NATS and Postgres
  brokers, the server the session is connected to sends the ping, asked through pub/sub, and
  answers whether the session stays; a restore whose request no server answers within 150 ms gets
  a new session. Before that server disconnects the old session, it asks the restoring servers
  whether they still wait, and disconnects only on an answer within 150 ms; a restore that
  answers waits 450 ms longer for it, so the servers' clocks need not agree. The restore takes at
  most about 1.75 s (D-195).
- Redis pub/sub and the legacy Redis broadcaster start a reconnect within about two seconds of
  Redis answering while the engine is in backoff: during a wait longer than 1 s for the next
  attempt, each engine checks at most once a second whether Redis answers (connection setup,
  authentication and `PING` within 1 s, with the subscriber's connection settings), and the first
  `PONG` starts one early reconnect for that wait (`INF Redis answers, reconnecting before the
  scheduled attempt`). The rate is per engine, and one process can run both. The schedule and
  `max_reconnect_attempts` stay as they were, and only a confirmed subscription resets the count:
  an early reconnect that fails before its subscription is confirmed is not counted, and one still
  running when the scheduled attempt is due is that attempt, with the next wait (or giving up)
  later by as much as it started early, so the server never gives up sooner than on the schedule.
  A regular connection attempt already in progress can still take its configured timeout, and
  delivery resumes once the channels are subscribed again. Through a fault proxy that froze Redis
  for 36 s, the first delivery came 4.3 to 12.3 s after Redis answered again, and now within
  about 0.3 s; with Redis unreachable for 36 s (new connections closed), 5.2 to 28.3 s, and now
  about 0.3 s. In general a check starts up to 1 s after Redis answers (D-196,
  [`docs/delivery.md`](docs/delivery.md#after-a-pubsub-outage)).

### Fixed

- gRPC RPC over TLS (`--rpc_enable_tls`) sends its requests with the `https` scheme, which a gRPC
  server or proxy that checks the scheme requires.
- StatsD default tags (`--metrics_tags`) holding a character that the `--statsd_tags_format`
  uses to end a tag, the tags or the line (`|`, a line break, a tab, a NUL, the tag separator; with
  `influxdb` and `graphite` also `:`, a space and `=`) are sent with that character as `_`, so the
  packet keeps its form (D-220).
- At shutdown, the servers of `--api_port` and `--pusher_api_port`, and the HTTP broadcast
  endpoint on a port of its own (`--http_broadcast_port`, or on any port in an embedded server),
  stop right after the main port's server, before the server closes the sessions left and stops
  its broker, so no request reaches a stopped node. Each answers the requests it has taken while
  it stops. An HTTP broadcast endpoint on the port of `--metrics_port` stops after the sessions
  left are closed and before the broker, waiting for the requests it has taken (D-201).
- `cabby-healthcheck` sends its `GET` over HTTPS, without verifying the certificate, when
  `CABBY_SSL_CERT` and `CABBY_SSL_KEY` are set, and succeeds on a `200` only, so it fails during
  `--shutdown_delay`, when the health endpoint answers `503` (D-201).
- The Prometheus help text of `ds_requests_total` says what it counts: Durable Streams GET reads
  that passed authorization.
- Redis pub/sub: while messages arrive faster than the node handles them, a stream subscribed on
  the node is subscribed in Redis once at most three passes over the messages received, of up to
  1024 each, are handled: the pass in progress, a heartbeat's, and the subscription's own.
- Redis pub/sub: the subscriber's heartbeat (5 s after the last one ends) and its check of the
  subscriptions (10 s after the last one ends) also run while messages arrive faster than the node
  handles them, each over one pass of up to 1024 messages.
- NATS broker: broadcasts kept while JetStream is not ready yet are bounded to 64 MiB; a broadcast
  that does not fit fails (an HTTP broadcast answers `501`) and the first one is logged, and a
  shutdown frees what is kept. A broadcast made as JetStream becomes ready reports a failed
  publish (deviation D-227).
- Postgres pub/sub: the notification of a message over 7500 bytes names its stream (a name of up
  to 1024 bytes without a NUL), and a node does not read the stored message for a stream it does
  not deliver: on a local server, 1000 such messages for a stream not delivered on the receiving
  node hold the next one 151 ms, the publishing alone (deviation D-226).
- Postgres broker: a broadcast to a stream past its deadline (10 x `--history_ttl` after its last
  message) starts it again at offset 1 in a new epoch also before pruning has deleted its row, as
  [`docs/postgres.md`](docs/postgres.md#broker---brokerpostgres) describes, and a pruning pass that
  meets it meanwhile keeps the new entry (each history delete checks the locked row again)
  (deviation D-225).
- Postgres broker: trimming history beyond `--history_limit` (every 30 seconds) reads, for each
  stream with more offsets than the limit, a range of the history index, then only the entries it
  deletes, not the whole history table: with 660,000 entries in 6,000 streams beyond the limit, a
  batch of 10,000 deletes takes about 9 ms on a local server.
- SQLite broker: a session deleted while the write queue is full (a restore took it, or it was
  deleted at disconnect) is deleted from the file too: deletes wait apart, bounded by 100,000 of
  their own, and the queue drops history writes, touches and commits, never a delete. Past that
  bound the oldest delete goes, and a start within `--sessions_ttl`, or before the latest stored
  session expires, restores no session. Once the writer has stopped after a panic, writes are
  dropped and counted at once, the writer records the same at once, and the file stays locked
  until the server stops (deviation D-224).
- SQLite broker: the in-memory copy of the remote disconnects that restores read drops the expired
  ones a minute after its last sweep, on the next write or read, and gives back most of the memory
  they held.
- `skip_verify` in a Redis URL (`rediss://host:6380?skip_verify=true`) turns certificate
  verification off for the connections that use TLS, whatever `--redis_tls_verify` says, and
  startup warns about it, naming the URL's setting (deviation D-223,
  [`docs/configuration.md`](docs/configuration.md#redis-tls)).
- NATS clients present the credentials in their server URLs (`--nats_servers`): a user and a
  password (`nats://user:pass@host`) or a token (`nats://token@host`), those of the first URL in the
  list that has any, read as the URL is: an entry without a scheme (`tok@h1:4222`) as a `nats://`
  one, a user with an empty password (`alice:@`) as such, and an empty user with no password as
  none. Before,
  they connected without them ([`docs/nats.md`](docs/nats.md)). Anyone
  with credentials in those URLs notices: they are now sent. Nothing needs to change unless the
  server refuses them; then correct or remove them.
- A restore on a session's own server that stops (its client left, or its time ran out) while
  restores on other servers wait for the same probe of the session no longer ends their wait: the
  probe goes on for them, and a session whose connection does not answer is disconnected and
  restored on their server (D-218). This holds also when it stops while those restores are being
  asked whether they still wait, or just as the disconnect is decided: then they are asked first.
- A WebSocket connection whose client reads nothing holds at most one probe ping in its queue
  however many restores probe its session (D-195): a probe asked for while the ping of an earlier
  one still waits to be written shares that ping. Before, each probe queued a ping of its own past
  the queue's limit.
- The disconnect queue's workers now end before its shutdown returns, also a worker waiting for
  its turn under `--disconnect_rate`: before, such a worker stayed until its next turn, up to a
  second at the lowest rate.
- With the NATS broker, a new `--sessions_ttl` changes the TTL of the revocation bucket
  `_cabby_revocations_` in place: the remote disconnects it keeps stay, and so do settings changed
  with the NATS tools, such as more replicas on a cluster. The update needs the NATS permission
  `$JS.API.STREAM.UPDATE.KV__cabby_revocations_`. When NATS refuses it, a bucket that keeps its
  entries at least as long, or has no TTL, keeps its TTL and the server starts; a shorter one stops
  the server from starting, with an error that names the permission, and leaves the session bucket
  as it was (D-214).
- A remote disconnect that the broker fails to keep is written once more, also before the HTTP
  broadcast endpoint or the API answers; when that fails too, it is counted in the new
  `failed_revocation_writes_total`, once per write path on each server. A cache write that raced
  with a remote disconnect also writes the remote disconnect to the broker again, once for the
  sessions of one identifiers written together, so the broker keeps it as long as the server does
  (D-215).
- A pub/sub reader no longer waits for room in the remote-commands pool (D-203): when 256 remote
  disconnects are in progress and 128 more wait, as when sessions wait for a broker that does not
  answer while they disconnect, further remote disconnects join a queue that holds one of each
  identifier and `reconnect` value, for identifiers that still have a session, and the reader goes
  on with the broadcasts after them. While no pool thread can be started, only a remote disconnect
  that finds that queue empty, with no failed start in the last 100 ms, waits, to try again 100 ms
  after its failed start; while commands wait without a worker, the next session that connects or
  leaves, and the next remote disconnect, try again, at most every 100 ms. Before, those broadcasts
  waited until the pool had room.
- Postgres records and errors name the server as `***` when the hosts read from `--postgres_url`
  may be part of its password (an `@` in the password followed by a `/` or `?`, or an `@` in a
  `password=` value); before, `postgres://alice:Qx7m@Zp9L/wK4j@db:5432/app` was described as
  `Zp9L:5432/wK4j@db:5432/app`. `Debug` output of the RPC and Postgres settings and of the RPC
  controller no longer shows the passwords or the RPC secrets, and an RPC host that names no
  implementation is no longer quoted (D-210).
- A gRPC `--rpc_host` with a user name or password (`grpc://user:password@host:50051`) now stops
  the server at startup with an error that leaves them out; before, it started and kept trying to
  resolve a host name made of them (D-210).
- SSE and Durable Streams: a live stream (an SSE read or a Durable Streams SSE read) has no time
  limit for a client that takes no bytes, so a client that keeps reading keeps its stream, also
  with its 1 MiB queue full (D-202); one that reads more slowly than its stream sends still falls
  behind and is cut at the pending limit (reading 8 KiB/s of a 64 KiB/s stream, after about 40 s).
  Before, a client was disconnected when its queue stayed full for 5 s with the HTTP stack taking
  nothing. A client that stops reading is disconnected as too slow once what waits for it passes
  `--ws_max_pending_size`: about 35 minutes for a stream carrying 1 KiB/s of events, about 39 s for
  64 KiB/s, as the socket of a live stream now has a 64 KiB send buffer once its history is sent,
  until the request ends (so a live stream sends at most 64 KiB per round trip). With
  `--ws_max_pending_size=0` and no `--stream_stall_timeout`, a live stream is closed after 15 s
  with no bytes taken while data waits, so what waits stays bounded; the server warns of this at
  start-up. Long polls and catch-up reads, and streams their handler finished, are closed when the
  connection takes no bytes for 15 s while data waits, also below the queue's bound, and a client
  that reads them in steps keeps them. Once an SSE stream's session closes (a disconnect,
  `sse_ttl`), the rest of its response has 5 s, and at shutdown so does the rest of every stream
  response, long polls and catch-up reads included. Durable Streams messages held during a history
  read are shared, not copied. See "Clients that read slowly or stop reading" in
  [`docs/configuration.md`](docs/configuration.md).
- Durable Streams no longer logs `failed to encode message` for each stream's disconnect during a
  shutdown: a message a stream has no frame for is skipped without a warning.
- A duplicate subscription to a Pusher presence channel now preserves the `channel_data` from the
  original subscription. Previously, a validly signed duplicate could overwrite that data even
  though the subscription was refused.
- The Redis Streams broadcaster with a block time of 0 (`--redisx_read_block_milliseconds=0`)
  reads with `BLOCK 2000` instead of `BLOCK 0`, so a claim pass runs every 2 s on a quiet stream
  too. A pass takes up to 100 entries (`XAUTOCLAIM`'s default count) and the next continues from
  where it stopped: a few entries left pending by a server that stopped are handled within about
  4 s, and a larger backlog takes one more pass per 100 entries; before, they waited for the next
  entry published. A negative block time, which Redis refuses, counts as 0;
  before, every read failed (D-191).
- Tests: the shutdown test of the Redis Streams broadcaster with a block time of 0 checks that
  the consumer is removed on another connection than the read and that the reading connection
  closes, instead of the order in which the test's Redis server noticed the two, which its
  threads could see either way (it failed on Linux).
- With `--host=::` or an empty host, an IPv4 client is reported by its IPv4 address (`192.0.2.1`)
  in `REMOTE_ADDR`, the header RPC gets, instead of `::ffff:192.0.2.1`.
- Redis broker on a Redis Cluster: a master that stops answering no longer fails the operations on
  the other masters. A timeout keeps the connection; a new connection, opened in the background with
  a wait that doubles from 1 s to 30 s between tries (from 1 s again after a quiet 30 s), replaces
  it only when it serves every slot that timed out, as after a failover; slots that time out while
  it is opened and checked are checked on it too. For 1 s after an operation on one slot timed out,
  further operations on that slot alone fail at once instead of waiting the timeout; operations on
  several slots are still sent. A connection attempt runs to its end when the operations waiting for
  it time out, so an attempt on a slow Redis is no longer cut short and started again; reading a
  single node's instance has the operation timeout. Operations that fail at once after a failure
  read `Redis is unavailable after a failure; a new connection is being opened or will be shortly`
  (D-069).
- Redis, NATS and HTTP URLs (`--redis_url`, `--redis_sentinels`, `--nats_servers`,
  `--rpc_host`, the HTTP broadcaster): a password with an `@` and a comma, with a `/`, `?` or `#`
  before an `@`, or with a `://` no longer shows in part in error texts and logs. In a list, a
  URL with an `@` before a later one with an `@` and none of the list's schemes is hidden, and
  the later one is shown from its last `@`; so lists that carry credentials without a scheme on
  each entry (`:pw@h1:26379,:pw@h2:26379`) show their last host only: write `redis://` or
  `nats://` on each entry to keep every host shown. Three passwords still show in part, as they
  read as valid URLs: one with an `@`, a comma and `redis://` or `nats://`
  (`redis://:a@b,redis://c@host` shows `b`); one with `?client_name=` or `?master_set=` and an
  `@` in a Redis URL (`redis://:pw@h?client_name=x@host` shows the host `h`); and one with a `?`,
  a `=` and an `@` in an HTTP URL, whose host and query key names show (`http://u:pw@h/?a=b@host`
  shows `http://h/?a=***`). An HTTP URL with user info and an `@` in its query shows its query
  values as `***` in texts; requests send them as given (D-093).
- NATS pub/sub: a subscription to a stream that NATS pub/sub cannot carry (a subject pattern
  such as `chat.>`, a subject NATS reserves) is now rejected instead of confirmed without
  broadcasts; Pusher, SSE and Durable Streams clients get their usual rejection. A stream named
  like the NATS broadcaster's subject (`--nats_channel`, whether or not that broadcaster is
  enabled) is refused too, so a broadcast published on that subject no longer reaches its
  stream's subscribers twice; so is a stream named like the internal channel. The application
  has run `subscribed` for a rejected subscription and gets no `unsubscribed` for it (D-178).
- Redis pub/sub: a stream named like the internal channel (`__anycable_internal__`, under the
  channel prefix) worked before and is now refused: subscriptions to it are rejected, as its
  channel carries remote commands. A stream named like the legacy Redis broadcaster's channel
  (`--redis_channel`, whether or not that broadcaster is enabled) is refused too, so a broadcast
  published to that channel no longer reaches its stream's subscribers twice (D-194). The Redis
  broker on the same Redis stores broadcasts to such a stream and publishes nothing from its
  broadcast script.
- Redis and NATS pub/sub: a refused stream that an action's reply starts is left out, and the
  channel keeps its other streams. A cached session holding a refused stream (written by an
  earlier version) is not restored: its client connects afresh and subscribes again (D-178,
  D-194).
- HTTP server: a pipelined request head whose first bytes came in the same socket read as the
  previous request (on TLS listeners, the same read of decrypted data), or while it was served,
  gets the 5 s header timeout from the previous response, so a client that stops in the middle
  of that head is closed after 5 s without a response; before, the connection counted as idle
  and stayed open up to `idle_timeout` (620 s by default), or indefinitely with it off. A
  completed request with no bytes after it keeps the usual keep-alive behaviour, and the time
  spent serving a slow response does not count toward the next request's 5 s. Bytes in the same
  socket read as the end of a request count toward the 4 that start the timeout (1 to 3 such
  bytes start it, D-160).
- HTTP server: the 64 KiB above which a request head closes the connection after its response
  (D-150) now counts the bytes read with the end of the previous request too. While a head can
  arrive, the server reads at most 16 KiB at a time, so a head is charged its own size plus less
  than 32 KiB: heads of up to 32 KiB keep the connection, heads over 64 KiB close it, and between
  those the result can depend on where the socket reads end. A request pipelined directly behind
  a `Content-Length` body over 64 KiB is also charged the last read made while that request was
  served. Pipelined requests with small heads keep the connection however many there are, and
  repeated large uploads no longer get `Connection: close`.

## [0.6.2] - 2026-12-03

Cabby 0.6.2 changes nothing in the server: it is 0.6.1 with two tests fixed that failed on Linux
and against the reference server. Upgrading from 0.6.1 is optional.

### Fixed

- Tests: the Redis server the unit tests use sets `TCP_NODELAY`, as Redis does, so a pipelined
  reply no longer waits for a delayed TCP acknowledgement on Linux.
- Tests: a pub/sub test that shuts its subscriber down itself is no longer shut down a second
  time when it ends.

## [0.6.1] - 2026-12-03

Cabby 0.6.1 is a patch release. CORS responses allow credentials only for origins that
`allowed_origins` names, so a page on an origin let in by `*` or `https://*` can no longer read
credentialed responses (marked **Breaking** below, with who is affected and what to set). It
bounds the remaining Redis Cluster and Redis Streams waits and keeps the entries a Redis Streams
reader has taken through reconnects and shutdowns. A rejected subscription no longer leaves
channel state or presence behind, a malformed `Host` header gets a `400`, and an invalid
`--metrics_tags` entry is a configuration error instead of a crash.

### Changed

- **Breaking:** CORS responses allow credentials only for origins that `allowed_origins` (or the
  API's `cors_hosts`) names. An origin allowed through an entry `*` or `https://*` gets
  `Access-Control-Allow-Origin` with its origin, as before, but no
  `Access-Control-Allow-Credentials: true`, so a page there that asks for credentials cannot read
  the responses of SSE, Durable Streams, the HTTP broadcast endpoint, the API and the Pusher REST
  API (its browser may still send a simple request, such as a GET, with cookies; a request that
  needs a preflight is not sent). With the setting empty, responses keep
  `Access-Control-Allow-Origin: *` and no longer carry `Access-Control-Allow-Credentials`; a
  browser never lets a page that asked for credentials read a `*` answer, so nothing changes for
  pages there. An origin that an entry names (`app.example.com`, `*.example.com`,
  `https://app.example.com`) keeps `Access-Control-Allow-Credentials: true`, also when the list
  has a `*` entry too. The startup warning about every origin being allowed now also names those
  of these endpoints that take their CORS headers from `allowed_origins` and are served: SSE and
  Durable Streams when enabled, the HTTP broadcast endpoint and the Pusher REST API with
  `--http_broadcast_cors` (D-186, [`docs/configuration.md`](docs/configuration.md#allowed-origins)).

  Who is affected: pages on another origin that call these endpoints with credentials
  (`EventSource` with `withCredentials: true`, `fetch` with `credentials: "include"`) and read the
  responses while the setting has a `*` or `https://*` entry. List those pages' origins instead,
  for example `--allowed_origins=https://app.example.com` (or
  `cors_hosts = "https://app.example.com"` under `[api]`). Requests without credentials work as
  before.
- **Breaking (Rust embedding API):** `cabby_server::cli::parse_tags` returns
  `Result<HashMap<String, String>, CliError>` instead of the map, with the error above for an
  entry without a value.

### Fixed

- Opening a connection to a Redis Cluster gives up on a node that opens the connection but does
  not answer the commands that set it up (`PING`, `CLUSTER SLOTS`) after the dial timeout
  (`dial_timeout` in the URL, 5 s by default), and the connection serves the other nodes; before,
  the Redis broker and the Redis Streams broadcaster with a block time of 0 waited for the answer
  without a time limit.
- Redis broker: the start allows the connection the timeout plus one dial timeout for each step
  of opening it that waits for Redis (on a Redis Cluster: the nodes in the URL, then the masters
  the cluster names), then gives loading the scripts the timeout; before, a master that takes
  connections and never answers, in the URL and named by the cluster, failed the start with the
  defaults, since opening the connection waited for it twice
  ([`docs/redis-broker.md`](docs/redis-broker.md)).
- The Redis Streams broadcaster with a block time of 0 (`--redisx_read_block_milliseconds=0`)
  gives its group creation, claims and acknowledgements the write timeout (`write_timeout` in the
  URL), so one that Redis does not answer fails instead of waiting without a time limit. Its
  shutdown no longer waits for a group creation (D-147), and waits for a claim or acknowledgement
  up to the write timeout or 5 s, whichever is shorter, so that the entries the reader has taken
  are handled first; before, a Redis that stopped answering kept the reader waiting without a
  time limit after the shutdown, which gave up after 5 s.
- The Redis Streams broadcaster reconnects when its group creation fails other than with
  `BUSYGROUP`, also for want of an answer in time, and reports it ready only once the group exists;
  before, it carried on and reported it ready. An acknowledgement that does not reach Redis or
  gets no answer ends the batch and the reader reconnects; before, the batch went on on the same
  connection. At shutdown the consumer is removed only when no entry is pending for it, which the
  broadcaster asks with a new command, `XPENDING` (a Redis user restricted by ACL needs it;
  without it the consumer is kept at every shutdown, with a `failed to remove Redis stream
  consumer` error); before, it was removed with entries it had read or claimed but not
  acknowledged, which then no server could claim. A removal that drops entries anyway (they came
  after the check) is logged as a warning (D-188).
- When the Redis Streams broadcaster connects or reconnects, its reader first handles the entries
  pending for its consumer (an `XREADGROUP` from ID 0, which does not wait); before, they waited
  for a claim pass, which with a block time of 0 waited for a new entry (D-147).
- An answer that rejects a subscription no longer changes the session's channel state or presence:
  the channel state and the presence join it carried were kept, so later calls to the application
  (a Disconnect call carries every channel's state) and the session cache carried state for a
  channel the session was not subscribed to, and the session could join presence there. The answer
  to an unsubscribe no longer leaves channel state behind for the channel it ends. A Pusher
  `private-` or `presence-` subscription that fails no longer leaves channel state for that
  channel (D-184).
- A client that leaves during its session restore, before it is welcomed under the new id, no
  longer gets the application a Disconnect call: the client restores its session with the old id.
  The connection that was being restored still leaves the server and lets go of its streams. A
  restore that a remote disconnect closes before the welcome makes no Disconnect call either
  (D-185).
- A `--metrics_tags` entry without a value (`env` instead of `env:dev`), from the flag,
  `CABBY_METRICS_TAGS` or `ANYCABLE_METRICS_TAGS`, stopped Cabby with a panic and exit status
  101. It is now a configuration error, `invalid metrics tag "env" in --metrics_tags: expected
  key:value`, with exit status 1, like other invalid settings (D-018).
- A request whose `Host` header is not `host[:port]` (such as `Host: a b`, `Host: example.com/path`
  or a port that is not a number up to 65535) is answered `400 Bad Request: malformed Host header`
  and its connection closed, on every listener and before any endpoint sees it. Before, the value
  reached the endpoints, and the request URL given to the application was built from it. Names,
  IPv4 and bracketed IPv6 addresses, ports and absolute-form requests are accepted as before
  (D-187, [`docs/configuration.md`](docs/configuration.md#connections)).

## [0.6.0] - 2026-12-02

Cabby 0.6.0 changes some defaults: the server generates every session id, connections to Redis
over TLS verify the server's certificate, a server that loses NATS keeps reconnecting, idle HTTP
keep-alive connections are closed after 620 s, and SSE, Durable Streams and Pusher sessions get
the pending size limit. A whisper reaches only the subscriptions that take whispers. It adds a
channel prefix for Redis pub/sub and a public channel prefix for Pusher, keeps clients that do not
need the broker from waiting on one that stops answering, and fixes many smaller issues. The
entries marked **Breaking** say who is affected and how to keep the old behavior;
[Upgrading to 0.6](https://docs.cabbyhq.com/upgrading-to-0-6) walks through a rolling upgrade.

### Changed (new defaults)

- **Breaking:** the server generates every session id. A WebSocket, SSE or Durable Streams
  session gets a generated id (21 characters) and a Pusher connection a generated socket id,
  also when the request has a valid `X-Request-ID`; before, a valid `X-Request-ID` became the
  session id (and, in Pusher's `<digits>.<digits>` format, the socket id). A session id is chosen
  by the server and belongs to one connection. The request id stays
  in the logs: the session's lines name it as `request_id=` after `sid=`. Session restore
  (`X-Cabby-Restore-Sid`, `X-AnyCable-Restore-Sid`, `?sid=`) works as before (D-137).

  Who is affected: setups where a proxy or client sets `X-Request-ID` and something relies on the
  session id being that value, such as an application that looks sessions up by the request id,
  log searches that join the proxy's request id with `sid=`, or Pusher clients that pick their
  socket id through the header instead of reading it from `pusher:connection_established`. To
  keep the old behavior, set `--request_id_as_session_id` (`CABBY_REQUEST_ID_AS_SESSION_ID=true`,
  or `request_id_as_session_id = true` under `[server]`); it is a Cabby-only setting with no
  `ANYCABLE_*` name, so an `ANYCABLE_*` variable does not set it
  ([`docs/configuration.md`](docs/configuration.md#session-ids)). Other setups need no change.
- **Breaking (Rust embedding API):** `cabby_server::server::Config`, `ws::Config`, `sse::Config`
  and `ds::Config` have a `request_id_as_session_id` field (off by default),
  `server::RequestInfo` has a `request_id` field and `RequestInfo::for_session`, and
  `node::SessionOption` has a `RequestId` variant. `RequestInfo::new` generates the session id.
- **Breaking:** connections to Redis over TLS (`rediss://`, `valkeys://`) verify the server's
  certificate by default: `--redis_tls_verify` is now on. Redis pub/sub, the `redis` and `redisx`
  broadcasters, the Redis broker and, with `--redis_sentinel_tls`, the Sentinel nodes check that
  the certificate is signed by a CA of the system trust store (or of `--redis_tls_ca_cert_path`)
  and is valid for the host they connect to; an adapter's own Redis section in a configuration
  file verifies too unless it says `tls_verify = false`. Before, certificates were not checked
  unless `--redis_tls_verify` was set. A TLS connection checks who it is talking to unless told
  not to (D-138). `--help` shows `(default: true)`, and `--print-config` writes
  `tls_verify = true` (or `tls_verify = false`).

  Who is affected: deployments that connect to Redis over TLS with a certificate that neither the
  system trust store nor the configured CA accepts: self-signed certificates, certificates from
  a private CA without `--redis_tls_ca_cert_path`, and certificates whose names do not match the
  host in the URL (for example a URL with an IP address and a certificate for a host name). With
  Sentinel, the master's certificate must be valid for the address the Sentinel gives for the
  master or for the host of the first `--redis_sentinels` address; a certificate valid for
  neither is refused. With a Redis Cluster, a node given in `--redis_url` needs a certificate
  valid for the host there, and a node the cluster names needs one valid for the address it
  announces (its IP address, unless the cluster announces host names). A refused cluster node is
  named, at startup as `Redis Cluster
  node 10.0.0.7:6380: invalid peer certificate: ...; its certificate must be valid for 10.0.0.7,
  the address the node announces` and later as `ERR Redis Cluster node refused ...
  node=10.0.0.7:6380`. Otherwise such a deployment logs, for pub/sub and each Redis broadcaster,
  and again on each reconnect attempt:

  ```text
  ERR failed to connect to Redis nodeid=Q4Zm-E context=pubsub error="invalid peer certificate: UnknownIssuer"
  ERR failed to connect to Redis nodeid=Q4Zm-E context=pubsub error="invalid peer certificate: certificate not valid for name \"10.0.0.5\"; certificate is only valid for DnsName(\"redis.internal\")"
  ```

  and with `--broker=redis` the server stops at startup with `failed to start broker, cause:
  failed to start the Redis broker, cause: invalid peer certificate: UnknownIssuer`. To fix it,
  either give the CA that signed the server's certificate with `--redis_tls_ca_cert_path`
  (`CABBY_REDIS_TLS_CA_CERT_PATH`, `tls_ca_cert_path` under `[redis]`) and use a host name the
  certificate is issued for (for a cluster that announces IP addresses, certificates that carry
  the nodes' addresses), or keep the old behavior with `--redis_tls_verify=false`
  (`CABBY_REDIS_TLS_VERIFY=false`, `ANYCABLE_REDIS_TLS_VERIFY=false`, or `tls_verify = false`
  under `[redis]`), which logs `Redis server TLS certificate is not verified; set
  --redis_tls_verify=true to enable verification` at startup
  ([`docs/configuration.md`](docs/configuration.md#redis-tls)). A single Redis server whose
  certificate the system trust store accepts and that is issued for the host in the URL, as
  managed Redis services with publicly trusted certificates present it, needs no change; a
  managed Redis Cluster whose nodes announce IP addresses with certificates for its endpoint's
  name does. Plain `redis://` connections are not affected.
- The startup warning that a Redis certificate is not verified now also covers an adapter whose
  own Redis section in a configuration file (`[redis_pubsub.Redis]`,
  `[redis_stream_broadcast.redis]`, `[redis_pubsub_broadcast.redis]`) turns verification off,
  naming the section (D-081, D-138).
- **Breaking:** a server that loses NATS keeps trying to reconnect, without a limit:
  `[nats] max_reconnect_attempts` is now `-1` by default (it was 5). The broker, NATS pub/sub and
  the legacy NATS broadcaster try again at once, then after 250 ms, 2-4 s, 4-8 s, ..., at most
  30 s apart, and each logs its recovery once (`connection restored`); the messages clients missed
  meanwhile are delivered as after a short outage (D-146). A positive `max_reconnect_attempts`
  still limits the attempts in a row, and a server that uses them up now exits 1 with
  `failed to reconnect to NATS: attempts exceeded`, as it does when Redis pub/sub runs out of
  attempts. Before, a connection made 5 attempts, 0 to 2 s apart, and then stayed closed: after
  an outage of about 10 s, broadcasts with the NATS broker answered `501` until a restart, and
  nothing was logged after `connection failed`. A first connection that fails at startup now logs
  `connection failed` once (D-151).

  Who is affected: anyone whose configuration sets `max_reconnect_attempts` in `[nats]`,
  including a file written by `--print-config` of Cabby 0.5, which holds
  `max_reconnect_attempts = 5`: such a server now exits once 5 attempts in a row have failed, 15
  to 30 seconds after it lost NATS, instead of running on without it; and
  anyone who relied on a server running on without NATS once its attempts ran out. To keep trying
  for ever, remove the setting or set it to `-1`; to limit the attempts and let a supervisor
  restart the server, set a positive number ([`docs/nats.md`](docs/nats.md)).
- HTTP keep-alive connections that wait more than 620 s for their next request are closed, on
  every listener (the main port, the HTTP broadcast, API and Pusher REST API ports); before, they
  stayed open until the client closed them. The new `--idle_timeout` setting
  (`CABBY_IDLE_TIMEOUT`, `idle_timeout` under `[server]`, in seconds) sets the time. Only a
  connection waiting between requests is affected: WebSocket connections, SSE and Durable Streams
  responses, long polls and requests being read or answered are not. With `--max-conn`, idle
  connections no longer hold every slot until their clients go away. 620 s is above the idle
  timeout load balancers use for backend connections (60 s for AWS ALB and nginx, 600 s for Google
  Cloud), so they close an idle connection first. The dedicated metrics server keeps its 60 s
  (D-160).

  Who is affected: clients or load balancers that keep a connection to Cabby idle for more than
  620 s and then send another request on it without handling a closed connection, and load
  balancers whose idle timeout for backend connections is above 620 s (raise `--idle_timeout`
  above it, see [`docs/configuration.md`](docs/configuration.md#idle-keep-alive-connections)). To
  keep the old behavior, set `--idle_timeout=0` (`CABBY_IDLE_TIMEOUT=0`, or `idle_timeout = 0`
  under `[server]`); it is a Cabby-only setting with no `ANYCABLE_*` name. `--print-config` writes
  it commented out at its default.
- **Breaking (Rust embedding API):** `cabby_server::server::Config` has an `idle_timeout` field
  (seconds, 620 by default) and `server::ServerDefaults` an `idle_timeout` field (`None`: no
  limit), with `ServerDefaults::from(&server::Config)` and `ServerDefaults::new_server`, which
  apply it; `HttpServer::new` still makes a server without an idle timeout.
- SSE, Durable Streams and Pusher sessions are limited by `--ws_max_pending_size` (1 MiB by
  default), as Action Cable sessions are: a client with more than that many bytes waiting for it,
  beyond what its response or connection already holds, is disconnected as too slow and counted
  in `disconnected_slow_clients_total`. Before, these sessions kept every message a client had not
  taken, without a limit, so a client that read slowly made the server's memory grow for as long
  as it stayed connected. Pusher sessions also take `--ws_write_timeout` now; before, they always
  used 2 s, its default (D-174).

  Who is affected: SSE, Durable Streams and Pusher clients that fall more than 1 MiB behind the
  messages sent to them and catch up later; they are now disconnected and reconnect. To keep the
  old behavior, raise `--ws_max_pending_size` (`max_pending_size` under `[ws]`), or set it to 0,
  which lifts the limit for Action Cable clients too. In the Rust embedding API, `sse::Config`
  and `ds::Config` have a `max_pending_size` field (`ws::DEFAULT_MAX_PENDING_SIZE` by default),
  and `pusher::session_handler` takes the `ws::Config` its sessions get their settings from.

### Added

- `--redis_pubsub_channel_prefix` (`CABBY_REDIS_PUBSUB_CHANNEL_PREFIX`, `channel_prefix` under
  `[redis_pubsub]`) puts every Redis pub/sub channel under a prefix: a stream's channel becomes
  `<prefix>:<stream>` and remote commands travel on `<prefix>:__anycable_internal__`, in Redis
  pub/sub and in the Redis broker's broadcast script. Redis pub/sub channels belong to the whole
  Redis server, whatever database a client uses, and the Redis broker's key prefix covers keys
  only, so two applications on one Redis received each other's broadcasts, presence events and
  remote disconnect commands. With a channel prefix, a key prefix and a broadcast stream or
  channel of its own, an application shares a Redis with others and stays apart from them. Every
  server of one application sets the same prefix. Unset (the default), the channels are the stream
  names and `__anycable_internal__` as before, so Cabby 0.5 and AnyCable servers share pub/sub
  with it. With a prefix, a Redis ACL user needs the channels `&<prefix>:*` instead of `&*`. It
  is a Cabby-only setting with no `ANYCABLE_*` name
  ([`docs/redis-broker.md`](docs/redis-broker.md#two-applications-on-one-redis)).
- `--pusher_public_channel_prefix` (`CABBY_PUSHER_PUBLIC_CHANNEL_PREFIX`, `public_channel_prefix`
  under `[pusher]`) limits the public channels a Pusher client may subscribe to: with it set, a
  `pusher:subscribe` to a public channel whose name does not start with the prefix is refused
  with `pusher:error`, as for a private channel with a bad signature. A public Pusher channel is a
  stream, and public channel names share the stream names of Action Cable channels, signed streams
  and Turbo Streams; the setting keeps Pusher clients to the streams the application broadcasts
  Pusher events to (for example `public-`). Empty, the default, changes nothing. It is a
  Cabby-only setting with no `ANYCABLE_*` name, and the Rust embedding API's `pusher::Config` has
  a `public_channel_prefix` field (D-168,
  [`docs/configuration.md`](docs/configuration.md#pusher-public-channels)).
- A startup warning when the Turbo Streams or CableReady key is the `$pubsub` key (no
  `--turbo_streams_secret` or `--cable_ready_secret` of its own, or the same value) while signed
  `$pubsub` streams have presence (on by default) or whispers (`--streams_whisper`): with one key,
  a Turbo Streams or CableReady signed name is also a `$pubsub` signed name, so a page that renders
  it lets its viewer join that stream's presence, read its members and, with whispers, whisper to
  its subscriptions that take whispers. The warning names the setting that gives the channel a key
  of its own
  ([`docs/configuration.md`](docs/configuration.md#one-key-for-pubsub-turbo-streams-and-cableready)).
- **Breaking:** a whisper reaches only the subscriptions that take whispers on its stream: those
  whose whisper stream is that stream (a `$pubsub` subscription with `--streams_whisper`, a public
  stream, an application channel that enables whispers on the stream, a Pusher private or presence
  channel), and never the sender. Before, a whisper went to every subscriber of the stream as an
  ordinary message, whichever channel it subscribed through: a Turbo Streams or CableReady
  subscription of the same name, or an application channel streaming from the stream without
  whispers, received it as if the server had broadcast it. Between servers a whisper now travels
  as the remote command `whisper` on the stream's channel, and every server delivers it by the
  same rule (D-155, [`docs/configuration.md`](docs/configuration.md#whispers)).

  Who is affected: applications whose clients read whispers through a subscription that does not
  take whispers itself, such as a channel that streams from a stream other clients whisper to
  through `$pubsub`: enable whispers on that subscription (`stream_from name, whisper: true`).
  While 0.5 and upgraded servers share a pub/sub, a 0.5 server ignores the new command, so whispers
  sent through upgraded servers do not reach the clients of 0.5 servers, and whispers sent through
  0.5 servers still reach every subscriber on every server (they look like a transient broadcast
  that skips one socket). Set `--whisper_compat_0_5` (`CABBY_WHISPER_COMPAT_0_5=true`, or
  `whisper_compat_0_5 = true` under `[app]`; Cabby-only, no `ANYCABLE_*` name) on the upgraded
  servers until the last 0.5 server is replaced, then remove it: an upgraded server with it
  publishes whispers in the form 0.5 servers deliver, with `"whisper": true` in the metadata, which
  0.5 servers ignore and upgraded servers read, so upgraded servers still deliver those whispers
  only to the subscriptions that take whispers.

### Changed

- With the Redis broker on a key prefix other than the default (`--redis_broker_key_prefix`),
  Redis pub/sub and no `--redis_pubsub_channel_prefix`, the server logs once at startup: `WRN the
  Redis broker's key prefix separates this application's keys, not its Redis pub/sub channels; to
  share one Redis with another application, set --redis_pubsub_channel_prefix on every server of
  this application`.
- **Breaking:** `none` turns the Turbo Streams and CableReady keys off and is refused for the API
  key. With `--turbo_streams_secret=none` (or `--cable_ready_secret=none`, their variables and
  configuration keys), every Turbo Streams (or CableReady) name is rejected, with no fallback to
  the streams secret or `--secret`; before, `none` was the key itself, so names signed with the
  string `none` were accepted. `--api_secret=none` (`CABBY_API_SECRET`, `secret` under `[api]`)
  stops the server at startup naming the flag; before, `POST /api/publish` took
  `Authorization: Bearer none` (D-158). Who is affected: setups that signed names or API
  requests with the literal key `none`; give those a real key. `docs/configuration.md` lists every
  setting `none` applies to ([Secrets and `none`](docs/configuration.md#secrets-and-none)).
- The Postgres broker (`--broker=postgres`) gives each stream an epoch of its own, stored in a new
  `epoch` column of `cabby_streams`. The first upgraded server to start adds the column; with
  `--postgres_auto_migrate=false`, run the statement in
  [Upgrading from 0.5](docs/postgres.md#upgrading-from-05) first, or the server stops at startup
  naming it. Streams that exist at the upgrade keep their epoch. Restart every server within one
  upgrade: while both versions run, a stream first written by an upgraded server carries two
  epochs, and clients moving between them are told their position is unknown.
- The debug line `no subprotocol negotiated` masks the token of a `cabby-token.<jwt>` or
  `anycable-token.<jwt>` entry in the client's `Sec-WebSocket-Protocol` header, as the log filter
  masks other secrets (`client="actioncable-v1-json, cabby-token.ey***Iz"`); before, the whole
  header was written, token included. The protocol names and the other entries are logged as
  sent. With `CABBY_FILTER_LOGS=false` the header is logged unmasked (D-161).
- When the WebSocket endpoint accepts every origin (`allowed_origins` empty, the default, or with a
  `*` entry), startup logs a warning that pages on any site can open WebSocket connections in a
  user's browser, with the user's cookies, naming the setting: `WRN allowed_origins allows every
  origin: ... Set allowed_origins (--allowed_origins, CABBY_ALLOWED_ORIGINS) to your application's
  origins to silence this warning context=config`. With `--public`, the public mode warning says
  it instead of a second line. No default changes
  (D-162, [`docs/configuration.md`](docs/configuration.md#allowed-origins)).
- Without a secret, the HTTP broadcast endpoint and the API are announced at warn level, with what
  they accept: `WRN Accept broadcast requests at http://0.0.0.0:8090/_broadcast (no authorization):
  anyone who can reach it can broadcast to any stream and disconnect clients; set --broadcast_key
  or --secret to require authorization` and `WRN Handle API requests at ... (no authorization):
  anyone who can reach it can broadcast to any stream, disconnect clients and read presence; set
  --api_secret or --secret to require authorization`. Before, both were info lines ending in
  `(no authorization)`. With authorization the lines are unchanged. No default changes
  (D-163, [`docs/configuration.md`](docs/configuration.md#endpoints-without-a-secret)).
- A session is restored once, and only after it has gone. With the extended protocol and a
  broker that keeps sessions, a restore (`?sid=`, `X-Cabby-Restore-Sid`,
  `X-AnyCable-Restore-Sid`) now takes the session's state from the cache: a later connection with
  the same id, or a second one at the same moment, gets an ordinary new session (the
  application's `connect` is called; the client subscribes again and asks for history). A
  connection that presents the id of a session still connected gets a new session too; with the
  Redis, NATS and Postgres brokers this holds across servers. Before, an id restored any number of
  connections for the whole `--sessions_ttl`, the connected one's included. Rolling restarts
  restore as before, since a server disconnects its sessions when it stops. A server killed
  without disconnecting its sessions leaves them unrestorable until `--sessions_ttl` passes: their
  clients get new sessions, and history requests still bring back what they missed. A client that
  leaves during its restore, before it is welcomed under the new id, restores with the old id
  again; when a disconnect cannot write the entry, the server writes it again after 1 s, 2 s,
  4 s, ... within `--sessions_ttl`
  (D-156, [`docs/configuration.md`](docs/configuration.md#session-restore)).
- The application's first join on a subscription replaces presence the client set there. A
  client that joined a stream's presence with its own `join`, on a channel that enables presence,
  before the application joined it, kept the id it chose: the application's join failed (`WRN
  failed to process presence ... err="presence ID mismatch"`), and since 0.5.9 the client's own
  `leave` was refused too, so that id stayed listed until the client unsubscribed. Now the
  application's join removes the client's presence (members get its `leave` when the session was
  its user's last) and adds the application's (members get its `join`), in that order, with the
  memory, SQLite and Redis brokers (across servers with Redis). A later application join with
  another id is refused as before (D-157).
- In builds with the `mruby` feature, `ENV` is read-only in scripts (`--metrics_log_formatter`):
  `ENV['NAME'] = value`, `ENV.store`, `ENV.delete` and `ENV.clear` raise `NoMethodError`. They
  changed the process environment while other threads of the server read it. Reading `ENV` works
  as before (D-166, [`docs/mruby.md`](docs/mruby.md#memory-safety-model)).
- With JWT identification (`--jwt_secret`) and the token in the query string (`?jid=`), the
  session URL (the request's scheme, `Host` header and target) must parse as a URL. A request with
  a malformed `Host`, such as `host:abc` (a port that is not a number) or `[::1` (no closing
  bracket), is disconnected with `Auth Error`, and the authentication error names the URL and the
  reason (`parse "http://host:abc/cable?jid=...": invalid port ":abc" after host`). Before, the
  token was read from the query of such a URL. Tokens in the JWT header or a `cabby-token.<jwt>`
  subprotocol, and requests with a valid `Host`, are not affected.
- NATS pub/sub does not subscribe to or publish on a stream whose name NATS would take as a subject
  pattern (`*` or `>` as a whole dot-separated token, as in `chat.>`) or that starts with `$` (the
  subjects NATS reserves) or `_ac_` (the NATS broker's stream history). A subscription to such a
  stream is logged as `ERR failed to subscribe` with the reason, and its clients get no broadcasts
  (D-178, [`docs/nats.md`](docs/nats.md#stream-names-and-nats-subjects)). Names with dots, and with
  `*` or `>` inside a token, work as before; names with a blank or an empty token, which NATS
  refuses, are refused the same way.

### Fixed

- The server's listeners queue as many connections waiting to be accepted as the system allows
  (on Linux `net.core.somaxconn`, 4096 on current kernels); before, the queue held 128, so when
  more clients connected at once (a reconnect burst after a deploy or a network outage), the
  connection attempts past the queue were dropped and those clients connected only after a
  retry, a second or more later.
- A server listening on the IPv6 wildcard address (an empty `--host`, or `--host=::`) takes IPv4
  connections too on hosts whose IPv6 sockets are IPv6-only by default (Linux
  `net.ipv6.bindv6only=1`); before, it took IPv6 connections only there.
- A `--max-conn` (`[server]` `max_conn`) above 2^61 starts the server, without a practical
  connection cap; before, the server stopped at startup with a panic.
- An SSE or Durable Streams SSE client that reads slowly keeps its connection while it reads: the
  5-second write timeout starts again whenever the client takes some of the data waiting for it.
  Before, a client that kept reading, but too slowly to make room for the next event within 5
  seconds, was disconnected as if it had stopped reading (D-031, D-141).
- A Durable Streams long poll whose poll interval ran out while a message for it was being written
  is answered with that message. Before, it could be answered `200` with an empty body and without
  the `Stream-Next-Offset` header.
- A generated Pusher socket id is two random 64-bit numbers, in the `<digits>.<digits>` format as
  before (D-167): every connection gets an id of its own however many connect at once, which
  presence channels and the REST API's `socket_id` exclusion rely on. Before, it was the current
  second and a number up to 1,000,000.
- With the Redis broker and several servers, a client that restored its session on another server
  could appear twice in a stream's presence: the server it left touched the previous session's
  presence at the disconnect, and when that touch reached Redis after the restore it added the
  previous session back, announced a join, and kept it until it expired (D-143). The restore now
  records the previous session for 2 x `presence_ttl` + 60 seconds, and a late touch of it adds
  nothing; the server it left stops touching it.
- With the Postgres broker, a stream that got no message for 10 × `--history_ttl` and then got
  messages again reused the offsets of its earlier messages, so one position named two messages: a
  client returning with an earlier position was sent the new messages as its missed history, and
  a server catching up after a pub/sub outage could miss the stream's messages or drop live ones.
  Such a stream now starts again at offset 1 in a new epoch, and earlier positions are reported
  as unknown. History rows left from an earlier run of a stream are never served.
- The NATS broker kept using JetStream consumers that NATS had deleted. After a server's link to
  NATS stalled for about 35 seconds without breaking, or its connection stayed down that long, the
  server's copy of a stream stopped without a word: history requests were confirmed without the
  later messages, and the catch-up after a pub/sub outage (D-146) delivered none of them. The
  consumer is now made again from the message after the last one copied, and meanwhile history
  requests for the stream are rejected rather than confirmed with messages missing. Messages NATS
  no longer has (history limit or TTL) make the copy start again after them, so older history is
  rejected. The consumer of a stream that clients on the server are still subscribed to is no
  longer dropped after `--history_ttl`, and a later subscriber makes a consumer that a failed
  first attempt left missing; while NATS keeps refusing it, a subscriber starts another attempt
  at most every 5 seconds, in the background, and is confirmed without waiting for it (D-152).
- After NATS lost its JetStream data (restarted without its store), every broadcast to a stream
  in use failed with `501`, logged at no level, for as long as the stream stayed in use. The
  stream is now made again and the broadcast sent once more; the session bucket is made again, the
  servers get a new epoch and offsets start again at 1. A failed broadcast is logged
  (`failed to add message to JetStream stream`), and so are consumers and streams made again
  ([`docs/nats.md`](docs/nats.md#the-nats-brokers-copy-of-the-history)).
- Broadcasts sent while a hub gate's queue is full no longer stop the server's other connections.
  A broadcaster (an HTTP broadcast, an API or Pusher REST publish, a pub/sub subscriber) that waits
  for room in the queue now hands its I/O thread's other work to another thread meanwhile; before,
  as many concurrent broadcasts as the I/O runtime has threads stopped every connection's reads and
  writes until the gate caught up, so pings stalled and clients that read normally were
  disconnected as too slow. Broadcasters of the same stream waiting behind it, and remote
  disconnects waiting for the remote-commands pool, do the same. A publisher faster than the hub
  is still slowed down as before, and one publisher's messages to a stream keep their order.
- A broker that stops answering (`--broker=redis`, `nats` or `postgres`) no longer delays clients
  that do not need it (D-036). A command waiting for the broker (the session commit after
  authentication, subscribe, unsubscribe or perform, a restore, the touch on disconnect, a history
  read, a presence call) now gives its command pool seat up, as commands waiting for an RPC call
  already did; before, enough sessions committing to a paused Redis held every seat, and a client
  of the plain protocol waited up to the broker timeout (5 s) for its welcome. A session's own
  commands still run one at a time and in order: its next command waits for its commit.
- Session cache touches no longer run on the threads that send every session's pings (D-153). A
  connected session's keepalive touch is queued and sent with others by a background thread (one
  pipelined operation with the Redis broker, one statement with Postgres, up to 64 requests at
  once with NATS), so a broker that does not answer cannot delay pings. While the broker does not keep up, at most 8,192 touches wait;
  further ones are dropped and logged at most once every 10 seconds.
- With `--public_streams` (or `--public`) and the Pusher endpoint configured, public stream names
  that start with `private-` (including `private-encrypted-`) or `presence-` are refused on
  WebSocket and SSE `$pubsub` subscriptions and Durable Streams reads; before, a client could
  subscribe to `private-orders` without a signature, receive that Pusher private channel's events
  and whisper into it. Signed names of that form are accepted as before (D-159).
  `docs/configuration.md` says what public streams allow
  ([Public streams](docs/configuration.md#public-streams)).
- An adapter's own NATS section in the configuration file (`[nats_pubsub.NATS]` for NATS pub/sub,
  `[nats_broadcast.nats]` for the NATS broadcaster) sets no limit on reconnect attempts unless it
  says `max_reconnect_attempts`, as `[nats]` does; before, such a section without the setting
  allowed a single reconnect attempt. A section without `servers` connects to
  `nats://127.0.0.1:4222`, the default (D-151).
- With the NATS broker, the history of a stream that no client on the server had subscribed to for
  `--history_ttl` could mix two streams when a client subscribed again: if NATS had deleted the
  stream and made it again meanwhile, the server's copy went on after its last offset with the
  new stream's messages. The copy is now made again from the stream's start (D-152). Until a
  consumer copies the stream again (making it can fail while NATS does not answer), history
  requests for the stream are rejected; before, the old copy answered them, without the messages
  broadcast since its consumer was dropped.
- With the NATS and Postgres brokers, a session cache touch that failed left no trace in the logs.
  Failed touches are now logged as `session cache touches failed`, at most once every 10 seconds,
  with how many failed since the last line and the first error.
- Redis and Postgres pub/sub (`--pubsub=redis`, `--pubsub=postgres`): a restored session now gets
  every message published after its welcome. The welcome (`restored: true`) was sent as soon as
  the session subscribed to its streams again, and when the server had no other client on one of
  them, a message another server published in the next few milliseconds was lost. The welcome now
  waits until those streams' pub/sub subscriptions are active, at most 1 s, as a subscription's
  confirmation does (D-105).
- A broker that stops answering (`--broker=redis`, `nats` or `postgres`) no longer delays every
  session's pings and writes when sessions are disconnected by a timer (no pong, the handshake
  deadline) or a failed write. Their detaching from the node, which writes the session cache
  entry and waits for the broker, ran on the threads that run every session's timers and write
  drains; with 512 of them waiting at once, pings stalled and further clients were disconnected
  for missing pongs. It now runs on the command pool and gives its seat up while it waits
  (D-036).
- Action Cable subscriptions with `history`: the live messages held while the history is read
  (D-106) now count toward `--ws_max_pending_size`, as queued messages do. Before, a hold kept
  every message of the subscription until the history was sent, however long the broker took to
  answer. A message that finds the hold at the limit now disconnects the session as too slow
  (`too_slow`), as an overflowing queue does.
- A NATS server list without a URL (`--nats_servers=""`, or only blanks and commas) connects to
  `nats://127.0.0.1:4222`, the default. Before, the NATS broker, NATS pub/sub or the NATS
  broadcaster never connected and kept a CPU core busy.
- NATS pub/sub and the legacy NATS broadcaster kept every message they received while the node
  was busy, so a node that fell behind used memory without bound. Up to 65,536 messages now wait
  per connection; further ones are dropped and logged as
  `the node is not keeping up with NATS messages; dropped messages` (D-164).
- With the NATS broker, when making a stream's JetStream consumer failed while another client's
  subscription to the stream waited for it, the consumer that subscription then made was kept
  nowhere: it was never deleted, and the next subscription made another one, so every message
  was copied twice and logged as `failed to store message in local broker`. That consumer is now
  kept, or deleted when another one was made meanwhile.
- With the NATS broker, every stream broadcast through a server kept a small entry in its memory
  for good, so a server broadcasting to ever new streams (one per user or record, say) grew
  without bound. Only the streams copied for the server's subscribers keep one now, until their
  last subscriber leaves or their consumer is dropped.
- With Redis pub/sub, a stream whose last client on the server left and that got a new one before
  the server had released its Redis subscription stayed subscribed in Redis but was never reported
  active again: every subscription to it on that server waited 1 second and logged `pub/sub
  subscription is not active yet`, until the stream lost its last client again or the connection to
  Redis was lost. Such a stream is now active at once (D-105).
- A Redis pub/sub subscriber or `redis` broadcaster dropped without being shut down, as when an
  embedded server's start fails after pub/sub started, now closes its connection to Redis. Before,
  the connection stayed open, was made again whenever it was lost, and kept the node in memory for
  the life of the process.
- Redis pub/sub sends the broadcasts and remote commands still queued for Redis when the server
  shuts down, waiting at most 2 seconds, and logs how many it had to drop then (`Redis publications
  dropped at shutdown`). Before, the queue was dropped without a word, so broadcasts made in the
  last moments before a shutdown, including those of the broadcasters the shutdown drains first,
  could reach no other server (D-040).
- With the Postgres broadcaster and several servers, a server that finds the claim lock taken
  tries again a second later, as documented. Before, it tried again at every insert into the
  outbox while another server drained it: each insert statement cost every other server a
  transaction (D-070).
- With the Postgres adapters and tables made by hand (`--postgres_auto_migrate=false`) whose
  columns have other types than the documented DDL's (an `INTEGER` offset, a `TEXT` session
  state), a broadcast, history read or session restore panicked (`Postgres runtime task panicked`).
  Such a call now fails with an error that names the column and both types, like other statement
  errors (D-071).
- With the SQLite broker, two changes of one session made at the same moment (its state saved
  at a disconnect while a restore took it, or while it was deleted) could reach the file in the
  other order than the server made them, so the next start brought back a session that was taken
  or deleted, until it expired. The file now gets a session's changes in the order the server
  made them (D-065).
- Postgres pub/sub sends the broadcasts and remote commands still queued when the server shuts
  down, waiting at most 2 seconds; the ones left then are logged (`publications dropped at
  shutdown`) and counted in `postgres_unpublished_total`. Before, the queue was dropped without
  a word (D-070).
- A `--shutdown_timeout` too long for the clock (up to its largest value, `9223372036854775807`
  seconds) no longer leaves the server unable to stop on a signal: the first `SIGTERM` or `SIGINT`
  made the signal handler panic, and later ones were ignored. Such a timeout now gives the shutdown
  a deadline about 136 years away (D-165).
- Text-format log lines (`--log_format=text`, the default) quote values that hold characters
  that are not printed, and escape those characters: format characters such as the bidirectional
  isolates U+2066 to U+2069, private use characters and noncharacters are written as `\u2066` and
  the like. Before, they were written unquoted, as they are, so a terminal could display the line
  out of order.
- The Redis `next Redis reconnect attempt in ...` log record writes a delay of a minute or more
  in minutes and seconds (`1m4s`), as it writes every other duration; before, it wrote seconds
  only (`64s`). Such delays come with a `max_reconnect_attempts` above 5.
- With `--pong_timeout`, a client whose authentication outlasted its first pong deadline (the
  first ping, which comes within one and a half ping intervals, plus the pong timeout) got no more
  pings once connected, and its session cache and presence entries were no longer kept alive,
  until it sent a message. A pong deadline that passes before the session is connected now only
  makes way for the next one, and its other timers go on (D-169).
- The warning for a presence join or leave on a subscription without a presence stream
  (`presence stream not found for identifier: ...`) masks the signed stream digests in the
  identifier, as the other log records that name an identifier do; before, it showed them as
  they are (D-171).
- Rust embedding API: a session whose write fails after it was disconnected (such as its
  `server_restart` message at shutdown) or before it is connected closes its connection. Before,
  an SSE response written through an embedder's own `ResponseWriter`, which does not end the
  request when a write fails, stayed open after a failed `server_restart` message until the
  request ended.
- Rust embedding API: a node the runner built (`Runner::embed`, `Runner::run_node`) is freed once
  it is shut down and the runner is dropped. Before, its broker (which reports presence to it),
  its pub/sub subscriber and its disconnect queue kept it, and with it the hub and the broker
  (with the memory broker, its history), for the life of the process. `DisconnectQueue` and
  `InlineDisconnector` now hold their node weakly: they call its Disconnect while it lives.
- A server reads the positions of newly subscribed streams for the catch-up after a pub/sub
  outage (D-146) as soon as its pub/sub connection is back. When the connection came back just
  as those reads were pausing for the outage, they stayed paused until the next outage ended:
  streams subscribed meanwhile had no known position, so the next catch-up skipped those that got
  no message in between, and the messages they missed were not delivered (the warning
  `streams without a known position were not caught up ...` counted them).
- When the system cannot start another thread (at a container's process limit, for example), the
  worker pools that run remote disconnects and the shutdown's session disconnects log
  `failed to start a pool worker thread` and run the task on a running worker or on the next one
  they start. Before, the remote disconnect or session disconnect was dropped with a panic, and the
  pool went on counting a worker it did not have: after enough such failures it ran fewer tasks at
  once, or none.
- With `--rpc_proxy_cookies`, every cookie named there is passed to the application, wherever it
  is in the `Cookie` header and whatever its value. Before, only the first cookie of a header as
  browsers send it (`theme=dark; _session_id=abc`) could be passed, so the application's session
  cookie was dropped whenever another cookie came first, and a cookie whose value holds `=` was
  always dropped (D-173).
- With `pubsub_channel` set under `[streams]`, SSE requests for a stream (`?stream=`,
  `?signed_stream=`) and Durable Streams reads subscribe through that channel. Before, they
  subscribed through `$pubsub`, which only the default setting routes to the streams: the
  application was asked for a channel named `$pubsub` and, without one, rejected the
  subscription, so these clients got no live messages. A Durable Streams live read whose
  subscription is rejected is now answered `500` (long-poll) or ends after the history (SSE),
  instead of waiting for messages until `poll_interval` or `sse_ttl` (D-175). In the Rust
  embedding API, `sse::Config` and `ds::Config` have a `pubsub_channel` field, and
  `ds::StreamParams::to_subscribe_command` takes the channel.
- A Durable Streams read whose authentication fails because the RPC call fails is answered
  `500`, every time. Before, the same failure was answered `401` or `500` depending on timing
  (an SSE read always `401`), so clients could take a server-side failure for rejected
  credentials (D-176).
- With a host given in brackets (`--host=[::]`), the startup log names the server's address with
  one pair of brackets (`http://[::]:8080`); before, it wrote `http://[[::]]:8080`.
- With embedded NATS and JetStream on without `--enats_store_dir`, the default store directory
  (`nats-data/<server name>` in the temp directory) is made only once `nats-data` has passed its
  checks (a directory, not a symlink, owned by the user running Cabby or root, writable by others
  only when sticky). Before, the store directory was made first, also inside the directory a
  symlinked `nats-data` pointed to, and the start failed after. A server name
  (`--enats_server_name`) that is not a plain directory name (one with a `/`, or `.` or `..`)
  now stops the start with an error that names `--enats_store_dir`; before, it put the store
  directory outside `nats-data`.
- With `redisx` broadcasts and a read block time of 0 (`--redisx_read_block_milliseconds=0`) on
  several servers, the claim pass each server ran before every read took the entries other
  servers were still handling, so those were broadcast twice. Claim passes now take entries idle
  for 2 seconds, at most every 2 seconds (D-147).
- gRPC RPC to several backends (`grpc-list://`, or a name that resolves to several addresses): a
  backend that stopped answering kept getting its share of the calls while another backend had a
  connection open. Its connection attempts that got no answer did not mark it failed, so the calls
  sent to it waited for their timeout and it was not retried in the background. Now such a
  backend gets no calls while the others are up, and is retried until it answers.
- Postgres pub/sub: a stream subscribed on a server while its `LISTEN` connection was coming back
  could miss the messages published before its channel was listened to: the catch-up after the
  outage (D-146) ran as soon as the channels known when the connection came back were listened
  to. The connection now counts as back once the channels added meanwhile are listened to too.
- Prometheus metrics: a `--metrics_tags` key that is not a label name (one with a `-`, `.` or
  space, or starting with a digit) made the whole exposition invalid, so Prometheus scraped
  nothing. Such a key is now written with `_` for those characters (`app-name` as `app_name`, a
  leading `_` before a digit); StatsD keeps the keys as given (D-067).
- With the Postgres adapters, an index built in the background at startup that ran into its
  600-second statement timeout was logged as having run into the startup's 30-second limit
  (`statement_timeout: Cabby's limit for one statement at startup, 30s`); the warning now names
  the limit of the build.
- mruby metrics formatter (`--metrics_log_formatter`, `mruby` builds): an exception raised in a
  method of a class the script no longer references (one removed with `remove_const`, for
  example) could crash the server: reading the exception's backtrace could free that class while
  the backtrace line naming it was being written. The class now stays alive until the backtrace
  is complete.
- mruby metrics formatter (`--metrics_log_formatter`, `mruby` builds): a formatter that returns a
  string it made earlier (a constant, or a line kept from a previous call) no longer stops the
  metrics output with a `mruby value was garbage collected` panic. While mruby's collector was
  marking, such a string was taken for collected.
- Redis and NATS pub/sub keep their internal channel, which carries remote commands, subscribed
  while the server runs, also when a stream of the same name loses its last client on the server
  (D-177).
- NATS pub/sub logs a publication that the NATS client refuses, such as a broadcast larger than the
  NATS server's `max_payload` (1 MB by default): `ERR failed to publish message` with the error.
  Before, it was dropped without a word.
- With the NATS broker, a stream position request for the pub/sub catch-up that NATS did not
  answer (or refused) is made again after 1, 2, 4 and 8 seconds, as with the other brokers (D-146).
  Before, the position was taken as unknown, so the stream was not caught up after an outage, and
  the other streams of the request (up to 100) each waited for their own request first, up to 10
  seconds each.
- With the NATS broker, a stream subscribed while JetStream was not ready yet (just after a start)
  gets its JetStream consumer at its first history request, which is then served with the stream's
  messages; until a subscribed stream has a consumer, its history requests are rejected. Before,
  such a stream had no consumer until another client subscribed to it, and its history was served
  empty.
- With the NATS broker, a subscription no longer waits for NATS to delete the consumers of streams
  no client on the server has subscribed to for `--history_ttl`, one request after the other; they
  are deleted in the background.
- `[ws] paths` and `[rpc] proxy_headers` in the configuration file take effect; before, the
  defaults of `--path` and `--headers` replaced them, so the file could not change the WebSocket
  paths, and `proxy_headers = []` still sent the `Cookie` header to the RPC server (D-179).
- A WebSocket client that sends its subprotocols on several `Sec-WebSocket-Protocol` header lines
  is answered as if it had sent them on one: the subprotocol and a `cabby-token.` or
  `anycable-token.` token on a later line are taken. Before, only the first line was read (D-180).
- A Durable Streams catch-up or long-poll read whose session is disconnected while its history is
  read (the API's disconnect, a shutdown) is answered with the disconnect's status alone. Before,
  that response could carry the data's headers, among them its `Cache-Control`, so a cache could
  keep the `410`, and the data as its body.
- A request head over 64 KiB that arrives while the previous request on the connection (one
  without a body) is still being answered is answered with `Connection: close`, as one sent after
  that response is (D-150). Before, the connection was kept, with the memory the head needed.
- A WebSocket upgrade request over HTTP/1.0 is answered `400` (D-181). Before, it was answered
  `101` and the connection was closed at once.
- A `--disconnect_rate` of a few million calls per second or more makes Disconnect calls. Before,
  where one turn of the throttle's loop took longer than its period (on Linux), the throttle kept
  its lock: no Disconnect call was made and the shutdown did not finish.
- With the Pusher endpoint configured, a `$pusher` subscription refused to a client of another
  endpoint no longer gets the client a Disconnect call when it leaves (`--disconnect_mode=auto`,
  the default): the application never answered that subscription.
- A whisper needs the subscription, as `message`, `presence`, `join` and `leave` do: on a channel
  the client is not subscribed to, it reaches nobody and is refused with `unknown subscription`
  (D-182).
- The streams an application's answer to an unsubscribe names are not started: the channel ends
  with it. Before, the client received their broadcasts for the channel it had left until it
  disconnected, and the server stayed subscribed to them in pub/sub until it stopped (D-091).
- A StatsD packet size limit (`--statsd_max_packet_size`) larger than the system can allocate no
  longer stops the server: a packet's buffer is as large as the lines it holds. Before, each
  metrics write reserved the whole limit, and such a limit ended the process at the first write
  (D-183).
- A Postgres connection string in key/value form (`--postgres_url='host=db password=...'`) with
  `://` in a value, such as a password or an `application_name`, is accepted. Before, the server
  stopped at startup with `the scheme must be postgres:// or postgresql://`.
- The Prometheus server of a `--metrics_port` other than the main port (without `--metrics_host`)
  shuts down with the server. Before, it kept listening after the shutdown until the process
  ended.
- Rust embedding API: a NATS connection closes once its last handle is gone, drained or not: a
  `nats::client::Connection` dropped without `close`, or one whose `close` (or the NATS broker's
  shutdown) stopped waiting for it to drain. Before, it stayed connected for the life of the
  process. `cabby_core::nats::client::connect` returns the client in an `Arc` now (a breaking
  change).
- With the NATS broker, a subscription no longer waits without end when NATS does not answer the
  first fetch of a stream's new JetStream consumer (the answer lost with the connection, say): the
  attempt fails once no message has come for 5 seconds, and is tried again as other failed
  attempts are. So does an attempt whose first fetch fails; before, it went on with the messages
  it had, and the stream's history could lack the others.
- A Redis connection that waits for replies without a time limit (the Redis broker's, and the
  Redis Streams broadcaster's with `--redisx_read_block_milliseconds=0`) fails, and is made again,
  when Redis does not answer the commands the server sends while connecting (`CLUSTER SLOTS`,
  `CLIENT SETNAME`, `ROLE` through Sentinel) within the dial timeout (`dial_timeout` in the URL,
  5 s by default); before, it waited for the answer without end. A Redis Streams broadcaster shut
  down while it connects stops at once.
- With embedded NATS (`--embed_nats`), a line of the NATS server's output that is not UTF-8 (with
  `--enats_trace`, a traced message can hold any bytes) no longer stops the server: its output is
  read on, and with `--enats_debug` the line is logged with replacement characters. Before, the
  server's output was no longer read after such a line, the NATS server stopped at its next line,
  and Cabby stopped with `embedded NATS server exited unexpectedly`.
- Embedded NATS given a host name (`--enats_addr=nats://localhost:4222`) starts: the server is
  found ready on any address of the name. Before, only its first address was tried (`::1` for
  `localhost` on many systems, where the NATS server does not listen), and the start failed with
  `failed to start NATS server within 5 seconds`. A server listening on `0.0.0.0` or `::` is
  reached on the loopback address.

### Fixed (new defaults)

- With Sentinel and `--redis_tls_verify=false`, the client certificate
  (`--redis_tls_client_cert_path`, `--redis_tls_client_key_path`) is presented to the master, as
  with verification on; before, a master that requires one refused the connection
  (`received fatal alert: CertificateRequired`) (D-138).

## [0.5.11] - 2026-11-30

Cabby 0.5.11 fixes the catch-up after a pub/sub outage that 0.5.10 added: messages are no longer
lost when the connection drops again before the catch-up is done, or when two servers' messages
arrive out of order during it. It also closes a connection after a very large request head
instead of keeping its memory, turns on TCP keep-alive for accepted connections, and corrects the
advice on sharing one Redis between applications.

### Changed

- `url` is upgraded from 2.5.8 to 2.5.9 (RUSTSEC-2026-0592, in `Url::origin()`). `url` comes in
  through the NATS and Redis clients, which parse the URLs of the configuration, and Cabby's own
  code does not call that function. `compat/scripts/check-deps.sh` now also fails on a RustSec
  advisory for any locked dependency.
- A connection whose request head (the request line and headers) is over 64 KiB is closed after the
  response to that request, which says `Connection: close`, on every listener (D-150).
  Before, one request with a head near the 1 MiB + 4 KiB limit left about 1 MiB of memory held by
  its connection for as long as the client kept it open, idle: in a local test, 60 such connections
  took the server from 12 to 72 MiB, where it now stays at 13 MiB. Smaller heads keep the
  connection for further requests as before, a streamed response (SSE, Durable Streams, long polls)
  is written whole before the close, and WebSocket upgrades are not affected. What counts is what
  the server read up to the end of the head, so the start of a large body that arrives together
  with its head counts too: a client that posts large broadcast batches on a reused connection can
  see `Connection: close` and opens a new connection for its next request.

### Fixed

- Messages published while a server's pub/sub connection was down a second time are delivered
  once it is back (D-146). When the connection broke again before the catch-up from the first
  outage was done (a stream still being read, or, with NATS pub/sub, within the 5 seconds a
  reconnected server waits for its subscriptions), the messages published during the second
  outage never reached that server's clients, and nothing was logged for them. Now a stream that
  has not been caught up when the connection breaks again keeps the live messages it holds and
  is read again from its position once the connection is back, and a NATS reconnect that is lost
  before its subscriptions are confirmed no longer counts as the connection coming back.
- Messages broadcast by two servers right after a server's pub/sub connection came back are no
  longer dropped there while it catches up (D-146). With the pairs that order each server's
  messages only (the NATS and Postgres brokers, or the Redis broker with another pub/sub, D-144),
  a message that arrived after one with a higher offset was taken for one already delivered and
  never reached that server's clients, with nothing logged; it is now delivered, as it would be
  outside a catch-up. A late copy of a message an earlier catch-up delivered is no longer
  delivered a second time after a later one.
- A stream whose position could not be read (the broker failed the request) is asked for again,
  after 1, 2, 4 and 8 seconds, so it is caught up after a later pub/sub outage; after 5 failed
  requests the server logs a warning. When the pub/sub connection comes back, one warning now
  counts the subscribed streams that had no known position and so were not caught up (a stream
  subscribed less than a second before, or again within a minute), and a catch-up interrupted
  by another outage no longer logs that it delivered the missed messages of 0 streams.
- Docs: a key prefix does not let two applications share one Redis. `docs/redis-broker.md` said
  to give each application its own prefix; the prefix separates the keys only, and broadcasts,
  presence events and remote disconnect commands travel over Redis pub/sub, which every Cabby
  server on the same Redis shares whatever its prefix or database number. Each application, and
  each environment, needs its own Redis.
- Accepted connections on every listener have TCP keep-alive: the first probe after 15 s without
  traffic, then one every 15 s, and the connection is dropped after 9 unanswered probes (Linux and
  macOS). Before, a client that vanished without closing its connection (a device switched off, a
  dropped NAT entry) was never noticed where the server sends nothing for long periods: an idle
  HTTP keep-alive connection kept its socket, and a Pusher session, which gets no server ping, kept
  its socket and its presence-channel membership.

## [0.5.10] - 2026-11-30

Cabby 0.5.10 is about running several servers: presence is shared across them with the Redis
broker, each server delivers a stream's messages in the order of their offsets, and a server that
lost its pub/sub connection delivers what its clients missed once it is back. It also adds
counters for history requests and session restores, and fixes a batch of Redis, PostgreSQL, NATS
and shutdown issues.

### Added

- Presence across servers with the Redis broker (`--broker=redis`, D-143): every server on the
  same Redis and key prefix lists the same members of a stream or presence channel (the Action
  Cable `presence` command, the Pusher member list and users endpoints), each user once. A join is
  announced once in the cluster, when a user's first session anywhere joins, and a leave once,
  when the user's last session anywhere leaves or expires: a user with sockets on two servers is
  no longer announced twice, and closing one of them no longer announces a leave. The members of a
  server that stops without a shutdown leave `presence_ttl` after their last touch, announced once
  by a surviving server. Touches are sent in batches by a background thread and never make a
  session wait for Redis; presence that Redis lost comes back with the sessions' next touches.
  Every join and leave is recorded in Redis with the change and delivered at least once: a lost
  reply or a server that dies at a bad moment no longer loses it, and each server delivers it to
  its clients once and in order (the announcement carries a number through pub/sub, and a server
  drops a copy, or an announcement that arrives after a later one of the same user; it remembers
  the last 8,192 users for 5 minutes). A session restore that hits a Redis error is completed at
  the session's next touch instead of the user being announced as leaving; a shutdown acknowledges
  the announcements its server delivered; an expiry refused as a stale claim (Redis Cluster nodes
  whose clocks differ) is logged once a minute. When every server lost Redis for a while, touches
  come before expiry, so connected members are not announced as leaving. A restored session
  (`X-ANYCABLE-RESTORE-SID`) keeps its presence on the server that restores it, presence set by
  the application (0.5.9) holds on every server, also after a restore on another one, and an
  unsubscribe from a stream without presence costs no round trip. Needs Redis 6 or later; the ACL
  in [`docs/redis-broker.md`](docs/redis-broker.md#redis-acl) lists the extra commands. The memory
  and SQLite brokers keep presence per server, and the NATS and Postgres brokers keep none.
- Recovery metrics (D-145): `history_requests_total` (client requests for stream history over
  WebSocket, SSE and Durable Streams), `rejected_history_requests_total` (those answered with
  `reject_history` or `410 Gone`), `history_msg_total` (messages sent from history),
  `restored_sessions_total` (sessions restored from the session cache) and
  `failed_session_restores_total` (restores asked for that did not happen). They carry the metrics
  namespace like the others; see [Recovery metrics](docs/configuration.md#recovery-metrics).
- Postgres pub/sub: `postgres_unpublished_total` counts the messages of publish batches that
  failed and were dropped (no connection, a timeout, a server error). A failed batch was counted
  as one error in `postgres_errors_total`, whatever its size; it still is, and it is still not
  sent again, since a retry could publish some of its messages twice.

### Changed

- Redis broker with Redis pub/sub on the same Redis settings (the default for `--broker=redis`):
  the broker's user needs `PUBLISH` on the streams' channels (`+publish` and `&*`, or patterns
  that match the stream names); Redis pub/sub on the same user needed them already. Without them,
  a broadcast fails with `NOPERM` and is not stored (Redis 7 and later). The startup line reads
  `Redis broker is ready (Redis 7.4.12, epochs per stream, publishing to Redis pub/sub)`. See
  [Redis ACL](docs/redis-broker.md#redis-acl).

### Fixed

- Messages missed while a server's pub/sub connection was down are delivered once it is back
  (D-146). With several servers, a broadcast published while one server's Redis pub/sub,
  `LISTEN` or NATS connection was down never reached that server's clients, and nothing told
  them: in a local test with two servers, the clients of the cut-off server missed all 20
  messages broadcast between the cut and its resubscription, with every pub/sub. Now, with the
  Redis, NATS or Postgres broker, the server remembers the position of every stream it has
  subscribers on, holds the live messages from the loss of the connection, and once every stream
  is subscribed again reads what each stream missed from the broker and delivers it, then the
  held messages: once, in offset order, as ordinary messages (clients need no change). A stream
  that keeps a subscriber for a second without a message asks the broker for its position with
  one small request (batched, at most once a minute per stream; no message is read). Reads are
  four at a time and retried for up to 10 seconds when the broker can't be reached; a history
  that no longer holds every missed message, or a new epoch, is logged once per outage. With the
  memory and SQLite brokers each server keeps only its own history, so nothing can be read back.
  See [After a pub/sub outage](docs/delivery.md#after-a-pubsub-outage).

- Live order follows history order (D-144). Two broadcasts to one stream handled at the same
  moment could reach subscribers in the reverse order of their offsets (with the Redis broker,
  about a third of 2000 concurrent broadcasts in a local test). Each server now hands a stream's
  stored broadcasts to its clients and to pub/sub in offset order, for every client (Action
  Cable, Turbo Streams, SSE, Pusher):
  - memory and SQLite brokers: the store and the hand-off are one step per stream; other streams
    don't wait;
  - Redis broker with Redis pub/sub on the same Redis: the broadcast script publishes the message
    it stores, so every server gets a stream's messages in offset order, whichever server stored
    them, without a separate `PUBLISH` per broadcast. A stored broadcast is now always published: before,
    a broadcast whose publication failed twice was stored and never delivered live;
  - NATS and Postgres brokers, and the Redis broker with another pub/sub: broadcasts of one server
    are handed over in offset order without waiting for each other's store. Messages that went
    through different servers are not ordered with each other.

  See [Delivery order](docs/delivery.md#delivery-order).
- A slow client's disconnect no longer holds up other broadcasts. When a session's queue went
  over `--ws_max_pending_size`, the hub thread delivering the broadcast (each delivers the
  messages of many streams) also ran the rest of the disconnect: the session cache and presence
  writes (a round trip with the NATS, Redis or PostgreSQL broker) and, during a shutdown, the
  Disconnect RPC, and delivered nothing else meanwhile. The session still closes and queues its
  disconnect message and close frame on the spot, so it takes no further message; the rest now
  runs on the node's command pool.
- A NATS server URL without a host (`nats://:4222`) connects to this machine (`127.0.0.1`)
  instead of being refused. With `--embed_nats`, `--enats_addr=nats://:4222` (the embedded
  server on every interface) and NATS pub/sub, broadcasts or the NATS broker, Cabby exited at
  startup: `failed to start subscriber, cause: nats: invalid server URL "nats://:4222": NATS
  server URL is invalid: empty host`. The same holds for such a URL in `--nats_servers`.
- Embedded NATS (`--embed_nats`): the watchdog that stops the `nats-server` child when Cabby is
  killed is now the `cabby` executable itself (it shows as `cabby-enats-watchdog`), no longer
  `/bin/sh`, so it also runs in images without a shell, such as the distroless image. It stops
  the child as a shutdown does: SIGINT, then SIGKILL if the child is still running after 10
  seconds (before, a child that ignored SIGINT kept running). Cabby also signals the child
  without the `kill` program: without one, a shutdown waited 10 seconds and then killed the
  child instead of stopping it gracefully.
- Graceful shutdown waits for TLS handshakes in progress: an HTTP connection counts as open from
  the moment it is accepted, no longer only once its TLS handshake is done, so a shutdown no
  longer finishes while a client is still completing one (handshakes stay bounded by 5 seconds).
- Redis pub/sub publishing while Redis can't be reached logs `ERR failed to connect to Redis`
  once, not once per dropped batch (200 broadcasts gave 200 records), and the first batch Redis
  takes again logs `INF Redis publishing restored` with `dropped=<n>`, the number of messages
  dropped meanwhile (D-052).
- Redis Streams broadcasting with `--redisx_read_block_milliseconds=0` (each read waits until an
  entry arrives): reads now wait without a time limit; Cabby gave a read the block time plus 10 s,
  so it reconnected every 10 s. Connections to Redis send TCP keepalive probes every
  `--redis_keepalive_interval`, so a dead connection is still noticed. Shutdown no longer waits
  for such a read: it removes the consumer on a new connection (D-147).
- Redis Cluster: `?client_name=` in the Redis URL names the commands connection too (publishing,
  Redis Streams, the Redis broker), with `CLIENT SETNAME` to every node once it is connected; only
  the pub/sub subscriber's connection was named. A node the connection reaches later (after a
  topology change) is not named until Cabby opens the connection again.
- Redis broker on a Redis Cluster: the startup line names the Redis version (it read `Redis
  unknown`, with a warning that Redis reports no `run_id`), and a master that can't be reached
  doesn't fail the start. The version, the instance check and the scripts now come from one node
  Cabby is connected to; `INFO` went to every master and came back as a map. The start waits for
  the connection up to the operation timeout plus the connect timeout, since opening a cluster
  connection waits that long for a node that doesn't answer.
- Redis Streams broadcasting: an entry whose handling fails every time it is claimed (no `payload`
  field, a broadcast the node refuses) logs `ERR Redis stream handler failed` once, then
  `DBG Redis stream handler failed again` with its `id` at each later pass, instead of an error
  record at every pass (14 in 3 s with a 200 ms block time). The entry is still retried and stays
  pending, so nothing is dropped (D-148).
- Postgres adapters: when the server ends the `LISTEN` connection with an error (an idle-session
  or idle-in-transaction timeout, `pg_terminate_backend`, a shutdown), `LISTEN connection lost,
  reconnecting` shows the server's message (`error="FATAL: terminating connection due to
  administrator command"`) instead of `error="connection closed"`.
- Configuration files: in the list of unknown keys and in the "last key" of a decoding error, a
  key that is not a bare key is quoted with `\b` and `\f` instead of `\u0008` and `\u000C`, with
  lowercase hexadecimal (`\u001f`), and with U+0080 to U+009F as they are.
- Pusher REST API: a request whose path or query values are not valid UTF-8 once decoded is
  signed over its decoded bytes; such a path was signed in its encoded form and such a value
  taken as missing, so the request failed with `401`. The users of a presence channel whose name
  is not UTF-8 are answered `400` (D-149).
- SSE: a `Last-Event-ID` whose stream name is not valid UTF-8 fails the request with `400`; it
  was read with U+FFFD for the invalid bytes, which could name another stream (D-149).

## [0.5.9] - 2026-11-30

Cabby 0.5.9 settles who sets presence on a channel the application runs: once the application
has joined a subscription to presence, the client's own `join` and `leave` commands no longer
change it.

### Changed

- Presence on a channel the application runs: once one of the application's answers joins a
  subscription to presence (`join_presence` in a Rails channel's `subscribed` callback or in an
  action), that subscription's presence is set by the application's answers until the client
  unsubscribes. The client's own `join` and `leave` commands for it, and the presence a
  `subscribe` command carries, change nothing and announce nothing: the client gets no reply,
  and the session logs `failed to handle incoming message` with `error="presence is set by the
  application for identifier: ...; join and leave from the channel's callbacks and actions
  instead"`. The application's later answers still join and leave, and the `presence` command
  still lists the set. The client's `join` and `leave` work as before on `$pubsub` streams and on
  channels that only enable presence (the presence stream in the channel state, with no join in
  an answer). The node keeps this in the subscription's channel state under `$pa`, which the
  application receives with later commands as it receives `$p`; a restored session keeps it, and
  an unsubscribe drops it.

## [0.5.8] - 2026-11-29

Cabby 0.5.8 is a performance release: with many streams of history in the memory broker, the
once-a-second expiry pass no longer pauses broadcasts and history reads; Pusher messages are
encoded with less work; and an idle connection takes a little less memory. Nothing changes in
what clients receive.

### Added

- `cargo xtask stress`: the scenarios `streams` (many streams with history under the memory
  broker, presence, history requests), `pusher` (fan-out over the Pusher protocol with the Pusher
  HTTP API as the publisher: one channel per event, multi-channel events or `batch_events`) and
  `churn` (subscribe, unsubscribe and reconnect churn under broadcasts), with the delivery latency
  by phase within the second, so a pause that comes back once a second shows
  ([`docs/stress-testing.md`](docs/stress-testing.md)). `--source-patch` builds now work on Linux
  and rebuild incrementally. Development tooling; the server is unchanged.

### Changed

- Memory broker (`--broker=memory`): the once-a-second expiry pass visits only the streams with
  something to expire or drop, from a queue of wake-up times, instead of every stream under the
  lock of the whole stream map. With 200,000 streams of history, the pass paused every broadcast
  and history read for about 24 ms each second; on an 8-CPU machine (`cargo xtask stress streams
  --streams 200000`, medians of 5 runs) the readers' p99.9 latency goes from 23.6 ms to 0.70 ms,
  p99 from 1.26 ms to 0.37 ms, history requests' p99 from 14.5 ms to 0.37 ms, and the server's
  CPU time under the load from 4.43 s to 4.00 s. With 20,000 streams, p99.9 goes from 1.78 ms to
  0.99 ms. The queue costs about 46 bytes per stream (8.8 MiB with 200,000 streams). Expiry times
  and results are unchanged.
- Pusher: the encoder reads replies and disconnects in place instead of through a JSON copy of
  each message, and turns a `$pusher` identifier into its channel without parsing it when it has
  nothing to unescape; a REST API event goes to the node as a message instead of JSON that is
  written and parsed again for each channel, and its debug log line is built only when debug
  logging is on. With 5,000 events a second to 100 channels of one subscriber each (`cargo xtask
  stress pusher --clients 100 --subscriptions 1 --rate 5000`, medians of 3 runs on an 8-CPU
  machine) the server's CPU time goes from 9.61 s to 8.70 s (-9.5%); at the default fan-out (1000
  clients, 5 of 100 channels, 1,000 events/s) it goes from 15.66 s to 15.22 s (-2.8%). Frames are
  unchanged.
- A session's write queue, which a WebSocket session uses only while another frame is being
  written, allocates its buffer at its first frame instead of when the session starts, and
  shrinks it only when at most a quarter of it is used, so a queue that fills and drains around a
  power of two keeps its buffer; the disconnect queue does the same. With 20,000 idle WebSocket
  connections (`cargo xtask stress idle --connections 20000`, medians of 5 runs on an 8-CPU
  machine) the server's memory per connection goes from 10.1 KiB to 9.8 KiB and its peak RSS from
  207.8 MiB to 202.4 MiB.

## [0.5.7] - 2026-11-29

Cabby 0.5.7 no longer spends a thread, or megabytes of memory, on an SSE or Durable Streams client
that stops reading: with 800 such clients the server stays near 100 threads and 43 MiB, and a
graceful shutdown takes about 5 s. A client that takes nothing for 5 s is disconnected and
counted as a write timeout. No setting changes. It stays compatible with AnyCable server 1.6.22.

### Added

- `cargo xtask stress`: stress and worst-case scenarios (`idle`, `fanout`, `reconnect`, `timers`,
  `disconnect`) that run only inside a Docker container with a pids limit, a memory limit, a CPU
  limit, a file descriptor limit and a timeout, under a watchdog that stops the run at a thread or
  memory ceiling, with a JSON report per run and `stress compare` for two of them
  ([`docs/stress-testing.md`](docs/stress-testing.md)). Development tooling; the server is
  unchanged.

### Changed

- SSE and Durable Streams: a client that takes nothing for 5 s while events wait for it is now
  disconnected with its connection closed, and counts in `timeout_server_msg_total` (and
  `failed_server_msg_total`), as a WebSocket client does. Before, its session closed but its
  connection stayed open with up to 2 MiB queued, and no timeout was counted. Such a client reads
  what was already sent, then the end of the connection; `EventSource` reconnects (D-141).
- The node's task pool (timer callbacks, session writes) has at most 512 threads again. With the
  change below it never comes near: in the stress runner its peak was 15 to 47 threads.

### Fixed

- SSE and Durable Streams: writes to a client that stops reading no longer wait for it on a
  thread. The event is refused and kept until the client reads, as over a WebSocket, its pings
  are queued behind it, and the queue holds the broadcast the hub encoded once instead of a copy
  per client. Measured with the stress runner (`cargo xtask stress`, each stalled client filled
  with 40 broadcasts of 64 KiB): with 300 stalled clients, 73 server threads at peak instead of
  775 and 27 MiB RSS instead of 659 MiB; with 800, 109 threads and 43 MiB, where 0.5.6 passed
  2,000 threads and was stopped. Reading clients' p99 latency stays at 1 to 2 ms (D-141).
- A graceful shutdown with SSE clients that do not read takes about 5 s (their write timeout)
  instead of the whole shutdown timeout: 4.5 s instead of 30 s with 300 or 800 such clients
  (D-141).
- SSE and Durable Streams requests run their sign-in, subscriptions and disconnect on the node's
  command pool, as WebSocket sessions do, instead of a thread each: a burst of 800 requests ending
  at once no longer starts 512 threads.

## [0.5.6] - 2026-11-29

Cabby 0.5.6 starts on Fly.io with the published image, closes SSE and Durable Streams
connections without waiting for a stalled client, and makes the Postgres broker's pruning use
indexes. No setting changes. It stays compatible with AnyCable server 1.6.22.

### Fixed

- On Fly.io, a server without a `nats-server` executable (the Docker image has none) no longer
  exits at startup when the detected `fly` preset turns on embedded NATS. It starts without
  embedded NATS, NATS pub/sub or NATS broadcasts, so this node does not share broadcasts with
  other Machines, and logs one warning that says so. Install `nats-server` (or set
  `CABBY_NATS_SERVER_BIN`) to form the cluster, or set `--pubsub=none` to silence the warning.
  `--embed_nats` or an explicit `--presets=fly` still stops the server without `nats-server`
  (D-139).
- SSE and Durable Streams: closing a connection (at `sse_ttl`, on a disconnect or at shutdown)
  no longer waits up to 5 s behind a write to a client that has stopped reading. That write is
  dropped, and the response ends at once with the events sent before it (D-031).
- Postgres broker: pruning (every 30 s) reads expired history entries, streams and sessions
  through indexes instead of scanning the tables, with a new index on `<prefix>streams
  (deadline_sec)`. On an existing database the first node to start builds it in the background
  with `CREATE INDEX CONCURRENTLY`; with `--postgres_auto_migrate=false`, create it with the
  statement in [`docs/postgres.md`](docs/postgres.md). A long pruning pass no longer delays the
  1 s check of the shared epoch (D-071).
- Session timers: re-arming after a ping, pong, keepalive or presence timer fires no longer takes
  the process-wide timer lock to stop the timer that just fired, one lock fewer per timer for
  every session.
- An ordinary unsubscribe no longer logs `ERR failed to remove presence` (`error="stream not
  found"` with the memory or SQLite broker when the session joined no presence there, `error="presence
  not supported"` with brokers without presence). It is now a debug line, `no presence to remove`;
  other errors still log at error level (D-140).

## [0.5.5] - 2026-11-29

Cabby 0.5.5 accepts full origins such as `https://app.example.com` in `--allowed_origins`, adds
Cabby names next to the AnyCable ones (request headers, the token subprotocol, response and RPC
headers, and an optional `cabby` metrics namespace), and no longer sends the socket that joins a
Pusher presence channel a `member_added` for itself. One setting is new, `--metrics_namespace`;
every AnyCable name and default works as before. It stays compatible with AnyCable server 1.6.22.

### Added

- `--allowed_origins` (and `cors_hosts` under `[api]`) accepts full origins next to host
  patterns: `https://app.example.com`, `http://localhost:8000`, `https://*.example.com`. Such an
  entry needs the origin's scheme and host; without a port it matches the scheme's default port,
  written or not, and with a port only that port. A trailing slash is ignored. Before, as in
  AnyCable, an entry with a scheme never matched: the WebSocket upgrade was refused and CORS
  responses had no `Access-Control-Allow-Origin` (D-128,
  [`docs/configuration.md`](docs/configuration.md#allowed-origins)).
- Cabby names next to the AnyCable ones, so Cabby runs without `anycable` in any name; every
  AnyCable name works as before:
  - `X-Cabby-Restore-Sid` is read before `X-AnyCable-Restore-Sid` on the WebSocket upgrade, and
    any `X-Cabby-<suffix>` request header before `X-AnyCable-<suffix>`; a non-empty Cabby header
    wins (D-129).
  - `cabby-token.<jwt>` in `Sec-WebSocket-Protocol` carries the JWT as `anycable-token.<jwt>`
    does, and wins over it unless empty (D-130).
  - WebSocket upgrades, SSE and Durable Streams responses carry `x-cabby-version` (Cabby's
    version) next to `x-anycable-version` (D-131).
  - HTTP RPC calls send every metadata pair as `x-cabby-meta-<key>` as well as
    `x-anycable-meta-<key>` (D-132).
  - `--metrics_namespace=cabby` (`CABBY_METRICS_NAMESPACE`, `namespace` under `[metrics]`) names
    the Prometheus metrics `cabby_*` and the default StatsD prefix `cabby.`; the default stays
    `anycable_go` (D-133).
- `--print-config` starts with `# Cabby server configuration.` and points to
  https://docs.cabbyhq.com/configuration (D-135).

### Changed

- An `allowed_origins` or `[api]` `cors_hosts` entry that can never match (a path, a scheme other
  than `http` or `https`, an empty host, whitespace inside it) is named in a warning at startup,
  `WRN allowed_origins entry "https://app.example.com/path" never matches and is ignored: it has
  a path, query or fragment. Fix or remove the entry to silence this warning context=config`.
  The server starts as before, without that entry. Host patterns match as before.
- Docker image: `CABBY_HOST` or `CABBY_BROADCAST_ADAPTER` overrides the image's default without
  the "both CABBY_X and ANYCABLE_X are set" warning. The image lists its defaults in
  `CABBY_IMAGE_DEFAULTS`; the values it uses are unchanged (D-134).
- **Breaking (Rust embedding API):** `cabby_server::server::origin_allowed` is removed, and
  `cabby_server::server::write_cors_headers` takes `&AllowedOrigins` instead of `&[String]`. Parse
  the setting once with `AllowedOrigins::new` (or `AllowedOrigins::parse`, which also returns the
  entries that can never match) and ask it with `allows`.

### Fixed

- Pusher presence channels: the socket that joins gets `subscription_succeeded` and no
  `pusher_internal:member_added` for its own user; the other subscribers still get one, as with
  Pusher. Laravel Echo's `joining` callback no longer runs for the current user (D-136).

## [0.5.4] - 2026-11-28

Cabby 0.5.4 is compatible with AnyCable server 1.6.22: the request body limits get flags, TTL
settings and the disconnect rate are checked at startup, ping intervals are capped at a day from
every source, a remote disconnect makes the closed sessions' cache entries unrecoverable, and
Pusher private channels need the Pusher endpoint's verification. Two settings are new; values
that AnyCable 1.6.22 refuses now stop the server.

### Added

- `--http_broadcast_max_body_size` and `--api_max_body_size` (`CABBY_*` and `ANYCABLE_*`
  variables) set the `max_body_size` of `[http_broadcast]` and `[api]`: 1048576 by default, `0`
  for no limit, as in AnyCable 1.6.22.

### Changed

- Compatible with AnyCable 1.6.22: `cabby --version` prints `cabby <version> (AnyCable 1.6.22
  compatible)`, the start line reads `Starting Cabby <version> (AnyCable 1.6.22 compatible)`, and
  the `x-anycable-version` header is `1.6.22`.
- `history_ttl`, `sessions_ttl` and `presence_ttl` outside 0 to 31536000 seconds (a year) stop
  the server before it starts, also with `--print-config`: `sessions_ttl must be between 0 and
  31536000 seconds, got -1`, as in AnyCable 1.6.22. Before, any value was accepted.
- The disconnect rate (`--disconnect_rate`, `[disconnector] rate`) outside 1 to 1000000000 stops
  the server at startup (`failed to initialize disconnector, cause: disconnect rate must be
  between 1 and 1000000000, got 0`), and its period is one second divided by the rate in
  nanoseconds (300 calls/s: 3.333333 ms; 5000 calls/s: 200 µs), as in AnyCable 1.6.22. Before,
  the period was whole milliseconds (`1000 / rate`), and Cabby ran a rate below 1 at 1 call/s
  and one above 1000 at 1000 calls/s (D-015, resolved).
- Ping intervals: a `?pi=` that is zero, negative or not an integer is ignored with `WRN invalid
  ping interval value, must be a positive integer`, and the server's interval applies. Before, as
  in AnyCable 1.6.21, zero and negative values disabled pings, and the warning read "must be
  integer". `--ping_interval` and the SSE and Durable Streams ping intervals are capped at a day,
  as `?pi=` already was (D-054).
- After a remote disconnect, the session it closes rewrites its cache entry marked unrecoverable
  (`"unrec":true`) and deletes it when it disconnects, as in AnyCable 1.6.22; an entry so marked
  is not restored. Every broker deletes session entries: memory, SQLite, NATS, Redis and
  Postgres. Cabby's record of the remote disconnect, which also covers the identifiers' sessions
  that were not connected, stays (D-084).
- Cache entries write the Disconnect interest as `"disc"`, left out when false, as in AnyCable
  1.6.22. Entries written before, with `"Disconnectable"`, are still read with their interest
  (D-125). A node on 0.5.3 or earlier reads only the earlier key: while nodes of both versions
  share a session cache, a session that an older node restores from an entry written by this
  version starts without its Disconnect interest, until one of its later commands sets it again.
- A session the application did not authenticate has no Disconnect interest in the `auto` mode,
  as in AnyCable 1.6.22.
- The streams listed in a reply that is not a success (a rejected subscription, a failed action)
  are not started, as in AnyCable 1.6.22. Before, Cabby ignored them only for a channel the
  session does not have (D-091).
- Pusher: the controller rejects a private or presence subscription whose signature the Pusher
  endpoint did not verify, and presence data without a user id (`null` included) fails the
  subscription with `presence data must contain user_id`, as in AnyCable 1.6.22. A presence
  broadcast that is not an object, has no string id or a type other than join and leave fails
  to encode with AnyCable's texts; before, an unknown type was sent as an event without a name
  (D-030).
- Durable Streams: a client cursor too large to advance (above 9223372036854775746) gets the
  current interval, as an old one does, as in AnyCable 1.6.22. Before, it gave
  9223372036854775807.
- Redis URLs: an empty or scheme-only entry in a list means `localhost:6379`, a path of `/`
  selects no database, and an `addr` without a port is a host with port 6379, as in AnyCable
  1.6.22 (rueidis 1.0.80). Before, the first two failed with `redis: invalid database number`,
  and `addr=replica.example` took the URL's host.

## [0.5.3] - 2026-11-28

Cabby 0.5.3 changes when a session is cached and restored, makes a remote disconnect close every
connection of the identifier, and keeps a node's pub/sub subscriptions in step with the sessions
that hold them, following AnyCable 1.6.22 where it changed the same behavior. One setting reads
differently: the application secret `none` now counts as not set, with a warning at startup. It
stays compatible with AnyCable server 1.6.21.

### Fixed

- Only sessions that the application authenticated are written to the session cache or keep
  their entry alive. A session with a failed authentication is no longer cached, as in AnyCable
  1.6.22 (D-083).
- After a remote disconnect, a node authenticates the identifiers' earlier sessions through the
  application instead of restoring them from the session cache, for the sessions TTL. Sessions
  authenticated afterwards are restored as usual. Cache entries record when the session was
  authenticated. AnyCable 1.6.22 removes the cache entry of a session that a remote disconnect
  closes; Cabby also covers the identifiers' sessions that were not connected at that moment
  (D-084).
- A remote disconnect (Rails' `ActionCable.server.remote_connections.where(...).disconnect`)
  closes every connection of the identifier, as in AnyCable 1.6.22. Before, as in AnyCable
  1.6.21, only one of them was disconnected, and the identifier's other connections stayed open
  and subscribed (D-085).
- The application secret set to `none` (`--secret=none`, `CABBY_SECRET=none`,
  `ANYCABLE_SECRET=none` or `secret = "none"`, which `cabby --print-config` writes when no secret
  is set) is treated as not set: no other secret is derived from it, and Cabby logs a warning at
  startup. Before, as in AnyCable 1.6.21, `none` was used as the application secret; AnyCable
  1.6.22 no longer derives the HTTP broadcast and RPC secrets from it either. `none` still turns
  off a single secret, such as `--http_rpc_secret=none` (D-086).
- The node's pub/sub subscription for a stream now follows the sessions that hold it (D-091). A
  channel that starts a stream it already has holds it once, so the node unsubscribes when the
  last session leaves; before, the extra reference kept the subscription until restart. A stop
  for a stream the channel does not hold changes nothing; before, it could unsubscribe the node
  while another session still held the stream, and that session stopped receiving broadcasts
  from other nodes. Streams in a reply for a channel the session does not have (such as a
  rejected subscription) are not subscribed, as in AnyCable 1.6.22.

## [0.5.2] - 2026-11-27

Cabby 0.5.2 gives request bodies a time limit in the HTTP broadcast endpoint, the API and the
Pusher API, answers `400` for stream names that are not valid UTF-8 in SSE, Durable Streams and
the API, and sends the StatsD metrics still queued when the server stops. No setting changes. It
stays compatible with AnyCable server 1.6.21.

### Fixed

- HTTP broadcasts (`--broadcast_adapter=http`), the API (`POST <api>/publish`) and the Pusher
  REST API (`POST .../events`, `.../batch_events`): a request body must arrive within 5 s of
  the request's checks, as an SSE POST body must since 0.4.2; a later or stalled body is
  answered `422` (`failed to read request body`, the API with `error="i/o timeout"`) and the
  connection closes. Before, reading it had no deadline, so a body that stopped arriving held
  the request until the client closed the connection (D-119).
- SSE (`--sse`): a GET whose `identifier`, `channel`, `stream`, `signed_stream` or
  `turbo_signed_stream_name` parameter is not valid UTF-8 once decoded (`?stream=%ff`) is
  answered `400` (`failed to build subscribe command error="query parameter \"stream\" is
  not valid UTF-8"`). Durable Streams (`--ds`) answers `400` for such a `signed` parameter, as
  for such a stream path since 0.4.2. Before, the value was decoded with U+FFFD, so `%ff`,
  `%fe` and `%EF%BF%BD` named the same stream (D-120).
- API: `GET <api>/presence/<stream>/users` with a stream that is not valid UTF-8 once decoded
  is answered `400`. Before, every such stream read the presence of the stream named U+FFFD
  (D-121). Other query parameters (`pi`, `ptp`, `sid`, `history_since`, `offset`, `cursor`, …)
  are read as before; D-122 records how they differ from AnyCable.
- StatsD (`--statsd_host`): metrics queued just before shutdown are sent before the process
  exits, as AnyCable's StatsD client flushes them on close. Before, stopping the writer did not
  wait for them, so they could be lost when the process ended. The wait is at most 1 s, so a
  StatsD server that stops reading cannot hold the shutdown; a writer that is not connected
  drops them at once, as before (D-123).
- mruby metrics formatter (`--metrics_log_formatter`, `mruby` builds): a formatter slower than
  the metrics interval formats the newest snapshot; snapshots written while it is busy replace
  the one waiting. Before, every snapshot was queued without a limit, so the formatter fell
  further behind and the queue grew each interval (D-124).
- mruby (`mruby` builds): a decoding error for a string that is not an integer quotes the
  string as Go's `strconv.Quote` does (`parsing "\a"`, `parsing "\u0085"`), through the shared
  quoting helper. Before, the mruby module had its own quoting, which wrote these characters as
  `\x07` and `\x85`.

## [0.5.1] - 2026-11-27

Cabby 0.5.1 makes stopping the server dependable: a second Ctrl-C stops it at once, a shutdown
step that fails can no longer leave the process running, and embedded NATS stops with Cabby. It
also fixes a client command that could wait for a free thread, and the disconnect queue's backlog
limit under concurrent disconnects. No setting changes. It stays compatible with AnyCable server
1.6.21.

### Fixed

- Shutdown: a second SIGINT or SIGTERM stops the server at once, as in AnyCable, also while
  the WebSocket, API or Pusher API server waits for an HTTP request in progress (one whose head
  has not fully arrived waits for up to 5 s). Before, those servers kept waiting for the request
  or for the shutdown timeout. The process also exits without `panicked at ... A Tokio 1.x
  context was found, but it is being shutdown` messages on stderr, which were printed for each
  Disconnect call still in progress when a second signal or the shutdown timeout ended the
  shutdown; the exit status was 0 already.
- Shutdown: a panic in a shutdown step (a component's shutdown, or a session's Disconnect call
  while the node disconnects its sessions) no longer leaves the process running. Before, the
  shutdown stopped at the panicking step without reporting it, and the process kept running,
  ignoring further signals, until it was killed. The panic is now logged (`shutdown step
  panicked`), the remaining steps run, and the process exits 1 with `shutdown step panicked:
  <message>`. A session whose Disconnect call panics no longer holds the shutdown until its
  timeout (D-117).
- Embedded NATS (`--embed_nats`): Ctrl-C in a terminal shuts Cabby down gracefully and it exits
  0, as AnyCable does. Before, the signal also reached the `nats-server` child, which stopped at
  once: Cabby logged `embedded NATS server exited unexpectedly` and exited 1, and the NATS broker
  and pub/sub lost their connection during the shutdown. The child now runs in a process group
  of its own and is stopped by Cabby, after the components that use it.
- Embedded NATS: when Cabby is killed (SIGKILL), its `nats-server` child stops too and frees its
  ports, as AnyCable's in-process server does. Before, the child kept running and holding its
  ports, so the next start failed until it was stopped by hand. A watchdog process (`/bin/sh`)
  stops it when Cabby's end of a pipe closes; without `/bin/sh` the child outlives a killed
  Cabby, as before.
- Embedded NATS: with an IPv6 address (`--enats_addr=nats://[::1]:4222`),
  JetStream readiness is checked at `nats://[::1]:4222`. Before, the check used
  `nats://::1:4222`, which the client refuses, so `JetStream cluster is ready` was never logged
  (the NATS broker and pub/sub were not affected). An empty host (`--enats_addr=nats://:4222`,
  every interface) no longer fails the start with `failed to start NATS server within 5
  seconds`: the server is checked on `127.0.0.1`.
- Disconnect queue: the backlog limit (`--max_disconnect_backlog_size`) holds when sessions
  disconnect at the same time. Before, each of them could pass the size check before any was
  added, so the queue could grow past the limit by one session per concurrent disconnect. The
  check and the insertion are now made together; a session over the limit is discarded and
  counted in `disconnect_queue_discarded_total`, as before (D-118).
- WebSocket: a close frame requested without waiting (as when a client is refused with
  `Try again later`) is sent even if the last reference to the connection is dropped before the
  connection's task writes it. Before, the task could see the dropped reference first and close
  the socket without the close frame. No current path drops the connection that early (every
  client is admitted), so no client saw this.
- Client commands: a command queued while the command pool was briefly over its thread limit (a
  thread coming back from an RPC call takes its seat back) no longer waits for a busy thread or for
  an idle thread's 30 s timeout. The idle thread woken for it retired without passing the wakeup
  on; it now hands it to another idle thread.
- `cabby-bench`: a server under test that finds its port taken is started again on another port
  also when it is Cabby, whose error text says "Address already in use" with a capital letter.

## [0.5.0] - 2026-11-27

Cabby 0.5.0 fixes message loss right after a subscription with Redis or Postgres pub/sub, hardens
the Redis Streams broadcaster and the Postgres adapters, and makes Redis Sentinel TLS work as in
AnyCable. That last change is breaking for Sentinel nodes that accept TLS only (see "Changed").
It stays compatible with AnyCable server 1.6.21.

### Added

- `--redis_sentinel_tls` (`CABBY_REDIS_SENTINEL_TLS`, `sentinel_tls` in `[redis]`; Cabby only):
  TLS for the connections to the Redis Sentinel nodes, with the `--redis_tls_*` verification, CA
  and client certificate of the master. Off by default (D-115).

### Changed

- **Breaking for Sentinel nodes that accept TLS only:** with `--redis_sentinels`, the scheme of
  the first Sentinel URL (`rediss://`) turns TLS on for the master only, and the connections to
  the Sentinel nodes are plain, as in AnyCable. Before, Cabby used TLS for both, so a
  configuration with plain Sentinel nodes and a TLS master failed to connect. If you use
  `rediss://` in `--redis_sentinels` and your Sentinel nodes accept TLS only, set
  `--redis_sentinel_tls`. While the master uses TLS and the Sentinel nodes do not, Cabby logs
  `Redis Sentinel connections do not use TLS; rediss:// in --redis_sentinels applies to the
  master only (set --redis_sentinel_tls=true to use TLS with the Sentinel nodes)` at startup, at
  info level. The implicit form (`--redis_url=rediss://sentinel:26379?master_set=mymaster`) follows the same rule
  (D-115).

### Fixed

- Redis and Postgres pub/sub (`--pubsub=redis`, `--pubsub=postgres`): a client now gets every
  message published after its subscription was confirmed. A node's first subscription to a
  stream became active a few milliseconds after the confirmation was sent, and a message
  another node published meanwhile was lost (a broker still stored it). The confirmation (and a
  history requested with the subscription) is now sent once Redis confirmed the `SUBSCRIBE`, or
  the `LISTEN` for the stream's Postgres channel is done, as AnyCable does with Redis. The wait
  is at most 1 s: past that the subscription is confirmed as before, with a warning
  (`pub/sub subscription is not active yet`). It holds back neither other subscriptions nor
  streams the node already receives. SSE and Durable Streams live reads are covered too (D-105).
- Action Cable subscriptions with `history`: a message published while the subscription starts
  reaches the client once, after the history. Before, it could arrive live ahead of the
  history (even ahead of `confirm_subscription`) and again inside it. Live messages of the
  subscription are now held until `confirm_history` is sent, and those the history already
  contained are left out, as Durable Streams do (D-106).
- Redis Streams broadcasting (`--broadcast_adapter=redisx`): a read takes at most 1000 entries.
  Before, after the servers were stopped while broadcasts were added, the first server to read
  again took the whole backlog in one reply, and the other servers claimed its entries that had
  waited longer than the read block time and broadcast them too, so some broadcasts reached
  clients twice. A backlog is now shared by the servers that read it, 1000 entries at a time,
  so entries are no longer claimed while their server works through a large reply (D-109).
- Redis Streams broadcasting: claiming the entries a stopped server left pending continues
  where the last pass ended. Before, every pass started at the beginning of the pending list, so
  100 entries there whose handling kept failing (an entry without a `payload` field, for
  example) were claimed again every time, and the entries after them were never broadcast
  (D-110).
- Redis Streams broadcasting: when every attempt connects and a command then fails (a value of
  another type at the stream key, a command the Redis user may not run), the delay before the
  next attempt grows to 8 to 16 s. Before, the reader reconnected every 250 ms and wrote four log
  records each time, without end. The first retry after a read that worked is still 250 ms, so
  a consumer group deleted by a flush is created again as quickly as before; while Redis can't
  be reached the delays are unchanged (D-111).
- Redis Sentinel: a master name written without a scheme (`--redis_url=mymaster` with
  `--redis_sentinels`) names that master. Before, Cabby asked the Sentinel nodes for a master with
  an empty name and failed to connect. An empty name now stops startup with `no Redis Sentinel
  master name: give it as the host of --redis_url (redis://<name>)` (D-116).
- Postgres broadcaster (`--broadcast_adapter=postgres`) with `--broker=postgres`: an outbox row
  holding a message Postgres can never store (a NUL character in `data` or in the stream name, or
  a stream name over 2704 bytes, the limit of an index entry) no longer holds back the rows after
  it. Before, the broker's error was retried at the head of the outbox for as long as the node
  ran, and no later row was broadcast. Such a row is now deleted with an error naming its ID
  (`dropping a broadcast Postgres can't store`); other broker errors are still retried.
- Postgres broadcaster: in a `SQL_ASCII` database, a row whose payload is not UTF-8 is deleted and
  logged as a row that is not JSON. Before, the server failed the claim of every batch on it, so
  nothing more was broadcast from the outbox.
- Postgres broadcaster: shutting down stops handing outbox rows to the broker after the row in
  progress. Before, a node went on through the batch it had claimed (up to 100 rows, or 10 s),
  shutdown gave up waiting for it after 5 s, and rows were still handed to the broker after
  shutdown had returned. The rows not handed over stay in the outbox for the other nodes.
- Postgres broker (`--broker=postgres`): a pruning step that fails no longer stops the steps
  after it. Before, a step that failed every pass (history that another session's lock kept
  from being deleted, for example) ended the pass, so expired sessions and streams were never
  deleted. Each step now runs in turn, waits at most 2 s for a lock, and gets its share of the
  20 s pass, and the error names the steps that failed and their tables.
- Postgres pub/sub (`--pubsub=postgres`): the sweep of expired `pubsub_overflow` rows no longer
  holds up publishing. It ran as one `DELETE` of every expired row on one of the two publish
  connections, so the publications sent on that connection waited behind it; when a row it
  needed was locked, they failed after 10 s (`failed to publish messages error="timed out"`)
  and were lost, and the server went on waiting for the lock after Cabby had dropped the
  connection. The sweep now runs on a connection of its own (`cabby pubsub-maintenance
  <channel>`, so a node opens up to 11 connections), deletes 10000 rows per statement for at
  most 10 s per sweep, and skips rows another session holds.
- Postgres adapters: timeout errors say what timed out, after how long and on which server.
  `query timed out after 10s` now ends with `: no answer from host:port/db`; a claim statement
  that timed out names the statement and the outbox (`COMMIT (claiming from
  public.cabby_broadcasts) timed out after 10s: no answer from ...`) instead of `a claim
  statement timed out`; a pruning step, a publication, a connect, the `LISTEN` and the heartbeat
  (with `--postgres_keepalive_interval`, which sets its wait) say how long they waited. When the
  server ends a statement for one of its limits, the error names the setting and whether Cabby
  set it (pruning, the overflow sweep, the claim transaction, startup) or the server's
  configuration did, for example `ERROR: canceling statement due to lock timeout (lock_timeout,
  set for Cabby's role or database, or in the options of --postgres_url)`.

## [0.4.2] - 2026-11-27

Cabby 0.4.2 fixes request handling in the SSE and Durable Streams endpoints, keeps metrics
writers off the server's runtime threads, and makes `--print-config` output load back. It stays
compatible with AnyCable server 1.6.21.

### Fixed

- SSE (`--sse`): a request is answered from its request line and headers without waiting for
  its body: a preflight, a method that is not served, a failed sign-in (`401`), a POST body
  announced over 64 KiB (`400`), and a GET, whose body is never read. Before, the endpoint read
  the whole body first, so a request whose headers announced a body the client did not send
  got no response. A POST is now signed in before its body is read, so one whose commands
  cannot be parsed and whose sign-in fails gets `401` instead of `400`. Durable Streams
  (`--ds`) already answered without reading a body; a test now pins it (D-096).
- SSE: the body of a POST must arrive within 5 s of the sign-in; a later or stalled body is
  answered `400` (`failed to build subscribe command error="i/o timeout"`) and its session
  is disconnected. Before, reading it had no deadline (D-097).
- SSE: a message type with a line terminator is no longer written as the `event:` field, and a
  stream name or epoch with one no longer as the `id:` field; the event keeps its data. Before,
  the rest of such a value was read as further fields of the event (D-098).
- Durable Streams SSE: a line terminator in the history data (pretty-printed JSON, for
  example) starts another `data:` field, so the client gets the whole batch. Before, the client
  got the batch up to the first line terminator (D-099).
- Durable Streams: a stream path with `://` in it (`/ds/https://example.com/feed`) names that
  stream, as in AnyCable. Before, everything up to the host was dropped, so the request read the
  stream `feed`, and with a signed stream name it was answered `401`. Absolute-form request
  targets (`http://host/ds/feed`) are read as before.
- Durable Streams: a stream path that is not valid UTF-8 once decoded (`/ds/%ff`) is answered
  `400`. Before, every such path read the stream named U+FFFD, so `/ds/%ff`, `/ds/%fe` and
  `/ds/%EF%BF%BD` read the same stream (D-104).
- StatsD metrics (`--statsd_host`): the host lookup, connect and sends no longer run on a
  thread of the server's runtime. While the host did not resolve, every metrics interval held a
  runtime thread for the resolver's timeout (5 s for a `.local` name), so on a one-CPU host the
  whole server paused, and shutdown waited for the lookup. As in go-statsd, a sender thread of
  the writer owns the socket and connects again 5 s after a failed connect or send; the metrics
  task only queues packets. Up to 10 packets wait in the queue; when it is full, new packets are
  dropped and reported once a minute (`<n> packets lost (overflow)`, as go-statsd).
- mruby metrics formatter (`--metrics_log_formatter`): loading the script no longer holds a
  thread of the server's runtime. A script whose top-level code ran for a long time paused the
  server meanwhile on a one-CPU host, and one that never finished stopped it. Each metrics
  writer now starts on a thread of its own, as only the metrics goroutine waits in Go; shutting
  down during the load returns at once. A script that fails to load still stops the server at
  startup with the same error.
- Prometheus endpoint (`--metrics_http`) served on the main port or another port of the
  server: when its path is also another route's (health, WebSocket, SSE, Durable Streams, API),
  that route answers there, as in Go. Before, the metrics endpoint replaced it, because it was
  mounted after the other routes; it is now mounted first.
- `--print-config`: the `[rpc]` section loads back to the settings it was printed from. A CA set
  with `--rpc_tls_root_ca` (a path or PEM contents) is written as `tls_root_ca_path = "…"`
  instead of a commented-out placeholder, so loading the printed file keeps the CA and TLS on
  RPC connections. `--rpc_tls_verify=false`, a `--rpc_command_timeout` of 0 (no limit) and an
  empty `proxy_headers` are written as set too, instead of the commented-out defaults (D-092).
- `--print-config`: string values that contain `"`, `\`, a newline or another control character
  are escaped in every section, `[rpc]` included, so the printed file loads back to the same
  settings. Before, such a value made the file fail to load, or load as another value. The same
  goes for list items and for metrics tag keys that are not bare TOML keys (`tags."a.b"`, which
  loaded as a nested table before). Characters TOML has no short escape for are written `\u00XX`
  (Go writes `\a`, `\v` and `\x7f`, which TOML does not define). Values with nothing to escape
  print as before, as AnyCable prints them (D-102).
- Error texts and logs no longer show part of a password in URLs where a `/`, `?` or `#` in
  the password follows a part that reads as a port (`redis://user:4821#rest@host`), or where a
  comma in the password splits a URL list (`--redis_url`, `--redis_sentinels`, `--nats_servers`,
  `--rpc_host`). Such URLs are shown as invalid URLs are (D-080), by their scheme only, or as
  `***` in the Redis start records; a NATS server written without a scheme and with credentials
  is logged without them. Connections are unchanged (D-093).
- Postgres: a password with a `/` and an `@` (`postgres://user:pa/ss@word@db/app`) is read up
  to the `@` before the host. Before, part of it was read as the host, and the startup records
  and connection errors showed it.
- Error texts that quote a value (for example invalid flag and environment variable values)
  escape the characters Go escapes: separators such as U+00A0, format characters such as
  U+200B, private-use characters and noncharacters. Before, only control characters were
  escaped.

## [0.4.1] - 2026-11-26

Cabby 0.4.1 fixes stream history in the memory, SQLite and NATS brokers, the NATS session
keepalive, and Durable Streams live reads. It stays compatible with AnyCable server 1.6.21.

### Fixed

- Memory broker, and the history of the SQLite broker and the NATS broker's local copy: a
  message broadcast while the expiry pass dropped its stream could be missing from history, and
  the next message to that stream got the same offset. Every stored message is now kept with its
  own offset (D-087).
- NATS broker: a session keepalive that finished after a newer commit of the same session
  replaced it with the older state, which a restore then returned. The keepalive now writes
  only over the revision it read, and no longer writes back a session that expired or was
  deleted meanwhile (D-088).
- Durable Streams live reads (`live=long-poll`, `live=sse`): a message published while the read
  starts is no longer skipped. The subscription is installed before the history is read, live
  messages wait until the history is written, and messages the history delivered are not sent
  again. A long-poll with nothing to catch up on returns such a message instead of waiting for a
  later one or answering `204` (D-089).
- Durable Streams SSE: every client's `control` events carry its own `streamCursor`. Before, the
  SSE clients of a stream got the cursor of one of them with each live message. The data is still
  encoded once per message (D-090).

## [0.4.0] - 2026-11-26

Cabby 0.4.0 delivers broadcasts with less CPU and lower latency, and uses far less memory when
messages are large. It also fixes how Cabby handles gRPC backend restarts, slow readers, presence
with deeply nested info, `--pong_timeout` and starting with busy PostgreSQL tables. It stays
compatible with AnyCable server 1.6.21. Two changes to the Rust embedding API are breaking (see
"Changed").

### Changed

- Lower CPU and allocation overhead on the broadcast fan-out hot path (thin LTO and
  `codegen-units = 1` in release builds, borrowed encoder IDs, cached hot metric counter
  handles and session config, single-hop non-blocking writes, single batch write timer, and
  fewer wakeups).
- **Breaking (Rust embedding API):** `cabby_core::encoders::SentFrame.payload` is now
  `bytes::Bytes` instead of `Vec<u8>`, so broadcast frames are shared across WebSocket
  connections with a reference-count bump instead of copying or re-boxing.
- WebSocket data frames and server pings are written straight to the socket, already framed,
  with one vectored write per batch: payloads are no longer copied into a per-connection write
  buffer, and a batch over 1 KiB is no longer split into several writes. With large messages this
  saves memory, CPU and latency: a 5,000-client room receiving 32 KiB messages used 62 MB, down
  from about 318 MB in 0.3.0.
  `--write_buffer_size` is still accepted, but only control frames (pongs, close frames) go
  through that buffer.
- The write timeout (`--ws_write_timeout`) of a WebSocket batch starts when the batch is
  written, as in AnyCable, instead of when its last frame is queued: frames that wait behind
  another batch, or for a busy CPU, keep their whole timeout. A client that does not take a
  batch within the timeout is still disconnected. The earliest limit of a batch's frames bounds
  it: a native ping (`--enable_native_pings`) keeps its own deadline, half the ping interval
  from when it is sent, and never gives the data written with it more than the write timeout.
- A WebSocket connection ends when writing a pong fails or takes more than a second, and
  messages behind that ping are not executed, as in AnyCable when nothing else is being
  written. Before, the failure was ignored. (While frames are being written, Cabby answers
  pings after that batch.)
- A WebSocket client that is behind with reading is still read, one message per batch of frames
  written to it (D-072). Before, its commands waited until it had caught up, and with
  `--pong_timeout` it was disconnected once it was behind for longer than that, since its pongs
  waited too. As in AnyCable, a close frame or the end of the stream from such a client now ends
  the connection after at most the batch being written, without sending the frames still queued. A
  pong to a ping read this way must also be written within a second.
- **Breaking (Rust embedding API):** `cabby_server::node::Connection::try_write_frame` takes the
  write timeout (a `Duration`, from the start of the write) instead of a deadline.

### Fixed

- The depth of presence info is bounded: info nested deeper than 126 levels is kept and sent as
  its JSON text (D-073).
- A session whose client sent a message that cannot be decoded ends when its connection does.
  Before, the connection was no longer read, and its end was only noticed by a later write
  (D-074).
- HTTP RPC requests cancelled because their session closed no longer count as failures for the
  circuit breaker (D-075).
- gRPC: after every connection attempt to the RPC backends failed, Cabby reconnects in the
  background with backoff (1 s at first, up to 2 minutes), as AnyCable does. Before, RPC calls
  kept failing with `grpc connection is not ready` after the backend was back on the same
  address, until Cabby was restarted. While no backend is connected, a background attempt that gets
  no answer within 20 s counts as failed too, and the host name is resolved again.
- The session id is a JSON string in the welcome message and in the identifiers of public and
  no-auth connections, whatever characters it contains (D-076).
- Sessions with the same id (a proxy may repeat an `X-Request-ID`) are registered, subscribed and
  unregistered independently (D-077).
- JWT: tokens over 128 KiB, or with a header segment over 8 KiB, are rejected, and the claims are
  decoded after the signature has been verified (D-079).
- Errors about an invalid Redis or NATS URL leave out its user and password (D-080).
- The warning about unverified Redis TLS certificates also covers `valkeys://` and schemes in
  upper case, and a new one says when a URL asks for TLS but connections do not use it, such as
  a `rediss://` master with Sentinel addresses without TLS (D-081).
- Durable Streams serve a client only when authentication succeeded, as the SSE endpoint does
  (D-078).
- Postgres adapters: a node starting while another session wrote to Cabby's tables, or ran
  `VACUUM` on them, waited without a limit, and the broadcasts of running nodes failed behind it.
  A start no longer takes exclusive locks on tables and indexes that exist, and one that needs a
  lock another session holds stops after a few seconds with an error naming the statement (see
  [`docs/postgres.md`](docs/postgres.md)).
- Postgres broadcaster: a connection that went silent while the claim of an empty outbox was being
  committed could stop the node from claiming broadcasts; the commit now has the same timeout as
  the other claim statements.
- Redis pub/sub and the legacy `redis` broadcast adapter couldn't connect with an implicit Sentinel
  URL (`redis://sentinel:26379?master_set=mymaster`) (D-082).
- The timer queue is bounded by the timers that can still fire: a session's timer that is
  stopped or re-armed leaves the queue at once instead of at its old deadline, also when a
  connection ends before its session is set up. With `--pong_timeout`, a pong that does not change
  which deadline comes first no longer touches the queue.

## [0.3.0] - 2026-11-24

Cabby 0.3.0 adds multi-node history and session recovery without NATS: a Redis broker for
deployments that already run Redis, and PostgreSQL pub/sub, broadcasting and a broker for apps
that already run Postgres. It stays compatible with AnyCable server 1.6.21; two changes need
attention when upgrading (see "Changed").

### Added

- `cabby-healthcheck` reads the host from `CABBY_HOST` or `ANYCABLE_HOST`. For an empty
  host, `localhost`, `0.0.0.0` or `::` it tries `127.0.0.1`, then `::1`; for an IP address,
  that address; for a host name, every address it resolves to, IPv4 first. The first healthy
  address passes the check.
- SQLite broker files use incremental auto-vacuum, so space freed by pruning goes back to the
  file system. A file written by an earlier Cabby is converted once when it is opened (a
  `VACUUM`, logged with the page counts before and after); shutdown frees pages only within
  the shutdown timeout. The conversion needs free disk space of about the file's size, for a
  temporary copy in SQLite's temp directory and for the WAL next to the file; if it fails,
  Cabby logs a warning and uses the file unconverted.
- The Redis broker (`--broker=redis`): stream history and sessions shared by several nodes
  through Redis ([guide](https://docs.cabbyhq.com/redis), D-069).
- PostgreSQL pub/sub and broadcasting (`--pubsub=postgres`, `--broadcast_adapter=postgres`):
  several nodes share broadcasts through the app's Postgres, and the app can broadcast by
  inserting into an outbox table inside its own transactions
  ([guide](https://docs.cabbyhq.com/postgres), D-070).
- The PostgreSQL broker (`--broker=postgres`): stream history, offsets and session recovery
  shared by every node ([guide](https://docs.cabbyhq.com/postgres), D-071).

### Changed

- **Breaking:** Pusher needs a secret. When Pusher is enabled (`--pusher_app_id` and
  `--pusher_app_key`) without `--pusher_secret` or `--secret`, Cabby stops at startup with
  `Pusher requires a secret (--pusher_secret or --secret)`.
- **Breaking for very large responses:** `rpc.max_recv_size` (`--rpc_max_call_recv_size`) now
  also limits HTTP RPC response bodies, to 16 MiB by default. A larger response fails the call
  without a retry and does not count against the circuit breaker.
- Prometheus label values escape `\`, `"` and newlines, so the exposition output stays valid
  for any tag value.
- The dedicated Prometheus listener (`--metrics_host` different from `--host`) uses the
  server's TLS settings, the main server's header timeout and limits, a connection limit of
  `--max-conn` (1024 when it is 0) and a 60 s idle timeout for keep-alive connections.
- The SQLite write queue is also bounded by 64 MiB of payload; history writes it drops make the
  next start use a new epoch, as for the op count bound.
- URL credentials (`user:password@`) are left out of HTTP RPC error messages and debug output.
- The embedded NATS config file is created with mode 0600 under a random name, and the default
  JetStream store directory with mode 0700; an existing default store directory must belong to
  the user running Cabby.

## [0.2.0] - 2026-11-24

Cabby 0.2.0 is compatible with AnyCable server 1.6.21: an AnyCable deployment that swaps
`anycable-go` for `cabby` and keeps its `anycable.toml` and `ANYCABLE_*` variables behaves as
before.

### Added

- The SQLite broker (`--broker=sqlite --sqlite_path=<file>`): stream history, offsets and
  sessions survive a graceful restart of a single node, without Redis or NATS. The Docker image
  has a data directory for it, `/var/lib/cabby`, owned by its non-root user.
- `cabby.toml` and `/etc/cabby/cabby.toml`, found before `anycable.toml` and
  `/etc/anycable/anycable.toml`.
- `CABBY_*` environment variables, read before `ANYCABLE_*`, with one warning per setting
  when both are set to different values. `CABBY_NATS_SERVER_BIN` names the `nats-server`
  executable for embedded NATS (`CABBY_NATS_SERVER` still works).
- A startup warning when a Redis URL is set but no broadcast adapter reads from Redis (the
  Docker image takes broadcasts over HTTP only unless `CABBY_BROADCAST_ADAPTER` or
  `ANYCABLE_BROADCAST_ADAPTER` says otherwise).
- A built-in health check in the Docker image (`cabby-healthcheck`: `GET /health` on the main
  port, or a TCP connection when TLS is configured).

### Changed

- `--help` lists the `CABBY_*` variable names instead of the `ANYCABLE_*` ones, which still
  work.
- mruby is a cargo feature, off by default and not in release builds. `--metrics_log_formatter`
  needs a build with `--features mruby`, and otherwise stops with an error that says so.

### Removed

- The usage telemetry code. The `cabby` binary never sent telemetry; now the code is gone, and
  `ANYCABLE_DISABLE_TELEMETRY` and the other telemetry variables are accepted and ignored.
- `RunnerOption::Telemetry` from the embedding API.

## [0.1.0] - 2026-11-23

The first release: binaries for Linux (x86_64 and arm64, glibc 2.28 or newer) and macOS (Apple
silicon), and the multi-arch image `ghcr.io/danig2k/cabby:0.1.0`.
