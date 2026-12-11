# Compatibility

Cabby is a port of AnyCable's open-source Go server at the commit pinned in
[`compat/upstream.lock`](../compat/upstream.lock) (`anycable/anycable@ef995afb`, server version
1.6.22). It was built tests-first: the whole upstream test corpus of 1.6.21, 923 cases (Go unit
tests, Benchi, go-mruby, feature tests and the AnyT conformance suite), was translated to Rust and
verified against the Go server before any Cabby code was written, and the 42 cases 1.6.22 added
were translated and verified the same way before Cabby followed them. Of the 965 cases, 934 are
verified against Go; 31 test behavior Go can't expose and run against Cabby only. 964 pass
against Cabby; 1 is retired by design (telemetry, D-058)
([`compat/test-map.json`](../compat/test-map.json), summarized by `cargo xtask report`).

Cabby's own documentation is at [docs.cabbyhq.com](https://docs.cabbyhq.com/install); the
[AnyCable server docs](https://docs.anycable.io) describe the features the two share. Intended
differences from the Go server, such as Redis 6 or later for pub/sub, are recorded in
[`compat/deviations.md`](../compat/deviations.md), most with a pinning test. AnyCable Pro features
are out of scope.

Every finding from an [independent review](review/2026-11-fable-review.md) is fixed with a
regression test.

## Migrating from AnyCable

Swap the `anycable-go` binary for `cabby`; your `anycable.toml`, `ANYCABLE_*` variables and
flags keep working, and `anycable-rails` and your channels need no changes. The image
(`ghcr.io/cabbyhq/cabby`) differs from a plain binary in two defaults: it listens on `0.0.0.0` and
takes broadcasts over HTTP only. If your app broadcasts through Redis, set
`CABBY_BROADCAST_ADAPTER` or `ANYCABLE_BROADCAST_ADAPTER` (for example `http,redisx,redis`);
Cabby warns at startup when a Redis URL is set but no broadcast adapter uses it (with
`--broker=redis`, whenever no broadcast adapter reads from Redis). Rename
to `cabby.toml` and `CABBY_*` when convenient ([`docs/configuration.md`](configuration.md)).
Two things look different: `cabby --version` prints `cabby 0.6.2 (AnyCable 1.6.22 compatible)`
instead of `1.6.22`, and Cabby sends no telemetry. The `x-anycable-version` header still says
`1.6.22`; `x-cabby-version` next to it gives Cabby's version. Cabby also reads `X-Cabby-*` request
headers and `cabby-token.<jwt>` subprotocols, sends `x-cabby-meta-<key>` RPC headers next to the
AnyCable ones, and names its metrics `cabby_*` with `--metrics_namespace=cabby`
([`docs/configuration.md`](configuration.md#cabbys-names-for-request-and-response-headers)). The application secret set to `none` (`--secret=none`, `ANYCABLE_SECRET=none`,
`secret = "none"`) is treated as not set, as in AnyCable 1.6.22, and Cabby logs a warning at
startup; remove the setting, or set a real secret. `none` still turns off a single secret, such
as `--http_rpc_secret=none` (D-086, [`docs/configuration.md`](configuration.md#secrets-and-none)).
`--allowed_origins` also accepts full origins such as `https://app.example.com`, which never
match in AnyCable, and Cabby warns at startup about entries that can never match (D-128,
[`docs/configuration.md`](configuration.md#allowed-origins)). Cabby generates every session id
(and Pusher socket id) and logs a valid `X-Request-ID` as `request_id=`;
`--request_id_as_session_id` makes the header the session id, never a Pusher socket id (D-137, D-206,
[`docs/configuration.md`](configuration.md#session-ids)).
Cabby verifies the certificate of a Redis server reached over TLS (`rediss://`) by default, where
AnyCable checks it only with `--redis_tls_verify`; with a self-signed certificate, a private CA or
a certificate for other names, give the CA with `--redis_tls_ca_cert_path` or set
`--redis_tls_verify=false` (D-138, [`docs/configuration.md`](configuration.md#redis-tls)).
Cabby closes an HTTP keep-alive connection that waits more than 620 s for its next request;
WebSocket connections and streamed responses are not affected. Set
`--idle_timeout=0` to keep idle connections open, or a value above your load balancer's idle
timeout if it is longer ([`docs/configuration.md`](configuration.md#idle-keep-alive-connections)).

## Supported for compatibility

These features work, are covered by the translated tests, and stay supported so that existing
AnyCable deployments can switch without changes. For new setups, prefer the alternative in the
last column.

| Feature | What it does | For new setups |
|---|---|---|
| Embedded NATS (`--embed_nats`) | Runs a `nats-server` as a supervised child process ([`docs/enats.md`](enats.md)). You install `nats-server` yourself; release artifacts don't include it | an external NATS server (`--nats_servers`), for example the official `nats` image |
| CableReady streams (`--cable_ready`) | Verifies signed CableReady stream names | Turbo Streams (`--turbo_streams`) or signed streams |
| Legacy Redis pub/sub broadcasting (`--broadcast_adapter=redis`) | Takes broadcasts from a Redis pub/sub channel | `http` or `redisx` (Redis streams) broadcasting |
| StatsD metrics (`--statsd_host`) | Sends metrics to a StatsD server | Prometheus (`--metrics_http`) |
| mruby metrics formatters (`--metrics_log_formatter`) | Formats metrics log lines with a Ruby script ([`docs/mruby.md`](mruby.md)). A build feature, off by default and not in release builds | Prometheus, or the default log format |

## Runtime dependencies

Two features run third-party code that Cabby doesn't rewrite in Rust: embedded NATS starts the
official `nats-server`, a Go binary, as a child process ([`docs/enats.md`](enats.md), D-026), and
the `mruby` build feature links mruby 1.2.0, a C library ([`docs/mruby.md`](mruby.md)). Release
builds contain neither.

## Fixes over the reference server

- **Redis silently drops a subscription** ([AnyCable issue 275](https://github.com/anycable/anycable/issues/275)):
  the Go server stops delivering broadcasts until it is restarted. Cabby resubscribes within about
  1 s, or notices a half-open connection within about 10 s through a heartbeat.
- **Redis Streams broadcasting** (`--broadcast_adapter=redisx`): a read takes at most 1000
  entries, so after an outage the backlog is shared by the servers that read it, and entries are
  not broadcast a second time by servers that claim them while the first works through a large
  reply (D-109).
  Claiming the entries of a stopped server goes through its whole pending list, 100 entries a
  pass, so entries whose handling keeps failing don't hold back the ones after them (D-110).
  A failure that repeats on every attempt (a value of another type at the stream key) is
  retried after a growing delay, up to 8 to 16 s, instead of every 250 ms (D-111).
  With a block time of 0 (`--redisx_read_block_milliseconds=0`), shutdown doesn't wait for a
  read until an entry arrives, nor for a group creation Redis doesn't answer (D-147), and each
  read blocks for 2 s, so a claim pass runs every 2 s on a quiet stream too, taking up to 100
  entries from where the last one stopped: a few entries a stopped server left pending are
  handled within about 4 s (D-191). An entry whose handling keeps failing is retried at every
  pass, as in Go, and its failure is logged at error level once (D-148). A group creation or
  an acknowledgement that gets no answer has the reader reconnect instead of carrying on, and
  shutdown keeps a consumer for which entries are pending (one `EVAL` script checks and
  removes it, which a Redis user restricted by ACL needs: see
  [Redis ACL](redis-broker.md#redis-acl)), so that other servers claim them instead of losing
  them (D-188).
- **Pusher presence channels**: the socket that joins gets no `pusher_internal:member_added` for
  its own user; only the other subscribers do, as with Pusher. The Go server sends it to the
  joining socket too, so Laravel Echo's `joining` callback runs for the current user (D-136).
- **Live order of concurrent broadcasts**: in the Go server, storing a broadcast and handing it
  to the fan-out are separate steps, so two broadcasts to one stream handled at the same moment
  can reach subscribers in the reverse order of their offsets. Cabby hands a stream's broadcasts
  over in offset order ([Delivery order](#delivery-order), D-144).

## Delivery order

Every broadcast to a stream gets the next offset, and clients that miss messages catch up by
offset. On one server, every client (Action Cable, Turbo Streams, SSE, Pusher) gets a stream's
stored broadcasts in offset order. With several servers, each server delivers what reaches it
through pub/sub:

| Broker | Pub/sub | What a subscriber on any server gets in offset order |
|---|---|---|
| memory, SQLite | none (one server) | every message of the stream |
| memory, SQLite | Redis, NATS, Postgres | the messages of each server (every server has its own history and offsets) |
| Redis | Redis, same Redis settings (the default) | every message of the stream, whichever server stored it |
| Redis | NATS, Postgres, or Redis elsewhere | the messages that went through each server |
| NATS | any | the messages that went through each server |
| Postgres | any | the messages that went through each server |

How:

- **Memory and SQLite brokers** store a broadcast and hand it over as one step per stream; other
  streams don't wait.
- **Redis broker with Redis pub/sub** on the same Redis: the script that stores a broadcast also
  publishes it on the stream's channel. Redis runs a stream's scripts one after the other, so
  the channel carries the stream in offset order to every server, and a stored broadcast is
  always published ([Redis broker](redis-broker.md#delivery-order)).
- **The other brokers** store over the network. A server hands its broadcasts to pub/sub in
  offset order: a message waits until the broadcasts to the same stream that this server sent
  before its store was answered are answered too, and the stream's broadcasts keep going to the
  store without waiting for each other. Another server's broadcasts go through that server's
  own pub/sub connection, so messages that went through different servers can arrive in either
  order.

Not covered: transient broadcasts (they have no offset). Messages a server misses while its
pub/sub connection is down are covered in the next section.

## After a pub/sub outage

With several servers, a broadcast reaches another server's clients through that server's pub/sub
connection (Redis pub/sub, PostgreSQL `LISTEN`/`NOTIFY` or NATS). When that connection breaks,
the broadcasts published until it is back never arrive through it, and the clients of that
server stay connected without being told. What happens next depends on the broker (D-146):

| Broker | Pub/sub | Messages broadcast while a server's pub/sub connection was down |
|---|---|---|
| Redis, NATS, Postgres | any | delivered to that server's clients once the connection is back: once, before later messages, and in the order of [Delivery order](#delivery-order) (each server's messages in offset order with the pairs that order per server only) |
| memory, SQLite | Redis, NATS, Postgres | not delivered to that server's clients: each server keeps only its own history, so there is nothing to read them from |
| memory, SQLite | none (one server) | nothing to miss: there is no pub/sub connection |

How, with a broker whose history all servers share:

- The server remembers, for each stream with subscribers on it, the epoch and the highest offset
  it handed to its clients. Every message a server's clients get comes through its pub/sub
  connection, its own broadcasts included (they loop back), so a message sets the position for
  free. A stream that has kept a subscriber for a second without a message asks the broker where
  it is, so a quiet stream is covered too.
- When the connection breaks, those streams hold the messages that arrive live. Once the
  connection is back and every stream is subscribed again, each stream is read from the broker
  from its position, and what was read is delivered, followed by the held messages it did not
  contain, in the order they arrived. Clients need nothing new: the missed messages arrive as
  ordinary messages.
- Four streams are read at a time; a slow read holds back its own stream only. If the broker
  can't be read (with both on one Redis, it often answers a moment after pub/sub is back), the
  read is tried again for up to 10 seconds; after that the held messages are delivered without
  the missed ones, and the server logs an error.
- A live copy of a message the catch-up already delivered (a publication that waited in the
  server's queue while the connection was down) is dropped.
- If the history no longer holds every missed message (`--history_limit`, `--history_ttl`), the
  rest is delivered and the server logs one warning. If the stream got a new epoch meanwhile,
  what the history keeps of it is delivered after what is left of the old one, and the server
  logs one warning. The NATS and Postgres brokers report every kept message in the stream's
  current epoch, so with them every kept message is delivered after an epoch change.

Limits: messages that are not stored are not delivered after an outage either: transient
broadcasts (presence join and leave events among them: the member list stays right, but the
events published meanwhile don't reach that server's clients), and the legacy `redis` and `nats`
broadcast adapters, which deliver without the broker. With the pairs that order messages per
server only (the NATS and Postgres brokers, or Redis with another pub/sub), a message with a
lower offset that had not arrived when the connection broke is not read back. A stream with no
known position when the connection breaks is not caught up: one subscribed less than a second
earlier without a message, one subscribed again within a minute of its position being read, or
one whose position could not be read (a failed request is made again after 1, 2, 4 and 8
seconds, then given up with a warning); once the connection is back, the server logs one
warning with how many such streams it has. With the memory and SQLite brokers, a server's own
broadcasts made while its pub/sub connection is down don't reach its clients either, since they
come back through pub/sub.

**What it costs.** Delivery does one lookup and one uncontended lock per message. Learning a
quiet stream's position is one small request per stream that keeps a subscriber for a second
without a message (Redis: one `HMGET` of the stream's state, pipelined; Postgres: one query by
primary key for up to 100 streams; NATS: one `STREAM.INFO` per stream), sent by one thread, one
request at a time, at most once a minute per stream: a page that subscribes and leaves within the
second costs nothing. At most 10,000 streams wait for theirs; the rest are counted in a warning
and are caught up only once they get a message. Reads of missed messages happen only after an
outage.

**A client that returns during a catch-up.** A client that reconnects to the server while it is
catching a stream up, and asks for the history itself, gets the missed messages twice: in its
history, then as live messages when the catch-up delivers them, with the same offsets. An
extended-protocol client that drops a message whose offset is not above the highest it has seen
(as `@cabby/web` does) keeps each once. A base-protocol client asks for no history; it gets the
missed messages once, as live messages, including ones published shortly before it subscribed.

A pub/sub connection that stalls without breaking delays messages instead of losing them: they
arrive when it moves again. Redis pub/sub sends `PING` 5 s after the last one ends and treats a
connection that doesn't answer in 5 s as broken, then reconnects after 250 ms, then after about 2
to 4, 4 to 8, ... seconds. It starts a reconnect within about two seconds of Redis answering
while the engine is in backoff (D-196): during a wait longer than 1 s it checks at most once a
second whether Redis answers (connection setup, authentication and `PING` within 1 s, with the
subscriber's connection settings), and the first `PONG` starts one early reconnect for that wait.
The rate is per engine: a server running Redis pub/sub and the legacy Redis broadcaster
(`--broadcast_adapter=redis`) has two. A regular connection attempt already in progress can still
take its configured timeout, and delivery resumes only after resubscription. An early reconnect
that fails before the subscription is confirmed doesn't count against `max_reconnect_attempts`,
and one still running when the scheduled attempt is due is that attempt, with the next wait (or
giving up) later by as much as it started early: the server never gives up sooner than on the
schedule. Each check asks the Sentinels from the next one in turn, and cluster seeds from a random
one: a first Sentinel or seed that takes connections but never answers makes only the checks that
start at it time out, and the reconnect may first wait the dial timeout on that Sentinel, which it
asks first. PostgreSQL's `LISTEN` connection is checked every `--postgres_keepalive_interval`; a
NATS connection notices a dead server through the client's pings, and reconnects as
[`docs/nats.md`](nats.md) describes.

## Presence across servers

AnyCable keeps presence in each server's memory broker: with several servers, a client sees the
members connected to its own server only. In Cabby, the Redis broker (`--broker=redis`) keeps one
member list per stream for all servers on the same Redis, with one join and one leave per user
in the cluster (D-143, [`docs/redis-broker.md`](redis-broker.md#presence)). The memory and SQLite
brokers keep presence per server, as AnyCable's memory broker does; the NATS and Postgres brokers
keep none ([`docs/configuration.md`](configuration.md#presence-and-the-broker)).
