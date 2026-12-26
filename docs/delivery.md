# Delivery and presence

How broadcasts and presence reach clients when Cabby runs on one server or several.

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
- A stream holds up to 10,000 live messages. All streams on one subscriber share 64 MiB
  for these messages. If a message would exceed either limit, Cabby logs a warning, delivers
  that stream's held messages and the new one in order, and resumes live delivery for that
  stream without the missed messages.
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
primary key for up to 100 streams; NATS: one `STREAM.INFO` per stream, up to 64 in flight in
input order), sent by one thread, one batch at a time, at most once a minute per stream: a page
that subscribes and leaves within the second costs nothing. At most 10,000 streams wait for
theirs; the rest are counted in a warning and are caught up only once they get a message. Reads of
missed messages happen after an outage, when a slow server drops messages from its pub/sub queue
(see below), or when a Postgres pub/sub overflow row expires or cannot be read.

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

## A server that falls behind

Redis pub/sub and PostgreSQL `LISTEN` hand what they receive to the server through a queue (one per
Redis connection; one per PostgreSQL adapter, kept across its reconnects), read without waiting for
the server (D-229; for PostgreSQL, D-070). With a broker whose history all servers share, the queue
holds at most 8192 messages and 64 MiB; otherwise (the memory and SQLite brokers, the legacy `redis`
broadcast adapter, direct `NOTIFY` broadcasts to the Postgres broadcast adapter) it holds 64 MiB of
messages, however many, so a burst of small messages is delivered late rather than lost. One message
larger than 64 MiB still fits an empty queue.

When messages arrive faster than the server delivers them and the queue is full, those that do not
fit are dropped and counted (`redis_dropped_total`, `postgres_dropped_total`). Once the server has
delivered the messages queued before them, it logs a warning, at most once a second
(`the node is not keeping up with Redis pub/sub; dropped messages`, or
`... with Postgres notifications; ...`, with `dropped=<count>`).

With a shared history, the server then reads the dropped messages back: the streams with a known
position whose channel the drops came on (for PostgreSQL, the streams of that shard; for the
internal or commands channel, every stream) hold the messages arriving meanwhile and are read from
their position. Drops that keep coming are read together: at most one such catch-up starts each
second, and a stream is read once per catch-up. A stream's messages reach clients in offset order,
each once, while the history still holds the dropped ones; when it no longer holds them all, the
read waits until the messages received by then were delivered, so the rest still reach clients in
offset order. Messages the history no longer holds (raise `--history_limit` or `--history_ttl`) and
messages of streams without a known position are lost, as after an outage. Each catch-up logs one
line, `delivered the pub/sub messages dropped while the node was not keeping up`.

Without a shared history nothing is read back: messages beyond the 64 MiB are lost, and only the
count and the warning tell of them. Subscription changes and the end of a connection are never
dropped. NATS has a queue of its own ([`docs/nats.md`](nats.md#a-node-that-falls-behind)).

## Presence across servers

With several servers, the broker decides which members a client sees. The Redis broker
(`--broker=redis`) keeps one member list per stream for all servers on the same Redis, with one
join and one leave per user in the cluster (D-143,
[`docs/redis-broker.md`](redis-broker.md#presence)). The memory and SQLite brokers keep presence
per server, so a client sees the members connected to its own server only; the NATS and Postgres
brokers keep none ([`docs/configuration.md`](configuration.md#presence-and-the-broker)).
