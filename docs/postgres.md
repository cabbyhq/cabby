# PostgreSQL adapters

Cabby can use PostgreSQL for everything several nodes need to share, so an app that already runs
Postgres (Rails 8, Laravel, Django, ...) can run more than one Cabby node without Redis or NATS:

| Flag | What Postgres does |
|---|---|
| `--pubsub=postgres` | Cross-node pub/sub over `LISTEN`/`NOTIFY`: every node delivers every broadcast to its own clients |
| `--broadcast_adapter=postgres` | Broadcasts from SQL: the app inserts into an outbox table, inside its own transaction if it likes |
| `--broker=postgres` | Stream history, offsets and session recovery shared by every node |

The three are independent: use one, two or all three, and combine them with the other adapters
(for example `--broadcast_adapter=http,postgres` with `--broker=memory`). These flags exist only
in Cabby (deviations D-070 and D-071 in [`compat/deviations.md`](../compat/deviations.md)).

## Requirements

- PostgreSQL 12 or newer.
- **A direct or session-mode connection.** `LISTEN` belongs to a database session, so Cabby
  keeps one long-lived connection for it. PgBouncer in **transaction** (or statement) pooling
  mode hands each transaction to a different server connection and loses the `LISTEN`; point
  Cabby at Postgres directly, or at a PgBouncer pool in **session** mode. (The advisory locks
  the broadcaster and the broker take are transaction-level, so they alone would work with
  transaction pooling.)
- A role that can create tables in the schema, or the tables created beforehand (see
  [Creating the tables yourself](#creating-the-tables-yourself)). With
  `--postgres_auto_migrate` (the default) Cabby creates all seven tables whichever Postgres
  adapters are on, and creates the schema first if it doesn't exist, which needs the `CREATE`
  privilege on the database. Since PostgreSQL 15 only the owner of the `public` schema (by
  default the database owner) may create tables in it: a role that doesn't own it needs
  `GRANT CREATE ON SCHEMA public TO <role>`, or a schema of its own
  (`--postgres_schema=cabby` with `CREATE SCHEMA cabby AUTHORIZATION <role>`).

Each node opens up to 11 connections with all three adapters: one `LISTEN` connection, two
command connections and one maintenance connection for pub/sub, one `LISTEN` connection and one
claim connection for the broadcaster, four command connections and one maintenance connection
for the broker (plus one for a moment at startup, for the migration). Size
`max_connections` (or the PgBouncer pool) for your node count. Each connection sets
`application_name`, so `pg_stat_activity` shows what it is for: `cabby pubsub <channel>`,
`cabby pubsub-listen <channel>`, `cabby pubsub-maintenance <channel>`, `cabby broadcast
<channel>`, `cabby broadcast-listen <channel>`, `cabby broker <channel>`, `cabby
broker-maintenance <channel>` and `cabby migrate` (with `<channel>` the `--postgres_channel`
value; at most 63 bytes are kept).

## Quick start

```sh
cabby --pubsub=postgres --broadcast_adapter=http,postgres --broker=postgres \
  --postgres_url="postgres://cabby:secret@db.internal:5432/app?sslmode=verify-full" \
  --rpc_host=http://localhost:3000/_cabby --secret=…
```

At startup each adapter logs a line without credentials:

```text
INF Using Postgres broker: db.internal:5432/app (history limit: 100, history ttl: 300s, sessions ttl: 300s)
INF Starting Postgres pub/sub: db.internal:5432/app (channel: cabby_internal, table: public.cabby_pubsub_overflow) context=pubsub provider=postgres
INF Postgres broker is ready (schema: public, table prefix: cabby_) context=broker provider=postgres epoch=Xm7H
INF Starting Postgres broadcaster: db.internal:5432/app (table: public.cabby_broadcasts, channel: cabby_internal_in) context=broadcast provider=postgres
```

With `--postgres_auto_migrate` (the default) Cabby creates its tables on the first start. Every
node runs the same migration inside an advisory lock, so nodes starting together don't race.

Once the tables and indexes exist, a start locks none of them exclusively: it neither waits for
sessions writing to them nor holds the writes of running nodes back. A start that does need a
lock another session holds (to create an index that was dropped, for example) waits for it at
most 5 seconds, and at most 15 seconds for another node's migration. It then stops with an error
naming the statement:

```text
failed to start Postgres broker, cause: timed out after 5s waiting for a lock to run CREATE INDEX IF NOT EXISTS "cabby_history_ts_sec" ON "public"."cabby_history": another session holds a conflicting lock (see pg_locks and pg_stat_activity)
```

While a node starts, `SELECT pid, pg_blocking_pids(pid), query FROM pg_stat_activity WHERE
application_name = 'cabby migrate'` shows which session it waits for. A statement may take 30
seconds (create a missing index of a very large table yourself, with `CREATE INDEX
CONCURRENTLY`), and preparing the tables 60 seconds in all: a server that stops answering ends
the start with `timed out after 60s: no answer from db.internal:5432/app`. With
`--postgres_auto_migrate=false` the same limits apply to the checks.

Cabby 0.5.6 adds an index on `<prefix>streams (deadline_sec)`, which expired streams are pruned
through. On a database whose streams table already exists, the first node to start builds it in
the background with `CREATE INDEX CONCURRENTLY`, which doesn't block writes, and the start doesn't
wait for it; a build that fails is logged as a warning (`failed to create an index, ...`) and tried
again at the next start. With `--postgres_auto_migrate=false`, create it yourself:
`CREATE INDEX CONCURRENTLY IF NOT EXISTS "cabby_streams_deadline_sec" ON "public"."cabby_streams"
(deadline_sec);`

Cabby 0.7.0 adds `<prefix>revocations`, the remote disconnects the broker keeps across restarts
(D-084): one row per identifiers with the latest time, until `--sessions_ttl` and 30 s after its
last write; the maintenance pass deletes expired rows with the expired sessions. A start with
`--postgres_auto_migrate` creates it; with `--postgres_auto_migrate=false`, create it and its
index (see [Creating the tables yourself](#creating-the-tables-yourself)) before upgrading, or the
start stops with an error naming the table.

Cabby 1.4.0 sets `fillfactor = 70` on `<prefix>streams` when no fillfactor is configured (leaving
any operator-chosen value untouched, and applying it best-effort in the background on existing
tables under a bounded `SHARE UPDATE EXCLUSIVE` lock, retried at the next start if the lock times
out). With `--postgres_auto_migrate=false`, operators who want the same room for same-second HOT
updates can run `ALTER TABLE "public"."cabby_streams" SET (fillfactor = 70);` themselves.

## Settings

Cabby-only settings: they have no `ANYCABLE_*` names.

| Flag | Environment | `[postgres]` key | Default | Purpose |
|---|---|---|---|---|
| `--postgres_url` | `CABBY_POSTGRES_URL` | `url` | (empty) | Connection URI (`postgres://user:password@host:5432/db?sslmode=...`) or libpq key/value string. Required by every Postgres adapter: a start without it stops with `--pubsub=postgres needs a connection URL: ...` |
| `--postgres_schema` | `CABBY_POSTGRES_SCHEMA` | `schema` | `public` | Schema for Cabby's tables |
| `--postgres_table_prefix` | `CABBY_POSTGRES_TABLE_PREFIX` | `table_prefix` | `cabby_` | Prefix of Cabby's table names (may be empty; at most 37 bytes) |
| `--postgres_channel` | `CABBY_POSTGRES_CHANNEL` | `channel` | `cabby_internal` | Base `LISTEN`/`NOTIFY` channel name (at most 59 bytes) |
| `--postgres_auto_migrate` | `CABBY_POSTGRES_AUTO_MIGRATE` | `auto_migrate` | `true` | Create the tables at startup; `false` for roles that may not create tables |
| `--postgres_keepalive_interval` | `CABBY_POSTGRES_KEEPALIVE_INTERVAL` | `keepalive_interval` | `30` | Seconds between `SELECT 1` heartbeats on the `LISTEN` connections (0: none) |
| `--postgres_tls_verify` | `CABBY_POSTGRES_TLS_VERIFY` | `tls_verify` | `true` | Verify the server certificate and host name with `sslmode=prefer` or `require` |
| `--postgres_tls_ca_cert_path` | `CABBY_POSTGRES_TLS_CA_CERT_PATH` | `tls_ca_cert_path` | (empty) | PEM file with the CA certificates to trust (default: the system roots; `sslrootcert=` in the URL also works, and `sslrootcert=system` means the system roots) |
| `--postgres_unlogged` | `CABBY_POSTGRES_UNLOGGED` | `unlogged` | `true` | Create every table but the outbox as `UNLOGGED` |

Schema, prefix and channel are SQL identifiers: they must match `^[A-Za-z_][A-Za-z0-9_]*$` (the
prefix may also be empty), and Cabby refuses to start otherwise. They are used as written, quoted,
so `App` and `app` are different schemas.

```toml
[postgres]
url = "postgres://cabby:secret@db.internal:5432/app?sslmode=verify-full"
schema = "cabby"
```

### TLS

Cabby uses rustls (no OpenSSL) and reads `sslmode` from the URL:

| `sslmode` | TLS | Certificate check |
|---|---|---|
| `disable` | no | none |
| `prefer` (default) | if the server offers it | chain and host name, unless `--postgres_tls_verify=false` |
| `require` | yes | chain and host name, unless `--postgres_tls_verify=false` |
| `verify-ca` | yes | chain only |
| `verify-full` | yes | chain and host name |

Unlike libpq, `prefer` and `require` verify the certificate by default. A certificate that
doesn't verify is a connection error: Cabby never falls back to a plaintext connection. So with
the default `prefer`, a server whose certificate isn't signed by a CA in the system roots is
rejected; managed Postgres services often use their own CA. Download it and set
`--postgres_tls_ca_cert_path` (or `sslrootcert=` in the URL), or, on a network you trust, set
`--postgres_tls_verify=false`. When verification is on and there is no CA certificate at all
(no file given and none in the system roots), Cabby stops at startup and names these settings;
`sslmode=disable` reads no CA.

## Pub/sub (`--pubsub=postgres`)

Each node publishes with `NOTIFY` and listens with `LISTEN` on a dedicated connection. Streams
are hashed into 16 channels (`cabby_internal_0` to `cabby_internal_15`); a node listens to a
channel while one of its clients is subscribed to a stream hashed into it, and delivers only the
streams it has subscribers for. The `LISTEN` for a new channel is sent right away, without
holding anything else up; the client's subscription is confirmed once it is done (usually a few
milliseconds, at most 1 s; past that it is confirmed anyway, with a warning), so the client gets
every message published after its confirmation, as with Redis pub/sub (D-105). Remote commands (disconnects through the API, for example) use
`cabby_internal_cmd`, which every node listens to.

A shard's channel carries the messages and whispers of the streams hashed into it, and nothing
else: a message for a stream of another shard, or a remote command, that arrives there is dropped,
logged at debug level (`dropped a message that does not belong on its channel`) and counted in
`failed_broadcast_msg_total`. `cabby_internal_cmd` carries remote commands and messages for any
stream (D-212).

`NOTIFY` payloads must stay under 8000 bytes. A message larger than 7500 bytes (after its envelope)
is stored in `cabby_pubsub_overflow` for 60 seconds and the notification carries the row's ID and,
for a stream message or whisper, the stream (names up to 1024 bytes, without a NUL; Cabby 0.6
ignores it, and a notification from Cabby 0.6, without it, is read as before); receivers read the
row, except a node that does not deliver that stream, which skips it without reading (D-226). Rows
are read up to 8 at a time on the pub/sub's command connections, off the notification path: a
shard's notification waits only for the reads of earlier notifications on its shard, so each
shard's messages arrive in order and a slow read holds back its own shard only, and a remote command
waits for every read before it. A row that expired or could not be read counts in
`postgres_dropped_total`, and its stream is read back from a shared history, as for dropped
messages. At most 8192 notifications wait behind reads; beyond that the node takes no more from
its queue until reads end. A node deletes
expired rows every 30 seconds, so a node that falls more than 60 seconds behind skips such a message
(with a warning). It does so on a connection of its own, opened at the first sweep, 10000 rows per
statement for at most 10 seconds per sweep, skipping rows another session has locked (the sweep of
another node), so publishing and reading never wait for it.

The task reading the `LISTEN` connection hands each notification on at once, also while a
`LISTEN`, `UNLISTEN` or heartbeat on that connection is waiting for its answer. Each node keeps
up to 8192 received messages and 64 MiB waiting for delivery to its clients (64 MiB only without
a shared history, and for direct `NOTIFY` broadcasts); a node that can't keep up drops the messages
that find the queue full, counts them (`postgres_dropped_total`) and logs a warning at most once a
second, and reading the connection never stops on that account. Pub/sub then reads the dropped
messages back from a broker whose history all servers share, for the streams of the shards they
came on ([Delivery](delivery.md#a-server-that-falls-behind)).

PostgreSQL keeps notifications that a listening session hasn't read yet in one queue of 8 GB
for the whole server. If a listener stops reading, the queue fills, and once it is full every
commit that sends a notification fails, including inserts into `cabby_broadcasts` (through the
trigger) and Cabby's own publications. `SELECT pg_notification_queue_usage()` shows how full it
is (0 to 1).

The `LISTEN` connection is checked with `SELECT 1` every `--postgres_keepalive_interval`, so a
connection that died without closing is noticed. After any failure Cabby reconnects with backoff
(250 ms, then about 2, 4, 8, ... seconds, at most 30 s; the delays start over once a
connection has stayed up for 30 s) and listens again to every channel. While it waits more than a
second after a failed connection attempt, it checks once a second whether Postgres takes a
connection (named like the `LISTEN` connection, with ` check` appended) and answers `SELECT 1`;
the first check that succeeds starts the next attempt at once, so the connection comes back within
about a second of Postgres answering again. The record
`LISTEN connection lost, reconnecting` gives the reason in `error=`: when the server ended the
connection, its own message (`FATAL: terminating connection due to administrator command`, an
idle-session timeout), otherwise what Cabby saw (`connection closed`, a heartbeat timeout).
Messages published while the `LISTEN` connection is down don't arrive through it. With a broker
whose history all nodes share (`--broker=postgres`, `redis` or `nats`), the node reads them from
the broker once it listens again and delivers them to its clients, once and in offset order; with
the memory or SQLite broker they don't reach this node's clients ([After a pub/sub
outage](delivery.md#after-a-pubsub-outage), D-146).

Publications wait in a queue of 1024 per node; when Postgres is slower than the broadcasts, the
broadcasting caller waits for room, so memory stays bounded. A batch of two or more distinct inline
publications—or a run of at least eight consecutive distinct inline publications within a mixed
batch—is sent together in one statement (shorter inline runs use single-message statements, equal
`(channel, payload)` pairs are split across statements so Postgres delivers every duplicate
notification, and if a server error rejects a batch, Cabby retries messages individually so one
rejected message does not take healthy ones with it). A publication that fails (no connection, a timeout, an error from the server) is logged as `failed to publish
messages` with its `count` and is not sent again, and each of its messages is counted in
`postgres_unpublished_total`. A retry could publish a message twice: a `pg_notify` whose reply
was lost has been committed. A shutdown sends the publications still queued first, waiting at
most 2 seconds; the ones left then are logged as `publications dropped at shutdown` with their
`count`, and counted in `postgres_unpublished_total`.

## Broadcasting from SQL (`--broadcast_adapter=postgres`)

Insert the usual broadcast JSON into `cabby_broadcasts`:

```sql
INSERT INTO cabby_broadcasts (payload)
VALUES ('{"stream":"chat_42","data":"{\"text\":\"hello\"}"}');
```

`payload` is the same JSON as an HTTP broadcast: one message (`stream`, `data` as a JSON string,
optional `meta`) or an array of them. The table's statement-level `AFTER INSERT` trigger
notifies `cabby_internal_in` once per insert statement; one node claims the rows
(`SELECT ... FOR UPDATE SKIP LOCKED`, 100 at a time, in one transaction), hands each one to the
broker, which stores it (with `--broker=postgres`) and fans it out through pub/sub, and deletes
the rows it handled when the transaction commits. Nodes also poll every 5 seconds, so a row
inserted while a node was reconnecting is not left behind.

- **At least once.** A row is deleted in the same transaction that handed it to the broker.
  When the broker fails (it can't reach Postgres, for example), the rows handled before it are
  deleted, the failed row and the rows after it stay, and the node tries that row again with a
  backoff of at most 5 seconds, for as long as it takes: no row is dropped because of a broker
  error. Errors are logged at the 1st, 2nd, 4th, 8th, ... failure in a row and counted in
  `postgres_broadcast_retries_total`. A row that is not JSON is deleted and logged without
  reaching the broker (in a `SQL_ASCII` database, so is a row whose bytes are not UTF-8). A row
  that is JSON but not a broadcast (for example `data` as an object instead of a string) is
  logged as `failed to parse pubsub message ... error="invalid publication format"` and deleted
  too; nothing is retried for it.
- **Rows Postgres can't store.** With `--broker=postgres`, a message Postgres can never store
  fails the same way on every retry: a NUL character (`\u0000`) in `data` or in the stream name
  (text columns can't hold one), or a stream name over 2704 bytes (the limit of an index entry).
  Such a row is deleted with an error naming its ID, and the rows after it are broadcast:

  ```text
  ERR dropping a broadcast Postgres can't store context=broadcast provider=postgres id=17 error="failed to add message to Postgres history: stream=chat_42, cause: Postgres can't store this message: ERROR: invalid byte sequence for encoding \"UTF8\": 0x00" payload="{\"stream\":\"chat_42\",...
  ```

  In a row holding an array of messages, the messages before that one are broadcast and the
  ones after it are not. It is counted in `postgres_errors_total`. Any other broker error (a
  lock, a timeout, an outage) is retried as above.
- **Duplicates** can happen: rows already handed to the broker are handed again after a node
  crashes mid-batch, after its claim connection is lost or its commit fails (the transaction
  rolls back), when the broker's query timed out but Postgres ran it afterwards (see
  [Broker](#broker---brokerpostgres)), and when a row holding an array of messages fails partway
  (the messages before the failed one are broadcast again on the retry).
- **In order.** One node drains the table at a time (a transaction advisory lock; the server
  ends a claim transaction left idle for 60 s), so committed rows are broadcast in order of
  their `id`, and offsets follow that order. A batch hands rows to the broker for at most
  10 seconds, then commits the rows it handled and goes on in a new transaction, so a slow
  broker never makes a batch roll back and start over. A node that finds the lock taken tries again a
  second later.
- **Transactional.** The row and its notification only exist once the transaction commits. A
  transaction that rolls back broadcasts nothing.
- **Shutdown.** A node that shuts down hands no further row to the broker once the call in
  progress returns: it deletes the rows it handled and leaves the others in the outbox for the
  other nodes, or for its next start.

When Cabby's role owns the tables and the app connects as another role, the app's role needs to
be allowed to insert into the outbox (the trigger and `pg_notify` need nothing more):

```sql
GRANT USAGE ON SCHEMA public TO app;
GRANT INSERT ON public.cabby_broadcasts TO app;
GRANT USAGE ON SEQUENCE public.cabby_broadcasts_id_seq TO app;
```

### From Rails (ActiveRecord)

With the [`cabby-rails`](https://github.com/cabbyhq/cabby-rails) gem, set
`broadcast_adapter: postgres` in `config/cabby.yml`: `ActionCable.server.broadcast`, `broadcast_to`
and Turbo's broadcasts then insert the rows for you, and one made in a transaction goes out only
if it commits. Without the gem, a small model does the same:

```ruby
class CabbyBroadcast < ApplicationRecord
  self.table_name = "cabby_broadcasts"   # "<schema>.<prefix>broadcasts" if you changed them

  def self.to(stream, data)
    create!(payload: { stream: stream, data: data.to_json }.to_json)
  end
end

ApplicationRecord.transaction do
  message = room.messages.create!(body: params[:body], user: current_user)
  CabbyBroadcast.to("chat_#{room.id}", { id: message.id, body: message.body })
end
# Nothing is broadcast if the transaction rolls back.
```

For Turbo Streams, broadcast the rendered stream action to the signed stream name, as
`Turbo::StreamsChannel.broadcast_*` would. The `anycable-rails` gem can keep broadcasting over
HTTP alongside: `--broadcast_adapter=http,postgres` takes both.

### Direct `NOTIFY`

```sql
SELECT pg_notify('cabby_internal_in', '{"stream":"chat_42","data":"{\"text\":\"typing\"}"}');
```

A JSON payload sent straight to the channel (no table) reaches every node, and each node delivers
it to its own clients: nothing is stored in history and there is no offset, like the legacy
`redis` broadcaster. The payload must be under 8000 bytes. Use the table when the message should
be in history or part of a transaction.

In a `SQL_ASCII` database a payload can hold bytes that are not UTF-8 (`SQL_ASCII` checks
nothing). PostgreSQL can't convert such a notification to the `LISTEN` connection's encoding
(UTF-8) and ends that connection: the node logs `LISTEN connection lost, reconnecting
error="FATAL: invalid byte sequence for encoding \"UTF8\": 0xff"`, listens again, and the
notifications sent until it is back are lost (rows in the table are claimed when it is back).
Send UTF-8 payloads, or use the table, which takes such rows (see above).

## Broker (`--broker=postgres`)

The broker keeps stream history and sessions in Postgres, so a client that reconnects to any
node resumes its session and catches up on what it missed.

- **Offsets.** Each broadcast takes the stream's next offset and is stored in one statement;
  offsets are gap-free and increase across nodes.
- **Order.** A node hands its broadcasts to pub/sub in offset order per stream, and a stream's
  broadcasts are still stored concurrently. Messages that went through different nodes reach
  clients in the order their nodes published them, which can differ from their offsets
  ([Delivery order](delivery.md#delivery-order)).
- **History** follows `--history_limit` and `--history_ttl`, with the same answers as the memory
  broker (missing stream, unknown epoch, an offset older than the oldest kept one, an offset past
  the latest). A stream keeps its offsets for 10 times `--history_ttl` after its last message;
  its next message after that starts again at offset 1 in a new epoch, so a position never names
  two messages. A client that comes back with a position from before is told its position is
  unknown (its history request is rejected) instead of being sent the new messages as its
  history.
- **Sessions** are kept for `--sessions_ttl` after the last commit or touch.
- **Time** is the database's clock, so nodes with skewed clocks agree on what has expired.
- **Epochs.** Each stream has its own, 6 characters, stored in `cabby_streams` when the stream is
  first written and deleted with it; nothing is kept for a stream that is pruned. Streams first
  written by Cabby 0.5 use the epoch the first node to start stored in `cabby_meta` (4
  characters), on every node.
- **Pruning.** Every 30 seconds one node (holding an advisory lock) deletes expired history,
  streams, sessions and revocations and trims history beyond `--history_limit`, 10000 rows per
  transaction, so a large backlog is cleared over a few passes. The five steps share 20 seconds
  per pass.
  A step that fails, or waits more than 2 seconds for a lock another session holds, is logged
  (`failed to prune expired history and sessions`, naming the step and its table) and the next
  step runs; the next pass tries it again.
- **Errors.** When Postgres is unreachable, broadcasts fail (logged and counted; they are not
  delivered without an offset) and session recovery falls back to a new session, as with the NATS
  broker. An HTTP broadcast then answers `501`, the status the HTTP broadcaster gives for any
  broker failure.
- **Timeouts.** A query has 10 seconds; one that gets no answer fails with `query timed out
  after 10s: no answer from db.internal:5432/app`. Cabby sets no `statement_timeout`,
  `lock_timeout` or `idle_session_timeout` on these connections, so when the server ends a
  statement for one of them, the limit comes from the server's configuration, and the error
  says which: `ERROR: canceling statement due to statement timeout (statement_timeout, set for
  Cabby's role or database, or in the options of --postgres_url)`. Raise or reset it for
  Cabby's role (`ALTER ROLE cabby RESET statement_timeout`). A broadcast that timed out has failed for Cabby, but
  Postgres may still run its statement afterwards (when the lock it waited for is released, for
  example): the message then has an offset and is in history, but isn't delivered live; clients
  get it when they catch up. If that broadcast is retried (an outbox row, a `redisx` entry, an
  HTTP request the app sends again), it is stored twice, with two offsets.
- **Presence** is not supported with `--broker=postgres` (as with `--broker=nats`).

### Upgrading from 0.5

The first upgraded server to start adds a column to `cabby_streams`:

```sql
ALTER TABLE "public"."cabby_streams" ADD COLUMN epoch TEXT;
```

It changes only the catalog (the table is not rewritten), but it needs the table's lock for a
moment: the start waits at most 5 seconds for it, and broadcasts wait behind it meanwhile. Later
starts find the column and take no lock. With `--postgres_auto_migrate=false`, run the statement
yourself (with your schema and prefix) before the upgrade; an upgraded server that finds the
column missing stops at startup with:

```text
failed to start broker, cause: failed to start Postgres broker, cause: column epoch of table public.cabby_streams is missing: run ALTER TABLE "public"."cabby_streams" ADD COLUMN epoch TEXT or set --postgres_auto_migrate=true
```

Servers of 0.5 keep working with the column, and streams that exist at the upgrade keep their
epoch, so connected clients don't resync. While servers of both versions run, a stream first
written by an upgraded server has two epochs: the messages stored through an upgraded server carry
the stream's own, those stored through a 0.5 server the shared one. A client whose last message
came through the other kind of server is told that its position is unknown when it reconnects
(its history request is rejected), and a server that catches up after a pub/sub outage delivers the
messages still kept for such a stream a second time. No message is lost. Restart every server
within one upgrade; don't leave a mixed set running.

### `UNLOGGED` tables

By default every table but the outbox is `UNLOGGED`: writes skip the write-ahead log, which makes
them much cheaper, and PostgreSQL empties these tables after a crash (not after a clean restart).
The epoch goes with them, so after a database crash Cabby creates a new epoch and clients resync
cleanly instead of resuming from offsets that no longer exist. `UNLOGGED` tables are not copied to
streaming replicas. With `--postgres_unlogged=false` Cabby creates regular tables; to switch
existing ones, run `ALTER TABLE ... SET LOGGED` (or `SET UNLOGGED`).

With regular tables, a restore to an earlier point (a point-in-time restore, or a failover to a
replica that had not received the newest writes) can bring a stream's offsets back while its epoch
stays: its next messages then take offsets that already named other messages, and clients and
servers holding the newer positions miss them. After such a restore, empty the stream tables and
delete the shared epoch (the servers may keep running):

```sql
TRUNCATE "public"."cabby_streams", "public"."cabby_history";
DELETE FROM "public"."cabby_meta" WHERE key = 'epoch';
```

Every stream then starts again at offset 1 in a new epoch, and clients holding older positions
resync. The history is gone; sessions are kept. Deleting the shared epoch alone is not enough:
a stream's own epoch is stored in its row. With the default `UNLOGGED` tables there is nothing to
do: a restored database or a promoted replica has them empty.

## Creating the tables yourself

With `--postgres_auto_migrate=false` Cabby only checks that the tables it needs exist and stops at
startup with a message naming the first one missing:

```text
failed to start subscriber, cause: failed to prepare the Postgres schema, cause: table public.cabby_pubsub_overflow is missing: create it with the DDL in docs/postgres.md or set --postgres_auto_migrate=true
```

This is the DDL Cabby runs for the defaults (schema `public`, prefix `cabby_`, channel
`cabby_internal`, `--postgres_unlogged=true`). Change the names if you changed those settings,
drop `UNLOGGED` for logged tables, and keep the channel in the trigger function in step with
`--postgres_channel`:

<!-- ddl:start -->
```sql
CREATE UNLOGGED TABLE IF NOT EXISTS "public"."cabby_meta" (
  key   TEXT PRIMARY KEY,
  value TEXT NOT NULL
);

CREATE UNLOGGED TABLE IF NOT EXISTS "public"."cabby_pubsub_overflow" (
  id         BIGSERIAL PRIMARY KEY,
  payload    TEXT NOT NULL,
  expires_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS "cabby_pubsub_overflow_expires_at" ON "public"."cabby_pubsub_overflow" (expires_at);

CREATE TABLE IF NOT EXISTS "public"."cabby_broadcasts" (
  id         BIGSERIAL PRIMARY KEY,
  payload    TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE OR REPLACE FUNCTION "public"."cabby_broadcasts_notify"() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_notify('cabby_internal_in', '');
  RETURN NULL;
END
$$;

CREATE UNLOGGED TABLE IF NOT EXISTS "public"."cabby_streams" (
  stream       TEXT PRIMARY KEY,
  max_seq      BIGINT NOT NULL,
  deadline_sec BIGINT NOT NULL,
  last_ts_sec  BIGINT NOT NULL,
  epoch        TEXT
);

CREATE INDEX IF NOT EXISTS "cabby_streams_deadline_sec" ON "public"."cabby_streams" (deadline_sec);

CREATE UNLOGGED TABLE IF NOT EXISTS "public"."cabby_history" (
  stream TEXT NOT NULL,
  seq    BIGINT NOT NULL,
  ts_sec BIGINT NOT NULL,
  data   TEXT NOT NULL,
  PRIMARY KEY (stream, seq)
);

CREATE INDEX IF NOT EXISTS "cabby_history_ts_sec" ON "public"."cabby_history" (ts_sec);

CREATE UNLOGGED TABLE IF NOT EXISTS "public"."cabby_sessions" (
  sid           TEXT PRIMARY KEY,
  data          BYTEA NOT NULL,
  expires_at_ms BIGINT NOT NULL
);

CREATE INDEX IF NOT EXISTS "cabby_sessions_expires_at_ms" ON "public"."cabby_sessions" (expires_at_ms);

CREATE UNLOGGED TABLE IF NOT EXISTS "public"."cabby_revocations" (
  identifiers_sha256 TEXT PRIMARY KEY,
  revoked_at         BIGINT NOT NULL,
  expires_at_ms      BIGINT NOT NULL
);

CREATE INDEX IF NOT EXISTS "cabby_revocations_expires_at_ms" ON "public"."cabby_revocations" (expires_at_ms);

CREATE TRIGGER "cabby_broadcasts_notify" AFTER INSERT ON "public"."cabby_broadcasts" FOR EACH STATEMENT EXECUTE FUNCTION "public"."cabby_broadcasts_notify"();

INSERT INTO "public"."cabby_meta" (key, value) VALUES ('schema_version', '1') ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value;
```
<!-- ddl:end -->

Without the trigger the broadcaster still works, by polling every 5 seconds, and logs a warning at
startup. The pub/sub adapter needs `cabby_pubsub_overflow`, the broadcaster `cabby_broadcasts`, and
the broker `cabby_meta`, `cabby_streams`, `cabby_history`, `cabby_sessions` and `cabby_revocations`. The role Cabby
connects as needs `SELECT`, `INSERT`, `UPDATE` and `DELETE` on them and `USAGE` on the sequences.

## Metrics

| Metric | Type | Meaning |
|---|---|---|
| `postgres_errors_total` | counter | Failed Postgres operations (queries, publications, lost `LISTEN` connections) |
| `postgres_query_ms` | gauge | Duration of the last operation, in milliseconds |
| `postgres_spillover_total` | counter | Pub/sub messages sent through `cabby_pubsub_overflow` |
| `postgres_reconnects_total` | counter | `LISTEN` connections re-established |
| `postgres_claimed_broadcasts_total` | counter | Rows from `cabby_broadcasts` handed to the broker |
| `postgres_broadcast_retries_total` | counter | Outbox rows retried after the broker failed to take them |
| `postgres_dropped_total` | counter | Received messages dropped because the node was not keeping up, and overflow rows that expired or could not be read (pub/sub reads them back from a shared history) |
| `postgres_unpublished_total` | counter | Pub/sub messages not published because sending them failed (each message of a failed batch), or left queued when a shutdown stopped waiting for them |

With Prometheus they have the usual `anycable_go_` prefix (`cabby_` with
`--metrics_namespace=cabby`).

## Deploying

[`deploy-kamal.md`](deploy-kamal.md) has a Kamal example with two Cabby nodes on the app's
Postgres.
