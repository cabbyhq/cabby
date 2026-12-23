# Redis broker (`--broker=redis`)

The Redis broker keeps stream history, session state and presence in Redis, so several Cabby
nodes share them. A client that reconnects to any node catches up on the messages it missed and
gets its session back, and every node lists the same members of a presence channel (D-143).
Deployments that already run Redis get this without NATS JetStream. The Redis
broker is a Cabby addition (deviation D-069 in [`compat/deviations.md`](../compat/deviations.md)):
the open-source AnyCable server has no such broker and stops at startup with
`Unsupported broker adapter: redis`.

## Quick start

```sh
cabby --broker=redis --redis_url=redis://redis.internal:6379/0 --broadcast_adapter=http,redisx
```

Run every node with the same Redis URL, the same key prefix and the same channel prefix, if any
([Two applications on one Redis](#two-applications-on-one-redis)). Without `--pubsub`, the Redis
broker also selects Redis pub/sub, so a broadcast received by one node reaches the clients of
every node. To use NATS for pub/sub instead, set `--pubsub=nats`.

The history, session and presence settings are the usual broker ones: `--history_limit`
(messages per stream, default 100), `--history_ttl` (seconds, default 300), `--sessions_ttl`
(seconds, default 300) and `--presence_ttl` (seconds, default 15). Give every node the same
values.

## Which broadcasts are stored

Only broadcasts that go through the broker are stored in history: those received over HTTP
(`http`) and from Redis Streams (`redisx`). The legacy `redis` (PUBLISH) and `nats` broadcast
adapters deliver messages to the node directly, as in the AnyCable server: clients get them
live, but they are not stored and can't be caught up on. Cabby logs a warning at startup when you
set the broadcast adapters to include them with a history broker (with the default list or a
preset's, the line is logged at debug level):

```text
WRN broadcasts through the redis adapter are delivered live and not stored in history; use http or redisx to keep history
```

The broker doesn't read broadcasts from Redis itself. With HTTP-only broadcasts, Cabby logs
`WRN broadcasts are HTTP only; the Redis broker does not read broadcasts from Redis (set
CABBY_BROADCAST_ADAPTER to add redisx)`, in case your app broadcasts through Redis.

## Settings

| Flag | Variable | `[redis_broker]` key | Default | Meaning |
|---|---|---|---|---|
| `--redis_broker_key_prefix` | `CABBY_REDIS_BROKER_KEY_PREFIX` | `key_prefix` | `__cabby__` | Prefix of every key the broker writes |
| `--redis_broker_timeout` | `CABBY_REDIS_BROKER_TIMEOUT` | `timeout` | `5` | How long one Redis operation may take (seconds) |

Both are Cabby-only settings: they have no `ANYCABLE_*` variable. The connection itself comes
from the `[redis]` settings that pub/sub and broadcasting use too: `--redis_url` (a single
instance, or a comma-separated list for Redis Cluster), `--redis_sentinels`, and the
`--redis_tls_*` flags.

```toml
[redis]
url = "rediss://redis.internal:6380/0"

[redis_broker]
key_prefix = "myapp"
timeout = 5
```

The prefix names the keys of one application: every node of that application uses the same
one. A prefix must not be empty or contain `{` or `}`.

### Two applications on one Redis

The key prefix, or another database number, keeps the keys apart, not the broadcasts: they
travel over Redis pub/sub, whose channels belong to the whole Redis server, whatever database a
client uses. Without a channel prefix, a stream's channel is its name and remote commands travel
on `__anycable_internal__`, so two applications on one Redis receive each other's broadcasts on
streams with the same name, and each other's presence events and remote disconnect commands. Each
application, and each of its environments (staging, production), needs one of:

- its own Redis, or
- on a shared Redis, names of its own for everything it puts there: a key prefix
  (`--redis_broker_key_prefix`), a channel prefix (`--redis_pubsub_channel_prefix`), and its
  broadcast input, the `redisx` stream (`--redisx_stream`) or the `redis` broadcast channel
  (`--redis_channel`), with the application publishing there.

With Redis pub/sub, a subscription to a stream whose channel is the internal channel or the `redis`
broadcast channel (whether or not that broadcaster is enabled) is rejected and logged at debug
level, `subscription rejected`: every message there is a remote command, or a broadcast to any
stream (deviation D-194). The application has run `subscribed` for such a subscription and gets no
`unsubscribed` for it. A stream that an action's reply starts is left out (logged at debug level,
`failed to subscribe`), and the channel keeps its other streams. A cached session holding such a
stream, written by an earlier server, is not restored: its client connects afresh and subscribes
again. With the Redis broker on the same Redis, a broadcast to such a stream is stored, and its
broadcast script publishes nothing.

A stream's channel carries that stream's messages and whispers, and nothing else: a message for
another stream, or a remote command, that arrives on it is dropped, logged at debug level
(`dropped a message that does not belong on its channel`) and counted in
`failed_broadcast_msg_total`. The internal channel carries remote commands and messages for any
stream (D-212).

| Flag | Variable | `[redis_pubsub]` key | Default | Meaning |
|---|---|---|---|---|
| `--redis_pubsub_channel_prefix` | `CABBY_REDIS_PUBSUB_CHANNEL_PREFIX` | `channel_prefix` | none | Prefix of every Redis pub/sub channel: `<prefix>:<stream>`, and `<prefix>:__anycable_internal__` for remote commands |

```toml
[redis_broker]
key_prefix = "myapp"

[redis_pubsub]
channel_prefix = "myapp"

[redis_stream_broadcast]
stream = "myapp_broadcasts"
```

Every server of one application sets the same channel prefix: servers with different prefixes,
or with and without one, don't hear each other, so set it on all of them at once. A prefix must
not contain `{` or `}`. Unset (the default), the channels are those of Cabby 0.5 and of AnyCable,
so servers of either share pub/sub with Cabby during an upgrade or a migration. Each consumer
group of a `redisx` stream reads every entry, so another group (`--redisx_group`) on the same
stream does not keep two applications apart: give each its own stream. The channel prefix is a
Cabby-only setting with no `ANYCABLE_*` variable.

With a key prefix other than the default and Redis pub/sub without a channel prefix, the server
logs at startup:

```text
WRN the Redis broker's key prefix separates this application's keys, not its Redis pub/sub channels; to share one Redis with another application, set --redis_pubsub_channel_prefix on every server of this application
```

### Redis ACL

All keys start with `<prefix>:`, so a user can be limited to them. The broker needs these
commands (add `+select` for a database other than 0):

```text
ACL SETUSER cabby on >secret ~myapp:* resetchannels &* +eval +evalsha +script|load +info +time +hmget +hset +exists +xinfo|stream +xadd +xrevrange +expire +get +set +publish +hget +hdel +hincrby +hgetall +hlen +zadd +zscore +zrem +zrange +zrangebyscore +pexpire +del +incr +hkeys +hexists +hsetnx
```

With Redis pub/sub on the same Redis settings (the default), the broadcast script publishes each
message on its stream's channel ([Delivery order](#delivery-order)), so the user needs `PUBLISH`
on the streams' channels: `&*`, or patterns that match your stream names. With a channel prefix
([Two applications on one Redis](#two-applications-on-one-redis)), the channels are
`&<channel prefix>:*`, which covers the streams' channels and the internal channel, and no other
application's:

```text
ACL SETUSER cabby on >secret ~myapp:* resetchannels &myapp:* +eval +evalsha +script|load +info +time +hmget +hset +exists +xinfo|stream +xadd +xrevrange +expire +get +set +publish +hget +hdel +hincrby +hgetall +hlen +zadd +zscore +zrem +zrange +zrangebyscore +pexpire +del +incr +hkeys +hexists +hsetnx
```

Redis pub/sub uses the same user and needs the channels anyway, with `SUBSCRIBE` and its
internal channel; the Redis broadcast adapters need their own commands on top (the stream
commands of `redisx`, on its stream). On Redis 7 and later, a broadcast the user may not publish
fails with `NOPERM this user has no permissions to publish on the channel <channel>` (the
stream's channel) and is not stored; Redis 6.2 stores it first, then fails it. With another
pub/sub, the broker publishes nothing and `+publish` and the channels can go.

The `redisx` broadcast adapter's reader needs these commands on its stream, the key
`<stream>` (the `--redisx_stream` value, `__anycable__` by default; add `+select` for a
database other than 0):

```text
ACL SETUSER cabby ~<stream> +xgroup|create +xreadgroup +xautoclaim +xack +xdel +eval +xpending +xgroup|delconsumer
```

At shutdown the reader removes its consumer with one `EVAL` script, which runs `XPENDING` and
`XGROUP DELCONSUMER` (Redis checks the commands a script runs against the user too). Without
`+eval`, or the commands it runs, the consumer is kept at every shutdown and
`failed to remove Redis stream consumer` is logged; other servers still claim the entries
pending for it.

### Memory policy

Use `maxmemory-policy noeviction` on the Redis that holds the broker's keys. Every broker key
has a TTL, so the `volatile-*` policies evict them as readily as the `allkeys-*` ones. That
includes the remote disconnects the broker keeps (`<prefix>:rev:<sha256>`, D-084): one that is
evicted reads as none, so a server that did not see the command itself (after a restart, or a
new one) restores the sessions it refused. When
Redis is full under `noeviction`, broadcasts fail with an error instead of losing history
silently. Presence needs it too: its keys are meant to go together. If one of a stream's
presence keys is lost on its own anyway, the scripts repair what they can: the session counts
are rebuilt from the session map, lost deadlines get one TTL, and a lost info is written again
at the session's next touch, all without an announcement; when the session map itself is lost,
a leave is recorded for every listed member and the sessions still touched join again.

## What it stores

| Key | Type | Expires after |
|---|---|---|
| `<prefix>:{s:<stream>}:meta` | hash: the stream's last offset, its epoch, the Redis instance that wrote it | 10 x `history_ttl` after the last message |
| `<prefix>:{s:<stream>}:hist` | stream, one entry per message (ID `<offset>-0`, with its epoch) | `history_ttl` after the last message |
| `<prefix>:sess:<sid>` | string, a session's state or `~moved~` after a restore | `sessions_ttl` after the last commit, move or touch |
| `<prefix>:rev:<sha256>` | string: the time (unix microseconds) of the latest remote disconnect of the identifiers whose SHA-256 (hex) the key names; a script keeps the later of the time kept and the one written (D-084) | `sessions_ttl` + 30 s after the last write |
| `<prefix>:{s:<stream>}:pinfo` | hash: presence ID -> info (JSON) | 2 x `presence_ttl` + 60 s after the last join or touch; deleted when the last member leaves |
| `<prefix>:{s:<stream>}:prefs` | hash: presence ID -> its number of sessions in the stream | as `pinfo` |
| `<prefix>:{s:<stream>}:psids` | hash: session ID -> presence ID | as `pinfo` |
| `<prefix>:{s:<stream>}:pdl` | sorted set: session ID -> deadline (milliseconds, Redis clock) | as `pinfo` |
| `<prefix>:{s:<stream>}:pout`, `<prefix>:{s:<stream>}:pdue` | hash: presence ID -> its latest announcement not yet acknowledged; sorted set: presence ID -> when it is delivered again | as `pinfo`, at most an hour after the last announcement; deleted once acknowledged |
| `<prefix>:{s:<stream>}:pseq` | string: the number of the stream's latest announcement | an hour after the last announcement |
| `<prefix>:{s:<stream>}:pmoved` | sorted set: session ID -> until when (milliseconds, Redis clock) it counts as moved to the session that restored it | 2 x `presence_ttl` + 60 s after the last restore |
| `<prefix>:{presence}:due` | sorted set: stream -> when its next session may expire | 2 x `presence_ttl` + 60 s after the last join or expiry pass |
| `<prefix>:{presence}:ver`, `<prefix>:{presence}:seq` | hash: stream -> version; counter | as `due` |
| `<prefix>:{presence}:pass` | hash: when a pass last claimed, until when passes hold off | as `due` |
| `<prefix>:{s:<stream>}:pmem`, `<prefix>:{s:<stream>}:pmev`, `<prefix>:{s:<stream>}:pack:<node>` | with Pusher enabled, for a `presence-` channel: hash: the users who joined over Pusher; sorted set: joins and leaves not yet reported as webhooks; string: the node's latest acknowledgement and its answer | `pmem`, `pack:<node>`: twice `presence_ttl` + 60 s; `pmev`: an hour |
| `<prefix>:{pusher:occ}:head` | with Pusher enabled: string: the current epoch of the channel counts, until when it keeps changes back, and until when no lease ends (milliseconds, Redis clock) | an hour after a node's last contact |
| `<prefix>:{pusher:occ}:<epoch>:nodes` | sorted set: node -> when its lease ends; 0 while its counts are being taken back | as `head` |
| `<prefix>:{pusher:occ}:<epoch>:counts`, `<prefix>:{pusher:occ}:<epoch>:index` | hash: Pusher channel -> its subscriptions on all nodes; sorted set: the same channels by name | as `head`; deleted part by part after the epoch |
| `<prefix>:{pusher:occ}:<epoch>:log`, `<prefix>:{pusher:occ}:<epoch>:lag` | sorted set: the changes kept back, in order; hash: Pusher channel -> their sum | as `head`; deleted once they are reported |
| `<prefix>:{pusher:occ}:<epoch>:n:<node>`, `<prefix>:{pusher:occ}:<epoch>:r:<node>` | sorted set: Pusher channel -> the node's subscriptions; string: the node's latest call and its answer | as `head`; `n:<node>` is deleted when the node leaves or its lease ends, after which `r:<node>` stays for a day |

The `{s:<stream>}` hash tag puts a stream's keys in one Redis Cluster slot: a broadcast, a join,
a leave, a touch or an expiry is one Lua script on one node, in every topology, and different
streams spread over the cluster. The presence index (`{presence}`) and the
[Pusher channel counts](pusher.md#several-nodes) (`{pusher:occ}`) have a slot each; no script
touches keys in two slots. A script for the channel counts takes at most 250 changes, or lists 1000
channels; its answer can also name up to 250 earlier changes that were kept back.

The offset and epoch outlive the history: a stream that is quiet for longer than `history_ttl`
loses its messages but keeps counting from where it was, so offsets never repeat for a client
that is still around. Timestamps come from the Redis server's clock, so all nodes agree on what
has expired.

A remote disconnect the HTTP broadcast endpoint answers 201 for is in `<prefix>:rev:<sha256>`
once the master has acknowledged the write: a failover to a replica that had not received it, or
a restart from an RDB snapshot taken before it, loses it, as it loses the sessions written then
([`docs/configuration.md`](configuration.md#remote-disconnects)).

Redis may keep more than `history_limit` entries per stream (`MAXLEN ~` trims whole internal
nodes). Reads return exactly the newest `history_limit` messages that are younger than
`history_ttl`, as the memory broker does. With `--history_limit=0` nothing is stored; broadcasts
still get offsets.

## Epochs

An epoch tells a client whether its position in a stream still means something. With the Redis
broker every stream has its own epoch, which all nodes share. A stream gets a new epoch
whenever its offsets could repeat:

- when it is created;
- when its state (offset and epoch) was lost while its history stayed (an eviction): its
  offsets continue after the newest one Redis generated for it;
- when it was lost entirely (a restart without persistence): it starts again at offset 1;
- when the Redis instance that holds it changed: a restart (a new `run_id`, for instance after
  loading a snapshot that brings the counter back to an older value) or a failover (a new
  `master_replid`, after which the newest writes may be missing). The first broadcast after the
  change gives the stream its new epoch; every node uses it from then on.

`master_replid` also changes in cases that lose nothing: when a master frees its replication
backlog (no replicas for `repl-backlog-ttl`), and when a Redis Cluster slot moves to another
node. The streams concerned get a new epoch at their next broadcast, and their clients resync
once.

Every history entry records its epoch. A client asking for history from a position
(`history_from`) gets only entries of the stream's current epoch; with an older epoch it gets
`unknown epoch` and resyncs, so a reused offset is never taken for one it has already seen.
Between an instance change and the stream's next broadcast, every position in the stream gets
`unknown epoch`, even one at or below the offset the snapshot brought back: the messages after
it may be lost, and the client resyncs instead of confirming an incomplete history. History
since a time (`history_since`) returns every kept message, each with the epoch it was written
in. `redis_broker_epoch_rotations_total`
counts the streams that got a new epoch because their state was lost while their history stayed
or because their Redis instance changed; Cabby logs a warning about it at most once a minute. A
stream lost entirely looks like a new one.

If only a stream's history is lost (evicted), the stream keeps its epoch and offset: a client
behind the remaining history gets `requested offset couldn't be found` and resyncs.

Streams are checked one by one: at their next broadcast, which gives them the new epoch, and at
every positional read. On a connection to a single node (standalone or Sentinel), Cabby reads
the instance (`INFO server`, `INFO replication`) when it connects and at most once a second
while it is in use, and passes it to the scripts; on a Redis Cluster connection, the scripts
read it on the node that holds the stream. If Redis reports no `run_id` or `master_replid`,
Cabby logs a warning at startup (on a Redis Cluster, from the node it reads at startup):
restart and failover detection is then off.

## Delivery order

With Redis pub/sub on the same Redis settings (`--broker=redis` without `--pubsub`, or
`--pubsub=redis` with the same `[redis]` settings), the script that stores a broadcast also
publishes it on the stream's channel, as the JSON message with its offset and epoch. Redis runs
the scripts of a stream one after the other, so:

- every server gets a stream's messages in offset order, whichever server stored them, and
  hands them to its clients in that order;
- a stored broadcast is published: it can't be stored and then lost on the way to pub/sub, also
  when the broadcast timed out for Cabby but Redis ran it;
- the broker sends no separate `PUBLISH` per broadcast through Redis pub/sub's publishing
  connection.

On a Redis Cluster the script runs on the node that holds the stream, and Redis Cluster forwards
the message to the other nodes, so a server subscribed through any node gets the stream in the
same order. Transient broadcasts and remote commands still go through Redis pub/sub's own
publishing connection.

Presence events are transient broadcasts and take that connection too. The events of one member
stay in order on every server, whichever servers announced them ([Presence](#presence)), but they
are not ordered with stored broadcasts: a broadcast that a server stores right after announcing a
presence event can reach clients before that event, by at most the publications still waiting on
the server's publishing connection.

With another pub/sub (NATS, Postgres, or Redis pub/sub with other settings), each server hands
its broadcasts to pub/sub in offset order; messages that went through different servers are not
ordered with each other ([Delivery order](delivery.md#delivery-order)).

## Presence

With the Redis broker, presence is one member list per stream for every node on the same Redis
and key prefix (deviation D-143). The rules are the memory broker's:

- the Action Cable `presence` command, the member list of a Pusher `subscription_succeeded`
  and the users endpoints of the API and of the Pusher REST API list every member once,
  whichever node its sessions are connected to, with the info of its latest join;
- a join is announced once in the cluster, when a user's first session anywhere joins; a second
  session of the user, on any node, announces nothing;
- a leave is announced once, when the user's last session anywhere leaves or expires; closing
  one of two sockets announces nothing;
- the announcements reach the subscribers of every node through pub/sub, as before, and a
  Pusher socket gets no `member_added` for its own join (D-136).

A session's presence is kept alive by touches every `presence_ttl / 2` (the session's
keepalive) and expires `presence_ttl` after the last one, as with the memory broker: a closed
socket leaves after the TTL. A node that stops without a clean shutdown (killed, crashed, cut
off) stops touching its sessions; after the TTL every surviving node may find them expired,
and each leave is announced once, by the node whose expiry pass removed the session. Sessions
that are still touched never expire. A graceful restart behaves the same way: a client that
reconnects to another node within the TTL keeps its user present, without a leave and a join.

How it works:

- a join, a leave and a touch are one Lua script each on the stream's node. The script that
  takes a user's session count in the stream from 0 to 1 records a join announcement in the
  stream's outbox (`pout`), the one that takes it back to 0 records a leave, in the same atomic
  step: the scripts of a stream run one at a time, so joins and leaves alternate. A newer
  announcement of a user replaces one of theirs not yet delivered;
- the node that ran the script delivers the announcement (to its presenter, then pub/sub to
  every node) and then acknowledges it. An announcement not acknowledged within the lease (2 x
  (`--redis_broker_timeout` + 1 s), 12 s by default) is delivered again by the next expiry pass
  of any node, which claims it for another lease;
- every node runs an expiry pass each second. The index `<prefix>:{presence}:due` holds, for each
  stream with presence, a time no later than its earliest deadline or redelivery. A pass claims
  the streams that are due (at most 128 per call; a claimed stream is left to that node for the
  lease), runs one script per stream that removes the sessions past their deadline (at most 1000
  per call), records their leaves and returns them with the announcements due again, and records
  the next time in the index, or removes the stream when nothing is left and no join or leave
  came meanwhile;
- when no pass claimed anywhere for 2.5 s (Redis was unreachable for every node, or came back
  from a snapshot), or the record of the last claim is gone while streams have presence, passes
  hold off for `presence_ttl`, so the nodes' touches come first. A node whose own Redis calls
  failed also touches its sessions that still touch before its next pass. An expiry that
  reaches a stream more than `--redis_broker_timeout` + 1 s after its claim (a request held in
  the network) does nothing; on a Redis Cluster this compares the clocks of two nodes, which
  should agree within a second. Such a refusal is logged at warning level, at most once a minute
  (`presence expiry refused as a stale claim`, with the claim's age and the limit): if these
  keep coming on a Cluster, the nodes' clocks differ by more than the limit and presence on the
  streams of the node whose clock is ahead does not expire;
- a touch does not wait for Redis: the node queues it, and a background thread sends the queued
  touches in pipelined batches (one round trip for up to 1024 scripts; on a Redis Cluster, the
  calls of a batch go out at once), with the acknowledgements. It also records again, once per
  `presence_ttl`, the streams its sessions are in, so an index entry Redis lost comes back.

**Delivery guarantee.** Each join and each leave is recorded in Redis by the same script that
changes the member list, and is delivered at least once: by the node that made the change, right
after it, or, when that node does not acknowledge it within the lease, by an expiry pass of any
node; a later announcement of the same user replaces one not yet delivered, so a late delivery
never brings back an outdated state. A node acknowledges what it delivered before it shuts down.
A delivery is made twice only when a node delivered it and then could not acknowledge it (its
connection dropped, or it died, in between), or when a redelivering node takes longer than the
lease. Pub/sub then carries it as any broadcast: Redis pub/sub delivers at most once to each
node, and a node whose subscription is down while it is published misses it. A redelivered join
skips the joining Pusher socket, as the first delivery does (D-136).

**Once and in order on each node.** Every announcement gets a number when Redis records it: the
stream's latest number plus one (`pseq`), and at least the Redis clock in microseconds, so the
numbers keep growing when `pseq` was lost. The number travels with the announcement through
pub/sub, and each node delivers an announcement to its clients only when its number is above the
last one it delivered for that user in that stream. A copy (the same announcement delivered
twice) is dropped, and so is an announcement that arrives after a later one of the same user:
pub/sub orders the messages of one node, not those of two nodes, so a leave made on one node and
the join that follows it on another can reach a third node in the other order. What every node
delivers last for a user is then what Redis recorded last. A node remembers the last 8,192 users
it announced, each for 5 minutes, which covers a redelivery after the lease for any
`--redis_broker_timeout` up to 2 minutes; beyond that memory, a copy reaches clients as before:
a second join of a present member (Pusher: a second `member_added`; pusher-js keys its member
list by user id, so the list is unchanged, but the `member_added` callback runs again), or the
leave of an absent member (pusher-js emits nothing for it). The numbers come from the clock of
the stream's Redis node only when `pseq` is gone (it lives an hour after the stream's last
announcement): a failover to a replica that lost `pseq` and whose clock is behind could give
numbers below ones a node remembers, and that node would drop the announcements until it forgets
the user.

Presence follows a restored session (`X-ANYCABLE-RESTORE-SID`) to the node that restores it: the
session's presence moves to the restored session, without an announcement, and that node touches
it from then on. The node the session left brings nothing back for the previous session: neither
its touch that reaches Redis after the move nor its join adding back presence that a touch found
missing before the move (the move records the previous session in `pmoved`). When Redis fails during the restore, the node keeps the previous session, the
new one and the streams, and moves the presence at the session's next touch (or before its next
join or leave there), so the user is not announced as leaving; a leave whose move fails again
leaves the presence to expire after the TTL, as after a failed leave. A subscription whose presence the application set (one of its answers joined it)
keeps that rule on every node: the client's own `join` and `leave` change nothing on any node, also
after its session is restored on another one, and the application's later joins and leaves reach
every node once. The application's first join on a subscription replaces presence the client set
there itself: one script removes the session's presence under the client's ID (its leave recorded
when the session was its user's last) and joins it under the application's, so every node
delivers the leave, then the join, numbered in that order. A client that reconnects without restoring (a Pusher socket, `@cabby/web`'s
rejoin) joins again as another session of its user, so its user stays present while the old
session expires. Removing presence a session never joined on that stream needs no round trip:
its node answers with the memory broker's `presence info not found` or `presence record not
found`.

## When Redis fails

Each operation has a timeout (`--redis_broker_timeout`). When Redis is unreachable or doesn't
answer in time:

- a broadcast fails with an error and is not delivered; the error is logged. A broadcast that
  timed out may still have been stored, if Redis ran it after the timeout (it is then published
  too when the script publishes, see [Delivery order](#delivery-order)). A `redisx`
  broadcast that fails is not acknowledged, so it is delivered again later: it may then be
  stored twice, with two offsets. Each broadcast carries a token, so a resend of the same
  broadcast by the Redis Cluster client (after a dropped connection) is stored once;
- history reads fail, so a reconnecting client resyncs;
- session commits, restores and touches fail; a client whose session can't be restored is
  authenticated again, as a new session. Only the sessions that use Redis wait for it: a command
  waiting for Redis gives its command pool seat up (D-036), so clients of the plain protocol and
  commands that need no broker go on at once; so does the disconnect of a session closed by a
  timer (no pong) or a failed write, so other sessions' pings and writes go on. The touches that keep connected sessions' entries
  alive are sent in batches by a background thread; while Redis does not answer they queue up to
  8192, and further ones are dropped and logged at most once every 10 s (`session cache touches
  dropped`, D-153): a touch only extends an entry's TTL;
- after a connection error, reads and session calls are tried once more on a new connection;
  broadcasts are not, since their offset may already have been assigned. A node that can't
  take writes (`READONLY`, `LOADING`, `MASTERDOWN`, also in Redis 6.2's `ERR Error running
  script ... -READONLY ...` form: a demoted master, a replica that is loading or cut off from
  its master) has run nothing, so every operation, broadcasts included, is tried once more on a
  new connection; if that one answers the same, the back-off below starts;
- operations wait for one connection attempt at a time. An attempt takes at most one connect
  timeout (the URL's `dial_timeout`, 5 s by default) for each step of opening the connection
  that waits for Redis, plus `--redis_broker_timeout`; reading a single node's instance, its
  last step, has `--redis_broker_timeout`. It runs to its end even when the operations waiting
  for it time out; after such a timeout, operations fail at once until it ends. After a failed
  attempt, or a timeout on a single-node or Sentinel connection (which is then not used again:
  the next attempt asks the Sentinels for the master again), they fail at once for about a
  second instead of each waiting the full timeout again. Both read `Redis is unavailable after
  a failure; a new connection is being opened or will be shortly`. These failures are logged at
  most once a second, with the number not logged since; the metrics count each one;
- on a Redis Cluster, a master that does not answer holds up the operations that name its
  slots. An operation that names several slots (a batch of session touches, a presence call)
  times out as a whole when any of them is on that master. The connection is kept: it goes on
  serving the other masters. An operation that timed out was sent, so it may still run when
  the master answers again. For 1 s after an operation on one slot alone timed out, further
  operations on that slot alone fail at once (`the Redis Cluster master of the operation's slot
  timed out less than 1s ago`, logged like the failures above) instead of each waiting the
  full timeout; a replacement of the connection ends this sooner. An operation on several
  slots is always sent: its calls on the other masters run when they are sent at once (a batch
  of session touches), or come before the one that waits (a presence join runs its calls in
  order). Its timeout marks none of its slots, since any one of them may have held it up.
  Meanwhile a candidate, a new connection with a fresh slot map, is opened in the background,
  one at a time: the first at the first timeout, the next ones after a wait that doubles from
  1 s up to 30 s, across replacements too; a timeout that comes 30 s or more after the next
  candidate was due starts the wait from 1 s again. A candidate replaces the connection only
  when it serves every slot that timed out on it (up to 64 slots: those a candidate under way
  has yet to check, then the latest): a read-only `EXISTS` of a key on each, answered within
  `--redis_broker_timeout` (after the attempt itself), which finds a master that replaced the
  silent one, after a failover for example. Slots that time out for the first time while it
  is opened and checked are checked on it too, in up to 4 more rounds that share one more
  `--redis_broker_timeout`; the connection is not held up meanwhile, since no check waits
  while operations get their connection. A candidate is dropped (logged as a warning), and
  the connection stays, when a check fails or is not answered in time, the wait before the
  next one then doubling, or when slots still time out for the first time after the last
  round, the next one then coming after the same wait as the last.
  A replacement is logged and counted in `redis_broker_reconnects_total`. With every master
  silent there is no back-off on a kept connection: each operation waits the full
  `--redis_broker_timeout`, except a repeat on a single slot that timed out less than 1 s ago,
  which fails at once. With Redis's defaults, once the cluster marks the silent master as
  failed (after `cluster-node-timeout`), every node answers `CLUSTERDOWN`, so every operation
  fails, until a replica is promoted, or for as long as the master is down when it has none;
  with `cluster-require-full-coverage no` the other masters go on serving. Cabby's tests of a
  silent master set `cluster-require-full-coverage no`;
- presence calls fail with an error, logged as other broker errors: the `presence` command
  answers with type `error`, a Pusher `presence-` subscription fails (`failed to load presence
  info`), and the users endpoints of the API and of the Pusher REST API answer `400`. A failed
  join is kept by the session's node: the session's next touch once Redis answers adds it if
  Redis does not have it, and announces the join then. After a failed leave the node no longer
  touches that presence, which expires after the TTL. Joins, leaves and expiry passes are not
  tried again after a connection error; one that Redis ran is announced from its record (see
  the delivery guarantee above);
- touches fail in the background (logged). When only some nodes lose Redis, the sessions of a
  node cut off for longer than `presence_ttl` expire: another node's pass announces their
  leave, and their next touch once the node is back adds them again and announces their join.
  When every node loses Redis for longer than 2.5 s, passes hold off for a TTL after it comes
  back, so sessions that are still connected touch first and nobody is announced as leaving
  (for a TTL under about 6 s, an outage between `presence_ttl / 2` and 2.5 s can still expire
  sessions). A node keeps the presence of its connected sessions, so presence that Redis lost
  (a restart without persistence, writes lost in a failover) comes back the same way, each
  session with a new join; announcements not yet delivered are lost with it, and so is the leave
  of a member whose sessions were already gone.

At startup, Cabby connects, loads the scripts and reads the Redis version. Opening the connection
may take the timeout plus one connect timeout (`dial_timeout` in the URL, 5 s by default) for each
of its steps that waits for Redis (on a Redis Cluster: the nodes in the URL, then the masters the
cluster names; more with `client_name`, verified TLS, a single address or Sentinel). Loading the
scripts and reading the version then get the timeout. If either fails or runs out of time, the
server stops with `failed to start broker, cause: failed to start the Redis broker, cause: ...`.
On a Redis Cluster, the scripts and the version come from one node Cabby is connected to (the
other nodes get the scripts with `EVAL` on first use), so a master that can't be reached doesn't
stop the start.

When a node's pub/sub connection breaks (Redis pub/sub, or NATS or Postgres pub/sub with this
broker), the node reads what its streams missed from the broker once it has subscribed again,
and delivers it to its clients, once and in offset order. Redis is often still unreachable for
the broker for a moment after pub/sub is back, since both use the same Redis: the reads are tried
again for up to 10 seconds ([After a pub/sub outage](delivery.md#after-a-pubsub-outage),
D-146). Presence announcements published meanwhile are not among them, since they are not
stored: the member list stays right, but the node's clients don't get those join and leave
events.

## Logs and metrics

At startup:

```text
INF Using Redis broker: redis.internal:6379 (key prefix: myapp, history limit: 100, history ttl: 300s, sessions ttl: 300s, presence ttl: 15s)
INF Redis broker is ready (Redis 7.4.12, epochs per stream, publishing to Redis pub/sub) context=broker provider=redis
```

The line ends with `, publishing to Redis pub/sub` when the broadcast script publishes
([Delivery order](#delivery-order)).

Failed operations are logged at error level with `context=broker provider=redis`. An expiry
refused as a stale claim (see [Presence](#presence)) is logged at warning level, at most once a
minute:

```text
WRN presence expiry refused as a stale claim: the stream's Redis node received it later than the claim allows (a delayed request, or Redis Cluster nodes whose clocks differ by more than that) context=broker provider=redis stream=chat/1 claim_age_ms=7300 limit_ms=6000
```

| Metric | Type | Meaning |
|---|---|---|
| `redis_broker_errors_total` | counter | Failed operations, timeouts included |
| `redis_broker_timeouts_total` | counter | Operations that ran out of time |
| `redis_broker_reconnects_total` | counter | Connections opened again after a lost or failed one |
| `redis_broker_epoch_rotations_total` | counter | Streams that got a new epoch because their state was lost or their Redis instance changed |
| `redis_broker_operation_ms` | gauge | Duration of the most recent operation (milliseconds), like `sqlite_batch_write_ms` |

## Redis Cluster and Sentinel

The broker uses the same connection code as Redis pub/sub and broadcasting:

- for Sentinel, set `--redis_sentinels` and give the master name in `--redis_url`
  (`redis://mymaster`, or `mymaster`; deviation D-116);
- for Cluster, list the nodes in `--redis_url`, or give one node: Cabby detects a cluster
  node.

Each stream lives on one cluster node, and its epoch follows that node's instance, so a
restart or failover of one node gives new epochs to the streams it holds and leaves the others
alone. A stream's presence lives on the same node; the presence index lives on the node that
holds the `{presence}` slot, and every join and leave writes it, so that node takes a share of the
presence traffic. Deadlines are read on the clock of the stream's node and the index on the
clock of its own node; clocks that differ between nodes delay an expiry by the difference, and
never make a session that is still touched expire. A stream's node whose clock is ahead of the
index node's by more than `--redis_broker_timeout` + 1 s refuses every expiry as a stale claim
(logged once a minute, see [Logs and metrics](#logs-and-metrics)), so keep the nodes' clocks in
sync (NTP).

### Sentinel and TLS

A `rediss://` or `valkeys://` scheme in `--redis_url` enables TLS for the discovered master
and replicas. A TLS scheme in the first `--redis_sentinels` URL also enables it. When both
request TLS, `--redis_url` supplies the `skip_verify` setting. The Sentinel connections
remain plaintext by default. Startup logs which setting enabled TLS for the master when
the Sentinel connections are plaintext.

For Sentinel nodes that accept TLS only, set `--redis_sentinel_tls` (`CABBY_REDIS_SENTINEL_TLS`,
`sentinel_tls` in `[redis]`; Cabby only, deviation D-115). The Sentinel connections then use the
master's `--redis_tls_*` settings: verification, CA and client certificate.

| Master URL | First Sentinel URL | `--redis_sentinel_tls` | Master | Sentinel nodes |
|---|---|---|---|---|
| `redis://` | `redis://` | off (default) | plain | plain |
| `redis://` | `redis://` | on | plain | TLS |
| `rediss://` | `redis://` | off (default) | TLS | plain |
| `rediss://` | `redis://` | on | TLS | TLS |
| Either | `rediss://` | off (default) | TLS | plain |
| Either | `rediss://` | on | TLS | TLS |

Server certificates are verified by default (deviation D-138; AnyCable checks them only with
`--redis_tls_verify`): against the system trust store, or the CA of `--redis_tls_ca_cert_path`.
The master's certificate is accepted when it is valid for the address the Sentinel gives for the
master (an IP address, or a host name with `sentinel announce-hostnames yes`) or for the host of
the first `--redis_sentinels` address. A certificate valid for neither is refused, and the
error names the address the Sentinel gave:

```text
ERR failed to connect to Redis nodeid=Q4Zm-E context=pubsub error="invalid peer certificate: certificate not valid for name \"10.0.0.7\"; certificate is only valid for DnsName(\"redis.internal\")"
```

The client certificate of `--redis_tls_client_cert_path` and `--redis_tls_client_key_path` is
presented to the master whether verification is on or off. `--redis_tls_verify=false` turns
verification off for the master and, with `--redis_sentinel_tls`, the Sentinel nodes.

**Upgrading from Cabby 0.4.2 or earlier:** with `rediss://` in `--redis_sentinels`, those versions
used TLS for the Sentinel nodes too. If yours accept TLS only, set `--redis_sentinel_tls`;
without it, connecting to them fails. Cabby says so at startup, at info level:

```text
INF Redis Sentinel connections do not use TLS; rediss:// in --redis_sentinels applies to the master only (set --redis_sentinel_tls=true to use TLS with the Sentinel nodes)
```
