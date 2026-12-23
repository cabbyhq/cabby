# NATS: when it goes away and comes back

Cabby talks to NATS for the NATS broker (`--broker=nats`, JetStream), NATS pub/sub
(`--pubsub=nats`) and the legacy NATS broadcast adapter (`--broadcast_adapter=nats`), and starts a
NATS server itself with embedded NATS (`--embed_nats`, [`docs/enats.md`](enats.md)). Each of these
holds its own connection, set by `--nats_servers` and the `[nats]` section of the configuration
file. A list without a URL (empty, or only blanks and commas) connects to `nats://127.0.0.1:4222`.
Credentials in a URL are presented to the servers: a user and a password (`nats://user:pass@host`)
or a token (`nats://token@host`), percent-escapes decoded; those of the first URL in the list that
has any go to every server. They are read as the URL is: an entry without a scheme
(`tok@h1:4222`) as a `nats://` one, a user with an empty password (`nats://alice:@h1:4222`) as
such, and an empty user with no password (`nats://@h1:4222`) as no credentials. Credentials that
can't be read (an escape such as `%zz`, escapes that don't decode to UTF-8 text, a tab or a line
break) stop the start, with an error that names the server without them; percent-encode the
character.

Logs and error texts leave out the credentials of the servers. In a list, a server with
credentials but no scheme after another server with credentials may be the end of the first one's
password (an `@` and a comma in it): everything before it is hidden, and `tok@h1:4222,tok@h2:4222`
is logged as `***, h2:4222` (deviation D-093). Write `nats://` on each entry
(`nats://tok@h1:4222,nats://tok@h2:4222`) to keep every server shown; how the list connects does
not change.

## Losing the connection

A connection that breaks is tried again in the background:

| Attempt | Wait before it |
|---|---|
| 1st after the loss | none |
| 2nd | 250 ms |
| 3rd, 4th, 5th | 2-4 s, 4-8 s, 8-16 s |
| later ones | 16-30 s, then 30 s |

The attempts go on until NATS answers: `max_reconnect_attempts` in `[nats]` is `-1` (no limit) by
default, and so it is in an adapter's own NATS section (`[nats_pubsub.NATS]`,
`[nats_broadcast.nats]`) that leaves it out. A connection made starts the count again. The setting
exists in a configuration file only: it has no flag and no environment variable.

What the server says meanwhile:

- **Logs.** Each connection logs the loss once, `WRN connection failed` with `error=disconnected`,
  and the recovery once, `INF connection restored` with the server's URL (`context=broker
  provider=nats` for the broker, `context=pubsub` for pub/sub). The attempts are logged at debug
  level only (`next NATS reconnect attempt in 4s`). A first connection that fails at startup logs
  `WRN connection failed` once, with the reason.
- **Broadcasts.** With the NATS broker, a broadcast that cannot be stored answers `501`.
- **Other servers.** Broadcasts made on other servers don't reach this server's clients until its
  pub/sub connection is back.
- **`/health`** keeps answering `200`, as it does when Redis or PostgreSQL is gone: it tells that
  the process serves its clients, not that every service it uses answers. Watch the logs for the
  state of NATS.

When the connection is back, pub/sub subscribes to every stream again, and the messages its clients
missed meanwhile are delivered from the broker's history (with the NATS, Redis or PostgreSQL
broker; see [`docs/delivery.md`](delivery.md#after-a-pubsub-outage)).

## A limit on the attempts

`max_reconnect_attempts = N` with `N` above 0 allows `N` attempts in a row. A connection that uses
them up is closed for good, and the server exits with status 1 and
`failed to reconnect to NATS: attempts exceeded`, as it does when Redis pub/sub runs out of
attempts: a supervisor (systemd, Docker, Kubernetes) then starts it again. `0` allows one attempt
(deviation D-024).

`--print-config` writes the setting with its value. A configuration file printed by Cabby 0.5
holds `max_reconnect_attempts = 5`: with it, a server exits once 5 attempts in a row have failed,
15 to 30 seconds after it lost NATS. Remove the line, or set it to `-1`, to keep trying.

## A node that falls behind

NATS pub/sub and the legacy NATS broadcaster hand the messages they receive to the node from one
thread per connection. Up to 65,536 messages and 64 MiB of subjects and payloads can wait
while the node is busy. Messages that exceed either limit are dropped. Cabby logs
`WRN the node is not keeping up with NATS messages; dropped messages` with
`dropped=<count>`, at the 1st, 2nd, 4th, 8th, ... drop (deviation D-164).

The outgoing queue holds up to 1,024 publications and 64 MiB per connection. When either limit
is reached, the publisher waits up to 60 seconds for room. A publication too large to fit on its
own fails immediately. The subscriber logs failed publications.

## Stream names and NATS subjects

With NATS pub/sub, a stream's name is its NATS subject, and dots are fine (`chat.42`). A name that
NATS would take as a pattern, `*` or `>` as a whole dot-separated token (`chat.>`, `*.updates`), is
not used, and neither is one that starts with `$` (the subjects NATS reserves: JetStream's API,
key-value buckets, the system account) or with `_ac_` (the NATS broker's stream history), nor one
that is no subject at all (a blank, an empty token: `a..b`, `a.`), nor the subject of the internal
channel (`__anycable_internal__`) or of the NATS broadcaster (`--nats_channel`, `__anycable__` by
default, whether or not that broadcaster is enabled): a subscription to such a stream is rejected
(`reject_subscription`; Pusher, SSE and Durable Streams clients get their usual rejection), logged
at debug level as `subscription rejected` with the reason, and broadcasts to it are not published
(deviation D-178). The application has run `subscribed` for such a subscription and gets no
`unsubscribed` for it. A stream that an action's reply starts is left out (logged at debug level,
`failed to subscribe`), and the channel keeps its other streams. A cached session holding such a
stream, written by an earlier server, is not restored: its client connects afresh and subscribes
again. Inside a token, `*` and `>` are ordinary characters (`a*`, `b>`). The internal channel stays
subscribed whatever streams clients use (deviation D-177). A stream's subject carries that
stream's messages and whispers, and nothing else: a message for another stream, or a remote
command, that arrives on it is dropped, logged at debug level (`dropped a message that does not
belong on its channel`) and counted in `failed_broadcast_msg_total`; the internal channel carries
remote commands and messages for any stream (D-212). A publication NATS refuses (larger than
the server's `max_payload`, 1 MB by default) is logged, `ERR failed to publish message` with the
error.

The NATS broker keeps a stream's history in the JetStream stream `_ac_<stream>`, and JetStream
refuses names with dots, `*`, `>` or blanks: with `--broker=nats`, broadcasts to such a stream answer
`501` and its history requests are rejected. The last event of a
[Pusher cache channel](pusher.md#cache-channels) is read from that JetStream stream directly, with
one `$JS.API.STREAM.MSG.GET._ac_<stream>` request for each subscription, after one
`$JS.API.STREAM.INFO._ac_<stream>` request and, when there is an event, before another: they show
that the stream was not made again meanwhile. When it was, the event is read again, with at most 3
`STREAM.MSG.GET` and 4 `STREAM.INFO` requests in all. One more `STREAM.INFO` request is made when a
live event that may be older than the last event reaches the subscriber after it.

## The NATS broker's copy of the history

The NATS broker keeps the history of each stream in a JetStream stream. Every server copies the
streams its clients subscribe to into memory through a JetStream consumer, and answers history
requests, and the catch-up after a pub/sub outage, from that copy. When NATS no longer has what
the copy relies on, the server finds out and repairs it:

| What happened | What the server does |
|---|---|
| NATS deleted the consumer: it does so after a few seconds without a pending pull, as after a link that stalls for about 35 s without breaking, or a connection that stays lost | Logs `WRN JetStream consumer failed, creating it again` and makes the consumer again once the connection is up, from the message after the last one it copied: the copy has no gap. Until then, history requests for the stream are rejected (`reject_history`) rather than answered without the latest messages. Attempts back off up to 5 s apart; the first failure is logged at error level |
| NATS no longer has messages the copy lacks (`--history_limit`, `--history_ttl` passed meanwhile) | Logs a warning naming the missing offsets; the copy starts again at the next message, and history requests from an older position are rejected, as on a server that never had them |
| NATS lost its JetStream data (restarted without its store) | The next broadcast to a stream finds no stream: the server logs `WRN JetStream stream is gone, creating it again`, makes the stream again and sends the broadcast once more. It makes the session bucket again and reads the epoch from the epoch bucket, which the lost store took with it: the servers get a new epoch (`WRN epoch updated`), offsets start again at 1, and history requests from an old position are rejected. The copies start again from the new streams. Sessions cached before the loss are gone. A server that learns the new epoch from another server makes its consumers again, each checking its stream |
| A broadcast cannot be stored | Answers `501` and logs `ERR failed to add message to JetStream stream` |

A stream deleted by hand while servers use it is made again the same way, but the epoch stays, so
its offsets start again at 1 in the same epoch. A server keeps the consumer of every stream its
clients are subscribed to; others go after `--history_ttl` without a new subscriber, and when
clients subscribe to such a stream again its copy is made again from the stream's start (NATS may
have made the stream again meanwhile); until a consumer copies it again, its history requests are
rejected. When a consumer cannot be made (NATS refuses it or does not
answer), the first subscriber's confirmation waits for the attempt; later subscribers and history
requests start another one at most every 5 s, in the background, and are confirmed without waiting
for it. A stream subscribed while JetStream was not ready yet gets its consumer at its first history
request (or next subscriber); until a stream subscribed on the server has a consumer, its history
requests are rejected. Consumers dropped after `--history_ttl` are deleted in the background:
no subscriber waits for it.

None of this costs a healthy broadcast a request: the checks follow a failure.

Broadcasts made while JetStream is not ready yet (at startup, while the broker initializes it) wait
1 s each, then are kept and published once it is ready; the server keeps up to 64 MiB of them (each
message counted with the memory it takes). A broadcast that does not fit fails (an HTTP broadcast
answers `501`), and the first one logs `WRN JetStream is not ready yet and its backlog is full:
broadcasts fail until it is ready` (D-227).

JetStream streams are not deleted: `_ac_<stream>` stays on the NATS server, empty once its messages
pass `--history_ttl` after the stream's last broadcast. Measured: 1,000 streams broadcast to once
each with `--history_ttl=1` were all still there, empty, 3 s later. With stream names that change
often (one per record, per user, per session) their number grows; each costs the NATS server some
memory and, with file storage, a directory. Delete the ones no longer used with the NATS tools
(`nats stream rm _ac_<stream>`) when no server broadcasts to them: a stream deleted while it is used
is made again at its next broadcast, its offsets starting again at 1 in the same epoch (see above).

## The NATS broker's buckets

The NATS broker keeps sessions in the key-value bucket `_anycable_`, the epoch in
`_anycable_epoch_`, and remote disconnects in `_cabby_revocations_` (D-084). When the session or
epoch bucket's TTL changes, Cabby deletes the bucket and creates it again. When `--sessions_ttl`
changes, Cabby updates the TTL of `_cabby_revocations_` in place, keeping its other settings (those
NATS 2.12 knows: one a later NATS added, such as `allow_batched`, goes back to its default), so a
NATS user with restricted permissions needs `$JS.API.STREAM.UPDATE.KV__cabby_revocations_` besides
its key-value access to the buckets. A user denied it gets no answer, so each start waits one NATS
request timeout (10 s) for the update. Cabby reads `_cabby_revocations_` before the session bucket,
and creates it again if it was deleted meanwhile. When NATS refuses the update:

- if the bucket keeps its entries at least as long as asked (`--sessions_ttl` was lowered, or the
  bucket has no TTL), the server logs `WRN failed to update the bucket TTL, keeping its TTL` with the bucket and its TTL,
  starts, and uses the bucket with its TTL and the remote disconnects in it;
- if the bucket keeps them for less (`--sessions_ttl` was raised), its remote disconnects would
  expire before the sessions they refuse, so the server does not start: JetStream initialization
  is tried 6 times, 0.25 s and then 2 to 32 s apart, each waiting for the update, so the server
  exits 1.5 to 2 minutes after it started, with an error that names the permission, and leaves
  the session bucket as it was. Allow it, set the bucket's TTL with the NATS tools
  (`nats stream edit KV__cabby_revocations_ --max-age <sessions_ttl + 30s>`), or lower
  `--sessions_ttl` (D-214).

A running server that finds its JetStream data lost reads the buckets again under the same rules.
There, a bucket it may not use is logged (`ERR failed to connect to JetStream KV`) and left as it
is, and the server keeps running.

## Embedded NATS

With `--embed_nats`, the connections go to the `nats-server` that Cabby runs as a child process,
and they follow the same rules. Credentials in `--enats_addr` are required of that server's
clients, Cabby's own among them ([`docs/enats.md`](enats.md#client-credentials)). If that
process exits, Cabby exits too (deviation D-044): there is nothing to wait for.

A client whose credentials the server refuses (`authorization violation`) keeps trying, and logs
`WRN connection refused: the NATS server does not accept the client's credentials (those of its
server URL); retrying` at most once a minute.
