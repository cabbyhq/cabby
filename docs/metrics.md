# Metrics

Every metric Cabby exports. Counters only go up from 0 at start-up; gauges are current values.
There are no histograms. A ready-made Grafana dashboard and Prometheus alert rules are in
[`monitoring/`](monitoring/README.md).

## Names and outputs

An `app` label may be added for multi-app deployments. Allow for this label when grouping
Prometheus series in dashboards and alerts.

| Output | Turned on by | A name looks like |
|---|---|---|
| Prometheus | `--metrics_http=/metrics` (`--metrics_port`, `--metrics_host` for a port or server of its own) | `anycable_go_clients_num` |
| StatsD | `--statsd_host` | `anycable_go.clients_num:12\|g` |
| Log line | `--metrics_log` | `clients_num=12` |

- The prefix is `anycable_go`; `--metrics_namespace=cabby` makes it `cabby`
  ([Metrics names](configuration.md#metrics-names)). `--statsd_prefix` replaces the StatsD one.
- `--metrics_tags` adds its tags to every series (Prometheus labels, StatsD tags).
- StatsD and the log line give a counter's increase over the interval (StatsD skips a 0) and a
  gauge's value.
- The tables below give names without the prefix.

## Connections

Gauges are refreshed every `--stats_refresh_interval` (5 s), except the SSE and Durable Streams ones,
which move as clients come and go.

| Metric | Type | Unit | Meaning |
|---|---|---|---|
| `clients_num` | gauge | sessions | Authenticated sessions, every transport |
| `clients_uniq_num` | gauge | identifiers | Distinct connection identifiers among open sessions |
| `broadcast_streams_num` | gauge | streams | Streams with at least one subscriber |
| `sse_clients_num` | gauge | clients | Open SSE clients (with `--sse`) |
| `ds_poll_clients_num` | gauge | clients | Open Durable Streams long-poll reads (with `--ds`) |
| `ds_sse_clients_num` | gauge | clients | Open Durable Streams SSE reads (with `--ds`) |
| `ds_requests_total` | counter | requests | Durable Streams GET reads that passed authorization; HEAD is not counted (with `--ds`) |
| `ds_poll_requests_total` | counter | requests | Durable Streams long-poll reads that waited for messages; one answered at once from history is not counted (with `--ds`) |
| `ds_sse_requests_total` | counter | requests | Durable Streams SSE requests (with `--ds`) |

## Pusher webhooks

These counters appear when [webhooks](pusher.md#webhooks) are enabled.

| Metric | Type | Unit | Meaning |
|---|---|---|---|
| `pusher_webhook_sent_total` | counter | batches | Deliveries acknowledged with HTTP 2xx |
| `pusher_webhook_failed_total` | counter | batches | Deliveries refused or unsuccessful after retries |
| `pusher_webhook_dropped_total` | counter | events | Events too large to send, dropped when the queue was full, or left out when a node had [too many changes waiting](pusher.md#webhooks-from-several-nodes) |

## Disconnects and rejections

| Metric | Type | Unit | Meaning |
|---|---|---|---|
| `disconnects_total{reason}` | counter | connections | Connections the server refused or closed, by `reason` |
| `rejected_clients_total` | counter | connections | Connections refused before a session started (`origin`, `max_conn`) |
| `failed_auths_total` | counter | attempts | Authentications the application refused |
| `disconnected_slow_clients_total` | counter | sessions | Sessions closed for falling `--ws_max_pending_size` behind (`disconnects_total{reason="too_slow"}` also counts write timeouts) |
| `disconnect_queue_size` | gauge | calls | Disconnect calls waiting in the rate-limited queue |
| `disconnect_queue_discarded_total` | counter | calls | Disconnect calls dropped because that queue was full |

`reason` is always one of ten values, all present from start-up: `origin`, `max_conn`,
`auth_failed`, `too_slow`, `no_pong`, `invalid_frame`, `rate_limited`, `server_restart`, `remote`, `session_moved`
([Disconnect metrics](configuration.md#disconnect-metrics)). `max_conn` has no source yet. StatsD
and the log line name each reason `disconnects_total.<reason>`, with or without `--metrics_tags`.

## Messages

| Metric | Type | Unit | Meaning |
|---|---|---|---|
| `client_msg_total` | counter | messages | Messages received from clients |
| `failed_client_msg_total` | counter | messages | Client messages that could not be decoded or handled, including ones refused by a per-connection limit |
| `server_msg_total` | counter | messages | Messages sent to clients |
| `failed_server_msg_total` | counter | messages | Messages that could not be sent to clients |
| `timeout_server_msg_total` | counter | messages | Of those, the ones that hit the write timeout |
| `data_rcvd_total` | counter | bytes | Bytes received from clients |
| `data_sent_total` | counter | bytes | Bytes sent to clients |
| `publications_total` | counter | messages | Broadcasts received from the application |
| `broadcast_msg_total` | counter | messages | Broadcasts received through pub/sub, for delivery |
| `remote_commands_total` | counter | commands | Remote commands (such as remote disconnects) received through pub/sub |
| `failed_broadcast_msg_total` | counter | messages | Broadcasts from the application that were not recognized |

## RPC

| Metric | Type | Unit | Meaning |
|---|---|---|---|
| `rpc_call_total` | counter | calls | RPC calls made |
| `rpc_error_total` | counter | calls | Calls that failed (after their retries) |
| `rpc_timeout_total` | counter | attempts | Attempts that ran out of time (`DeadlineExceeded`) |
| `rpc_retries_total` | counter | attempts | Attempts retried (application unavailable or out of capacity) |
| `rpc_canceled_total` | counter | calls | Calls canceled, for example because the client left |
| `rpc_wait_timeout_total` | counter | calls | Calls that timed out waiting for an RPC slot |
| `rpc_pending_num` | gauge | calls | Calls waiting for an RPC slot |
| `rpc_capacity_num` | gauge | calls | Current concurrency limit, refreshed every 10 seconds when [dynamic RPC concurrency](configuration.md#rpc-concurrency) is enabled. Omitted in fixed mode |
| `grpc_active_conn_num` | gauge | connections | HTTP/2 connections to the application (gRPC only) |

When a session closes during the first RPC attempt, an error from that attempt increments
`rpc_canceled_total` and leaves the error, timeout and retry counters unchanged. Cancelled
channel commands also leave `rpc_call_total` unchanged. Connect and Disconnect count when
the call starts. If a previous attempt already failed, cancelling its retry preserves that
failure. A cancellation status from the application while the session is still open counts
as an error.

With `--norpc` none of these exists. No RPC latency metric is exported.

## History and session recovery

| Metric | Type | Unit | Meaning |
|---|---|---|---|
| `history_requests_total` | counter | requests | Client requests for stream history |
| `rejected_history_requests_total` | counter | requests | History requests that could not be served |
| `history_msg_total` | counter | messages | Messages sent from history |
| `restored_sessions_total` | counter | sessions | Sessions restored from the session cache |
| `failed_session_restores_total` | counter | sessions | Restores asked for that did not happen |
| `failed_session_restores_revocation_store_total` | counter | sessions | Of those, restores refused because the broker could not tell its remote disconnects |
| `failed_revocation_writes_total` | counter | writes | Writes of a remote disconnect to the broker that failed, each after one more attempt: the HTTP broadcast endpoint's or the API's, or each server's own, as it handles the command and again after a cache write that raced with it, so one disconnect counts once per path that fails on each server |

Details in [Recovery metrics](configuration.md#recovery-metrics).

## Brokers

Each set exists only with its broker or adapter. Details for Redis and PostgreSQL in
[`redis-broker.md`](redis-broker.md#logs-and-metrics) and [`postgres.md`](postgres.md#metrics).

| Metric | Type | Unit | Meaning |
|---|---|---|---|
| `redis_broker_errors_total` | counter | operations | Failed Redis broker operations, timeouts included (`--broker=redis`) |
| `redis_broker_timeouts_total` | counter | operations | Redis broker operations that ran out of time |
| `redis_broker_reconnects_total` | counter | connections | Redis broker connections opened again after a failure |
| `redis_broker_epoch_rotations_total` | counter | streams | Streams given a new epoch because their state was lost or their Redis changed |
| `redis_broker_operation_ms` | gauge | ms | Duration of the last Redis broker operation |
| `redis_dropped_total` | counter | messages | Messages received from Redis pub/sub (the subscriber or the `redis` broadcast adapter) dropped because the node was not keeping up; the subscriber reads them back from a shared history ([delivery.md](delivery.md#a-server-that-falls-behind)) |
| `postgres_errors_total` | counter | operations | Failed Postgres operations (any Postgres broker, pub/sub or broadcast adapter) |
| `postgres_query_ms` | gauge | ms | Duration of the last Postgres operation |
| `postgres_reconnects_total` | counter | connections | `LISTEN` connection reconnects |
| `postgres_spillover_total` | counter | messages | Pub/sub messages sent through the overflow table |
| `postgres_claimed_broadcasts_total` | counter | broadcasts | Broadcasts claimed from the outbox table |
| `postgres_broadcast_retries_total` | counter | broadcasts | Outbox broadcasts retried after the node failed to handle them |
| `postgres_unpublished_total` | counter | messages | Pub/sub messages not published (send failed, or shutdown stopped waiting) |
| `postgres_dropped_total` | counter | messages | Messages received from Postgres (pub/sub or the broadcast adapter) dropped because the node was not keeping up, and pub/sub overflow rows that expired or could not be read; pub/sub reads them back from a shared history ([delivery.md](delivery.md#a-server-that-falls-behind)) |
| `sqlite_queue_size` | gauge | writes | Writes waiting to be persisted (`--broker=sqlite`) |
| `sqlite_batch_write_ms` | gauge | ms | Duration of the last batch write |
| `sqlite_write_errors_total` | counter | batches | Failed batch writes |
| `sqlite_dropped_total` | counter | writes | Writes dropped, all kinds: on queue overflow, on arrival once the writer stopped (shutdown or a writer panic), queued or being written when the writer panicked, or by a final write that did not finish in time |
| `sqlite_dropped_history_total` | counter | writes | Of those, history writes |
| `sqlite_dropped_session_touch_total` | counter | writes | Of those, session touches |
| `sqlite_dropped_session_commit_total` | counter | writes | Of those, session commits and session deletes |

The memory and NATS brokers export no metrics of their own.

## Process

Linux only; 0 on other systems. The names are AnyCable's.

| Metric | Type | Unit | Meaning |
|---|---|---|---|
| `mem_sys_bytes` | gauge | bytes | Resident set size (RSS) of the process |
| `goroutines_num` | gauge | threads | OS threads of the process |

No CPU metric is exported; use the container's or node exporter's.
