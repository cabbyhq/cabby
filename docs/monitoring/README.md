# Monitoring

A Grafana dashboard and Prometheus alert rules for Cabby's metrics ([`../metrics.md`](../metrics.md)).
Start Cabby with `--metrics_http=/metrics` and scrape it.

## Dashboard

[`cabby-dashboard.json`](cabby-dashboard.json): in Grafana, Dashboards > New > Import, upload the
file. Pick the Prometheus data source, the metrics namespace (`anycable_go`, or `cabby` with
`--metrics_namespace=cabby`), the job and the instances at the top of the dashboard. Panels for a
part that is off (SSE, Durable Streams, gRPC, a broker) stay empty.

## Alert rules

[`alerts.yml`](alerts.yml): add it to `rule_files` in `prometheus.yml` and reload Prometheus.
Set the job name in `CabbyDown` to your scrape job's. With `--metrics_namespace=cabby`, replace
`anycable_go_` with `cabby_` in the file.

| Alert | Fires when | Severity |
|---|---|---|
| `CabbyDown` | the scrape fails for 2 min | critical |
| `CabbyClientsDroppedToZero` | no clients for 5 min, after an average of at least 10 over the hour before (clears about an hour later) | warning |
| `CabbyRpcErrorRate` | over 5% of RPC calls fail for 5 min, 5 or more of them | critical |
| `CabbyRpcWaitTimeouts` | calls keep timing out waiting for an `--rpc_concurrency` slot, 10 min | warning |
| `CabbyDisconnectSpike` | over 1/s disconnects for one reason, 10 min (`server_restart`, `remote`, `session_moved` excluded) | warning |
| `CabbySlowClientDisconnects` | over 0.1/s disconnects for `--ws_max_pending_size` for 10 min | warning |
| `CabbyDisconnectQueueDiscards` | any Disconnect call dropped in 10 min | warning |
| `CabbyRevocationWriteFailures` | any failed write of a remote disconnect to the broker, in 10 min | critical |
| `CabbyRevocationStoreUnavailable` | any restore refused because the broker could not answer, in 10 min | warning |
| `CabbyRedisBrokerReconnecting`, `CabbyPostgresReconnecting` | 4 or more reconnects in 10 min | critical |
| `CabbyRedisBrokerFailing`, `CabbyPostgresFailing` | failed operations in every 5 min window for 10 min, however few | warning |
| `CabbyRedisBrokerErrors`, `CabbyPostgresErrors` | over 0.1/s failed operations for 5 min | critical |
| `CabbyRedisPubsubMessagesDropped` | any message received from Redis pub/sub dropped in 10 min | warning |
| `CabbyPostgresMessagesLost` | any pub/sub message unpublished, or any received message dropped, in 10 min | warning |
| `CabbySqliteWriteErrors` | batch writes fail in every 5 min window for 10 min (they are retried) | warning |
| `CabbySqliteWritesDropped` | any write dropped (queue overflow, writer stopped, unfinished final write) in 10 min | warning |

Thresholds are starting points; tune them to your traffic. The `Failing` warnings fire with the
`Errors` alerts in a full outage; an Alertmanager inhibit rule (`Cabby*Errors` muting the matching
`Cabby*Failing` on the same instance) keeps one page.
[`alerts.test.yml`](alerts.test.yml) has unit tests of the rules. `compat/scripts/check-monitoring.sh`
runs `promtool` on both files and checks the dashboard's structure (CI runs it too).
