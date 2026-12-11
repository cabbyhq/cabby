# Monitoring

A Grafana dashboard and Prometheus alert rules for Cabby's metrics ([`../metrics.md`](../metrics.md)).
Start Cabby with `--metrics_http=/metrics` and scrape it.

## Dashboard

[`cabby-dashboard.json`](cabby-dashboard.json): in Grafana, Dashboards > New > Import, upload the
file. Pick the Prometheus data source and the metrics namespace (`anycable_go`, or `cabby` with
`--metrics_namespace=cabby`) at the top of the dashboard. Panels for a part that is off (SSE,
Durable Streams, gRPC, a broker) stay empty.

## Alert rules

[`alerts.yml`](alerts.yml): add it to `rule_files` in `prometheus.yml` and reload Prometheus.
Set the job name in `CabbyDown` to your scrape job's. With `--metrics_namespace=cabby`, replace
`anycable_go_` with `cabby_` in the file.

| Alert | Fires when | Severity |
|---|---|---|
| `CabbyDown` | the scrape fails for 2 min | critical |
| `CabbyClientsDroppedToZero` | no clients for 5 min, after an average of at least 10 over the hour before | critical |
| `CabbyRpcErrorRate` | over 5% of RPC calls fail for 5 min (at least 0.1 calls/s) | critical |
| `CabbyRpcWaitTimeouts` | calls keep timing out waiting for an `--rpc_concurrency` slot, 5 min | warning |
| `CabbyDisconnectSpike` | over 1/s disconnects for one reason, 10 min (`server_restart`, `remote` excluded) | warning |
| `CabbySlowClientDisconnects` | over 0.1/s slow-client disconnects for 10 min | warning |
| `CabbyDisconnectQueueDiscards` | any Disconnect call dropped in 10 min | warning |
| `CabbyRevocationWriteFailures` | any remote disconnect the broker failed to keep, in 10 min | critical |
| `CabbyRevocationStoreUnavailable` | any restore refused because the broker could not answer, in 10 min | warning |
| `CabbyRedisBrokerReconnecting`, `CabbyPostgresReconnecting` | more than 3 reconnects in 10 min | critical |
| `CabbyRedisBrokerErrors`, `CabbyPostgresErrors` | over 0.1/s failed operations for 5 min | critical |
| `CabbyPostgresMessagesLost` | any pub/sub message unpublished or dropped in 10 min | warning |
| `CabbySqliteWritesLost` | any failed batch write or dropped write in 10 min | warning |

Thresholds are starting points; tune them to your traffic.
[`alerts.test.yml`](alerts.test.yml) has unit tests of the rules. `compat/scripts/check-monitoring.sh`
runs `promtool` on both files and checks the dashboard's structure (CI runs it too).
