# Stability at 1.0.0

Starting at `1.0.0`, Cabby's frozen snapshots record the settings, protocols, metrics and
storage layouts covered by the 1.x compatibility commitment. Check the
[changelog](../CHANGELOG.md) for additions in each minor release.

## Frozen at 1.0.0

Throughout the 1.x series, existing deployments and clients can rely on these interfaces.
Cabby may add compatible options and features.

- **Configuration.** Command-line flags, `CABBY_*` and `ANYCABLE_*` environment variables,
  and TOML keys keep their names and meanings. The top-level TOML key `apps` is reserved
  for future multi-app configuration. See [configuration](configuration.md) for precedence
  and defaults.
- **Wire protocols.** Cabby supports Action Cable v1 (`actioncable-v1-json`,
  `actioncable-v1-ext-json`, `actioncable-v1-msgpack`, `actioncable-v1-ext-msgpack`,
  `actioncable-v1-protobuf` and `actioncable-v1-ext-protobuf`),
  [HTTP long polling](configuration.md#http-long-polling) (`POST /lp`), Pusher v7, Server-Sent
  Events (SSE) and Durable Streams. The opt-in [`graphql-transport-ws`](graphql.md) endpoint
  has the same compatibility guarantees. Existing clients can keep using their subprotocols
  and query parameters.
- **Prometheus.** [Metric names](metrics.md) remain stable. An `app` label may be added
  for multi-app deployments. Group by the labels your queries need.
- **Storage.** PostgreSQL and SQLite keep `schema_version = 1`. Schema changes are
  additive only. Existing tables and columns retain their names and meanings. New
  tables, indexes or optional columns may be added.

## Unstable at 1.0.0

The Rust library APIs of `cabby-core` and `cabby-server` remain unstable. Both crates
set `publish = false`. Until a stable public facade is available, embedders should pin a
revision and check Rust API changes before upgrading.

The page of the [debug console](debug-console.md) and its HTTP API (`/_debug/api` by default) are
not covered either, and can change in any release. Its settings are.
