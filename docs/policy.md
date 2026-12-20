# Versioning and compatibility

## Versioning and stability

During `0.x`, minor releases can include breaking changes. Check the
[changelog](../CHANGELOG.md) before upgrading.

Starting with `1.0.0`, Cabby follows [Semantic Versioning](https://semver.org/) for its
external interfaces. Breaking changes require a major release. Minor releases can add
backward-compatible features, and patch releases contain backward-compatible fixes.

The policy covers these interfaces.

- **Configuration** includes CLI flags, `CABBY_*` and `ANYCABLE_*` environment variables,
  and TOML configuration keys.
- **Wire protocols** include Action Cable v1 (`actioncable-v1-json`, `actioncable-v1-ext-json`,
  `actioncable-v1-msgpack`, `actioncable-v1-ext-msgpack`, `actioncable-v1-protobuf` and
  `actioncable-v1-ext-protobuf`), [HTTP long polling](configuration.md#http-long-polling),
  Pusher v7, [`graphql-transport-ws`](graphql.md), SSE and Durable Streams.
- **Prometheus metric names** are stable within a major release. Cabby may add an
  `app` label for multi-app deployments.
- **PostgreSQL and SQLite storage schemas** evolve through additive changes while
  `schema_version = 1`. Breaking schema changes increment `schema_version`.

The internal Rust crates `cabby-core` and `cabby-server` use `publish = false`. Their
APIs remain **unstable** at `1.0.0`. Rust callers should expect changes until Cabby
stabilizes a dedicated public facade crate.

## Upstream AnyCable compatibility

Cabby maintains wire compatibility with AnyCable clients and RPC backends. The
[upstream lockfile](../compat/upstream.lock) pins the `anycable-go` revision used for
compatibility tests. [Intentional differences](../compat/deviations.md) describe where
Cabby's behavior differs and why.

For upstream changes beyond the revision pinned in [upstream.lock](../compat/upstream.lock)
(currently `anycable-go` `1.6.23`), we review each change for its effect on clients, RPC
backends and existing Cabby deployments. Where defaults or architecture differ, we may
adapt the change or keep Cabby's existing behavior and document the difference.
