<p align="center">
  <img src="docs/assets/cabby-mascot.png" width="320" alt="Cabby, a round peach-coral crab with an open happy smile, rosy cheeks, and a butter-yellow taxi cap, holding a curved network cable." />
</p>

# Cabby

Cabby is a real-time server for Rails apps (and other backends) that holds your WebSocket
connections so your app doesn't have to. It is an [AnyCable](https://github.com/anycable/anycable)-compatible
server written in Rust: the same client protocols, the same RPC contract with your app, the same
flags and `anycable.toml`. Swap the binary, keep your channels. It also speaks the Pusher protocol
(pusher-js, Laravel Echo).

**[Website](https://cabbyhq.com)** · **[Documentation](https://docs.cabbyhq.com/install)** · [Releases](https://github.com/cabbyhq/cabby-releases/releases) · [Changelog](CHANGELOG.md)

## Benchmarks

Medians of 5 runs on one DigitalOcean c-16 (Xeon Platinum 8168), the same settings and workloads
for every server (measured 2026-12-21, Cabby 1.2.0).

**At least 4× the load on one core** with p99 kept under 50 ms at untuned settings (AnyCable held
100k msg/s, Cabby held at least 400k at 9.4 ms p99; on a newer Xeon Platinum 8358 c-16 in the 1.0
baseline, AnyCable held 150k and Cabby at least 400k).

<p align="center">
  <img src="docs/benchmarks/ceiling.svg" width="720" alt="Highest load one core can hold, p99 at most 50 ms and no message lost. AnyCable 100 thousand messages per second, Cabby at least 400 thousand." />
</p>

**Under a fifth of AnyCable's memory** (58 MB vs 300 MB for 10,000 idle clients — 4.5 KB per extra
connection), and it stays low with large messages.

<p align="center">
  <img src="docs/benchmarks/memory.svg" width="720" alt="Server memory. 10,000 idle clients: Action Cable 422 MB, AnyCable 300, Cabby 58. 5,000-client room at 100k messages per second: AnyCable 176 MB, Cabby 37. 5,000-client room with 32 KiB messages: Action Cable 645 MB, AnyCable 174, Cabby 37." />
</p>

**Up to 5.5× lower p99 latency from 50k to 150k messages/s** (and up to 6.7× lower over Pusher).

<p align="center">
  <img src="docs/benchmarks/latency.svg" width="720" alt="Broadcast delivery latency p99 with 1,000 clients. 50k messages per second: AnyCable 1.26 ms, Cabby 0.90. 100k: 4.28 and 0.78 ms. 150k: 9.35 and 5.74 ms. Action Cable did not sustain any of these loads." />
</p>

Cabby doesn't win everywhere: it uses more OS threads (94 against AnyCable's 10 with 10,000 idle
clients, 396 against 10 in a reconnect flood), reconnects take as long as AnyCable's, and Soketi
needs slightly less memory per extra Pusher connection (4.1 against 4.6 KB).
[`docs/benchmarks.md`](docs/benchmarks.md) has every workload, the Soketi and Reverb comparison, the
method, and the scripts to rerun it all.

## How it fits

<p align="center">
  <img src="docs/assets/how-it-fits.svg" width="860" alt="Clients keep a WebSocket, SSE or Pusher connection open to Cabby. 1: a client subscribes or sends. 2: Cabby asks your app over HTTP or gRPC, and the app allows or rejects. 3: your app broadcasts over HTTP, Redis, NATS or PostgreSQL. 4: Cabby delivers the message to every subscriber. Optionally, Redis, PostgreSQL or NATS connect several Cabby nodes." />
</p>

Your app runs only when something happens, so idle connections cost it nothing. With JWT and signed
streams, Cabby can skip step 2.

## Quick start

### Starting in production

Run Cabby next to your app with a shared secret (`openssl rand -hex 32`), your app's allowed
origins, a private broadcast port, and the SQLite broker so history survives restarts:

```sh
docker run -d --name cabby --restart unless-stopped --network app \
  -p 127.0.0.1:8080:8080 \
  -e CABBY_SECRET="${CABBY_SECRET:?set CABBY_SECRET}" \
  -e CABBY_RPC_HOST=https://app.example.com/_cabby \
  -e CABBY_ALLOWED_ORIGINS=https://app.example.com \
  -e CABBY_HTTP_BROADCAST_PORT=8090 \
  -v cabby_data:/var/lib/cabby \
  ghcr.io/cabbyhq/cabby:1.2.0 \
  --broker=sqlite --sqlite_path=/var/lib/cabby/cabby.db
```

Port 8080 is published on `127.0.0.1` only, for a TLS reverse proxy on the same host (forwarding
`Upgrade` and `Connection` headers for WebSockets). Port 8090 stays unpublished on the private
`app` Docker network so your app broadcasts to `http://cabby:8090/_broadcast`. If your app doesn't
use RPC, drop `CABBY_RPC_HOST` and add `--norpc`.

Running the binary directly (via Homebrew, Debian package, or release tarball):

```sh
cabby --rpc_host=https://app.example.com/_cabby \
  --secret="${CABBY_SECRET:?set CABBY_SECRET}" \
  --allowed_origins=https://app.example.com \
  --broadcast_adapter=http --http_broadcast_port=8090 \
  --broker=sqlite --sqlite_path=/var/lib/cabby/cabby.db
```

By default the binary listens on `127.0.0.1:8080` (`/cable` for WebSockets, `/health` for health
checks). See the [production deployment guide](https://docs.cabbyhq.com/deploy) for reverse proxy
configs, TLS, and multi-node setups.

### Starting locally

Next to your app on `localhost`:

```sh
cabby --rpc_host=http://localhost:3000/_cabby --secret=change-me --broadcast_adapter=http
```

For a Rails app, add the [`cabby-rails`](https://github.com/cabbyhq/cabby-rails) gem
(`bundle add cabby-rails`, then `bin/rails g cabby:setup`), which sets up `bin/cabby` and your
development command automatically; apps on `anycable-rails` keep working unchanged.

To try Cabby standalone without an app, use `--norpc --public` and bind Docker ports to `127.0.0.1`
only:

```sh
docker run --rm -p 127.0.0.1:8080:8080 -p 127.0.0.1:8090:8090 \
  ghcr.io/cabbyhq/cabby:1.2.0 --norpc --public --http_broadcast_host=0.0.0.0

curl -X POST http://127.0.0.1:8090/_broadcast -H 'Content-Type: application/json' \
  -d '{"stream":"demo","data":"{\"text\":\"hello\"}"}'
```

Clients connect to `ws://localhost:8080/cable`. `--public` skips authentication and accepts every
connection, subscription, and broadcast, so use it only for local experiments — never in
production.

In the browser, `@rails/actioncable` works as it is, and
[`@cabby/web`](https://github.com/cabbyhq/cabby-web) adds missed messages after a reconnect,
presence, whispers, binary WebSocket codecs, and HTTP long-polling fallback.
Enable [GraphQL subscriptions](docs/graphql.md) with `--graphql` for Apollo Client and other
`graphql-transport-ws` clients at `/graphql`.
[Direct stream settings](docs/configuration.md#direct-stream-subscriptions) let you turn off public
and signed stream whispers or the built-in `$pubsub` channel.

Prebuilt binaries for Linux and macOS (Apple silicon and Intel), Homebrew, and Debian packages are
documented in the [install guide](https://docs.cabbyhq.com/install) and on the
[releases page](https://github.com/cabbyhq/cabby-releases/releases); there are guides for
[Kamal](docs/deploy-kamal.md), [Render and Railway](docs/deploy.md),
[Kubernetes](deploy/helm/cabby/README.md),
[Rails, Hotwire, Laravel, Node.js, Django and FastAPI](https://docs.cabbyhq.com/rails),
and [building from source](docs/development.md#build-from-source).

## What it does

- **Protocols:** Action Cable (WebSocket & HTTP long polling), GraphQL subscriptions, Pusher, Server-Sent Events, Durable Streams
- **Your app:** RPC over HTTP or gRPC; broadcasts over HTTP, Redis, NATS or PostgreSQL
- **Rails and browsers:** the `cabby-rails` gem and the `@cabby/web` client; AnyCable's and
  Pusher's libraries work too
- **History and session recovery:** in memory, SQLite, [Redis](docs/redis-broker.md),
  [PostgreSQL](docs/postgres.md) or NATS. [Session restore](docs/configuration.md#session-restore)
  uses the signed `sid` from the latest welcome and moves the session to one new connection.
- **Several nodes:** Redis, PostgreSQL or NATS pub/sub
- **Security and operations:** JWT, signed streams, presence, [Prometheus metrics](docs/metrics.md)
  with a [Grafana dashboard and alert rules](docs/monitoring/README.md), and an opt-in
  [debug console](docs/debug-console.md) with live events and active streams

See [Stability at 1.0.0](docs/stability.md) for the interfaces covered by the 1.x compatibility commitment.

Configuration: [`docs/configuration.md`](docs/configuration.md); check one, and the services it
uses, with [`cabby doctor`](docs/doctor.md). Pusher clients:
[`docs/pusher.md`](docs/pusher.md). Delivery order and presence:
[`docs/delivery.md`](docs/delivery.md). Running on one node with no Redis, from Docker to a Grafana
dashboard in about 15 minutes, or on Rails 8 with Kamal or Laravel:
[`docs/zero-redis.md`](docs/zero-redis.md). Patterns for pages that use history:
[`docs/recipes.md`](docs/recipes.md). Resumable AI / LLM token streaming over Durable Streams and
SSE: [`docs/llm-streaming.md`](docs/llm-streaming.md). Moving an existing deployment:
[Migrating from AnyCable](https://docs.cabbyhq.com/migrating-from-anycable),
[Migrating from Pusher or Soketi](docs/migrating-from-pusher.md),
[Migrating from Laravel Reverb](docs/migrating-from-reverb.md), or
[Migrating from Socket.IO](docs/migrating-from-socketio.md). Building and testing:
[`docs/development.md`](docs/development.md). Third-party licenses:
[`docs/third-party.md`](docs/third-party.md).

## Compatibility and security

See the [versioning and compatibility policy](docs/policy.md) for upgrade guarantees and
how Cabby tracks AnyCable. To report a suspected vulnerability privately, follow the
[security policy](SECURITY.md).

## License and attribution

Cabby is released under the [MIT License](LICENSE).

Cabby's implementation is a port of the AnyCable Go server (MIT, © Vladimir Dementyev), pinned at
the commit in [`compat/upstream.lock`](compat/upstream.lock), and its translated tests and scenarios
derive from AnyCable, AnyT (MIT, © palkan) and go-mruby (MIT, © Mitchell Hashimoto). Their notices
are in [`compat/licenses/`](compat/licenses/). Cabby is an independent implementation, not
affiliated with the AnyCable project or Evil Martians.
