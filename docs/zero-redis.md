# Cabby on one node, without Redis

How to run Cabby on a single host with its **SQLite broker** and **HTTP broadcasts**, so there is
no Redis (and no NATS or PostgreSQL) to run. History, restored sessions and presence all work on
one node; the SQLite file also keeps history and sessions across restarts.

| Part | Setting |
|---|---|
| Broker (history, sessions, presence) | `--broker=sqlite --sqlite_path=/var/lib/cabby/cabby.db` |
| Broadcasts from your app | `--broadcast_adapter=http` on a port of its own, `--http_broadcast_port=8090` |
| Authorization | `--secret` (the broadcast key and the RPC secret are derived from it) |
| Browsers | `--allowed_origins` names your site |
| Metrics | `--metrics_http=/metrics --metrics_port=9090` |

Pick the walk-through for your stack: [try it with Docker](#try-it-with-docker-and-a-grafana-dashboard)
(about 15 minutes, no app needed), [Rails 8 with Kamal](#rails-8-with-kamal), or
[Laravel coming from Reverb or Pusher](#laravel-coming-from-reverb-or-pusher). Then read
[Running it](#running-it) before production.

## Try it with Docker and a Grafana dashboard

You need Docker with Compose 2.23.1 or later, and nothing else. This runs Cabby on the SQLite
broker, a small client that holds 20 connections and sends five events a second, Prometheus and
Grafana. The client speaks the Pusher protocol, so Cabby runs with `--norpc`: there is no
application to call.

Save this as `compose.yaml`:

```yaml
# Cabby on one node with the SQLite broker and no Redis, plus Prometheus and Grafana.
# A local trial: the credentials below are public, so replace them for anything real.
services:
  cabby:
    image: ghcr.io/cabbyhq/cabby:1.2.0
    restart: unless-stopped
    ports:
      - "127.0.0.1:8080:8080"                  # WebSocket /cable, Pusher /app/..., /health
    environment:
      CABBY_SECRET: demo-secret-change-me
      CABBY_NORPC: "true"                      # no Rails or Laravel app to call back
      CABBY_BROKER: sqlite
      CABBY_SQLITE_PATH: /var/lib/cabby/cabby.db
      CABBY_BROADCAST_ADAPTER: http
      CABBY_HTTP_BROADCAST_PORT: "8090"        # broadcasts and the Pusher API stay inside the network
      CABBY_PUSHER_API_PORT: "8090"
      CABBY_PUSHER_APP_ID: demo-app
      CABBY_PUSHER_APP_KEY: demo-key
      CABBY_PUSHER_SECRET: demo-pusher-secret
      CABBY_ALLOWED_ORIGINS: "https://app.example.com" # your site's origin with scheme; others are refused
      CABBY_METRICS_HTTP: /metrics
      CABBY_METRICS_PORT: "9090"               # metrics on a port of their own, not published
    volumes:
      - cabby_data:/var/lib/cabby

  traffic:
    image: node:22-alpine
    user: node
    restart: unless-stopped
    depends_on:
      cabby:
        condition: service_healthy
    command: ["node", "/traffic.mjs"]
    configs:
      - traffic.mjs

  prometheus:
    image: prom/prometheus:v3.5.0
    command: ["--config.file=/etc/prometheus/prometheus.yml"]
    configs:
      - source: prometheus.yml
        target: /etc/prometheus/prometheus.yml

  grafana:
    image: grafana/grafana-oss:12.1.0
    ports:
      - "127.0.0.1:3000:3000"
    environment:
      GF_AUTH_ANONYMOUS_ENABLED: "true"        # local trial: no login, reachable on 127.0.0.1 only
      GF_AUTH_ANONYMOUS_ORG_ROLE: Admin
    configs:
      - source: datasource.yml
        target: /etc/grafana/provisioning/datasources/prometheus.yml

volumes:
  cabby_data:

configs:
  prometheus.yml:
    content: |
      scrape_configs:
        - job_name: cabby
          scrape_interval: 5s
          static_configs:
            - targets: ["cabby:9090"]
  datasource.yml:
    content: |
      apiVersion: 1
      datasources:
        - name: Prometheus
          type: prometheus
          url: http://prometheus:9090
          isDefault: true
  traffic.mjs:
    content: |
      import { createHash, createHmac } from "node:crypto";
      const key = "demo-key", secret = "demo-pusher-secret", app = "demo-app";
      for (let i = 0; i < 20; i++) {
        // A browser sends the Origin header itself; Node's WebSocket needs it set.
        const ws = new WebSocket("ws://cabby:8080/app/" + key + "?protocol=7",
          { headers: { Origin: "https://app.example.com" } });
        ws.onmessage = (m) => {
          if (JSON.parse(m.data).event === "pusher:connection_established")
            ws.send(JSON.stringify({ event: "pusher:subscribe", data: { channel: "demo" } }));
        };
        ws.onclose = () => process.exit(1);
      }
      // One signed Pusher REST event every 200 ms, as a Pusher server library sends it.
      setInterval(async () => {
        const body = JSON.stringify({ name: "tick", channels: ["demo"], data: "{}" });
        const query = "auth_key=" + key + "&auth_timestamp=" + Math.floor(Date.now() / 1000) +
          "&auth_version=1.0&body_md5=" + createHash("md5").update(body).digest("hex");
        const path = "/apps/" + app + "/events";
        const sig = createHmac("sha256", secret).update("POST\n" + path + "\n" + query).digest("hex");
        await fetch("http://cabby:8090" + path + "?" + query + "&auth_signature=" + sig,
          { method: "POST", headers: { "Content-Type": "application/json" }, body });
      }, 200);
```

Then:

```sh
docker compose up -d
curl -fsSLO https://raw.githubusercontent.com/cabbyhq/cabby/main/docs/monitoring/cabby-dashboard.json
```

1. Open <http://localhost:3000>. Prometheus is already its default data source.
2. Dashboards > New > Import, upload `cabby-dashboard.json` (it is
   [`monitoring/cabby-dashboard.json`](monitoring/cabby-dashboard.json)), and click Import.
3. Leave the namespace at `anycable_go`, and pick the `cabby` job at the top if it is not
   selected. After one or two scrapes (5 seconds each) the dashboard shows about 20 clients, five
   broadcasts a second and about 100 messages sent a second. The SQLite queue, write-error and
   drop panels stay at 0, and the last batch write stays at a few milliseconds, while the writer
   keeps up.

The [monitoring page](monitoring/README.md) says what each panel and alert rule covers. Stop the
trial with `docker compose down`, or `docker compose down -v` to delete the volume with the
SQLite file too. The first `up` pulls four images; with a warm cache it takes about 20 seconds.

To see the broker keep its state, run `docker compose restart cabby`, then
`docker compose logs cabby`: the SQLite line says `clean shutdown` and reports how many
messages it restored, and the traffic clients reconnect on the dashboard.

## Rails 8 with Kamal

This adds Cabby as a Kamal accessory next to a Rails 8 app on one host. It builds on
[`deploy-kamal.md`](deploy-kamal.md), which explains each setting and the Postgres variant; here
the broker is SQLite. The app uses the [`cabby-rails`](https://github.com/cabbyhq/cabby-rails) gem
and a Kamal service called `myapp`.

**1. The gem.**

```sh
bundle add cabby-rails
bin/rails g cabby:setup
```

The generator writes `config/cabby.yml`, sets `adapter: cabby` in `config/cable.yml` (development
and production) and mounts `/_cabby` in `config/routes.rb`. Then give the production block the
addresses browsers and the app use:

```yaml
# config/cabby.yml
production:
  <<: *default
  url: wss://ws.example.com/cable                       # where browsers connect
  broadcast_url: http://myapp-cabby:8090/_broadcast     # the accessory container: <service>-<accessory>
```

**2. The secrets.** Generate them once, and keep them out of the repository:

```sh
export CABBY_SECRET=$(openssl rand -hex 32)
export CABBY_TURBO_STREAMS_SECRET=$(openssl rand -hex 32)   # only if the app uses turbo_stream_from
```

```sh
# .kamal/secrets
CABBY_SECRET=$CABBY_SECRET
CABBY_TURBO_STREAMS_SECRET=$CABBY_TURBO_STREAMS_SECRET
```

**3. The accessory.**

```yaml
# config/deploy.yml
env:
  secret:
    - CABBY_SECRET                     # the same name for the app and Cabby
    - CABBY_TURBO_STREAMS_SECRET

accessories:
  cabby:
    image: ghcr.io/cabbyhq/cabby:1.2.0
    host: 203.0.113.10                 # the host of your web role
    port: "127.0.0.1:8080:8080"        # WebSocket /cable; terminate TLS in front of it on this host
    env:
      clear:
        CABBY_RPC_HOST: "https://app.example.com/_cabby"   # your app's public URL
        CABBY_ALLOWED_ORIGINS: "https://app.example.com"   # the origin of pages that open WebSockets
        CABBY_BROADCAST_ADAPTER: http
        CABBY_HTTP_BROADCAST_PORT: "8090"                  # broadcasts stay inside Kamal's Docker network
        CABBY_BROKER: sqlite
        CABBY_SQLITE_PATH: /var/lib/cabby/cabby.db
        CABBY_TURBO_STREAMS: "true"                        # with turbo_stream_from
        CABBY_METRICS_HTTP: /metrics
        CABBY_METRICS_PORT: "9090"                         # not published; see Monitoring
      secret:
        - CABBY_SECRET
        - CABBY_TURBO_STREAMS_SECRET
    volumes:
      - "cabby_data:/var/lib/cabby"    # the SQLite file outlives the container
```

Drop the two Turbo lines if the app has no `turbo_stream_from`. `CABBY_HTTP_BROADCAST_PORT`
matters: with a secret set and no broadcast port, Cabby serves broadcasts on the published port
8080. TLS for `wss://` goes in front of 8080; see the notes in [`deploy-kamal.md`](deploy-kamal.md#notes).

**4. Boot and check.**

```sh
kamal accessory boot cabby
kamal accessory logs cabby
```

The log has these lines (shortened):

```text
INF Using SQLite broker: /var/lib/cabby/cabby.db (epoch: …, history limit: 100, history ttl: 300s, sessions ttl: 300s, presence ttl: 15s)
INF Accept broadcast requests at http://0.0.0.0:8090/_broadcast (authorization required)
INF Handle WebSocket connections at http://0.0.0.0:8080/cable
```

Then `kamal deploy`, and from a Rails console (`bin/kamal console`) send one broadcast; it returns
without an error when Cabby accepts it:

```ruby
Cabby.broadcast("smoke", { text: "hi" })
```

Accessories are not restarted when you deploy the app, so a new Cabby version is a separate step,
`kamal accessory reboot cabby`. That stops Cabby with `SIGTERM`, which keeps the SQLite file
clean, and clients reconnect and resume (see [Running it](#running-it)).

## Laravel coming from Reverb or Pusher

Cabby speaks the Pusher protocol, so `pusher-js`, Laravel Echo and the Pusher PHP library keep
working: you point them at Cabby and give Cabby the same app ID, key and secret. Your events,
`routes/channels.php` and `/broadcasting/auth` do not change. There is no application for Cabby
to call, so it runs with `--norpc`, and Laravel's broadcasts go through the Pusher REST API.

**1. Run Cabby.** On the host that serves your app, in a Compose file or as an accessory. The
secrets come from your shell or a `.env` file next to the Compose file (generate each with
`openssl rand -hex 32`):

```yaml
services:
  cabby:
    image: ghcr.io/cabbyhq/cabby:1.2.0
    restart: unless-stopped
    ports:
      - "127.0.0.1:8080:8080"          # your TLS proxy sends cable.example.com here
    environment:
      CABBY_SECRET: ${CABBY_SECRET:?set CABBY_SECRET}
      CABBY_NORPC: "true"
      CABBY_BROKER: sqlite
      CABBY_SQLITE_PATH: /var/lib/cabby/cabby.db
      CABBY_PUSHER_APP_ID: ${PUSHER_APP_ID:?set PUSHER_APP_ID}
      CABBY_PUSHER_APP_KEY: ${PUSHER_APP_KEY:?set PUSHER_APP_KEY}
      CABBY_PUSHER_SECRET: ${PUSHER_APP_SECRET:?set PUSHER_APP_SECRET}
      CABBY_PUSHER_API_PORT: "8090"    # the REST API, and HTTP broadcasts, off the public port
      CABBY_HTTP_BROADCAST_PORT: "8090"
      CABBY_ALLOWED_ORIGINS: "https://app.example.com"
      CABBY_METRICS_HTTP: /metrics
      CABBY_METRICS_PORT: "9090"
    volumes:
      - cabby_data:/var/lib/cabby

volumes:
  cabby_data:
```

Port 8090 is not published here: Laravel reaches it by the service name when it runs in the same
Compose network, or on loopback (`"127.0.0.1:8090:8090"`) when Laravel runs directly on the same
host outside Compose. Without `CABBY_PUSHER_API_PORT`, the REST
API is on port 8080 with the WebSocket; it still requires a signature made with the app secret.

Presence channels need a broker, and the SQLite broker keeps them for the one node. Ordinary Pusher
channels have no stream history, so for an app that only uses Pusher without opt-in
[cache channels](pusher.md#cache-channels) (`--pusher_cache_channels`), the file adds little over
`--presets=broker` (the in-memory broker); SQLite is the better choice when you enable cache
channels and want the last event to survive restarts, or when the same Cabby also serves Action
Cable or [`@cabby/web`](https://github.com/cabbyhq/cabby-web) clients.

**2. Point Laravel at it.** From Reverb, these are the same values under the Pusher names; from
Pusher, only the host, port and scheme change:

| Was (Reverb) | Is | Value |
|---|---|---|
| `BROADCAST_CONNECTION=reverb` | `BROADCAST_CONNECTION=pusher` | |
| `REVERB_APP_ID`, `REVERB_APP_KEY`, `REVERB_APP_SECRET` | `PUSHER_APP_ID`, `PUSHER_APP_KEY`, `PUSHER_APP_SECRET` | the values Cabby was given |
| `REVERB_HOST`, `REVERB_PORT`, `REVERB_SCHEME` (server side) | `PUSHER_HOST`, `PUSHER_PORT`, `PUSHER_SCHEME` | where your app reaches the REST API |
| `VITE_REVERB_*` | `VITE_PUSHER_*` | where browsers connect |

```dotenv
BROADCAST_CONNECTION=pusher
PUSHER_APP_ID=…
PUSHER_APP_KEY=…
PUSHER_APP_SECRET=…
PUSHER_APP_CLUSTER=mt1            # pusher-js asks for one and ignores it once a host is set

# Server side: the REST API on the private port
PUSHER_HOST=cabby
PUSHER_PORT=8090
PUSHER_SCHEME=http

# Browsers: the public WebSocket over TLS
VITE_PUSHER_APP_KEY="${PUSHER_APP_KEY}"
VITE_PUSHER_APP_CLUSTER="${PUSHER_APP_CLUSTER}"
VITE_PUSHER_HOST=cable.example.com
VITE_PUSHER_PORT=443
VITE_PUSHER_SCHEME=https
```

The Pusher PHP library must be installed (`composer require pusher/pusher-php-server`, if it is
not). If `config/broadcasting.php` has no `host`, `port` and `scheme` under the `pusher`
connection's `options`, add them:

```php
'options' => [
    'cluster' => env('PUSHER_APP_CLUSTER'),
    'host' => env('PUSHER_HOST'),
    'port' => env('PUSHER_PORT', 443),
    'scheme' => env('PUSHER_SCHEME', 'https'),
    'useTLS' => env('PUSHER_SCHEME', 'https') === 'https',
],
```

And Echo, with the `pusher` broadcaster:

```js
// resources/js/echo.js
import Echo from "laravel-echo"
import Pusher from "pusher-js"

window.Pusher = Pusher
window.Echo = new Echo({
  broadcaster: "pusher",
  key: import.meta.env.VITE_PUSHER_APP_KEY,
  cluster: import.meta.env.VITE_PUSHER_APP_CLUSTER,
  wsHost: import.meta.env.VITE_PUSHER_HOST,
  wsPort: import.meta.env.VITE_PUSHER_PORT,
  wssPort: import.meta.env.VITE_PUSHER_PORT,
  forceTLS: (import.meta.env.VITE_PUSHER_SCHEME ?? "https") === "https",
  enabledTransports: ["ws", "wss"],
})
```

Rebuild the assets, stop `php artisan reverb:start`, and broadcast as usual. `toOthers()` works:
Echo sends the socket id and Cabby skips that connection. For the other Pusher libraries and the
details of what Cabby serves, see [`pusher.md`](pusher.md).

**3. Check.** `docker compose logs cabby` shows `Handle Pusher WebSocket connections at …/app/<key>`
and `Handle Pusher API requests at http://0.0.0.0:8090/apps/<id>/*`. Open a page with Echo, then
run `php artisan tinker` and `broadcast(new YourEvent(...))`: the page receives it, and
`publications_total` rises on the dashboard.

## Monitoring

Every setup above exports Prometheus metrics on a port of their own (`--metrics_http=/metrics
--metrics_port=9090`), which is not published to the host. Prometheus has to reach that port over
the network Cabby is on: in Compose, put it in the same file (as the trial does); with Kamal, run
it as another accessory and scrape `myapp-cabby:9090`.

- Import the [dashboard](monitoring/README.md#dashboard) and load the
  [alert rules](monitoring/README.md#alert-rules). Panels for parts that are off stay empty:
  with `--norpc` the RPC ones, and with Pusher clients the history ones.
- On this setup, watch `sqlite_queue_size` and `sqlite_batch_write_ms` (the writer keeping up),
  `sqlite_write_errors_total` and `sqlite_dropped_total` (alerts `CabbySqliteWriteErrors` and
  `CabbySqliteWritesDropped`), and `clients_num`, `server_msg_total` and `publications_total` for
  the traffic. `rejected_history_requests_total` counts the history requests Cabby could not serve
  (see [recipe 1](recipes.md#recipe-1-reload-after-a-failed-history-catch-up)).
  Every metric is in [`metrics.md`](metrics.md).
- `GET /health` on the main port answers `200` while Cabby serves; the image's Docker health check
  uses it.

## Running it

**One node.** The SQLite file is local and one process owns it: a second Cabby on the same file
waits up to 10 seconds for its lock file and then stops with an error that names it. Run one
Cabby per file, and do not start the new container before the old one has stopped. Presence is
kept in memory, so each node lists the members connected to it.

**The volume.** The image creates `/var/lib/cabby` for its non-root user (UID and GID 65532) with
mode `0700`, and a new named volume mounted there takes that owner. Cabby creates the database
files with mode `0600`: they hold session state and the messages of private streams. With a bind
mount, create the directory first, owned by that user:

```sh
sudo install -d -o 65532 -g 65532 -m 0700 /srv/cabby
```

Check a configuration before starting it with [`cabby doctor`](doctor.md), for example
`docker compose run --rm --no-deps cabby doctor`: its `sqlite (broker)` line says whether the
file or its directory is writable.

**Restarts.** A graceful stop (`SIGTERM`, `SIGINT`: `docker stop`, `docker compose restart`,
`kamal accessory reboot`) that finishes within `--shutdown_timeout` without a second signal writes
what is left before Cabby exits, and the next start keeps the epoch, the offsets, the history and
the sessions: the log line starting `restored` says `clean shutdown`. After an unclean shutdown (a
crash, a second signal, or a shutdown that hits `--shutdown_timeout`), the last writes may be
missing. Cabby discards cached sessions and starts a new epoch (`new epoch after an unclean
shutdown`). Clients
authenticate again. When a client requests history with the old epoch, `@cabby/web` reports
`history` `{ ok: false }`. Handle it with
[recipe 1](recipes.md#recipe-1-reload-after-a-failed-history-catch-up). If you set a drain window
(`--shutdown_drain_window`), give the container at least `--shutdown_timeout` seconds to stop
([Shutdown](configuration.md#shutdown)).

**Backups.** The file is not a system of record. It keeps each stream's last `--history_limit`
messages (100) for `--history_ttl` seconds (300) and sessions for `--sessions_ttl` seconds (300),
so most of its content is gone in minutes. Losing it costs a new epoch and a resync, nothing
else. If you want a copy anyway, stop Cabby gracefully and copy `cabby.db` (or snapshot the
volume); do not copy it while Cabby runs, as writes still in `cabby.db-wal` are not in it. A file
that is corrupt is moved aside as `cabby.db.corrupt-<timestamp>`, with a warning, and Cabby
starts a new one.

**Production checklist.**

- `CABBY_SECRET` (and the Pusher secret, if any) are random values kept in your secret store.
- `CABBY_ALLOWED_ORIGINS` names your site's origin with its scheme (for example
  `https://app.example.com`). Without it Cabby warns that every site's pages can open WebSocket
  connections.
- `CABBY_HTTP_BROADCAST_PORT=8090` is not published to the internet, and broadcasts need the key.
- Browsers connect over `wss://`, through a proxy that terminates TLS in front of port 8080.
- Metrics are on their own port, scraped over the private network.
- Nothing runs with `--public`, which makes every stream readable by anyone who can name it.

## When to move to Redis or PostgreSQL

SQLite on one node fits while one host has the capacity for your connections and a brief
disconnect during an upgrade is fine: clients reconnect and resume. Move to another broker when:

- you need a second Cabby node (for capacity, or to roll an upgrade without a gap). Nodes share
  broadcasts and history through [Redis](redis-broker.md), [PostgreSQL](postgres.md) or
  [NATS](nats.md). Only Redis shares presence across nodes; PostgreSQL and NATS do not support
  presence.
- the app already runs PostgreSQL, does not use presence channels, and you want no new service:
  the [Postgres adapters](deploy-kamal.md#several-nodes-on-the-apps-postgres) need nothing but the
  database.
- members of a presence channel must be listed across nodes, which requires the Redis broker.

The application side does not change: Cabby stays the same server, with `--broker=redis` or
`--broker=postgres` in place of the SQLite settings (the pages above give the pub/sub settings).
History and sessions in the SQLite file are not carried over; clients resync once.
