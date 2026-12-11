# Deploying Cabby with Kamal

Cabby runs as a [Kamal](https://kamal-deploy.org) accessory next to your Rails app. This guide
assumes HTTP RPC through the [`cabby-rails`](https://github.com/cabbyhq/cabby-rails) gem (the app
mounts `/_cabby`, as in the README's quick start) and a Kamal service called `myapp`. An app on
`anycable-rails` works the same way: see [With anycable-rails](#with-anycable-rails).

## config/deploy.yml

```yaml
env:
  secret:
    - CABBY_SECRET                     # the same name for the app and Cabby

accessories:
  cabby:
    image: ghcr.io/cabbyhq/cabby:0.7.0
    host: 203.0.113.10                 # a host of your web role, or a dedicated one
    port: "8080:8080"                  # WebSocket /cable; terminate TLS in front of it
    env:
      clear:
        CABBY_RPC_HOST: "https://app.example.com/_cabby"      # your app's public URL
        CABBY_ALLOWED_ORIGINS: "app.example.com"              # restrict WebSocket origins
        CABBY_BROADCAST_ADAPTER: http
        CABBY_HTTP_BROADCAST_PORT: 8090  # broadcasts on 8090, kept inside the Docker network
      secret:
        - CABBY_SECRET
```

`CABBY_HTTP_BROADCAST_PORT` matters: with a secret set, Cabby serves HTTP broadcasts on the main
port (8080, the published one) unless a broadcast port is given. Setting it to 8090 keeps
broadcasts off the public port, where the app below expects them.

## .kamal/secrets

```sh
CABBY_SECRET=$CABBY_SECRET
```

The top-level `env:` passes `CABBY_SECRET` to the Rails containers, and the accessory's `env:`
passes the same value to Cabby.

## config/cabby.yml (Rails, production)

```yaml
production:
  <<: *default
  url: wss://ws.example.com/cable
  broadcast_url: http://myapp-cabby:8090/_broadcast   # accessory container: <service>-<accessory>
```

The gem derives the broadcast key from the shared secret, as Cabby does, so broadcasts are
authorized without extra settings.

## Boot

```sh
kamal accessory boot cabby
kamal accessory logs cabby
```

The log has a line like `Accept broadcast requests at http://…:8090/_broadcast (authorization required)`.

## Notes

- Kamal connects accessories to its Docker network, so the app reaches Cabby at
  `myapp-cabby:8090`, and port 8090 is never published.
- RPC goes through the app's public URL, because Kamal app containers have no fixed name. If your
  Kamal version gives the web role a network alias, `http://<alias>/_cabby` avoids the round
  trip.
- TLS for `wss://`: put a TLS proxy in front of port 8080. Recent Kamal versions can route an
  accessory through `kamal-proxy` with a `proxy:` block; check yours.
- The image has a Docker health check (`cabby-healthcheck`, `GET /health` on the main port). It
  reads the host and the port from `CABBY_HOST` and `CABBY_PORT`, so change them with those
  variables rather than `--host` and `--port`.
- The image defaults to `ANYCABLE_HOST=0.0.0.0` and `ANYCABLE_BROADCAST_ADAPTER=http`; the
  snippet's `CABBY_BROADCAST_ADAPTER: http` repeats the second. To broadcast through Redis
  instead, set it to `http,redisx,redis` and add `CABBY_REDIS_URL`. A `CABBY_*` override of an
  image default logs no warning.
- The image is public: no `docker login` is needed on your hosts.
- If Redis or the app can be unreachable for a while, add `MALLOC_ARENA_MAX: "4"` under
  `env: clear:`: Cabby keeps less memory after an outage, and repeated outages add little to it
  (see [the numbers](configuration.md#memory-after-backend-outages-malloc_arena_max)).
- `compat/scripts/release.sh` checks this set-up against every release image: with
  `CABBY_SECRET`, `CABBY_HTTP_BROADCAST_PORT=8090` and a broadcast key, an authorized
  `POST /_broadcast` answers 201 on 8090 and 404 on 8080.

## With anycable-rails

An app that uses `anycable-rails` deploys the same way, with three differences:

- the app mounts `/_anycable`, so `CABBY_RPC_HOST` is `https://app.example.com/_anycable`;
- the gem reads `ANYCABLE_*` variables: add `ANYCABLE_SECRET=$CABBY_SECRET` to `.kamal/secrets`
  and list `ANYCABLE_SECRET` under the top-level `env: secret:`;
- the app's settings are in `config/anycable.yml`:

```yaml
production:
  broadcast_adapter: http
  http_broadcast_url: "http://myapp-cabby:8090/_broadcast"
  websocket_url: "wss://ws.example.com/cable"
```

`anycable-rails` 1.5 and later derive the broadcast key from the shared secret, as Cabby does.

## Several nodes on the app's Postgres

With the Postgres adapters ([`postgres.md`](postgres.md)), Cabby nodes share broadcasts, stream
history and sessions through the database the app already has, with no Redis or NATS. This
example runs Cabby on two hosts next to a Postgres server on a third, reached over the private
network with TLS. The app broadcasts over HTTP or by inserting rows into Cabby's outbox table.

```yaml
accessories:
  cabby:
    image: ghcr.io/cabbyhq/cabby:0.7.0
    hosts:
      - 203.0.113.10
      - 203.0.113.11
    port: "8080:8080"
    files:
      - config/postgres-ca.pem:/etc/cabby/postgres-ca.pem   # the database server's CA
    env:
      clear:
        CABBY_RPC_HOST: "https://app.example.com/_cabby"
        CABBY_ALLOWED_ORIGINS: "app.example.com"
        CABBY_BROADCAST_ADAPTER: http,postgres   # HTTP broadcasts and the outbox table
        CABBY_HTTP_BROADCAST_PORT: 8090
        CABBY_PUBSUB: postgres                   # nodes share broadcasts
        CABBY_BROKER: postgres                   # shared history and session recovery
        CABBY_POSTGRES_TLS_CA_CERT_PATH: /etc/cabby/postgres-ca.pem
      secret:
        - CABBY_SECRET
        - CABBY_POSTGRES_URL
```

`.kamal/secrets`:

```sh
CABBY_SECRET=$CABBY_SECRET
# The database host's private address; verify-full checks its certificate against the CA above.
CABBY_POSTGRES_URL=postgres://myapp:$POSTGRES_PASSWORD@10.0.0.20:5432/myapp_production?sslmode=verify-full
```

- The certificate's name must match the host in the URL (`10.0.0.20` here, or a private DNS
  name). A managed database's CA bundle is on its provider's documentation page.
- If Postgres runs as a Kamal accessory (say `db`) on the **same host** as a single Cabby node,
  both containers are on Kamal's Docker network: use the accessory's container name,
  `postgres://myapp:…@myapp-db:5432/myapp_production`, and the traffic stays on that host. Across
  hosts, use the database host's address, never `sslmode=disable`.
- Point Cabby at Postgres directly or through a PgBouncer pool in **session** mode: `LISTEN`
  does not survive transaction pooling.
- On the first boot Cabby creates its tables (`cabby_*` in `public`). To keep them apart from
  the app's tables, add `CABBY_POSTGRES_SCHEMA: cabby`. If the app's database role may not create
  tables, create them with the DDL in [`postgres.md`](postgres.md) and set
  `CABBY_POSTGRES_AUTO_MIGRATE: "false"`.
- Put a load balancer in front of the two hosts' port 8080. A client that reconnects to the other
  node resumes its session there.
- The app can keep broadcasting over HTTP to `http://myapp-cabby:8090/_broadcast` (the node on
  its own host) and, inside its transactions, insert into `cabby_broadcasts`; either way every
  node delivers the message.
