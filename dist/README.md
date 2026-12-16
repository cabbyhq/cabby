# Cabby @VERSION@

Cabby is a real-time WebSocket server written in Rust. It holds the WebSocket connections for
Rails (Action Cable), Laravel, Node.js and Django apps, so your app doesn't have to. It is
compatible with AnyCable clients and with the AnyCable server's configuration.

Documentation: https://docs.cabbyhq.com/install

## Quick start

### Binary

Builds are available for Linux (x86_64 and arm64, glibc 2.28 or newer) and macOS (Apple
silicon and Intel). Download a tarball and `SHA256SUMS` from
https://github.com/cabbyhq/cabby-releases/releases, then:

```sh
shasum -a 256 -c SHA256SUMS --ignore-missing
tar -xzf cabby-@VERSION@-x86_64-unknown-linux-gnu.tar.gz
./cabby --version
./cabby --norpc --public --broadcast_adapter=http
```

The default broadcast adapters are `http,redis`, so a standalone binary needs
`--broadcast_adapter=http` unless Redis is running on `localhost:6379`.

### Debian

Download the `.deb` for your architecture and `SHA256SUMS` from the same release. On Debian 12
with systemd, install the package from the download directory and start the service.

```sh
sha256sum -c --ignore-missing SHA256SUMS
sudo apt install ./cabby_@VERSION@_$(dpkg --print-architecture).deb
sudo systemctl enable --now cabby.service
cabby-healthcheck
```

The starter configuration listens on loopback and uses HTTP broadcasts and SQLite. Edit
`/etc/cabby/cabby.toml` as root, set a secret and your application's origins before listening
on other addresses, and run `sudo systemctl restart cabby`. Systemd creates `/var/lib/cabby`
for the database. Purging the package removes the configuration and leaves the data in place.

### Docker

For production, run Cabby on your app's Docker network with a shared secret, allowed origins, a
private broadcast port, and the SQLite broker:

```sh
docker run -d --name cabby --restart unless-stopped --network app \
  -p 127.0.0.1:8080:8080 \
  -e CABBY_SECRET="${CABBY_SECRET:?set CABBY_SECRET}" \
  -e CABBY_RPC_HOST=https://app.example.com/_cabby \
  -e CABBY_ALLOWED_ORIGINS=https://app.example.com \
  -e CABBY_HTTP_BROADCAST_PORT=8090 \
  -v cabby_data:/var/lib/cabby \
  ghcr.io/cabbyhq/cabby:@VERSION@ \
  --broker=sqlite --sqlite_path=/var/lib/cabby/cabby.db
```

Port 8080 is published on `127.0.0.1` only for a TLS reverse proxy on the same host, and port 8090
stays private on the `app` network.

For a quick local experiment without an app, publish both ports on `127.0.0.1` only:

```sh
docker run --rm -p 127.0.0.1:8080:8080 -p 127.0.0.1:8090:8090 \
  ghcr.io/cabbyhq/cabby:@VERSION@ --norpc --public --http_broadcast_host=0.0.0.0
```

The image listens on `0.0.0.0` and takes broadcasts over HTTP only, so it runs without Redis.
Without a secret, the broadcast port 8090 listens on `127.0.0.1` inside the container unless
`--http_broadcast_host=0.0.0.0` is set, as above. It
runs as a non-root user and has a health check. Configure it with flags or `CABBY_*` environment
variables (`-e`; the `ANYCABLE_*` names work too). To broadcast through Redis, set
`CABBY_BROADCAST_ADAPTER` or `ANYCABLE_BROADCAST_ADAPTER` to include `redis` or `redisx`. The
health check reads the port and the health path from `CABBY_PORT` and `CABBY_HEALTH_PATH` (or
their `ANYCABLE_*` forms) and can't see the `--port` and `--health-path` flags: change them with
the variables.

### Try it

`--public` accepts every connection, subscription, and broadcast without authentication, so use it
only locally — never in production. Clients connect to `ws://localhost:8080/cable`. Broadcast to a
stream with:

```sh
curl -X POST http://127.0.0.1:8090/_broadcast -H 'Content-Type: application/json' \
  -d '{"stream":"demo","data":"{\"text\":\"hello\"}"}'
```

## Configuration

`cabby --help` lists every flag and its `CABBY_*` environment variable. Cabby reads `cabby.toml`
from the working directory or `/etc/cabby/`. An AnyCable deployment keeps working as it is:
`anycable.toml` and the `ANYCABLE_*` variables are read too, after the Cabby names. See
https://github.com/cabbyhq/cabby/blob/main/docs/configuration.md.

## License

Cabby is released under the MIT License. `LICENSE` also includes AnyCable's MIT notice, because
Cabby is derived from AnyCable. The licenses of the Rust crates in the binary, and SQLite's
public-domain notice, are in `THIRD_PARTY_LICENSES.md`. `CHANGELOG.md` lists the changes in each
release.

## Source code

https://github.com/cabbyhq/cabby
