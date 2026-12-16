# Embedded NATS (`enats`): strategy

> **Compatibility feature.** Embedded NATS is supported and tested, and stays for deployments
> that use it with AnyCable today. For new setups, run a NATS server next to Cabby (for example
> the official `nats` image) and point `--nats_servers` at it. Cabby's release artifacts don't
> include `nats-server`.

Upstream links the NATS server into the AnyCable binary as a Go library
(`github.com/nats-io/nats-server/v2` v2.15.1, pinned by `compat/reference/go.mod`).
`enats.Service` builds `server.Options` from `enats.Config`, starts the server in-process,
waits up to 5 s for it to accept connections, and probes JetStream over an in-process
connection. `--embed_nats` turns it on, and the NATS broker and pub/sub then connect to it.

This document is the packaging strategy. Embedded NATS runs third-party code: it starts the
official `nats-server`, a Go binary, as a child process (D-026). Cabby does not rewrite NATS.

## Options considered

1. **Run the official `nats-server` binary as a supervised child process.** (chosen)
2. Embed the Go server through FFI: build it as a C archive with cgo and call it from Rust.
   This puts a Go runtime inside the Cabby process and needs `unsafe` FFI, which the
   workspace forbids (`unsafe_code = "forbid"`). It also makes the build depend on a Go
   toolchain and cgo.
3. Write a NATS server in Rust. No maintained implementation exists (with clustering,
   gateways and JetStream), and rewriting it is out of scope.
4. Drop embedding and require an external NATS deployment. That leaves the feature unported.

## The chosen design (`cabby_server::enats::Service`)

- **Binary lookup:** `CABBY_NATS_SERVER_BIN` (or its older spelling `CABBY_NATS_SERVER`), then
  `nats-server` next to the Cabby executable, then `nats-server` on `PATH`. Release artifacts
  don't bundle it: install the version you want (the test kit builds the one pinned by the
  reference `go.mod` into `target/test-services/nats-server`).
- **Configuration:** `Service::server_config` writes a nats-server configuration file (in a new
  private run directory, mode 0700, when the server starts) that mirrors upstream's
  `server.Options`:
  - server name: the configured name, or the service address plus a random suffix, as upstream;
  - host and port from `service_addr`, and its credentials, if any (see "Client credentials");
  - `debug`, `trace` and `max_payload`;
  - JetStream with `store_dir`, defaulting to `$TMPDIR/nats-data/<server name>`: `nats-data`
    is made (mode 0700) when missing and must be a directory, not a symlink, owned by the user
    running Cabby or root and writable by others only when sticky; then the store directory is
    made in it with mode 0700 and must belong to that user. A server name that is not a plain
    directory name (a `/`, `.` or `..`) stops the start: set `--enats_store_dir`;
  - the cluster (name, host, port, routes);
  - the gateway (name, host, port, advertise address, remote gateways in
    `name:url1,url2` form).

  Address parsing and error texts follow upstream. IPv6 addresses are given in brackets
  (`nats://[::1]:4222`); the file holds the bare host, and routes and gateway URLs with their [peer credentials](#peer-credentials).
- **Startup:** `start` spawns `nats-server -c <file>` and waits up to 5 s
  (upstream `serverStartTimeout`) for the server to write its ports file (`ports_file_dir`, the
  run directory, which only a server given this configuration writes in, a wrapper script's
  child included), which it does once it listens, and for the port to
  answer with the server's `INFO` line, which names it (on `127.0.0.1` when the host is empty,
  which listens on every interface). Another process answering there, a server of the same name
  included, fails the start: the error says the address is in use, with the server's output.
  The NATS broker and pub/sub connect to such an address (`--enats_addr=nats://:4222`) on
  `127.0.0.1` too: a NATS server URL without a host, in `--nats_servers` as well, names this
  machine. If the process exits early, the error includes its output. As upstream does, `start`
  doesn't wait for JetStream: `wait_jetstream_ready(max_seconds)` polls JetStream's account info
  over a regular client connection.
- **Logs:** the server's output is always drained. It is echoed to Cabby's log
  (`service=nats`) when `debug` is set, as upstream routes server logs to its logger only in debug
  mode; `trace` alone makes the server trace, without echoing its output. Only the last
  64 KiB are kept, for start-up and exit errors.
- **Supervision:** once started, the child is checked every 200 ms. If it exits before
  `shutdown`, `embedded NATS server exited unexpectedly` is logged (`context=enats`, with the
  exit status and the end of its output) and the runner exits 1 with that error (D-044):
  upstream's in-process server can't die and leave AnyCable running.
- **Shutdown:** `shutdown` (and `Drop`) sends SIGINT for a graceful stop (JetStream
  flushed) and kills the process (SIGKILL) if it hasn't exited after 10 s. The signals go to the
  child's process group, so a server that a wrapper script runs without `exec` stops with it; a
  start that fails or times out stops it the same way, and a timeout with no ports file written
  says that no server started with the configuration. Cabby sends the
  signals itself, with no `kill` program. Upstream disables JetStream, then shuts the
  in-process server down.
- **Signals:** the child runs in a process group of its own, so Ctrl-C in a terminal (SIGINT
  to Cabby's process group) reaches Cabby only, which stops the child after the components that
  use it, as upstream's in-process server (`NoSigs`) is.
- **When Cabby is killed:** a watchdog, the `cabby` executable started again next to the child
  under the name `cabby-enats-watchdog` (in its own process group too), waits for the end of a
  pipe only Cabby holds open; the system closes it when Cabby exits however it ends (SIGKILL
  included). The watchdog then stops the child as `shutdown` does (SIGINT, then SIGKILL if it
  is still running after 10 s) and removes its run directory. It needs no shell, so it
  runs in the distroless image too. `shutdown`, and the supervision when the child exits on its
  own, end the watchdog first, so it never signals a reused process ID. A program that embeds
  Cabby as a library has this watchdog only if its `main` calls
  `cabby_server::enats::watchdog_main` first, as the `cabby` executable does; without that call
  the child outlives a killed parent.

## Client credentials

The service address listens on `127.0.0.1` by default (`nats://127.0.0.1:4222`): processes on the
same host can connect to it and publish, as to the HTTP broadcast endpoint without a secret (D-211).
Credentials in the address are required of every client (D-217):

- `--enats_addr=nats://<token>@0.0.0.0:4222` requires the token; `nats://<user>:<password>@...` a
  user and a password. Percent-escape `@`, `:`, `/`, `,` and spaces in them (`%40`, `%3A`, `%2F`,
  `%2C`, `%20`).
- These stop the start, with an error that names the address without its credentials (or only
  `--enats_addr`, when they can't be read):
  - credentials that can't be read: an `@` in the address but no credentials read from it (a
    character not percent-encoded, a bad escape), a `,` in an address with credentials, which
    would make it a list, or credentials Cabby's NATS clients would read otherwise from the address
    (escapes that are not UTF-8 text, say), which the server would then refuse;
  - credentials the server would not require: an empty token (`nats://@host:port`), or a password
    with an empty user (`nats://:<password>@host:port`);
  - a token or password that begins like a bcrypt hash (`$2a$10$…`, `$2y$11$…`), which the server
    would compare clients' credentials with as with a hash.

  Escape the character, or choose another token or password.
- If Cabby's own clients are refused (`authorization violation`, for example a `--nats_servers`
  without the address's credentials), they keep trying and log a warning at most once a minute
  ([`docs/nats.md`](nats.md#embedded-nats)).
- Cabby's own NATS clients (the pub/sub, the broadcaster, the broker) connect with `--nats_servers`,
  which is the service address, credentials included, unless it is set. A `--nats_servers` that is
  set must carry them itself.
- Other clients present them in their URL, as an application that broadcasts through the embedded
  server does: `nats://<token>@cabby-host:4222`.
- An address other hosts may reach (`0.0.0.0`, an empty host, a non-loopback IP or a host name),
  without credentials, is logged at start-up:
  `WRN the embedded NATS server takes clients without credentials on an address other hosts may
  reach; put a token in --enats_addr (nats://<token>@host:port) for clients to present`
  (`context=enats`). The Fly preset listens on `0.0.0.0:4222`.
- Where the credentials show:
  - The started line, `Embedded NATS server started: <address>`, leaves them out, as error texts
    and the default server name (the address plus a random suffix) do.
  - They reach `nats-server` in its configuration file, which only Cabby's user can read (`0600`,
    in a private run directory) and which goes once the server has read it (or when a start
    fails). The server's command line, which other users of the machine can list, names only
    that file. The server reads the file again only to reload it, which Cabby never asks for: a
    `SIGHUP` sent to it by hand finds no file, and the server keeps its configuration.
  - `--print-config` prints them as written, as it prints `--secret`, so that the printed file
    loads back.

## Peer credentials

Use `--enats_cluster` for incoming routes and `--enats_gateway` for incoming gateways.
Each listener uses its own URL credentials, or the first credentials in its peer list
(`--enats_cluster_routes` or `--enats_gateways`). Each outgoing URL keeps its explicit
credentials. URLs without credentials inherit the corresponding listener's credentials.

For example, `--enats_cluster=nats://node:pass@0.0.0.0:5222` and
`--enats_cluster_routes=nats://peer:5222` use `node:pass` in both directions.
A gateway list can group several URLs under one name, as in
`--enats_gateways=east:nats://node:pass@a:7222,nats://b:7222`. Percent-encode special
characters as for the client address. NATS requires a username and password for both
types of peer. Cabby translates `token@` to `cabby:token@` on both ends.

Without URL credentials, Cabby derives a password from `--secret` or, if unset, the
credentials in `--enats_addr`. It uses HMAC-SHA256 with separate labels for routes and
gateways. The Fly preset also derives a client token from `--secret` when `--enats_addr`
has no credentials. Cabby's default NATS clients use that token automatically.
Use matching keys across the cluster and coordinate upgrades or key changes. For
external clients on Fly, set an explicit client token in `--enats_addr` and give it
to those clients.

With no source of credentials, the ports still accept anonymous connections. Startup
and `cabby doctor` warn for each such non-loopback listener. Keep peer ports on a
private network because embedded NATS does not enable TLS on them.

## Differences from upstream (disclosure)

- Embedded NATS adds a **runtime dependency on the Go-built `nats-server` binary**. It is a
  separate process, not part of the Cabby binary.
- If Cabby is killed with SIGKILL, the child server stops through its watchdog (see
  "When Cabby is killed"), shortly after rather than at once; Linux `PR_SET_PDEATHSIG`
  would need `unsafe`.
- Startup failures report the server's exit status and output instead of
  `server.NewServer` errors.
- JetStream readiness is probed over TCP instead of an in-process connection.

## Status

Done. `--embed_nats` starts the service from the CLI, and the NATS broker and pub/sub connect to
it. The translated cases that need a NATS server use an external `nats-server` process
(`cabby_testkit::nats::NatsServer`, or the shared `CABBY_TEST_NATS_URL`), as upstream uses
`enats`, and the scenarios `features/enats_broker.testfile` and `features/enats_clusters.testfile`
run the CLI with `--embed_nats`. All of them pass on Cabby (`cargo xtask report --by-package`).
