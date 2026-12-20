# Checking a configuration: `cabby doctor`

`cabby doctor` reads the configuration as the server does (flags, environment variables, the
configuration file, presets), runs the checks the server runs before it starts, checks each
service it uses, prints the warnings the server would log at startup, and exits. It starts no
server.

```sh
cabby doctor --broker=redis --redis_url=redis://redis:6379 --broadcast_adapter=http,redisx
```

```text
ok    config: flags and environment
ok    rpc (grpc): localhost:50051 answers HTTP/2 (2 ms)
ok    redis (broker, pubsub, redisx broadcasts): redis:6379 answers PING (4 ms)
warn  config: allowed_origins allows every origin: pages on any site can open WebSocket connections in a user's browser, with the user's cookies. Set allowed_origins (--allowed_origins, CABBY_ALLOWED_ORIGINS) to your application's origins to silence this warning
warn  config: Accept broadcast requests at http://127.0.0.1:8090/_broadcast (no authorization): anyone who can reach it can broadcast to any stream and disconnect clients; set --broadcast_key or --secret to require authorization
3 checks, 0 failed, 2 warnings
```

`doctor` comes first: `cabby doctor [flags]`. A flag before it (`cabby --port=8081 doctor`) is an
error, and so is an argument after the flags. `cabby doctor --help`, `--version` and
`--print-config` behave as they do without `doctor`: they print and exit, without checks.

| Check | When | What it does | Time limit |
|---|---|---|---|
| `config` | always | presets, and what the server refuses before it starts (unknown adapters, Pusher without a secret, shutdown timings, `--broker=sqlite` without a path, log and metrics settings, the TLS certificate and key, Postgres names, the disconnect rate, the [debug console](debug-console.md) without a secret) | |
| `rpc (grpc)` | gRPC RPC | connects to each backend and waits for its HTTP/2 SETTINGS frame, no call | 5 s for all backends |
| `rpc (http)` | HTTP RPC | sends `HEAD` to the RPC URL and reports the status (a 5xx status fails), no call | the HTTP RPC timeout (3 s) |
| `redis (...)` | each distinct Redis setting in use | connects as the broker does (Sentinel, Cluster, TLS), `PING` | the Redis connect timeout for each step, then one more |
| `postgres (...)` | Postgres broker, pub/sub or broadcasts | connects, `SELECT 1` | 10 s + 10 s |
| `sqlite (broker)` | `--broker=sqlite` | an existing database is a file this user can read and write, in a directory it can write; a new one needs the nearest existing directory of its path to be writable. For a link, the journal files go next to the file it leads to and the lock file next to the link, so both directories must be writable. Journal and lock files already there must be readable and writable. `:memory:` fails: the broker needs a file. SQLite does not open the database | |
| `embedded nats` | `--embed_nats` | checks the settings and that `nats-server` is a file this user may run; does not start it | |
| `nats (...)` | NATS broker, pub/sub or broadcasts | connects once, `PING`; settings whose servers are the embedded server (same port, same host, or a loopback host when it listens on every interface or on loopback) are not probed, only their credentials read | 5 s |

The checks run at the same time. A check line names what uses the service, for example
`redis (broker, pubsub)`. No line shows a password; the RPC host is shown with its scheme, host,
port and path only.

Exit code: 0 when no check fails, 1 otherwise. Warnings do not fail the run.
