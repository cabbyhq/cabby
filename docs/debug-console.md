# The debug console

Cabby can serve a page that shows what the server is doing: its counters, the streams and Pusher
channels with subscribers, who is present on them, and the events passing through. It can also
send a test event. It is off by default and meant for development and troubleshooting. For
monitoring over time, use the [Prometheus metrics](metrics.md).

```sh
export CABBY_DEBUG_CONSOLE_SECRET="$(openssl rand -hex 32)"
echo "$CABBY_DEBUG_CONSOLE_SECRET"
cabby --debug_console
```

Open `http://127.0.0.1:8091/_debug` and sign in with the printed secret. While the console is off,
Cabby opens no listener or route for it and records no events.

## Settings

These settings use only `CABBY_*` environment variables. Startup and `cabby doctor` check them
when the console is enabled.

| Flag | Environment variable | Key in `[debug_console]` | Default | Meaning |
|---|---|---|---|---|
| `--debug_console` | `CABBY_DEBUG_CONSOLE` | `enabled` | `false` | Serve the console. |
| `--debug_console_host` | `CABBY_DEBUG_CONSOLE_HOST` | `host` | `127.0.0.1` | Address of the console's own listener. Not used with port `0`. |
| `--debug_console_port` | `CABBY_DEBUG_CONSOLE_PORT` | `port` | `8091` | Port of the console's own listener. `0` mounts the console on the main server's port. Any other port must not be in use by another Cabby endpoint. |
| `--debug_console_path` | `CABBY_DEBUG_CONSOLE_PATH` | `path` | `/_debug` | Base path, without a trailing slash. |
| `--debug_console_secret` | `CABBY_DEBUG_CONSOLE_SECRET` | `secret` | `""` | Sign-in secret, required when the console is enabled. |
| `--debug_console_max_events` | `CABBY_DEBUG_CONSOLE_MAX_EVENTS` | `max_events` | `500` | Recent events kept in memory, from 1 to 10000. |
| `--debug_console_allowed_hosts` | `CABBY_DEBUG_CONSOLE_ALLOWED_HOSTS` | `allowed_hosts` | `""` | Comma-separated `Host` values to accept, each a host or `host:port`. See [Reaching it from another machine](#reaching-it-from-another-machine). |

An event keeps at most 4 KiB of its payload, so the default tape holds about 2 MB of payloads at
most, and 10000 events about 40 MB.

## Signing in

The console always requires its own secret. Cabby refuses to start when the console is enabled
without one, also with `--public` or `--noauth`. It does not use `--secret`, and `none` is not
accepted.

Signing in sets a cookie that lasts 12 hours, and ends when you sign out or Cabby restarts. The
cookie is `HttpOnly` and `SameSite=Strict`, and `Secure` when the listener uses TLS. Its name ends
in the port you opened the console on (`cabby_debug_session_8091`), so consoles on several ports of
`localhost` can be open at once. Scripts can send the secret with each request instead:

```sh
curl -H "Authorization: Bearer $CABBY_DEBUG_CONSOLE_SECRET" http://127.0.0.1:8091/_debug/api/snapshot
```

Or sign in once and keep the cookie:

```sh
curl -c cookies.txt -H 'Content-Type: application/json' \
  -d "{\"secret\": \"$CABBY_DEBUG_CONSOLE_SECRET\"}" http://127.0.0.1:8091/_debug/login
curl -b cookies.txt http://127.0.0.1:8091/_debug/api/snapshot
```

After 10 wrong secrets from one address within 60 seconds, the console answers further attempts
from it with `429` until the 60 seconds are over. Browsers that are already signed in keep
working. An IPv6 client is counted by its `/64` network, and clients of a reverse proxy are
counted together.

## Reaching it from another machine

The console listens on loopback by default. To open it from your own machine without exposing
it, forward the same port over SSH:

```sh
ssh -L 8091:127.0.0.1:8091 server.example.com
```

In a container, loopback is the container's own. Set `--debug_console_host=0.0.0.0` and publish
the port on the host's loopback only: `docker run -p 127.0.0.1:8091:8091 ...`.

The console checks the `Host` of every request and answers `403` when it is not one of these:

| Configuration | Accepted `Host` |
|---|---|
| Loopback listener | `localhost`, `127.0.0.1` and `[::1]`, without a port or with the console's port |
| Other listener | any IP address, `localhost`, and the name in `--debug_console_host` (or `--host` with port `0`) |
| `--debug_console_allowed_hosts` is set | only the hosts in the list. An entry without a port accepts any port |

Set `--debug_console_allowed_hosts` when you open the console under another name, for example
behind a reverse proxy, or when you forward a different local port:

```sh
# https://debug.example.com behind a proxy, and ssh -L 9000:127.0.0.1:8091
CABBY_DEBUG_CONSOLE_ALLOWED_HOSTS=debug.example.com,localhost:9000
```

The proxy must pass the original `Host` on. Requests that change something, and the live feed,
must come from the console's own page: one with another site's `Origin` or `Sec-Fetch-Site` gets
`403`.

Anyone with the secret can read payloads and send events to any stream. When the console listens
on another address than loopback, use TLS (`--ssl_cert` and `--ssl_key`) or a proxy that
terminates it. Without TLS on the listener, startup and `cabby doctor` warn.

## What it shows

Everything is about the node that serves the page. With several nodes, open each node's console.

- **Counters:** connected clients, streams with subscribers, broadcasts, RPC calls and errors, and
  Pusher webhook deliveries.
- **Active streams:** each stream with its number of subscribed sessions, and whether it has
  Pusher subscribers or only direct and Action Cable ones. Select one to see who is present. This
  needs a [broker](configuration.md#presence-and-the-broker) that supports presence. The internal
  streams of [signed-in Pusher users](pusher.md#user-authentication) are not listed.
- **Live events:** the tape below, with filters by kind, protocol and text. *Pause* holds new
  events back until you resume, and *Clear view* empties the page but not the tape.

| Kind | Recorded when |
|---|---|
| `broadcast` | the node delivers a message to its subscribers |
| `subscribe`, `unsubscribe` | a stream gets its first subscriber on this node, or loses its last one |
| `connect`, `disconnect` | a client's session starts or ends |
| `error` | authentication fails, a subscription is rejected, or an RPC call fails |
| `webhook` | a Pusher webhook batch is delivered or fails, or an event is dropped |

Recording never delays the node: when more than 1024 events wait to be recorded, further ones are
left out, and the page shows how many. Event numbers start at one again after a restart, and the
page then starts over with the events of the new process.

Events can contain your application's data: payloads, connection identifiers and stream names.
They are kept in memory only, and are lost at a restart. Request headers, URLs and secrets are not
recorded.

## Sending a test event

Test events take the same way as your application's broadcasts: through the broker, which keeps
them in the stream's history if it has one, and to every node.

- **Stream** sends JSON data to the Action Cable, SSE and Durable Streams subscribers of a stream.
  Durable Streams clients need a broker with history, as for any broadcast.
- **Pusher** sends an event to a channel the way the [Pusher REST API](pusher.md) does. It needs
  Pusher to be configured. The channel `#server-to-user-<user_id>` reaches a signed-in user.

Events for a user are never kept in history. The names reserved for them are refused with `400`:
`_cabby_pusher_user:...` in both modes, and `#server-to-user-...` as a stream.

## HTTP API

The page uses these endpoints, under the base path. The ones under `/api` need the cookie or the
bearer secret and answer `401` without it. Errors are JSON: `{"error": "..."}`. The API can change
in any release.

| Request | Answer |
|---|---|
| `POST /login` | Takes `{"secret": "..."}` or a form with `secret`, at most 4 KiB. Sets the cookie. |
| `POST /logout` | Ends the session, so that its cookie is not accepted again, and clears the cookie. |
| `GET /api/snapshot` | Version, node ID, uptime, client and stream counts, every counter and gauge, and which protocols and adapters are enabled. `run_id` changes with every restart. |
| `GET /api/streams?prefix=&limit=` | Active streams sorted by name, each with `stream`, `kind` (`pusher` or `stream`) and `subscribers`, and the `total`. The limit is 100 by default and at most 200. |
| `GET /api/streams/presence?stream=` | `total` and up to 1000 `records`. `501` when the broker does not support presence, `504` when it does not answer within 5 seconds, and `503` when 8 queries are running. |
| `GET /api/events?after=&limit=` | The latest events or, with `after`, the first ones after that ID, oldest first. `after` is an `id`, or `<run_id>:<id>` to get every event when the server has restarted since. The limit is 100 by default and at most 1000. |
| `GET /api/stream` | Server-Sent Events: `debug` for each new event and `snapshot` every 2 seconds. Event IDs are `<run_id>:<id>`. `Last-Event-ID`, or `?after=`, first sends the events kept since that ID, or all of them when it is from another run. At most 16 feeds can be open; further ones get `503`. |
| `POST /api/publish` | Sends a test event, at most 64 KiB: `{"mode": "stream", "stream": "...", "data": ...}` or `{"mode": "pusher", "channel": "...", "event": "...", "data": ...}`. |

Every response has `Cache-Control: no-store`, `X-Content-Type-Options: nosniff`,
`Referrer-Policy: no-referrer` and a `Content-Security-Policy` that allows only the console's own
script and style files.
