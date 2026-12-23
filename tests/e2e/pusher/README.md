# Pusher client tests

[pusher-js](https://github.com/pusher/pusher-js) 8, [Laravel Echo](https://github.com/laravel/echo)
2 and the official [`pusher` server SDK (pusher-http-node)](https://github.com/pusher/pusher-http-node)
run from Node against a release build of `cabby`. CI runs them in the "Pusher clients" job.

The test files run one at a time; each starts its own `cabby` on a free port on 127.0.0.1 (`--norpc`, memory broker,
Pusher app `e2e-app` / key `e2e-key` / secret `e2e-secret`) and an authorization endpoint that
signs private and presence channels as a Laravel application's `/broadcasting/auth` does: the
user is the request's bearer token. Events are triggered through Cabby's Pusher REST API, signed
as the Pusher server libraries (pusher-http-node) sign them. The tests use only localhost.

| File | What it checks |
|---|---|
| `public.test.js` | a public channel receives a REST event; an event with a `socket_id` skips that socket (`toOthers()`) |
| `private.test.js` | private channel authorization; a bad signature (`pusher:error` 4009, nothing delivered); a 403 from the endpoint gives `pusher:subscription_error`* |
| `cache.test.js` | without `--pusher_cache_channels`, a subscription to a cache channel (`cache-`, `private-cache-`, `private-encrypted-cache-`, `presence-cache-`), signed or not, gets `pusher:subscription_error` with status 400 and receives nothing; with it, a new subscriber of each kind gets `pusher:cache_miss` or the last event (decrypted, with the members) after the confirmation, a bad signature gets nothing, an expired event is a miss, and the `cache_miss` webhook is sent only when selected |
| `presence.test.js` | members, `member_added`, `member_removed` (unsubscribe, and disconnect after `--presence_ttl`); a duplicate subscribe with other `channel_data` is ignored and keeps the member data; a numeric `user_id` is the member with that id as text |
| `user-auth.test.js` | `signin()` and `pusher.user` events from `sendToUser` and the user events endpoint; `terminateUserConnections` and a bad signature disconnect the client for good; joining a presence channel as the signed-in user, or with explicit `channel_data`; signing in without a command token left, and over the subscription limit; signing in again after a restart; no other subscription (Pusher, Action Cable, SSE, Durable Streams) gets a user's events |
| `client-events.test.js` | `client-*` events reach the other subscribers of private and presence channels, and are not delivered on public channels or from a socket not subscribed |
| `rest.test.js` | REST requests signed as the Pusher server libraries sign them, every query parameter included, are accepted; an unsigned parameter, another `auth_key` or `auth_version` is 401, a path that is not an endpoint 404, an event with more than 100 channels 400 |
| `query-api.test.js` | SDK authorization for pusher-js and Echo, occupied channels, prefix filters, presence users, counts, invalid queries and delivery with `trigger` and `triggerBatch` attributes |
| `webhooks.test.js` | SDK verification of signed batches, occupancy, membership and expiry, opt-in client events, size limits, retries, redirects and loopback delivery |
| `reconnect.test.js` | after a restart of `cabby`, the client reconnects, resubscribes and receives events |
| `echo.test.js` | `Echo.channel`, `Echo.private` and `Echo.join` with `listen`, `whisper`, `listenForWhisper`, `here`, `joining` and `leaving`; `error` on a 403* |

\* The client reports a 403 from the authorization endpoint without subscribing, so these cases
check the clients' side of the contract only: Cabby sees no subscribe.

## Running locally

Node is pinned in `.nvmrc`; the dependencies in `package-lock.json`. From the repository root:

```sh
cargo build --release -p cabby-server --bin cabby
cd tests/e2e/pusher
mise x node@$(cat .nvmrc) -- npm ci --ignore-scripts
mise x node@$(cat .nvmrc) -- npm test
```

(or `nvm use` instead of `mise x node@...`). `CABBY_BIN=/path/to/cabby` tests another binary;
the default is `target/release/cabby`. `npm test -- --test-name-pattern=presence` runs only the
tests whose names match.
