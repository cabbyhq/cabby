# GraphQL subscriptions over WebSocket

Enable `--graphql` to accept the
[`graphql-transport-ws` protocol](https://github.com/enisdenjo/graphql-ws/blob/master/PROTOCOL.md)
at `/graphql` on Cabby's main listener. The endpoint is off by default. Route HTTP GraphQL
requests to your application. Cabby handles WebSocket connections and delivers results from an
RPC backend or a direct stream.

## Connect Apollo Client

Run Cabby with your usual RPC settings and the origins of your web application.

```sh
cabby --graphql --allowed_origins=https://app.example.com
```

Use this link for subscriptions in Apollo Client. Other clients can use `graphql-ws` directly.

```js
import { GraphQLWsLink } from '@apollo/client/link/subscriptions';
import { createClient } from 'graphql-ws';

export const subscriptions = new GraphQLWsLink(createClient({
  url: 'wss://realtime.example.com/graphql',
  connectionParams: () => ({ Authorization: `Bearer ${getAccessToken()}` }),
}));
```

Replace the URL and `getAccessToken()` with your application values. Use TLS and allow WebSocket
upgrades through your proxy. A client must offer `graphql-transport-ws`. The older
`graphql-ws` subprotocol uses a different message format.

Cabby checks the upgrade origin as it does for `/cable`. It authenticates on `connection_init`
before sending `connection_ack`. The optional payload accepts the following credentials.

- `Authorization` or `authorization` supplies the `authorization` header for RPC Connect.
- `token` supplies the JWT header (`x-jid` by default) when JWT is configured. Otherwise it
  supplies a bearer authorization header if no explicit authorization was given.

Only nonempty strings valid as header values are used. Headers already extracted from the
upgrade take precedence. Other payload fields cannot supply headers such as cookies or host.

## Execute through a channel

For each operation Cabby subscribes to an Action Cable channel with an identifier such as
`{"channel":"GraphqlChannel","id":"7"}`. Override the class with `--graphql_channel`.
After successful subscription Cabby sends a perform command with the query and any supplied
`variables`, `operationName` and `extensions`.

```json
{"action":"execute","query":"subscription Score { score }","operationName":"Score","variables":{}}
```

The backend owns the schema, authorization and query execution. A graphql-ruby channel can
call `stream_from` and transmit `{ result: result.to_h, more: result.subscription? }`.
Cabby accepts an immediate transmission and subsequent broadcasts on that operation's streams.
For example, a backend message of `{"result":{"data":{"score":42}},"more":true}` produces
the following client message.

```json
{"type":"next","id":"7","payload":{"data":{"score":42}}}
```

A raw GraphQL result with `data` or `errors` also becomes a `next` payload. Send `more: false`
to end the operation, including for a one-shot query or mutation. Cabby sends any final result
and then `complete`. A rejected or failed command ends that operation with `error`. A client
can send `{"type":"complete","id":"7"}` to unsubscribe and reuse the ID. A disconnect releases
all streams and follows the configured RPC Disconnect policy.

## Subscribe directly

A gateway that already produces GraphQL results can publish them to a Cabby stream. Provide
one of these fields in the subscription's `extensions` object.

| Field | Required setting | Value |
| --- | --- | --- |
| `signedStream` | `--streams_secret` or its fallback `--secret` | A signed stream name, as for `$pubsub` |
| `stream` | `--public_streams` | A public stream name |

Cabby checks the name locally and skips channel RPC for that operation. With `--norpc` every
operation needs a stream and the connection still needs authentication, for example a JWT.
`--no_pubsub_channel` disables direct subscriptions. Names starting with `$` are reserved.
Cabby forwards the published JSON as the entire `next` payload, including any `result` or
`more` fields. Publish a GraphQL execution result matching the query. The client ends the
operation with `complete`.

For a local experiment, start Cabby on loopback with anonymous connections and public streams.

```sh
cabby --host=127.0.0.1 --graphql --norpc --noauth --public_streams --broadcast_adapter=http
```

In a client with `graphql-ws` installed, subscribe before publishing.

```js
import { createClient } from 'graphql-ws';

const client = createClient({ url: 'ws://127.0.0.1:8080/graphql' });
const stop = client.subscribe(
  { query: 'subscription { score }', extensions: { stream: 'scores' } },
  { next: console.log, error: console.error, complete: () => {} },
);
// Call stop() when finished.
```

```sh
curl -X POST http://127.0.0.1:8090/_broadcast -H 'Content-Type: application/json' \
  -d '{"stream":"scores","data":"{\"data\":{\"score\":42}}"}'
```

For production, authenticate clients, sign stream names on your backend, and keep signing
keys and broadcast credentials on the server.

## Limits and close codes

The [GraphQL settings](configuration.md#graphql-subscriptions) control the initialization
deadline, server pings and concurrent operation limit. Cabby answers client pings even before
initialization. IDs must be nonempty strings of at most 256 UTF-8 bytes. Exceeding the operation
limit sends an error for the new ID and leaves existing subscriptions active. The WebSocket
message size, JSON nesting, write queue and per-connection command limits also apply.

| Code | Reason |
| --- | --- |
| 4400 | Invalid JSON or message shape, or unknown type |
| 4401 | Operation sent before acknowledgement |
| 4403 | Authentication failed |
| 4406 | Required subprotocol missing |
| 4408 | Initialization deadline reached |
| 4409 | Operation ID already in use |
| 4429 | Repeated initialization |

On shutdown Cabby closes the socket with code 1001. Clients can reconnect and resubscribe.
