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
`{"channel":"GraphqlChannel","g":1,"id":"7"}`, where `g` is a per-connection operation counter
that keeps reused operation IDs distinct. Override the class with `--graphql_channel`.
After successful subscription Cabby sends a perform command with the query and any supplied
`variables`, `operationName` and `extensions`.

```json
{"action":"execute","query":"subscription Score { score }","operationName":"Score","variables":{}}
```

The backend owns the schema, authorization and query execution. With Rails, use an
RPC-compatible subscriptions adapter such as
[`graphql-anycable`](https://github.com/anycable/graphql-anycable#usage) 1.2 or later (which
stores subscription IDs in channel state).
The stock graphql-ruby Action Cable adapter re-executes subscriptions in the Ruby process
holding the socket. Cabby runs separately and delivers serialized results. The
`graphql-anycable` adapter stores subscription state in Redis and executes the query in the
Ruby process that triggers the event.

Configure the adapter on your schema and pass the channel in the execution context. Include
the authenticated user's identity as appropriate for your schema.

```ruby
class AppSchema < GraphQL::Schema
  use GraphQL::AnyCable
  subscription Types::SubscriptionType
end

class GraphqlChannel < ApplicationCable::Channel
  def execute(params)
    response = AppSchema.execute(
      params.fetch("query"),
      variables: params["variables"] || {},
      operation_name: params["operationName"],
      context: { channel: self, user_id: current_user.id }
    )
    active = response.subscription?
    payload = active ? { data: nil } : response.to_h
    transmit(result: payload, more: active)
  end

  def unsubscribed
    AppSchema.subscriptions.delete_channel_subscriptions(self)
  end
end
```

Custom backends can register streams during subscribe or execute and return transmissions
immediately. Cabby treats `{"result":{"data":null},"more":true}` as registration only.
For RPC transmissions and broadcasts it sends `next` when the result has non-null `data` or
an `errors` key. This keeps GraphQL errors visible even if `data` is null.

For example, a backend message of `{"result":{"data":{"score":42}},"more":true}` produces
the following client message.

```json
{"type":"next","id":"7","payload":{"data":{"score":42}}}
```

A raw GraphQL result with `data` or `errors` also becomes a `next` payload. Send `more: false`
to end the operation, including for a one-shot query or mutation. Cabby sends any final result
and finishes cleanup before sending `complete` or a terminal `error`. A client can send
`{"type":"complete","id":"7"}` to unsubscribe and reuse the ID. If the backend fails to unsubscribe, Cabby stops local delivery and retains that channel for
RPC Disconnect. The retained channel still counts toward `--graphql_max_subscriptions`, while
the client can still reuse the operation ID (which gets a new channel identifier). Other
active operations continue to receive broadcasts while a channel command runs.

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
initialization. After acknowledgement, a positive `--graphql_ping_interval` enables JSON
pings. Set `--pong_timeout` to the number of seconds to wait for a JSON `pong` after the first
unanswered ping. Zero disables the deadline. Cabby pauses the deadline during backend
commands and closes an unresponsive connection with code 1001 and reason `Pong timeout`.

IDs must be nonempty strings of at most 256 UTF-8 bytes. Exceeding the operation limit sends
an error for the new ID and leaves existing subscriptions active. Each subscribe uses one
command token, including rejected requests. Unsubscribe cleanup is exempt. The WebSocket
message size and JSON nesting limits apply. The broadcast inbox charges each queued frame
its encoded size plus 128 bytes against `--ws_max_pending_size`. Exceeding the budget closes
the connection with code 1013.

| Code | Reason |
| --- | --- |
| 4400 | Invalid JSON or message shape, or unknown type |
| 4401 | Operation sent before acknowledgement or remote disconnect with `reconnect: false` |
| 4403 | Authentication failed |
| 4406 | Required subprotocol missing |
| 4408 | Initialization deadline reached |
| 4409 | Operation ID already in use |
| 4429 | Repeated initialization |

On shutdown Cabby closes the socket with code 1001. Clients can reconnect and resubscribe.
