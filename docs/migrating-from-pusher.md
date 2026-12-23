# Migrating from Pusher or Soketi

Keep your channel names, event handlers and application authorization endpoint. Point the
browser and the server SDK at Cabby together. Both sides must use the same app key, and only
the server and Cabby need the secret.

## Start Cabby

For local development, run this with [Cabby installed](../README.md#quick-start):

```sh
cabby --norpc --host=127.0.0.1 --port=8080 --broker=memory \
  --broadcast_adapter=http --http_broadcast_port=8090 \
  --pusher_app_id=123 --pusher_app_key=demo-key --pusher_secret=demo-secret
```

For production, set `CABBY_PUSHER_APP_ID`, `CABBY_PUSHER_APP_KEY`, `CABBY_PUSHER_SECRET` and
`CABBY_BROADCAST_KEY` in Cabby's environment (generate a random value for `CABBY_BROADCAST_KEY`
so the separate HTTP broadcast endpoint requires authorization). Give Cabby a writable database
directory.

```sh
cabby --norpc --host=127.0.0.1 --port=8080 --allowed_origins=https://app.example.com \
  --broadcast_adapter=http --http_broadcast_port=8090 \
  --broker=sqlite --sqlite_path=/var/lib/cabby/cabby.db
```

- On the same host, forward `wss://ws.example.com:443/app/` to `http://127.0.0.1:8080/app/`
  through a TLS reverse proxy. Preserve the path, query string and WebSocket
  upgrade. Set `--allowed_origins` to the site serving the page.
- The examples run your backend on that host too. Signed Pusher REST calls go to
  `http://127.0.0.1:8080/apps/<app_id>/`. Port 8090 is Cabby's separate HTTP broadcast
  endpoint. Keep it private.
- SQLite keeps durable stream history on one node. Pusher clients receive live events
  only, except for the last event of a [cache channel](pusher.md#cache-channels).
  For several nodes replace both SQLite flags with `--broker=redis --redis_url=redis://redis.internal:6379/0`
  on each node for [shared presence and pub/sub](redis-broker.md). Channel queries and webhooks
  then cover [all nodes](pusher.md#several-nodes).
- Public channels require no per-channel authorization and share stream names with Action Cable
  and signed streams when both are enabled. Add `--pusher_public_channel_prefix=public-` to
  isolate [Pusher public channels](configuration.md#pusher-public-channels), and use
  `public-orders` in place of `orders` on both sides.
- To receive [signed webhooks](pusher.md#webhooks), add
  `--pusher_webhook_url=https://app.example.com/hooks/pusher`. Private, loopback and link-local
  IP addresses are blocked by default; leave `--pusher_webhook_allow_private_ips` off in
  production and set it only for a local loopback receiver during development.

## Switch your stack in 5 minutes

Use your existing `PUSHER_APP_ID`, `PUSHER_APP_KEY` and `PUSHER_APP_SECRET` on the server.
For the local command the values are `123`, `demo-key` and `demo-secret`. For production,
replace the demo values and example domains below. For a local HTTP page use
`wsHost: '127.0.0.1'`, `wsPort: 8080` and `forceTLS: false` in either browser example.

Keep private and presence authorization in your app, including `/broadcasting/auth` for
Laravel. Use a server-to-server POST route for webhooks that accepts the original body
without a browser session or form token. Verify each batch before processing its events,
handle duplicates and return a 2xx response on success.

### Laravel

Use Laravel Echo, `pusher-js` and [`pusher/pusher-php-server`](https://github.com/pusher/pusher-http-php).
On Laravel 11+, run `php artisan install:broadcasting` if `config/broadcasting.php` does not
exist yet (Laravel 10 uses `BROADCAST_DRIVER` instead of `BROADCAST_CONNECTION`). Set the
following in `.env`.

```dotenv
BROADCAST_CONNECTION=pusher
PUSHER_APP_ID=123
PUSHER_APP_KEY=demo-key
PUSHER_APP_SECRET=demo-secret
PUSHER_HOST=127.0.0.1
PUSHER_PORT=8080
PUSHER_SCHEME=http
VITE_PUSHER_APP_KEY="${PUSHER_APP_KEY}"
VITE_PUSHER_HOST=ws.example.com
```

In `config/broadcasting.php`, set the `pusher` entry under `connections`.

```php
'pusher' => [
    'driver' => 'pusher',
    'app_id' => env('PUSHER_APP_ID'),
    'key' => env('PUSHER_APP_KEY'),
    'secret' => env('PUSHER_APP_SECRET'),
    'options' => [
        'host' => env('PUSHER_HOST'),
        'port' => (int) env('PUSHER_PORT'),
        'scheme' => env('PUSHER_SCHEME'),
        'useTLS' => env('PUSHER_SCHEME') === 'https',
    ],
],
```

Update Echo, refresh any cached Laravel configuration, restart queue workers and rebuild assets.

```js
import Echo from 'laravel-echo'
import Pusher from 'pusher-js'

window.Echo = new Echo({
  broadcaster: 'pusher', Pusher, key: import.meta.env.VITE_PUSHER_APP_KEY,
  cluster: 'local', wsHost: import.meta.env.VITE_PUSHER_HOST,
  wssPort: 443, forceTLS: true, enabledTransports: ['ws', 'wss'],
})
window.Echo.channel('orders').listen('.notice', console.log)
```

In Tinker, query the same connection that broadcasts your events.

```php
$pusher = Illuminate\Support\Facades\Broadcast::connection('pusher')->getPusher();
$pusher->getChannels();
$pusher->getChannelInfo('orders', ['info' => 'subscription_count']);
```

In the webhook controller, exempt the webhook path from CSRF middleware (for example via
`validateCsrfTokens(except: ['hooks/pusher'])` in `bootstrap/app.php`) and check the key and
signature against the raw request:

```php
$config = config('broadcasting.connections.pusher');
$key = (string) ($config['key'] ?? '');
$secret = (string) ($config['secret'] ?? '');
$body = $request->getContent();
$expected = hash_hmac('sha256', $body, $secret);
abort_unless($key !== '' && $secret !== ''
    && hash_equals($key, (string) $request->header('X-Pusher-Key'))
    && hash_equals($expected, (string) $request->header('X-Pusher-Signature')), 401);
$events = json_decode($body, true, 512, JSON_THROW_ON_ERROR)['events'];
// Process $events.
return response()->noContent();
```

### Node.js or Next.js

Use this [`pusher-js`](https://github.com/pusher/pusher-js) browser setup with any backend
below. Run it in the browser after the page loads. The explicit host selects Cabby.

```js
import Pusher from 'pusher-js'

const socket = new Pusher('demo-key', {
  cluster: 'local', wsHost: 'ws.example.com',
  wssPort: 443, forceTLS: true, enabledTransports: ['ws', 'wss'],
})
socket.subscribe('orders').bind('notice', console.log)
```

Create the [`pusher` client](https://github.com/pusher/pusher-http-node) in a server-only module.

```js
import Pusher from 'pusher'

export const pusher = new Pusher({
  appId: process.env.PUSHER_APP_ID, key: process.env.PUSHER_APP_KEY,
  secret: process.env.PUSHER_APP_SECRET, host: '127.0.0.1', port: 8080, useTLS: false,
})
```

With the page open, run these calls on the server. The browser should log `{ ok: true }`
and the response should include a positive subscription count.

```js
const result = await pusher.trigger('orders', 'notice', { ok: true }, { info: 'subscription_count' })
console.log(await result.json())
console.log(await (await pusher.get({ path: '/channels' })).json())
```

In a Next.js route handler, import the same `pusher` instance. In Node, pass the same
lowercase headers and unparsed body string to `webhook`.

```js
export async function POST(request) {
  const req = { headers: Object.fromEntries(request.headers), rawBody: await request.text() }
  const hook = pusher.webhook(req)
  if (!req.headers['x-pusher-signature'] || !hook.isValid()) {
    return new Response(null, { status: 401 })
  }
  const events = hook.getEvents()
  // Process events.
  return new Response(null, { status: 204 })
}
```

### Ruby or Rails

Configure the [`pusher` gem](https://github.com/pusher/pusher-http-ruby) in an initializer.
Run the queries in the console and the signature check in your controller.

```ruby
PUSHER = Pusher::Client.new(
  app_id: ENV.fetch("PUSHER_APP_ID"), key: ENV.fetch("PUSHER_APP_KEY"),
  secret: ENV.fetch("PUSHER_APP_SECRET"), host: "127.0.0.1", port: 8080, use_tls: false
)

# Console
PUSHER.channels
PUSHER.channel_info("orders", info: "subscription_count")
```

```ruby
# Controller
class PusherWebhooksController < ApplicationController
  skip_forgery_protection only: :create

  def create
    body = request.raw_post
    key = PUSHER.key.to_s
    secret = PUSHER.secret.to_s
    expected = OpenSSL::HMAC.hexdigest("SHA256", secret, body)
    valid = key.present? && secret.present? &&
      ActiveSupport::SecurityUtils.secure_compare(request.headers["X-Pusher-Key"].to_s, key) &&
      ActiveSupport::SecurityUtils.secure_compare(request.headers["X-Pusher-Signature"].to_s, expected)
    return head(:unauthorized) unless valid

    events = JSON.parse(body).fetch("events", [])
    # Process events.
    head :no_content
  rescue JSON::ParserError
    head :bad_request
  end
end
```

### Python or Django

Use the [`pusher` package](https://github.com/pusher/pusher-http-python) in your backend.
The Django view reads the original UTF-8 body.

```python
import os
import pusher
from django.http import HttpResponse
from django.views.decorators.csrf import csrf_exempt
from django.views.decorators.http import require_POST

client = pusher.Pusher(
    app_id=os.environ["PUSHER_APP_ID"], key=os.environ["PUSHER_APP_KEY"],
    secret=os.environ["PUSHER_APP_SECRET"], host="127.0.0.1", port=8080, ssl=False,
)

@csrf_exempt
@require_POST
def webhook(request):
    try:
        body = request.body.decode("utf-8")
    except UnicodeDecodeError:
        return HttpResponse(status=400)
    batch = client.validate_webhook(
        request.headers.get("X-Pusher-Key", ""),
        request.headers.get("X-Pusher-Signature", ""),
        body,
    )
    if batch is None:
        return HttpResponse(status=401)
    # Process batch["events"].
    return HttpResponse(status=204)
```

In the Django shell, import the same `client` and query the channel.

```python
client.channels_info()
client.channel_info("orders", attributes=["subscription_count"])
```

### Go

Use [`pusher-http-go/v5`](https://pkg.go.dev/github.com/pusher/pusher-http-go/v5) and
register `webhook` as the handler for `POST /hooks/pusher`.

```go
package realtime

import (
    "io"
    "net/http"
    "os"

    pusher "github.com/pusher/pusher-http-go/v5"
)

var client = pusher.Client{
    AppID: os.Getenv("PUSHER_APP_ID"), Key: os.Getenv("PUSHER_APP_KEY"),
    Secret: os.Getenv("PUSHER_APP_SECRET"), Host: "127.0.0.1:8080", Secure: false,
}

func channels() (*pusher.ChannelsList, error) {
    return client.Channels(pusher.ChannelsParams{})
}

func orders() (*pusher.Channel, error) {
    info := "subscription_count"
    return client.Channel("orders", pusher.ChannelParams{Info: &info})
}

func webhook(w http.ResponseWriter, r *http.Request) {
    if client.Key == "" || client.Secret == "" {
        w.WriteHeader(http.StatusInternalServerError)
        return
    }
    body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 256<<10))
    if err != nil {
        w.WriteHeader(http.StatusBadRequest)
        return
    }
    hook, err := client.Webhook(r.Header, body)
    if err != nil {
        w.WriteHeader(http.StatusUnauthorized)
        return
    }
    for range hook.Events {
        // Process each event.
    }
    w.WriteHeader(http.StatusNoContent)
}
```

## Switching from Soketi

For a [Soketi default app](https://github.com/soketi/soketi/blob/master/src/cli/cli.ts),
copy the values into Cabby's environment or pass the corresponding flags.

| Soketi | Cabby environment | Cabby flag |
|---|---|---|
| `SOKETI_DEFAULT_APP_ID` | `CABBY_PUSHER_APP_ID` | `--pusher_app_id` |
| `SOKETI_DEFAULT_APP_KEY` | `CABBY_PUSHER_APP_KEY` | `--pusher_app_key` |
| `SOKETI_DEFAULT_APP_SECRET` | `CABBY_PUSHER_SECRET` | `--pusher_secret` |
| `SOKETI_PORT` | `CABBY_PORT` | `--port` |
| One destination from `SOKETI_DEFAULT_APP_WEBHOOKS` | `CABBY_PUSHER_WEBHOOK_URL`, `CABBY_PUSHER_WEBHOOK_EVENTS` | `--pusher_webhook_url`, `--pusher_webhook_events` (comma-separated names) |
| `SOKETI_DEBUG=true` or `false` | `CABBY_LOG_LEVEL=debug` or `info` | `--log_level=debug` or `--log_level=info` |

Keeping the previous port and hostname lets you reuse the existing SDK addresses.
Two differences to note before switching:
- Cabby always allows `client-*` events on authorized `private-` and `presence-` channels (there
  is no toggle corresponding to `SOKETI_DEFAULT_APP_ENABLE_CLIENT_MESSAGES=false`).
- `--pusher_webhook_events` accepts only `channel_occupied`, `channel_vacated`, `member_added`,
  `member_removed`, `client_event` and `cache_miss`; other Soketi webhook event names such as
  `subscription_count` are refused at startup.

After the switch, reconnect clients and check one public and one authorized subscription.

## What is supported

All REST paths below are relative to `/apps/<app_id>`. See the [Pusher reference](pusher.md)
for response shapes, limits and retry behavior.

| Feature | Cabby behavior |
|---|---|
| Channels | Public, signed `private-` and `presence-`. For `private-encrypted-`, the SDKs handle encryption and decryption. Cabby relays the payload. |
| Cache channels | Off by default. Start Cabby with `--pusher_cache_channels` and a broker that keeps history. A new subscriber gets the last event, kept for `--history_ttl` seconds (default 300), or `pusher:cache_miss`. Each subscription that finds no event sends a `cache_miss` webhook when selected; they are not deduplicated. With `--broker=nats`, channel names cannot contain dots (`cache-orders.42`). See [Cache channels](pusher.md#cache-channels). |
| Client events | Subscribed sockets can send `client-*` to other subscribers on private and presence channels. |
| Publishing | `POST /events` and `POST /batch_events` accept `info` and return per-channel or positional attributes. |
| Queries | `GET /channels` lists occupied channels. `GET /channels/<ch>` reports occupancy. Both accept `info`. `GET /channels/<ch>/users` lists distinct presence user IDs. |
| Counts | With `--broker=redis`, occupancy, `subscription_count` and `user_count` cover all nodes. With any other broker, occupancy and `subscription_count` are those of the answering node. For queries, use a `presence-` channel or `filter_by_prefix=presence-`. |
| Webhooks | `channel_occupied`, `channel_vacated`, `member_added` and `member_removed`. With `--broker=redis`, one of the nodes sends each event. With any other broker, each node reports its own subscriptions, so run one node. Include `client_event` or `cache_miss` explicitly in the event list to receive it. |
| Users | `pusher.signin()`, `pusher.user` events, `sendToUser` and `POST /users/<id>/events`. `POST /users/<id>/terminate_connections` closes the user's connections on every node. See [User authentication](pusher.md#user-authentication). |
| Unavailable | `info=cache` on channel queries (`400`) and watchlist events (`watchlist` in `user_data` is ignored) are unimplemented. |
