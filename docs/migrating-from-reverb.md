# Migrating from Laravel Reverb

Laravel Reverb speaks the Pusher protocol, so your Laravel events, `routes/channels.php`,
`/broadcasting/auth`, `pusher-js` and Laravel Echo keep working. You swap the WebSocket server
process and update `.env`.

## 1. Start Cabby

For local development, run Cabby with the credentials from your `.env`
([install guide](../README.md#quick-start)):

```sh
cabby --norpc --host=127.0.0.1 --port=8080 --broker=memory \
  --broadcast_adapter=http --http_broadcast_port=8090 \
  --pusher_app_id=123 --pusher_app_key=reverb-key --pusher_secret=reverb-secret
```

For production, pass `CABBY_PUSHER_APP_ID`, `CABBY_PUSHER_APP_KEY`, `CABBY_PUSHER_SECRET` and
a generated random `CABBY_BROADCAST_KEY` in Cabby's environment, then start Cabby behind a TLS
reverse proxy:

```sh
cabby --norpc --host=127.0.0.1 --port=8080 --allowed_origins=https://app.example.com \
  --broadcast_adapter=http --http_broadcast_port=8090 \
  --broker=sqlite --sqlite_path=/var/lib/cabby/cabby.db
```

- Forward `wss://ws.example.com:443/app/` to `http://127.0.0.1:8080/app/` through your TLS
  reverse proxy, preserving the path, query string and WebSocket upgrade headers.
- Laravel publishes events to `http://127.0.0.1:8080/apps/<app_id>/` (or to `--pusher_api_port`
  if you separate the HTTP API from the WebSocket port). Keep port `8090` (`/_broadcast`)
  private.
- On multiple Cabby nodes, replace the two SQLite flags with
  `--broker=redis --redis_url=redis://redis.internal:6379/0` for
  [shared presence and pub/sub](redis-broker.md); channel queries and webhooks then cover
  [all nodes](pusher.md#several-nodes).
- If your app also uses Action Cable or signed streams on the same Cabby instance, set
  `--pusher_public_channel_prefix=public-` so Pusher public channels cannot collide with internal
  stream names ([configuration](configuration.md#pusher-public-channels)).

## 2. Map your Reverb environment variables

| Reverb | Cabby |
|---|---|
| `REVERB_APP_ID` | `CABBY_PUSHER_APP_ID` |
| `REVERB_APP_KEY` | `CABBY_PUSHER_APP_KEY` |
| `REVERB_APP_SECRET` | `CABBY_PUSHER_SECRET` |
| `REVERB_SERVER_HOST` | `CABBY_HOST` |
| `REVERB_SERVER_PORT` | `CABBY_PORT` |
| `REVERB_SCALING_ENABLED=true` | `CABBY_BROKER=redis` + `CABBY_REDIS_URL` |
| `REVERB_MAX_REQUEST_SIZE` | Not needed (Pusher HTTP API accepts up to 1 MiB per request by default) |

## 3. Point Laravel at Cabby

You have two options in Laravel: keep the `reverb` connection in `config/broadcasting.php` (it
uses the same Pusher HTTP protocol and `pusher-js` client), or switch `BROADCAST_CONNECTION` to
`pusher`.

### Option A: keep `BROADCAST_CONNECTION=reverb`

Because Laravel's `reverb` broadcast driver and Echo's `reverb` broadcaster use the Pusher
protocol, you only need to point the host and port at Cabby in `.env`:

```dotenv
BROADCAST_CONNECTION=reverb
REVERB_APP_ID=123
REVERB_APP_KEY=reverb-key
REVERB_APP_SECRET=reverb-secret

# Backend -> Cabby HTTP API (same host or private network)
REVERB_HOST=127.0.0.1
REVERB_PORT=8080
REVERB_SCHEME=http

# Browser -> Cabby through your TLS reverse proxy
VITE_REVERB_APP_KEY="${REVERB_APP_KEY}"
VITE_REVERB_HOST=ws.example.com
VITE_REVERB_PORT=443
VITE_REVERB_SCHEME=https
```

Your existing `resources/js/echo.js` does not need to change:

```js
import Echo from 'laravel-echo'
import Pusher from 'pusher-js'

window.Pusher = Pusher

window.Echo = new Echo({
  broadcaster: 'reverb',
  key: import.meta.env.VITE_REVERB_APP_KEY,
  wsHost: import.meta.env.VITE_REVERB_HOST,
  wsPort: import.meta.env.VITE_REVERB_PORT ?? 80,
  wssPort: import.meta.env.VITE_REVERB_PORT ?? 443,
  forceTLS: (import.meta.env.VITE_REVERB_SCHEME ?? 'https') === 'https',
  enabledTransports: ['ws', 'wss'],
})
```

### Option B: switch to `BROADCAST_CONNECTION=pusher`

If you want to drop the `laravel/reverb` Composer package completely, switch to
`pusher/pusher-php-server` and follow the Laravel section of
[Migrating from Pusher or Soketi](migrating-from-pusher.md#laravel), then remove the package:

```sh
composer remove laravel/reverb
```

In either case, refresh cached configuration, restart queue workers, stop the `reverb:start`
supervisor process and rebuild your frontend assets:

```sh
php artisan config:clear
php artisan queue:restart
npm run build
```

## 4. Verify in Tinker

```php
$pusher = Illuminate\Support\Facades\Broadcast::connection()->getPusher();
$pusher->getChannels();
$pusher->getChannelInfo('orders', ['info' => 'subscription_count']);
```

## Differences from Reverb

- **Single app per Cabby process:** Reverb's `config/reverb.php` can list several apps in one
  process. Cabby serves one Pusher app per process.
- **Channel queries and webhooks:** Cabby supports `GET /apps/<app_id>/channels`,
  `GET /apps/<app_id>/channels/<channel>`, `GET /apps/<app_id>/channels/<channel>/users`,
  `info` on `POST /events` and `POST /batch_events`, and opt-in signed webhooks via
  `--pusher_webhook_url` ([Pusher reference](pusher.md)).
- **Message size:** Reverb defaults to a 10 KB request limit; Cabby accepts up to 1 MiB per HTTP
  broadcast request without extra configuration.
- **No Pulse integration:** Cabby exposes [Prometheus metrics](metrics.md) and a
  [Grafana dashboard](monitoring/README.md) instead of Laravel Pulse recorders.
- **Client events:** subscribed clients on `private-` and `presence-` channels can always send
  `client-*` events (Reverb's per-app `enable_client_messages` toggle is not needed).
- **Connection recovery:** Pusher clients receive live events only, except for the last
  event of an opt-in [cache channel](pusher.md#cache-channels). If you want automatic message
  replay after reconnects in Laravel, you can use `anycable/laravel-broadcaster` with
  `@anycable/echo` instead of the Pusher protocol.
