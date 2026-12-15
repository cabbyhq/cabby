# Deploying Cabby on Render or Railway

For other deployments, see [Kamal](deploy-kamal.md) or the [Helm chart](../deploy/helm/cabby/README.md).

These examples use the public image `ghcr.io/cabbyhq/cabby:0.7.2` and a Rails app with
[`cabby-rails`](https://github.com/cabbyhq/cabby-rails) mounted at `/_cabby`. Keep the image's
entrypoint. Set **the same `CABBY_SECRET`** on the app and Cabby through the platform's secret
settings. Generate it once (for example, with `openssl rand -hex 32`). Both sides derive the
broadcast key from it.

Set these variables on Cabby, replacing the app URL and browser origin.

```dotenv
PORT=8080
CABBY_RPC_HOST=https://app.example.com/_cabby
CABBY_ALLOWED_ORIGINS=https://app.example.com
CABBY_BROADCAST_ADAPTER=http
CABBY_HTTP_BROADCAST_HOST=0.0.0.0
CABBY_HTTP_BROADCAST_PORT=8090
CABBY_SHUTDOWN_DELAY=5
CABBY_SHUTDOWN_DRAIN_WINDOW=10
CABBY_SHUTDOWN_TIMEOUT=25
```

The image listens on all interfaces and reads `PORT`. Keep `CABBY_PORT` and `ANYCABLE_PORT`
unset. With a secret, omitting `CABBY_HTTP_BROADCAST_PORT` puts broadcasts on the public
listener. Expose only 8080. The app sends broadcasts over the private network on 8090.

## Render

1. Create a [web service from the image](https://render.com/docs/web-services) in the app's
   workspace and region. Use a paid instance so it can receive
   [private traffic](https://render.com/docs/private-network).
2. Set the variables above and the health check path `/health`. The default
   [shutdown delay](https://render.com/docs/deploys#graceful-shutdown) of 30 seconds gives
   Cabby time to finish its 25-second shutdown.
3. Set `url` in the app's production `config/cabby.yml` to
   `wss://<public-host>.onrender.com/cable`. Copy the internal hostname from **Connect**
   and set `broadcast_url` to `http://<internal-host>:8090/_broadcast`. Use the hostname
   alone before adding the broadcast port.

## Railway

1. Deploy the image as a service named `cabby` in the app's project and environment.
   Set the variables above and `RAILWAY_DEPLOYMENT_DRAINING_SECONDS=30` so Railway
   [allows time after SIGTERM](https://docs.railway.com/deployments/reference).
2. Generate a [public domain](https://docs.railway.com/networking/public-networking)
   targeting 8080. Set the [health check path](https://docs.railway.com/deployments/healthchecks)
   to `/health`. Railway checks it during deployment only.
3. Set `url` in the app's production `config/cabby.yml` to `wss://<generated-domain>/cable`
   and `broadcast_url` to `http://cabby.railway.internal:8090/_broadcast` over the
   [private network](https://docs.railway.com/networking/private-networking).

## Check the deployment

Check that `https://<public-host>/health` returns 200 and the startup log shows
`8090/_broadcast (authorization required)`. Subscribe in a browser and send a broadcast from
the app. A health check alone doesn't test RPC or message delivery. For backend checks, run
[`cabby doctor`](doctor.md) with the same environment and network access.

For [Prometheus](monitoring/README.md), set `CABBY_METRICS_HTTP=/metrics` and
`CABBY_METRICS_PORT=9090` and scrape the private hostname on 9090. Before scaling out, or
to share broadcasts during overlapping deployments, configure a shared backend on every
instance. For example, set `CABBY_BROKER=redis`, `CABBY_PUBSUB=redis` and the same
[`CABBY_REDIS_URL`](redis-broker.md) through the platform's secret settings.
