# Cabby on Kubernetes

Use Helm 3 and Kubernetes 1.30 or later with the native
[`preStop.sleep` hook](https://kubernetes.io/docs/concepts/containers/container-lifecycle-hooks/)
enabled. The chart runs `ghcr.io/cabbyhq/cabby` at the version in [Chart.yaml](Chart.yaml).
See [values.yaml](values.yaml) for defaults and [other deployments](../../../docs/deploy.md)
for Render, Railway and Kamal.

## Install one node

Create a Secret in the release namespace. The example reads the application's existing
`CABBY_SECRET` from a file containing the exact value without a trailing newline. Use a
nonempty random value shared with your app.

```sh
kubectl create secret generic cabby \
  --from-file=CABBY_SECRET=/path/to/cabby-secret \
  --from-literal=CABBY_RPC_HOST=http://rails:3000/_cabby \
  --from-literal=CABBY_ALLOWED_ORIGINS=https://app.example.com
helm upgrade --install prod deploy/helm/cabby --wait
kubectl port-forward service/cabby-prod 8080:8080
```

Run `curl -f http://localhost:8080/health` in another shell. The pod reads only the named
keys from `existingSecret` (default `cabby`). Restart the Deployment after rotating the Secret.
For the Rails example, substitute your RPC endpoint and the origin of the page that opens
the socket. See [configuration](../../../docs/configuration.md) for origin patterns.

## Traffic

For release `prod`, the chart creates two ClusterIP Services.

| Address | Caller |
|---|---|
| `cabby-prod:8080/cable` | WebSocket client through a proxy or Ingress |
| `http://cabby-prod-int:8090/_broadcast` | Application in the same namespace (Rails `broadcast_url`) |
| `http://cabby-prod-int:9090/metrics` | Prometheus, with `metrics.enabled=true` |

The optional Ingress routes only `/cable` and its subpaths to the first Service (add paths if
you serve SSE or Durable Streams through it). Set
`ingress.enabled=true`, `ingress.host`, `ingress.className` and `ingress.tlsSecretName`
([example](ci/ingress.yaml)). Use a controller that supports WebSocket upgrades, configure
its idle timeout for long connections and give clients `wss://<host>/cable`.

ClusterIP allows other pods in the cluster to reach the internal ports. With a network
plugin that enforces NetworkPolicy, enable `networkPolicy.enabled` to allow 8080 from
anywhere and restrict 8090 and 9090 to this namespace by default. Override
`networkPolicy.broadcastFrom` and `networkPolicy.metricsFrom` with the application and
scraper selectors. Other policies can also grant access.

For Prometheus Operator, install its CRDs first, enable both `metrics.enabled` and
`metrics.serviceMonitor.enabled`, and set `metrics.serviceMonitor.labels` to match your
Prometheus selector. The monitor scrapes the named `metrics` port on the internal Service
with job `cabby` and the default `anycable_go_` prefix used by the
[dashboard and alerts](../../../docs/monitoring/README.md).

## Storage and replicas

| `broker` | Required configuration |
|---|---|
| `memory` (default) | One replica. History and sessions end with the pod. |
| `sqlite` | One replica. Set `sqlite.existingClaim` to a dedicated PVC writable by UID and GID 65532 at `/var/lib/cabby`. |
| [`redis`](../../../docs/redis-broker.md) | Add `CABBY_REDIS_URL` to the Secret. |
| [`postgres`](../../../docs/postgres.md) | Add `CABBY_POSTGRES_URL` to the Secret. Use a direct connection or session pooling. |
| [`nats`](../../../docs/nats.md) | Add `CABBY_NATS_SERVERS` to the Secret. Enable JetStream on the servers. |

Memory and SQLite use `Recreate` and have downtime during upgrades. Use a volume that
supports SQLite file locking, preferably `ReadWriteOncePod`. The chart leaves the PVC in place.

For several replicas the chart sets pub/sub to the same shared backend as the broker.
The application still broadcasts over HTTP. With Redis, the startup warning about HTTP-only
broadcasts is expected. After adding the Redis URL, adapt [ci/redis.yaml](ci/redis.yaml)
to your namespace, labels and Prometheus installation. Run the upgrade from the repository root.

```sh
helm upgrade --install prod deploy/helm/cabby -f deploy/helm/cabby/ci/redis.yaml --wait
```

Shared backends use rolling updates with one extra pod and zero unavailable pods. Set
`replicaCount` or enable `autoscaling.enabled` with a CPU request and the resource metrics
API. The HPA owns the replica count when enabled. CPU alone may miss many idle connections.
Size memory and CPU for your traffic. Keep `podDisruptionBudget.minAvailable` below the
replica count (or HPA minimum) to allow voluntary evictions.

## Startup

The startup probe checks `/health` on port 8080 before readiness and liveness checks begin.
It allows about 90 seconds for startup, including initial Postgres schema preparation.
Under `startupProbe`, adjust `initialDelaySeconds`, `periodSeconds`, `timeoutSeconds` and
`failureThreshold`, or set `startupProbe.enabled=false` to disable the probe.

## Shutdown

The kubelet waits for `shutdown.delay` (at least one second) before sending SIGTERM, giving
routing changes time to propagate. This uses a native hook because the image has no shell.
The chart sets `terminationGracePeriodSeconds` to this wait plus `shutdown.timeout` plus five
seconds, 40 seconds by default.

After SIGTERM, `/health` returns 503 during the delay, and readiness fails after two probes.
The main listener then closes and Cabby spreads disconnects over the drain window. The
liveness threshold allows the full shutdown timeout. The chart reserves at least five
seconds and 20% of the timeout for cleanup after the delay and window. See
[Shutdown](../../../docs/configuration.md#shutdown) for the timeline.

Run `deploy/helm/cabby/ci/check.sh` from the repository root with Helm 3 and kubeconform to
lint and validate the example deployments.
