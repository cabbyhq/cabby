#!/usr/bin/env bash
# Starts the external services translated tests require (pinned images from
# compat/upstream.lock) on loopback ports and prints the env to export:
#   eval "$(compat/scripts/services.sh start)"   /   compat/scripts/services.sh stop
# `start sentinel` also starts the Redis Sentinel set, which only the fault scenarios use.
# Tests never skip when a service is missing; they fail with a clear message.
# PostgreSQL is for Cabby's own Postgres adapters (D-070, D-071); upstream has none.
# The Redis Cluster (three masters in one container, on host ports equal to the
# container's, as cluster nodes announce their own ports) is for the Redis broker's
# cluster cases (D-144). Redis 6.2 with `lua-replicate-commands no` is for scripts that
# must replicate their commands (D-069, D-188).
# The Redis Sentinel set (a master, a replica and one Sentinel in one container, on host
# ports equal to the container's, all announcing 127.0.0.1) is for the fault scenarios
# (compat/scripts/faults.sh, which starts it with `start sentinel`): CABBY_TEST_REDIS_SENTINEL_URL is
# redis+sentinel://127.0.0.1:<sentinel port>/<master set>, which Cabby takes as
# --redis_url=redis://<master set> --redis_sentinels=127.0.0.1:<sentinel port>.
set -euo pipefail
redis=redis@sha256:7f7d30b7fdd09467bac58198a1f166dd69789d348d4fe859cccb20e0cf287fbe
redis62=redis@sha256:25e5c748e65892d29c2682a0f42d3b12765f9406cbe8eabe7acdc569f4708542
nats=nats@sha256:558394a23dd3c36f2d3a64b51865fd09908010e80a542cea5e75c2af543ed62a
postgres=postgres:18.6-alpine@sha256:9ba53c7d41ea093baf5c1ba635ba5434c4f979880527d49bb7d9237d3193085b
case "${1:-start}" in
  start)
    # Idempotent: reuse running containers so concurrent callers share them.
    running() { [ "$(docker inspect -f '{{.State.Running}}' "$1" 2>/dev/null)" = true ]; }
    # Runs the check `$3` every 0.1 s, at most `$2` times; a service that is
    # still not ready stops the script with its name (`$1`).
    ready() {
      for _ in $(seq 1 "$2"); do "$3" && return; sleep 0.1; done
      echo "services.sh: $1 is not ready after $(($2 / 10)) s" >&2
      exit 1
    }
    cluster_ok() { docker exec cabby-svc-redis-cluster redis-cli -p "${cports%% *}" cluster info 2>/dev/null | grep -q 'cluster_state:ok'; }
    redis_ok() { docker exec cabby-svc-redis redis-cli ping 2>/dev/null | grep -q PONG; }
    redis62_ok() { docker exec cabby-svc-redis62 redis-cli ping 2>/dev/null | grep -q PONG; }
    nats_ok() { curl -sf "http://127.0.0.1:$mp/healthz" >/dev/null; }
    # Over TCP: the image's init phase runs a socket-only server first.
    postgres_ok() { docker exec cabby-svc-postgres pg_isready -q -h 127.0.0.1 -U cabby 2>/dev/null; }
    # The Sentinel knows the master and its replica.
    sentinel_ok() { docker exec cabby-svc-redis-sentinel redis-cli -p "${sports##* }" sentinel master mymaster 2>/dev/null |
      grep -A1 -x num-slaves | tail -1 | grep -qx 1; }
    # `$1` free loopback ports, space-separated (for containers that announce their own ports).
    free_ports() { python3 -c 'import socket, sys
socks = [socket.socket() for _ in range(int(sys.argv[1]))]
for s in socks: s.bind(("127.0.0.1", 0))
print(" ".join(str(s.getsockname()[1]) for s in socks))' "$1"; }
    # Maps each of the ports `$@` to the same host port.
    same_ports() { for p in "$@"; do printf -- '-p 127.0.0.1:%s:%s ' "$p" "$p"; done; }
    running cabby-svc-redis || { docker rm -f cabby-svc-redis >/dev/null 2>&1 || true
      docker run -d --rm --name cabby-svc-redis -p 127.0.0.1:0:6379 "$redis" >/dev/null; }
    running cabby-svc-redis62 || { docker rm -f cabby-svc-redis62 >/dev/null 2>&1 || true
      docker run -d --rm --name cabby-svc-redis62 --cpus 1 --memory 256m -p 127.0.0.1:0:6379 "$redis62" \
        redis-server --lua-replicate-commands no >/dev/null; }
    running cabby-svc-nats || { docker rm -f cabby-svc-nats >/dev/null 2>&1 || true
      docker run -d --rm --name cabby-svc-nats -p 127.0.0.1:0:4222 -p 127.0.0.1:0:8222 "$nats" -js -m 8222 >/dev/null; }
    running cabby-svc-postgres || { docker rm -f cabby-svc-postgres >/dev/null 2>&1 || true
      docker run -d --rm --name cabby-svc-postgres -p 127.0.0.1:0:5432 -e POSTGRES_USER=cabby \
        -e POSTGRES_PASSWORD=cabby -e POSTGRES_DB=cabby "$postgres" -c max_connections=1000 >/dev/null; }
    rp=$(docker port cabby-svc-redis 6379/tcp | head -1 | cut -d: -f2)
    r62p=$(docker port cabby-svc-redis62 6379/tcp | head -1 | cut -d: -f2)
    np=$(docker port cabby-svc-nats 4222/tcp | head -1 | cut -d: -f2)
    mp=$(docker port cabby-svc-nats 8222/tcp | head -1 | cut -d: -f2)
    running cabby-svc-redis-cluster || { docker rm -f cabby-svc-redis-cluster >/dev/null 2>&1 || true
      cports=$(free_ports 3)
      # shellcheck disable=SC2046,SC2086
      docker run -d --rm --name cabby-svc-redis-cluster $(same_ports $cports) --entrypoint sh "$redis" -c '
        bus=17000
        for p in '"$cports"'; do
          bus=$((bus + 1))
          redis-server --port "$p" --cluster-port "$bus" --cluster-enabled yes --cluster-config-file "nodes-$p.conf" \
            --cluster-announce-ip 127.0.0.1 --protected-mode no --save "" --appendonly no --daemonize yes
        done
        nodes=""; for p in '"$cports"'; do nodes="$nodes 127.0.0.1:$p"; done
        for p in '"$cports"'; do
          for _ in $(seq 1 100); do redis-cli -p "$p" ping 2>/dev/null | grep -q PONG && break; sleep 0.1; done
        done
        for _ in 1 2 3; do redis-cli --cluster create $nodes --cluster-yes >/dev/null 2>&1 && break; sleep 1; done
        exec tail -f /dev/null' >/dev/null; }
    cports=$(docker port cabby-svc-redis-cluster | sed 's/.*://' | sort -u | tr '\n' ' ')
    # Master, replica and Sentinel ports, in that order, kept in a label.
    sentinel=""
    if [ "${2:-}" = sentinel ]; then
      running cabby-svc-redis-sentinel || { docker rm -f cabby-svc-redis-sentinel >/dev/null 2>&1 || true
        sports=$(free_ports 3)
        # shellcheck disable=SC2046,SC2086
        docker run -d --rm --name cabby-svc-redis-sentinel --cpus 1 --memory 256m --label "cabby.ports=$sports" \
          $(same_ports $sports) --entrypoint sh "$redis" -c '
          set -- '"$sports"'
          for node in "$1" "$2 --replicaof 127.0.0.1 $1"; do
            redis-server --port $node --protected-mode no --save "" --appendonly no --replica-announce-ip 127.0.0.1 --daemonize yes
          done
          printf "port %s\nprotected-mode no\nsentinel announce-ip 127.0.0.1\nsentinel monitor mymaster 127.0.0.1 %s 1\nsentinel down-after-milliseconds mymaster 5000\nsentinel failover-timeout mymaster 10000\n" "$3" "$1" >/data/sentinel.conf
          exec redis-server /data/sentinel.conf --sentinel' >/dev/null; }
      sports=$(docker inspect -f '{{index .Config.Labels "cabby.ports"}}' cabby-svc-redis-sentinel)
      sentinel=" CABBY_TEST_REDIS_SENTINEL_URL=redis+sentinel://127.0.0.1:${sports##* }/mymaster"
    fi
    ready "the Redis Cluster" 100 cluster_ok
    cluster_url=$(for p in $cports; do printf 'redis://127.0.0.1:%s,' "$p"; done); cluster_url=${cluster_url%,}
    pp=$(docker port cabby-svc-postgres 5432/tcp | head -1 | cut -d: -f2)
    ready Redis 100 redis_ok
    ready "Redis 6.2" 100 redis62_ok
    ready NATS 100 nats_ok
    ready PostgreSQL 300 postgres_ok
    [ -z "$sentinel" ] || ready "the Redis Sentinel set" 300 sentinel_ok
    echo "export CABBY_TEST_REDIS_URL=redis://127.0.0.1:$rp/ CABBY_TEST_REDIS62_URL=redis://127.0.0.1:$r62p/ CABBY_TEST_NATS_URL=nats://127.0.0.1:$np CABBY_TEST_NATS_MONITOR_URL=http://127.0.0.1:$mp CABBY_TEST_POSTGRES_URL=postgres://cabby:cabby@127.0.0.1:$pp/cabby CABBY_TEST_REDIS_CLUSTER_URL=$cluster_url$sentinel"
    ;;
  restart) "$0" stop; exec "$0" start "${2:-}" ;;
  stop) docker rm -f cabby-svc-redis cabby-svc-redis62 cabby-svc-nats cabby-svc-postgres cabby-svc-redis-cluster \
    cabby-svc-redis-sentinel >/dev/null 2>&1 || true ;;
  *) echo "usage: $0 start [sentinel]|stop|restart [sentinel]" >&2; exit 2 ;;
esac
