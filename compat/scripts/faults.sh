#!/usr/bin/env bash
# Fault scenarios (docs/stress-testing.md, "Fault scenarios"): `cabby-bench soak --fault-schedule`
# against a cabby built from the tree, one bounded container per scenario. Each scenario runs the
# soak for DURATION with one fault a third of the way in; the bench judges it after the fault
# clears and says so in its exit code and its `fault_result` / `fault_summary` lines. A scenario
# passes only with exit 0 and `fault_result=pass`.
#
#   sentinel-failover  Redis broker and pub/sub through the Sentinel set; SENTINEL FAILOVER
#   redis-freeze       Redis broker and pub/sub through the bench's fault proxy, frozen 30 s
#   rpc-restart        the fake RPC application down for 20 s (connections refused and dropped)
#   rpc-5xx            20% of RPC calls answered with a 500 for 60 s
#   postgres-sever     Postgres broker and pub/sub through the proxy; every connection closed,
#                      new ones closed at once for 10 s
#   stop-reading       5% of the clients (extra ones) stop reading a fed stream for 60 s
#
# Usage: [DURATION=10m] [CLIENTS=500] [RATE=50] [SETTLE=30s] [HISTORY_SHARE=0.25]
#        [CPUS=4] [MEMORY_MB=4096] [PIDS=4096] [RSS_CONTROL=1] [I_KNOW=0] [SOAK_ARGS="..."] \
#        compat/scripts/faults.sh [scenario...]
# The container limits follow `cargo xtask stress` (tools/xtask/src/stress/limits.rs): a limit may
# be lowered, never removed, and raised above its maximum only with I_KNOW=1; the host kills a
# container that outlives DURATION + 5 minutes (at most 30 minutes without I_KNOW=1). Before the
# first scenario of each load shape (no backend, no backend with small TCP buffers, redis,
# postgres, sentinel), the soak runs without a fault, with the same binary, flags and seed, in
# this invocation (never reused from an earlier one), and each scenario's RSS after the fault is
# judged against it (`--rss-control`); a scenario whose control run failed is skipped and fails.
# RSS_CONTROL=0 leaves the control runs out, for quick runs: RSS is then judged against RSS when
# the fault started. Every run, control runs included, has MALLOC_ARENA_MAX=4 in its container,
# which the server inherits (docs/configuration.md, "Memory after backend outages").
# Results go to OUT (default target/faults/<UTC time>), which one invocation at a time may use:
# <scenario>.txt (the bench's summary), <scenario>.stderr, <scenario>.csv, <scenario>.guard.json,
# each written afresh. A signal (INT, TERM, HUP) stops the running scenario and the invocation
# with exit 130. Needs Docker (running; this script does
# not start it); the binaries come from `cargo xtask stress build`, the services from
# compat/scripts/services.sh (left running: `compat/scripts/services.sh stop`).
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
ALL=(sentinel-failover redis-freeze rpc-restart rpc-5xx postgres-sever stop-reading)
SCENARIOS=("$@")
((${#SCENARIOS[@]})) || SCENARIOS=("${ALL[@]}")
OUT="${OUT:-${ROOT}/target/faults/$(date -u +%Y%m%dT%H%M%SZ)}"
DURATION="${DURATION:-10m}"
CLIENTS="${CLIENTS:-500}"
RATE="${RATE:-50}"
SETTLE="${SETTLE:-30s}"
HISTORY_SHARE="${HISTORY_SHARE:-0.25}"
CPUS="${CPUS:-4}"
MEMORY_MB="${MEMORY_MB:-4096}"
PIDS="${PIDS:-4096}"
RSS_CONTROL="${RSS_CONTROL:-1}"
I_KNOW="${I_KNOW:-0}"
EXTRA=(); read -r -a EXTRA <<<"${SOAK_ARGS:-}" || true

fail() { echo "faults.sh: $*" >&2; exit 2; }
# Seconds of a duration written as <n> or with h, m and s parts (90s, 2m30s, 1h).
secs() {
  local rest="$1" total=0
  [[ "${rest}" =~ ^[0-9]+$ ]] && { echo "$((10#${rest}))"; return; }
  while [[ "${rest}" =~ ^([0-9]+)([hms])(.*)$ ]]; do
    case "${BASH_REMATCH[2]}" in
      h) total=$((total + 10#${BASH_REMATCH[1]} * 3600)) ;;
      m) total=$((total + 10#${BASH_REMATCH[1]} * 60)) ;;
      s) total=$((total + 10#${BASH_REMATCH[1]})) ;;
    esac
    rest="${BASH_REMATCH[3]}"
  done
  [[ -z "${rest}" && "$1" != "" ]] || fail "$1 is not a duration (90s, 2m30s, 1h)"
  echo "${total}"
}
# `$2` must be a whole number from 1 to `$3`; above `$3` only with I_KNOW=1.
bounded() {
  [[ "$2" =~ ^[0-9]+$ ]] && ((10#$2 > 0)) || fail "$1=$2: must be a whole number > 0"
  ((10#$2 <= $3)) || [[ "${I_KNOW}" == 1 ]] || fail "$1=$2 is above the maximum $3; set I_KNOW=1 to raise it"
}
# The load shape a scenario shares with its control run.
shape() {
  case "$1" in
    sentinel-failover) echo sentinel ;;
    redis-freeze) echo redis ;;
    postgres-sever) echo postgres ;;
    stop-reading) echo small ;;
    *) echo plain ;;
  esac
}
# The fault schedule of a scenario: its fault a third of the way in (AT).
schedule() {
  case "$1" in
    sentinel-failover) echo "redis-failover@${AT}s" ;;
    redis-freeze) echo "redis-freeze@${AT}s+30s" ;;
    rpc-restart) echo "rpc-down@${AT}s+20s" ;;
    rpc-5xx) echo "rpc-5xx=20%@${AT}s+60s" ;;
    postgres-sever) echo "postgres-sever@${AT}s+10s" ;;
    stop-reading) echo "stop-reading=5%@${AT}s+60s" ;;
  esac
}
D=$(secs "${DURATION}")
secs "${SETTLE}" >/dev/null
AT=$((D / 3))
# Clients of the soak plus at most 5% that stop reading: at most 2,000 connections on a laptop.
bounded CLIENTS "${CLIENTS}" 1900
bounded RATE "${RATE}" 500
CLIENTS=$((10#${CLIENTS}))
RATE=$((10#${RATE}))
[[ "${RSS_CONTROL}" =~ ^[01]$ ]] || fail "RSS_CONTROL=${RSS_CONTROL}: must be 0 or 1"
for a in ${EXTRA[@]+"${EXTRA[@]}"}; do
  case "${a%%=*}" in
    -c | --c | -r | --r | -S | --S | -duration | --duration)
      fail "SOAK_ARGS may not set ${a%%=*}: CLIENTS, RATE and DURATION set the size, and they are checked" ;;
    -fault-schedule | --fault-schedule | -rss-control | --rss-control | -samples-out | --samples-out)
      fail "SOAK_ARGS may not set ${a%%=*}: this script sets it for each scenario" ;;
  esac
done
HISTORY=0
for s in "${SCENARIOS[@]}"; do
  [[ " ${ALL[*]} " == *" ${s} "* ]] || fail "unknown scenario ${s} (${ALL[*]})"
  case "$(shape "${s}")" in plain | small) ;; *) HISTORY=1 ;; esac
done
# A history subscription asks for at most 150 s of its stream (a 30 s lifetime, then 120 s of
# attempts); over the soak's 100 streams that must fit the server's default history limit of
# 100 broadcasts per stream, or recovered history is cut short. Only the scenarios with a broker
# recover history.
if ((HISTORY)) && [[ ! "${HISTORY_SHARE}" =~ ^0*\.?0*$ ]] && ((RATE * 150 > 100 * 100)); then
  fail "RATE=${RATE} with HISTORY_SHARE=${HISTORY_SHARE}: a stream gets more than its history limit (100) within a history subscription's 150 s; use RATE <= 66 or HISTORY_SHARE=0"
fi
LIMIT_FLAGS=(--cpus "${CPUS}" --memory-mb "${MEMORY_MB}" --pids-limit "${PIDS}" --timeout "$((D + 300))" --interval-ms 500)
[[ "${I_KNOW}" != 1 ]] || LIMIT_FLAGS+=(--i-know)
# Sets LIMIT_DOCKER, LIMIT_GUARD and LIMIT_TIMEOUT, or stops on a limit the rules refuse.
LIMITS=$(cd "${ROOT}" && cargo xtask stress limits "${LIMIT_FLAGS[@]}") || fail "limits refused (I_KNOW=1 passes --i-know)"
eval "${LIMITS}"
# shellcheck disable=SC2154 # set by the eval above
read -r -a DOCKER_LIMITS <<<"${LIMIT_DOCKER}"
read -r -a GUARD_LIMITS <<<"${LIMIT_GUARD}"

mkdir -p "${OUT}"
NAME="" PID="" LOCKED=0
# The running scenario's docker client and its container, then the lock on OUT. A later signal
# does not cut it short. The container goes before the wait (its guard may not handle the
# client's signal yet), and again after it, in case the client created it meanwhile.
cleanup() {
  trap '' INT TERM HUP
  if [[ -n "${PID}" ]]; then
    kill "${PID}" 2>/dev/null || true
    [[ -z "${NAME}" ]] || docker rm -f "${NAME}" >/dev/null 2>&1 || true
    wait "${PID}" 2>/dev/null || true
  fi
  [[ -z "${NAME}" ]] || docker rm -f "${NAME}" >/dev/null 2>&1 || true
  ((!LOCKED)) || rmdir "${OUT}/.lock" 2>/dev/null || true
}
trap cleanup EXIT
# Interrupted: the running scenario goes (cleanup), no verdict is printed for it, and no later
# scenario runs.
trap 'echo "faults: interrupted" >&2; exit 130' INT TERM HUP
mkdir "${OUT}/.lock" 2>/dev/null || fail "OUT=${OUT} is in use by another faults.sh (or remove ${OUT}/.lock)"
LOCKED=1

cargo xtask stress build >&2
BIN="${ROOT}/target/stress-build/base/release"
IMAGE="cabby-stress:$(shasum -a 256 "${ROOT}/compat/docker/Dockerfile.stress" | cut -c1-12)"
SERVICES=(start)
[[ " ${SCENARIOS[*]} " != *" sentinel-failover "* ]] || SERVICES+=(sentinel)
SERVICES_ENV=$("${ROOT}/compat/scripts/services.sh" "${SERVICES[@]}") || fail "services.sh ${SERVICES[*]} failed"
eval "${SERVICES_ENV}"
ip() { docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$1"; }
# The Postgres scenario has a database of its own; Redis a database number of its own.
docker exec cabby-svc-postgres psql -q -U cabby -c 'CREATE DATABASE cabby_faults' >/dev/null 2>&1 || true
REDIS_URL="redis://$(ip cabby-svc-redis):6379/7"
POSTGRES_URL="postgres://cabby:cabby@$(ip cabby-svc-postgres):5432/cabby_faults"
SMALL_BUFFERS=(--sysctl "net.ipv4.tcp_wmem=4096 16384 65536" --sysctl "net.ipv4.tcp_rmem=4096 16384 65536")

# Sets NET (docker network flags) and LOAD (soak flags) of the shape `$1`.
load() {
  case "$1" in
    # The Sentinel set announces 127.0.0.1: the bench shares its network.
    sentinel) NET=(--network container:cabby-svc-redis-sentinel)
      LOAD=(--backend-url "${CABBY_TEST_REDIS_SENTINEL_URL}" --history-share "${HISTORY_SHARE}") ;;
    redis) NET=(--network bridge); LOAD=(--backend-url "${REDIS_URL}" --history-share "${HISTORY_SHARE}") ;;
    postgres) NET=(--network bridge); LOAD=(--backend-url "${POSTGRES_URL}" --history-share "${HISTORY_SHARE}") ;;
    plain) NET=(--network none); LOAD=(--history-share 0) ;;
    # Small TCP buffers: unread broadcasts fill the server's queue, as on a real network.
    small) NET=(--network none "${SMALL_BUFFERS[@]}"); LOAD=(--history-share 0) ;;
  esac
}

# run <name> <docker flags...> -- <soak flags...>: one soak in a bounded container, killed from
# the host after LIMIT_TIMEOUT seconds; sets PASSED to 1 when it exited 0 and, with a fault,
# printed `fault_result=pass`.
run() {
  local name="$1" docker_flags=() soak=()
  shift
  while [[ "$1" != "--" ]]; do docker_flags+=("$1"); shift; done
  shift
  soak=("$@")
  NAME="cabby-faults-${name}-$$"
  echo "faults: ${name} (${DURATION})" >&2
  rm -f "${OUT}/${name}.csv" "${OUT}/${name}.guard.json"
  local code=0
  docker run --rm --name "${NAME}" --init=false "${DOCKER_LIMITS[@]}" "${docker_flags[@]}" -e MALLOC_ARENA_MAX=4 \
    -v "${BIN}:/faults/bin:ro" -v "${OUT}:/out" "${IMAGE}" \
    /faults/bin/cabby-bench guard "${GUARD_LIMITS[@]}" --out "/out/${name}.guard.json" -- \
    /faults/bin/cabby-bench soak --sut /faults/bin/cabby --non-interactive --duration "${DURATION}" \
    --warmup "$((AT / 2))s" --sample-interval 10s --fault-settle "${SETTLE}" \
    -c "${CLIENTS}" -r "${RATE}" --samples-out "/out/${name}.csv" "${soak[@]}" ${EXTRA[@]+"${EXTRA[@]}"} \
    >"${OUT}/${name}.txt" 2>"${OUT}/${name}.stderr" &
  PID=$!
  local deadline=$((SECONDS + LIMIT_TIMEOUT))
  while kill -0 "${PID}" 2>/dev/null; do
    if ((SECONDS >= deadline)); then
      echo "faults: ${name} passed its wall-clock limit of ${LIMIT_TIMEOUT}s; killing it" >&2
      docker kill "${NAME}" >/dev/null 2>&1 || true
      break
    fi
    sleep 1
  done
  wait "${PID}" || code=$?
  PID="" NAME=""
  local verdict result=pass
  if [[ "${name}" == control-* ]]; then
    verdict="control run (no fault)"
  else
    verdict=$(grep -E '^fault_(result|summary)=' "${OUT}/${name}.txt" | tr '\n' ' ' || true)
    result=$(sed -n 's/^fault_result=//p' "${OUT}/${name}.txt" 2>/dev/null || true)
  fi
  # A soak interrupted from inside the container did not complete (fault_result=interrupted),
  # whatever it measured: the invocation stops as interrupted too.
  if ((code == 130)); then
    echo "${name}: INTERRUPTED ${verdict:-(no fault verdict: see ${OUT}/${name}.stderr)}"
    echo "faults: ${name} was interrupted" >&2
    exit 130
  fi
  local why=""
  if ((code != 0)); then
    why="exit ${code}"
  elif [[ "${result}" != pass ]]; then
    why="exit 0 without fault_result=pass"
  fi
  PASSED=0
  if [[ -z "${why}" ]]; then
    PASSED=1
    echo "${name}: PASS ${verdict}"
  else
    STATUS=1
    echo "${name}: FAIL (${why}) ${verdict:-(no fault verdict: see ${OUT}/${name}.stderr)}"
  fi
}

STATUS=0
# Load shapes whose control run passed, and failed, in this invocation.
CONTROLLED=" "
UNCONTROLLED=" "
for s in "${SCENARIOS[@]}"; do
  sh=$(shape "${s}")
  load "${sh}"
  CONTROL=(--rss-control "")
  if [[ "${RSS_CONTROL}" == 1 ]]; then
    if [[ "${CONTROLLED}${UNCONTROLLED}" != *" ${sh} "* ]]; then
      run "control-${sh}" "${NET[@]}" -- "${LOAD[@]}"
      if ((PASSED)); then CONTROLLED+="${sh} "; else UNCONTROLLED+="${sh} "; fi
    fi
    if [[ "${UNCONTROLLED}" == *" ${sh} "* ]]; then
      echo "${s}: skipped: its control run (control-${sh}) failed"
      STATUS=1
      continue
    fi
    CONTROL=(--rss-control "/out/control-${sh}.csv")
  fi
  run "${s}" "${NET[@]}" -- "${LOAD[@]}" "${CONTROL[@]}" --fault-schedule "$(schedule "${s}")"
done
echo "faults: results in ${OUT}" >&2
exit "${STATUS}"
