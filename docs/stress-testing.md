# Stress testing

Stress and worst-case scenarios run only inside a Linux container with hard limits, never directly
on the host. A runaway test can exhaust the host's threads or memory; the container's limits keep
that inside the container, so the worst outcome is a killed container.

`cargo xtask stress` is the one command for these runs. It needs Docker, and fails when Docker is
not available rather than run anything on the host.

## Run and compare

```sh
cargo xtask stress timers                     # one scenario at its defaults
cargo xtask stress timers --stalled 100       # smaller
cargo xtask stress timers --help              # sizes, their defaults and maximums, the limits
cargo xtask stress compare target/stress/A.json target/stress/B.json
```

Each run prints a summary and writes `target/stress/<timestamp>-<scenario>.json`; the load
generator's output, the guard's report and a CSV of every sample are in
`target/stress/<timestamp>-<scenario>/`. `compare` prints the two reports' figures side by side
with the change, and says when their parameters or limits differ.

Start small and step up: raise a size only after the previous run finished cleanly with its peak
threads and memory well under the limits.

`--source-patch <file>` builds the binaries from a copy of the source with a patch applied, inside
the builder container, and leaves the working tree as it is. `--label <name>` names the run in its
report. For example, to measure a change kept as a patch file against the committed code:

```sh
cargo xtask stress timers --stalled 800 --label before
cargo xtask stress timers --stalled 800 --source-patch change.diff --label after
cargo xtask stress compare target/stress/<before>.json target/stress/<after>.json
```

## Limits

Every scenario container gets these limits. The defaults are also the maximums: a flag may lower
them; raising one above its maximum needs `--i-know`, and the pids and memory limits are never
removed.

| Flag | Default and maximum | Why |
|---|---|---|
| `--pids-limit` | 4096 | processes and threads of everything in the container |
| `--memory-mb` | 4096 MiB, swap equal to it (no swap) | half of a laptop's Docker VM (about 8 GB) |
| `--cpus` | 8 | leaves CPUs to the host |
| `--nofile` | 65536 open files per process | enough for 20,000 connections on each side |
| `--timeout` | 600 s (at most 1800) | the container is killed after it |
| `--max-threads` | 2000, below `--pids-limit` | guard ceiling: server threads |
| `--max-rss-mb` | 2048, below `--memory-mb` | guard ceiling: server resident memory |
| `--interval-ms` | 100 | guard sampling interval |

The container has no network besides loopback. Run one scenario container at a time.

### The guard

The container's first process is `cabby-bench guard`. It refuses to start without a pids limit
and a memory limit on its cgroup, or with ceilings at or above them, so it cannot run a scenario
outside such a container. It then starts the load generator, which starts the server, and samples
the server every interval: threads (`/proc/<pid>/status`, also counted by thread name), resident
memory, open file descriptors and CPU time, plus the container's `pids.current` and
`memory.current`. It stops the run, with a message naming the reason, when:

- the server passes `--max-threads` or `--max-rss-mb`;
- the whole container passes 90% of its pids or memory limit (the load generator and the kernel's
  socket buffers count too);
- the run passes its timeout (a little before the host kills the container);
- it gets SIGTERM or SIGINT (`docker stop`).

The guard's exit ends every process in the container. If the container itself reaches its limits
first (a burst faster than one sampling interval), thread creation fails or the kernel's OOM
killer stops a process inside it; the report shows `OOM killed` and the container's exit code.

## Scenarios

| Scenario | Default | Maximum without `--i-know` | What it shows |
|---|---|---|---|
| `idle` | 2000 connections for 10 s | 20000 | memory per idle WebSocket connection (one subscription each) |
| `fanout` | 1000 clients, 5 of 100 streams each, 1000 broadcasts/s, 20 s | 5000 clients, 5000/s, 120 s | the benchmarks' `fanout-50k` workload: delivery latency, CPU |
| `reconnect` | 1000 RPC-backed clients, waves of 250 and 500, 10 s apart | 5000 clients | a reconnect flood: time to healthy again, threads during the storm |
| `timers` | 300 stalled SSE clients, 10 readers, 20 s | 800 stalled, 100 readers, 120 s | writes and ping timers of stalled sessions due at once (up to 0.5.6 they waited on the task pool) |
| `disconnect` | 300 stalled SSE clients and 50 readers; the server stops (SIGTERM) | 800 stalled, 500 readers | every session disconnected at once |
| `streams` | 20000 streams of 3 messages (memory broker), 500 presence clients, 200 readers of 5 of 200 hot streams, 1000 broadcasts/s, 100 history requests/s, 20 s | 200000 streams, 20 messages, 5000 presence, 2000 readers, 5000/s, 2000 history/s, 120 s | the memory broker with many streams: a pause once a second, history latency |
| `pusher` | 1000 Pusher clients, 5 of 100 channels each, 1000 channel broadcasts/s through the Pusher HTTP API, 20 s; `--mode single`, `multi` (5 channels per event) or `batch` (10 events per request) | 5000 clients, 5000/s, 120 s | Pusher fan-out: delivery latency, CPU |
| `churn` | 1000 clients with 5 of 50 streams, 200 of them churning at 500 operations/s (20/s reconnects), 1000 broadcasts/s, 20 s | 5000 clients, 5000 operations/s, 500 reconnects/s, 5000/s, 120 s | subscribe, unsubscribe and reconnect churn under broadcasts |

`idle`, `fanout` and `reconnect` run `cabby-bench stress_publications` and `reconnect_floods` (see
[`benchmarks.md`](benchmarks.md)). `timers` and `disconnect` are `cabby-bench timers` and
`cabby-bench disconnect`:

- **`timers`.** The stalled clients connect in one burst, so their ping timers come due in the same
  window, and never read. Forty broadcasts of 64 KiB fill each stalled connection (`--fill`,
  `--fill-kib`): about 2 MiB per SSE response (1 MiB in Cabby's queue, the rest in the HTTP stack)
  before the server's writes to it are refused. After 0.5.6 a refused write waits for nothing: the
  session keeps the event, its ping is queued behind it, and no thread waits; the queues hold the
  broadcasts' shared payloads, not copies. Each stalled session is closed once its client has taken
  nothing for 5 s, and counts in `timeout_server_msg_total` (`server_write_timeouts` in the
  summary). Up to 0.5.6 every write to a stalled session waited for that write timeout on the
  node's task pool (`crates/cabby-server/src/node/tasks.rs`), and its ping callback waited behind
  it: about two threads and 2 MiB of copies per stalled session, so the guard's thread ceiling
  stopped the run at 800 stalled clients. The readers time stamped broadcasts sent 20 times a
  second. The report shows the task pool's peak threads (`peak task pool threads`) and the
  readers' latency.
- **`disconnect`.** Stalled and reading clients over `--transport sse` (default) or `ws`, filled as
  for `timers`; then `--by server` (default) stops the server, or `--by client` closes every
  client's socket at the same moment. `disconnect_seconds` in the load generator's output is the
  time from SIGTERM to the server's exit, or from the close to the server's descriptors being
  back to their baseline; the latency is the time until each reader saw its connection end.

`streams`, `pusher` and `churn` are `cabby-bench streams`, `pusher_fanout` and `churn`. Their
broadcasts carry the dispatch time, and the clients that read them report the delivery latency
overall (with p99.9), by phase within the second (the ten 100 ms slots of a second:
`latency_phase_p99_ms`, `latency_phase_max_ms`; the report's `worst phase p99` and `median phase
p99`) and as the worst latency of each 100 ms window (`latency_window_max_*`). A pause that comes
back once a second lands in one or two phases, which then stand out. `window server CPU` is the
server's CPU time over the load only.

- **`streams`.** The server runs with `--broker=memory`. Every stream gets `--history` messages
  before the run (POSTs of 100 broadcasts); then presence clients join one stream each, readers
  subscribe to hot streams, and 20 history clients subscribe to 10 other streams each. During
  the run, stamped broadcasts go to random hot streams, and the history clients ask for a
  stream's history (`history` with `since`, one request at a time each), timed to its
  `confirm_history` (`history_*`; `history_messages` counts what came back).
  `server_rss_fill_kib_per_stream` is the memory the stored history took per stream. At 200000
  streams, Cabby up to 0.5.7 showed its once-a-second expiry pass over every stream as a pause in
  the readers' latency and in the history requests; from 0.5.8 the pass visits only the streams
  that are due.
- **`pusher`.** The server runs in Pusher mode; the clients speak pusher-js's protocol 7 and
  answer its pings. Broadcasts are signed `POST /apps/<id>/events` (`single`: one channel each;
  `multi`: `"channels"` with `--channels-per-event` channels and the same data) or `POST
  .../batch_events` with 10 events (`batch`). `--rate` counts channel broadcasts in every mode, so
  each delivers the same number of messages per second.
- **`churn`.** The churners, in turn, unsubscribe from one of their streams and subscribe to
  another (`subscribe_*`: until the confirmation), or close their connection and connect again
  with all their streams (`reconnect_*`: until every subscription is confirmed). The readers keep
  their subscriptions, so every broadcast to their streams is expected.

These three run with the default TCP buffers. They exit 1 when a broadcast did not reach every
reader or client that should have received it, or (`streams`) a history request was not
confirmed, or (`churn`) a churn operation failed.

`timers` and `disconnect` set small TCP buffers in the container (`net.ipv4.tcp_wmem` and `tcp_rmem` at
most 64 KiB): a stalled connection then fills the server's own queue, as a slow client on a real
network does, instead of megabytes of loopback buffers per connection.

## The report

`target/stress/<timestamp>-<scenario>.json`:

- `scenario`, `label`, `started_at` (UTC), `params` (the scenario's sizes);
- `limits`: the limits and guard ceilings in force;
- `source`: the git commit, whether the tree had uncommitted changes, the source patch and its
  SHA-256, the build and its time;
- `server`: peak threads, peak threads by name (`cabby-node-task` is the task pool), peak RSS
  (MiB), peak file descriptors, CPU seconds, memory per connection (`idle`), and how the server
  ended (`stopped`, `killed` after the 5 s grace period, `exited_early`, `killed_by_guard`) with
  its exit status;
- `load`: latency percentiles (p50, p95, p99, max; p99.9 and the worst and median phase p99 for
  `streams`, `pusher` and `churn`, with their server CPU over the load) and delivered/expected
  counts, as the scenario defines them, and the load generator's exit code;
- `run`: the guard's stop (reason, value, ceiling, time), whether the host-side timeout fired, the
  container's exit code, OOM kills, the container's peak pids and memory, the run's duration;
- `summary`: every `key=value` line of the load generator.

## Builds

`cabby` and `cabby-bench` are built for Linux in a builder container from
`compat/docker/Dockerfile.stress` (the pinned `rust:1.100.0-slim-bookworm` image plus protoc,
procps and patch), with the source mounted read-only and the cargo home and target directory under
`target/stress-build/`. The scenario containers run the same image, so the binaries match its
glibc. The image is reused while the Dockerfile is unchanged (its tag is the Dockerfile's hash);
`cargo xtask stress build` builds without running a scenario, and `cargo xtask stress clean`
removes the image and any container left behind. `cargo clean` removes the build cache.

The first build downloads and compiles the dependencies (about 1.5 minutes on an Apple silicon
laptop); later builds compile what changed (under a minute when only the server changed, a few
seconds when nothing did). A patched build has its own target directory, so its first build takes
as long as a first build.

## Fault scenarios

`compat/scripts/faults.sh` runs short fault scenarios against a `cabby` built from the tree: each
is a `cabby-bench soak` (RPC-mode connection and subscription churn with broadcasts, see
[`benchmarks.md`](benchmarks.md)) with one fault a third of the way in, in its own container under
`cabby-bench guard`. The binaries come from `cargo xtask stress build`, the backends from
`compat/scripts/services.sh` (with `start sentinel` for the Sentinel set), which the script starts
and leaves running. Every container sets `MALLOC_ARENA_MAX=4`, which the server inherits, as
[`configuration.md`](configuration.md#memory-after-backend-outages-malloc_arena_max) recommends
where a backend can be unreachable for a while.

```sh
compat/scripts/faults.sh                                      # every scenario, 10 minutes each
RSS_CONTROL=0 DURATION=4m compat/scripts/faults.sh rpc-5xx    # one, shorter, no control run
```

| Scenario | Backend | Fault |
|---|---|---|
| `sentinel-failover` | Redis broker and pub/sub through the Sentinel set | `SENTINEL FAILOVER` |
| `redis-freeze` | Redis broker and pub/sub through the bench's fault proxy | every Redis connection stalls for 30 s |
| `rpc-restart` | none | the RPC application is down for 20 s: connections refused, open ones dropped |
| `rpc-5xx` | none | 20% of RPC calls answered with a 500 for 60 s |
| `postgres-sever` | Postgres broker and pub/sub through the proxy | every Postgres connection closed; new ones closed at once for 10 s |
| `stop-reading` | none | 5% more clients subscribe to a stream fed with 16 KiB broadcasts (20/s) and stop reading for 60 s |

The containers follow the rules of [Limits](#limits), checked by `cargo xtask stress limits`:
`CPUS` (default 4), `MEMORY_MB` (4096) and `PIDS` (4096) may be lowered, never set to 0, and raised
above the maximums only with `I_KNOW=1`; the guard keeps its ceilings (2000 threads, 2048 MiB), and
the host kills a container that outlives `DURATION` plus 5 minutes (at most 30 minutes without
`I_KNOW=1`). `DURATION` (default `10m`; `90s`, `2m30s` and `1h` are understood), `CLIENTS` (500, at
most 1900), `RATE` (broadcasts per second, 50, at most 500; at most 66 while history is recovered,
so that 150 s of a stream fit the server's default history limit of 100; checked only when a
selected scenario has a broker), `SETTLE` (30 s),
`HISTORY_SHARE` (0.25 of the subscriptions recover through history in the scenarios with a broker)
and `SOAK_ARGS` (more soak flags; not `-c`, `-r`, `-S`, `--duration`, or the `--fault-schedule`,
`--rss-control` and `--samples-out` the script sets) change a run. Results go to
`target/faults/<UTC time>/` (`OUT`, which one invocation at a time may use): `<scenario>.txt`
(the summary), `.stderr`, `.csv` (samples) and `.guard.json`, each written afresh. A scenario
passes only when its soak exits 0 and prints `fault_result=pass`; the script prints `PASS` or
`FAIL` with the reason for each.

Before the first scenario of each load shape (no backend, no backend with the small TCP buffers
of `stop-reading`, Redis, Postgres, the Sentinel set), the script runs the same soak without a
fault, with the same binary, flags and seed (`control-<shape>.*`), and passes its samples to each
scenario of that shape as `--rss-control`. The control runs belong to the invocation: they run
again every time, also when `OUT` is reused, so a control never comes from another binary, load or
seed. With every scenario, that is 5 control runs, so the invocation takes about twice as long
as the scenarios alone. A scenario whose control run failed is skipped and fails the invocation.
`RSS_CONTROL=0` (only 0 or 1) leaves the control runs out for quick runs; RSS after a fault is
then judged against RSS when the fault started.

A 24-hour soak is a scenario with `I_KNOW=1 DURATION=24h`: only the host-side timeout rises, to
the duration plus 5 minutes; the container's CPU, memory and pids limits and the guard's ceilings
stay as they are.

### The schedule

`cabby-bench soak --fault-schedule <spec>` takes a comma-separated list of
`<kind>[=<share>%]@<start>[+<length>]`, times in Go duration syntax from the start of the load, for
example `redis-freeze@60s+30s,rpc-5xx=20%@150s+60s`:

| Kind | Length | Fault |
|---|---|---|
| `redis-freeze`, `postgres-freeze` | required | every backend connection stalls: nothing forwarded either way, sockets open |
| `redis-sever`, `postgres-sever` | optional | every backend connection closes on both sides; new ones are accepted and closed at once for the length |
| `redis-failover` | none | `SENTINEL FAILOVER` of the master set |
| `rpc-down` | required | the fake RPC application closes its listener and drops its connections, then listens again |
| `rpc-5xx=<p>%` | required | that share of RPC calls is answered with a 500 |
| `stop-reading=<p>%` | required | that share of `-c` extra clients (opened over a quarter of the length, at most `--ramp`) stop reading a fed stream; the bench closes them at the end |

Faults run in the order of their starts; each must start once the previous one's window has been
measured (two `--fault-settle` after its end), so windows never overlap. During a freeze, what the
server sends is held and forwarded at the thaw, except on a connection the server closed meanwhile:
that one is closed at the thaw with nothing forwarded.

`--backend-url` names the backend and sets the server's broker and pub/sub: `redis://host:port/db`
and `postgres://user:pass@host:port/db` are reached through the bench's fault proxy (the freeze and
sever faults need one of the same kind), `redis+sentinel://host:port/<master set>` (the form of
`CABBY_TEST_REDIS_SENTINEL_URL`) through the Sentinel, with no proxy, so backend connections are
not counted (`backend_proxy=none`). `--history-share` makes that share of subscriptions recover
like a client that tracks history: when one ends, it asks for its stream's history since its
confirmation, on its connection or on a new one when the server closed it, every 2 s until
confirmed. `--fault-settle` (30 s) is the recovery time after each fault and the span measured
before and after it; every fault must end two of them before `--duration`.

### Criteria

Each fault has a window: `pre` (the settle time before it), `during` (from its start until a settle
time after its end) and `post` (the settle time after that). Losses, failed connections,
subscriptions or broadcasts, and sessions the server closed, between a grace (`--grace`) before the
start and a settle time after the end count against the window (`fault_<n>_client_errors`,
`fault_<n>_server_closed`); anywhere else they fail the run as in any soak. Losses are split by when
the broadcast was POSTed: before the fault's end (`fault_<n>_missing_during`) or after it
(`fault_<n>_missing_after_clear`). The recovery time (`fault_<n>_recovery_ms`) runs from the fault's
end to the POST of the last broadcast that a live subscriber got more than `--grace` late or not at
all (0 when every broadcast after the end arrived in time). A window passes (`fault_<n>_result`)
when:

- the fault was applied, and one of its server counters moved between its start and the end of
  `post` (`fault_<n>_delta_*`; `unknown` when the metrics could not be read at either end):
  `redis_broker_reconnects_total`, `redis_broker_errors_total` or `redis_broker_timeouts_total`
  (Redis faults), `postgres_reconnects_total` or `postgres_errors_total` (Postgres),
  `rpc_error_total`, `rpc_retries_total` or `rpc_timeout_total` (RPC),
  `disconnected_slow_clients_total` or `timeout_server_msg_total` (`stop-reading`), in the
  `anycable_go_` or `cabby_` namespace;
- the recovery took at most `--max-recovery` (default 5 s, at most `--fault-settle`);
- the server's median RSS over `post`, from samples every 2 s (`fault_<n>_rss_post_median_mb`), is
  at most 10% or 4 MiB, whichever is more, above its reference (`fault_<n>_rss_reference`): with
  `--rss-control`, the control run's median over the same span of its load
  (`fault_<n>_rss_control_mb`), and a repeat of a fault adds at most as much to the first one's
  median; without, RSS when the fault started (`fault_<n>_{pre,post,end}_rss_mb`, with threads and
  descriptors). The 4 MiB keep a small server (32 MiB right after the warm-up) from failing on a
  few allocator arenas;
- it holds at most 2 more backend connections through the proxy than when the fault started
  (`fault_<n>_{pre,post}_backend_connections`);
- its tasks (`goroutines_num`) at the end of `post` are at most 10% plus 2 above those when the
  fault started (`fault_<n>_{pre,end}_tasks`);
- `stop-reading`: the server closed none of the clients that read and every one of those that
  stopped (`fault_<n>_stalled_closed_by_server`), and the reading clients' p99 delivery latency
  during the window stayed under twice its `pre` value (`fault_<n>_p99_{pre,during,post}_ms`); with
  `--p99-floor-ms`, a p99 that doubled fails only when it also grew by that many milliseconds.

`fault_result`, `fault_summary` and the exit code carry one verdict for the whole run, and
`fault_failures` lists every reason, the windows' and the run's. The verdict is `pass`
(`fault_summary=PASS ...`, exit code 0), `fail` (`FAIL ...`, exit code 1) or `interrupted`
(`INTERRUPTED ...`, exit code 130): a run stopped before it completed, also during the drain or
the settle after the load, did not complete, whatever its windows measured. `faults.sh` stops
with exit code 130 when it is interrupted (INT, TERM or HUP), or when a scenario's soak was: the
scenario that was running prints `INTERRUPTED` (or nothing, when the script itself was
signalled), and no later one runs.

A run that completed passes when every window passes, every history subscription got all its
broadcasts (`history_missing=0`), no client task was still running 30 s after the load stopped
(`clients_unfinished=0`), nothing went missing for regular subscriptions outside the windows
(`messages_missing=0`), the server printed no panic (`server_panics=0`), the server stayed up,
its disconnect queue drained, it shut down cleanly after the residual sample (exit status 0 after
SIGTERM, within the grace period), and after the clients left its threads, descriptors, sockets
and tasks are back to their baseline (2 each of slack; connections a backend pool opened under
load are left out up to those it held when the first fault started plus 2, as the windows check
those).

Results depend on where a fault falls relative to the server's 5 s heartbeat on its Redis
subscription connection (a `PING` 5 s after the last one ends, answered within 5 s): a freeze is
noticed at the next `PING` that goes unanswered, so the same fault can move the counters, the
losses and the recovery time differently from one run to the next. Compare runs with the same
timing, or several runs.

## Rolling replacement

`compat/scripts/rolling.sh` replaces a server behind a load balancer, twice: with
`--shutdown_drain_window=0` and with `WINDOW` (20 s by default), each run in its own container
under `cabby-bench guard`, with the `cargo xtask stress build` binaries and no backend
(`cabby-bench rolling`). In each run, server A holds `CLIENTS` clients behind the bench's TCP proxy,
which sends new connections to A until A's health check fails, then to B. New clients arrive at
`RATE` per second, up to `MAX_CLIENTS`, and A gets SIGTERM; its clients reconnect to B.

```sh
compat/scripts/rolling.sh                                              # 1,500 clients, 2,000 in all
CLIENTS=10000 MAX_CLIENTS=12000 I_KNOW=1 CPUS=12 MEMORY_MB=16384 compat/scripts/rolling.sh   # Linux VM
```

| Criterion | Passes when |
|---|---|
| peak authentications | the Connect calls on B's application in its busiest second, with `WINDOW`, are at most 1/5 of those without a window |
| reconnects | every client is connected again after A exits |
| Disconnect calls | every session A had got its Disconnect call, all answered before A's `--shutdown_timeout` |
| exit | A exits by itself before `--shutdown_timeout` |

Each run's summary (`window-<w>.txt` under `target/rolling/<UTC time>`) has the peak
(`b_peak_auth_per_s`), when the proxy switched and when A exited after SIGTERM, the clients'
close reasons, and A's sessions and Disconnect calls with the time the last one ended. On a
laptop, `MAX_CLIENTS` stays at 2,000 or less.

## Larger sizes on a Linux VM

Sizes too large for a laptop run the same way on a throwaway Linux VM with Docker and a Rust
toolchain (rustup; `cargo xtask` runs on the VM, the scenarios in containers on it): the command
and its limits are the same, and `--i-know` raises them to fit the VM. For example, on a VM with 16
CPUs and 32 GB:

```sh
git clone https://github.com/cabbyhq/cabby && cd cabby
cargo xtask stress idle --connections 50000 --i-know --memory-mb 16384 --max-rss-mb 12288 \
  --pids-limit 16384 --max-threads 8000 --nofile 262144 --cpus 12
```

On Linux the builder runs as the invoking user, so `target/stress-build` stays theirs. Copy the
reports from `target/stress/` before deleting the VM.
