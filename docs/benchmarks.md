# Benchmarks

Every number is the median of 5 runs, in a shuffled server order after a warm-up, on one
DigitalOcean c-16 (CPU-optimized, 16 dedicated vCPUs, Intel Xeon Platinum 8168 at 2.70 GHz, Ubuntu
26.04 LTS, Linux 7.0), measured 2026-12-21. The server is pinned to 4 vCPUs, or to 2 for the ceiling
(a vCPU is one hardware thread, so 2 are one core's worth); the load generator has 8 others (14 in
the ceiling ladder so it does not saturate at 400k msg/s). Every message is checked by ID, except
in the reconnect test, which measures recovery: Cabby lost, duplicated or reordered none in 115
checked runs. Runs the generator limited are excluded: 4 were, all Cabby's in the ceiling at 200k,
350k and 400k (leaving 3 to 4 clean runs per rate). Raw results are in [`benchmarks/`](benchmarks);
`soak`, `soak-churn` and `sqlite-results` are earlier runs on an AMD Ryzen 5 PRO 6650H. Cabby is
commit `c6f3dbe6` (1.2.0), and the Go server is AnyCable 1.6.23 (`e93f02a`), both untuned.

## One-core ceiling

The highest rate a server holds with a p99 of at most 50 ms and no message lost
(1,000 clients, 20 streams, 5 subscriptions each). The server has 2 vCPUs (0 and 1) and the
generator 14 threads on vCPUs 2–15. AnyCable still delivered everything up to 200k, with a higher
p99.

| Offered | AnyCable | Cabby |
|---|---:|---:|
| 100k msg/s | 30.1 ms | **4.3 ms** |
| 150k | 130.3 ms | **4.3 ms** |
| 200k | 536.2 ms | **5.7 ms** |
| 400k (top of the ladder) | not sustained | **9.4 ms** |
| **Highest rate held** | 100k | **at least 400k** |

From 250k, AnyCable lost messages or dropped below the offered rate. On this Xeon Platinum 8168
c-16, Cabby holds at least 4× AnyCable's one-core ceiling (on a newer Xeon Platinum 8358 c-16 in
the 1.0 baseline, AnyCable held 150k and Cabby at least 400k).

<p align="center">
  <img src="benchmarks/ceiling.svg" width="720" alt="Highest load one core can hold, p99 at most 50 ms and no message lost. AnyCable 100 thousand messages per second, Cabby at least 400 thousand." />
</p>

## Action Cable, AnyCable and Cabby

Cabby and AnyCable run as release builds with the same flags and no broker (`--broker=none`, so no
stream history); Action Cable is Rails 8.1.4.1 on Puma (Ruby 4.0.9, YJIT). Messages are about 20
bytes except where noted.

| Workload | Metric | Action Cable | AnyCable | Cabby |
|---|---|---:|---:|---:|
| Idle, 1,000 / 10,000 clients | Memory | 125 / 422 MB | 54 / 300 MB | **18 / 58 MB** |
| | Memory per extra connection | 33.8 KB | 28.0 KB | **4.5 KB** |
| Fan-out 50k msg/s | p99 / CPU | not sustained | 1.26 ms / 0.97 | **0.90 ms / 0.68** |
| 100k | p99 / CPU | not sustained | 4.28 ms / 1.67 | **0.78 ms / 1.24** |
| 150k | p99 / CPU | not sustained | 9.35 ms / 2.23 | **5.74 ms / 1.68** |
| 5,000-client room, 100k msg/s | p99 / memory | not sustained | 38.5 ms / 176 MB | **31.7 ms / 37 MB** |
| Reconnects: 2,000 clients, 500 then 1,000 dropped | Recovery, welcome p99 | 2.9 s / 5.8 s, 2.4 s | 0.8 / 1.0 s, 102 ms | 0.8 / 1.0 s, **93 ms** |
| | Memory / threads | 173 MB / 22 | 101 MB / **10** | **55 MB** / 396 |
| Idle, 10,000 clients | OS threads | 27 | **10** | 94 |

"Not sustained": Action Cable was limited to one Ruby core and fell behind, dropped or lost
messages. The CPU is average cores used.

### Message size

1,000 clients, 5 streams each, except the room (5,000 clients in one stream).

| | AnyCable CPU / p99 / memory | Cabby CPU / p99 / memory |
|---|---:|---:|
| 1 KiB, 40k msg/s | 1.21 / 1.78 ms / 72 MB | **0.62 / 0.99 ms / 22 MB** |
| 8 KiB, 10k msg/s | 0.38 / 1.69 ms / 72 MB | **0.23 / 1.26 ms / 23 MB** |
| Room, 32 KiB | 0.36 / 69.1 ms / 174 MB | **0.25 / 56.8 ms / 37 MB** |

Action Cable sustained the 8 KiB fan-out (463 ms p99, 350 MB), but did not sustain the 1 KiB
fan-out at 40k msg/s (43% of the rate, 559 MB) or the 32 KiB room (77% of the rate, 5,856 ms p99,
645 MB).

<p align="center">
  <img src="benchmarks/memory.svg" width="720" alt="Server memory. 10,000 idle clients: Action Cable 422 MB, AnyCable 300, Cabby 58. 5,000-client room at 100k messages per second: AnyCable 176 MB, Cabby 37. 5,000-client room with 32 KiB messages: Action Cable 645 MB, AnyCable 174, Cabby 37." />
  <img src="benchmarks/latency.svg" width="720" alt="Broadcast delivery latency p99 with 1,000 clients. 50k messages per second: AnyCable 1.26 ms, Cabby 0.90. 100k: 4.28 and 0.78 ms. 150k: 9.35 and 5.74 ms. Action Cable did not sustain any of these loads." />
  <img src="benchmarks/cpu.svg" width="720" alt="Server CPU at the same delivered rate. 50k messages per second: AnyCable 0.97 cores, Cabby 0.68. 100k: 1.67 and 1.24. 150k: 2.23 and 1.68. Action Cable did not sustain any of these loads." />
</p>

## Pusher-protocol servers

The same method over the Pusher protocol, with each server in its production settings
([`bench/pusher`](../bench/pusher)): Soketi 1.6.1 (Node.js), Reverb 1.14 (PHP), AnyCable and Cabby.

| Workload | Metric | Soketi | Reverb | AnyCable | Cabby |
|---|---|---:|---:|---:|---:|
| Idle, 1,000 / 10,000 clients | Memory | 114 / 150 MB | 63 / 233 MB | 53 / 276 MB | **19 / 59 MB** |
| | Memory per extra connection | **4.1 KB** | 19.3 KB | 25.4 KB | 4.6 KB |
| | OS threads, 10,000 clients | 11 | **1** | 10 | 103 |
| Fan-out 50k msg/s | p99 / CPU | 33.2 ms / 0.89 | not sustained | 1.46 ms / 1.00 | **0.94 ms / 0.67** |
| 100k | p99 | not sustained | not sustained | 5.46 ms | **0.81 ms** |
| 150k | p99 | not sustained | not sustained | 13.8 ms | **6.97 ms** |
| 5,000-client room, 100k msg/s | p99 / memory | not sustained | not sustained | 38.5 ms / 173 MB | **31.7 ms / 38 MB** |
| Reconnects | Recovery, welcome p99 | 0.8 / 1.1 s, 271 ms | 0.8 / 1.2 s, 363 ms | 0.8 / 0.8 s, 1.0 ms | 0.8 / 0.8 s, **0.8 ms** |

Soketi and Reverb run one event loop: fan-out topped out at about 60k and 30k deliveries/s, and
neither sustained the 5,000-client room at 100k msg/s on this CPU (77% and 73% of the offered rate,
153 MB and 149 MB).

<p align="center">
  <img src="benchmarks/pusher-memory.svg" width="720" alt="Server memory over the Pusher protocol, 1,000 and 10,000 idle clients and a 5,000-client room. Soketi 114 and 150 MB, Reverb 63 and 233, AnyCable 53 and 276, Cabby 19 and 59; in the room Soketi 153 MB, Reverb 149, AnyCable 173 and Cabby 38." />
  <img src="benchmarks/pusher-latency.svg" width="720" alt="Broadcast delivery latency p99 over the Pusher protocol, 50k to 150k messages per second. AnyCable 1.46, 5.46 and 13.8 ms; Cabby 0.94, 0.81 and 6.97 ms. Soketi sustained only 50k, at 33.2 ms, and Reverb none." />
</p>

## Two-hour soak

200 clients connect, subscribe, leave and come back for two hours while 20 broadcasts per second go
out (measured 2026-11-20, before 0.4.0, on the AMD Ryzen 5 PRO 6650H: compare the two servers here,
not these figures with the tables above).

| | AnyCable | Cabby |
|---|---:|---:|
| Memory: idle, after warm-up, end | 26 / 37 / 38 MB | 12 / 17 / **18 MB** |
| Growth per hour, 1st / 2nd hour | 0.78 / 0.10 MB | 0.48 / 0.49 MB |
| Delivery p99 | 0.94 ms | **0.81 ms** |
| Missing, duplicate or misrouted | 0 | 0 |

A run at three times the churn (211,000 sessions in 20 minutes) levelled off in both servers. Both
return to their idle sockets and threads; memory freed stays with the process (52 MB for Cabby, 69
for AnyCable). Raw results: [`soak`](benchmarks/soak) and [`soak-churn`](benchmarks/soak-churn).

## 24-hour soak with faults

The 0.7.0 release candidate (`74f87e8`) ran for 24 hours on a 2-vCPU DigitalOcean droplet, limited
to 3 GiB, with `MALLOC_ARENA_MAX=4` and the Redis broker: 1,000 clients on 100 streams, 50
broadcasts per second, a quarter of the sessions recovering history, and clients leaving and coming
back throughout (4.7 million sessions). Every 30 minutes a fault ran: Redis frozen for 30 s or its
connections cut, the RPC app down for 20 s or answering 20% errors for 60 s, or 5% of clients
stopping reading (47 in all).

| | |
|---|---:|
| Deliveries checked / missing, duplicate or misrouted | 56.7 million / **0** |
| History recoveries / missing | 4.5 million / **0** |
| Delivery p50 / p99 | 2.06 / 7.32 ms |
| Memory after warm-up / end / growth per hour | 31.9 / 54.4 MB / 0.44 MB |
| Panics, out-of-memory kills | 0 |
| After the clients left: sessions, threads, sockets | 0, 38 (idle 37), 7 (idle 7) |

45 of the 47 fault windows passed every check. After the first Redis freeze (at 45 min) and an RPC
outage (at 7 h 15 min), worker threads started during the fault stayed while traffic went on, up to
151 threads with no further growth after that; 0.7.1 lets them exit. After that first freeze, memory
also stayed more than 10% above its level before the fault (32.2 to 40.6 MB). Raw results, the fault
schedule and the memory chart: [`soak-24h`](benchmarks/soak-24h).

## Where Cabby ties or loses

- **OS threads:** more than every other server in every test (94 against 10 for AnyCable with
  10,000 idle clients, 103 over Pusher). A session that waits on an RPC call holds its own thread,
  so that a slow call can't delay the others: 396 against 10 in the reconnect flood.
- **Reconnects:** recovery matches AnyCable (0.8 s / 1.0 s over Action Cable, 0.8 s / 0.8 s over
  Pusher), with slightly lower welcome p99 (93 ms vs 102 ms, and 0.8 ms vs 1.0 ms over Pusher).
- **Idle CPU over Pusher:** all four servers were at 0.00–0.02 cores with 10,000 idle Pusher
  clients. Over Action Cable, Cabby led at 0.19 cores against 0.27 for AnyCable and 0.33 for
  Action Cable, with a lower and tighter idle p99 (2.06 ms, range 1.96–2.38 ms vs 2.50 ms, range
  2.38–5.14 ms for AnyCable).
- **Memory per extra Pusher connection:** 4.1 KB for Soketi against 4.6 KB for Cabby; because
  Cabby's baseline is much smaller (19 MB vs 114 MB at 1,000 clients), Soketi would only use less
  memory in total above roughly 190,000 clients.

Not measured: slow readers, an unavailable RPC, several nodes, TLS, and a real network. On loopback
the kernel does the receiving side of every write too, which is most of the cost.

## Reproduce

```sh
cargo build --release -p cabby-server -p cabby-bench && cargo xtask reference-build
compat/scripts/bench-compare.sh                                          # the first table and the sizes
SERVER_CPUS=0-1 SUTS="anycable-go cabby" WORKLOADS=ceiling compat/scripts/bench-compare.sh OUT
bench/soketi/setup.sh && bench/reverb/setup.sh && compat/scripts/bench-compare-pusher.sh
DURATION=2h compat/scripts/soak-compare.sh
compat/scripts/bench-summary.py RESULTS && compat/scripts/bench-charts.py RESULTS docs/benchmarks
```

Action Cable needs its gems ([`bench/actioncable`](../bench/actioncable)). Stress and worst-case
runs (stalled clients, mass disconnects, the server's thread and memory peaks) are separate and run
only in a container with limits: [`stress-testing.md`](stress-testing.md).

## Method

- Both servers run as release builds (never Go race builds) on the same hardware, with the same
  protocol, payloads, authentication, RPC latency, subscriptions, TLS and compression settings,
  queue limits and broker topology.
- The load generator runs outside the measured server process. Upstream Benchi embeds the Go
  server, so its in-process numbers are not used (D-034).
- Results come from repeated runs after a warm-up, with fixed seeds, at a load the generator
  sustains.
- Deliveries are reconciled by message ID and count, not by accepted publications, so drops,
  duplicates and ordering violations show.
- The harness measures delivery latency and the server process itself: memory, CPU, threads and
  the resources left after clients disconnect.
