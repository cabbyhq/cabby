# Benchmarks

Every number is the median of 5 runs, in a shuffled server order after a warm-up, on one
DigitalOcean c-16 (CPU-optimized, 16 dedicated vCPUs, Intel Xeon Platinum 8358 at 2.60 GHz, Ubuntu
26.04 LTS, Linux 7.0), measured 2026-12-18. The server is pinned to 4 vCPUs, or to 2 for the ceiling
(a vCPU is one hardware thread, so 2 are one core's worth); the load generator has 8 others. Every
message is checked by ID, except in the reconnect test, which measures recovery: Cabby lost,
duplicated or reordered none in 115 checked runs. Runs the generator limited are excluded: 3 were,
all AnyCable's in the ceiling at 150k and 200k. Raw results are in [`benchmarks/`](benchmarks);
`soak`, `soak-churn` and `sqlite-results` are earlier runs on an AMD Ryzen 5 PRO 6650H. Cabby is
commit `1b59454` (0.10.0 / 1.0.0 baseline), and the Go server is AnyCable 1.6.23 (`e93f02a`), both
untuned.

## One-core ceiling

The highest rate a server holds with a p99 of at most 50 ms and no message lost
(1,000 clients, 20 streams, 5 subscriptions each). The server has 2 vCPUs (0 and 1) and the
generator 8 threads; `environment.txt` says 4, because the script writes it before raising the
number. AnyCable still delivered everything up to 300k, with a higher p99.

| Offered | AnyCable | Cabby |
|---|---:|---:|
| 100k msg/s | 11.4 ms | **2.4 ms** |
| 150k | 28.7 ms | **3.0 ms** |
| 200k | 50.5 ms | **3.5 ms** |
| 400k (top of the ladder) | not sustained | **5.7 ms** |
| **Highest rate held** | 150k | **at least 400k** |

From 350k, AnyCable lost messages or dropped below the offered rate. The margin depends on the
host: at least 2.7× on this Xeon Platinum 8358 (and at least 4× on an earlier Xeon Platinum 8280
c-16, where AnyCable held 100k and Cabby at least 400k).

<p align="center">
  <img src="benchmarks/ceiling.svg" width="720" alt="Highest load one core can hold, p99 at most 50 ms and no message lost. AnyCable 150 thousand messages per second, Cabby at least 400 thousand." />
</p>

## Action Cable, AnyCable and Cabby

Cabby and AnyCable run as release builds with the same flags and no broker (`--broker=none`, so no
stream history); Action Cable is Rails 8.1.4.1 on Puma (Ruby 4.0.9, YJIT). Messages are about 20
bytes except where noted.

| Workload | Metric | Action Cable | AnyCable | Cabby |
|---|---|---:|---:|---:|
| Idle, 1,000 / 10,000 clients | Memory | 124 / 403 MB | 54 / 294 MB | **25 / 112 MB** |
| | Memory per extra connection | 31.8 KB | 27.3 KB | **9.9 KB** |
| Fan-out 50k msg/s | p99 / CPU | not sustained | 0.81 ms / 0.76 | **0.55 ms / 0.61** |
| 100k | p99 / CPU | not sustained | 1.69 ms / 1.35 | **0.50 ms / 1.13** |
| 150k | p99 / CPU | not sustained | 4.72 ms / 2.00 | **0.94 ms / 1.62** |
| 5,000-client room, 100k msg/s | p99 / memory | not sustained | 30.1 ms / 175 MB | **24.8 ms / 65 MB** |
| Reconnects: 2,000 clients, 500 then 1,000 dropped | Recovery, welcome p99 | 2.8 s / 5.6 s, 2.1 s | 0.8 / 1.0 s, 93 ms | 0.8 / 1.0 s, **88 ms** |
| | Memory / threads | 178 MB / 22 | 100 MB / **10** | **62 MB** / 368 |
| Idle, 10,000 clients | OS threads | 27 | **10** | 84 |

"Not sustained": Action Cable was limited to one Ruby core and fell behind, dropped or lost
messages. The CPU is average cores used.

### Message size

1,000 clients, 5 streams each, except the room (5,000 clients in one stream).

| | AnyCable CPU / p99 / memory | Cabby CPU / p99 / memory |
|---|---:|---:|
| 1 KiB, 40k msg/s | 0.91 / 1.09 ms / 72 MB | **0.49 / 0.55 ms / 31 MB** |
| 8 KiB, 10k msg/s | 0.28 / 1.20 ms / 73 MB | **0.18 / 0.78 ms / 32 MB** |
| Room, 32 KiB | 0.25 / 51.6 ms / 181 MB | **0.20 / 44.5 ms / 65 MB** |

Action Cable sustained the 8 KiB fan-out (84.0 ms p99, 261 MB) and the 32 KiB room (1,229 ms p99,
734 MB), but did not sustain the 1 KiB fan-out at 40k msg/s (54% of the rate, 537 MB).

<p align="center">
  <img src="benchmarks/memory.svg" width="720" alt="Server memory. 10,000 idle clients: Action Cable 403 MB, AnyCable 294, Cabby 112. 5,000-client room at 100k messages per second: AnyCable 175 MB, Cabby 65. 5,000-client room with 32 KiB messages: Action Cable 734 MB, AnyCable 181, Cabby 65." />
  <img src="benchmarks/latency.svg" width="720" alt="Broadcast delivery latency p99 with 1,000 clients. 50k messages per second: AnyCable 0.81 ms, Cabby 0.55. 100k: 1.69 and 0.50 ms. 150k: 4.72 and 0.94 ms. Action Cable did not sustain any of these loads." />
  <img src="benchmarks/cpu.svg" width="720" alt="Server CPU at the same delivered rate. 50k messages per second: AnyCable 0.76 cores, Cabby 0.61. 100k: 1.35 and 1.13. 150k: 2.00 and 1.62. Action Cable did not sustain these loads." />
</p>

## Pusher-protocol servers

The same method over the Pusher protocol, with each server in its production settings
([`bench/pusher`](../bench/pusher)): Soketi 1.6.1 (Node.js), Reverb 1.14 (PHP), AnyCable and Cabby.

| Workload | Metric | Soketi | Reverb | AnyCable | Cabby |
|---|---|---:|---:|---:|---:|
| Idle, 1,000 / 10,000 clients | Memory | 114 / 149 MB | 63 / 233 MB | 54 / 272 MB | **24 / 106 MB** |
| | Memory per extra connection | **4.0 KB** | 19.3 KB | 24.7 KB | 9.4 KB |
| | OS threads, 10,000 clients | 11 | **1** | 10 | 95 |
| Fan-out 50k msg/s | p99 / CPU | 2.16 ms / 0.72 | not sustained | 0.90 ms / 0.77 | **0.58 ms / 0.59** |
| 100k | p99 | not sustained | not sustained | 2.50 ms | **0.53 ms** |
| 150k | p99 | not sustained | not sustained | 5.20 ms | **0.55 ms** |
| 5,000-client room, 100k msg/s | p99 / memory | 271 ms / 150 MB | 212 ms / 146 MB | 27.3 ms / 175 MB | **24.8 ms / 63 MB** |
| Reconnects | Recovery, welcome p99 | 0.8 / 0.8 s, 27.3 ms | 0.8 / 0.9 s, 62.7 ms | 0.8 / 0.8 s, 0.7 ms | 0.8 / 0.8 s, **0.5 ms** |

Soketi and Reverb run one event loop: fan-out topped out at about 81k and 45k deliveries/s. Both
sustained the 5,000-client room on this CPU, at roughly 9–11× Cabby's p99 latency.

<p align="center">
  <img src="benchmarks/pusher-memory.svg" width="720" alt="Server memory over the Pusher protocol, 1,000 and 10,000 idle clients and a 5,000-client room. Soketi 114 and 149 MB, Reverb 63 and 233, AnyCable 54 and 272, Cabby 24 and 106; in the room Soketi 150 MB, Reverb 146, AnyCable 175 and Cabby 63." />
  <img src="benchmarks/pusher-latency.svg" width="720" alt="Broadcast delivery latency p99 over the Pusher protocol, 50k to 150k messages per second. AnyCable 0.90, 2.50 and 5.20 ms; Cabby 0.58, 0.53 and 0.55 ms. Soketi sustained only 50k, at 2.16 ms, and Reverb none." />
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

- **OS threads:** more than every other server in every test (84 against 10 for AnyCable with
  10,000 idle clients). A session that waits on an RPC call holds its own thread, so that a slow
  call can't delay the others: 368 against 10 in the reconnect flood.
- **Idle CPU:** with 10,000 idle Action Cable clients, Cabby and AnyCable tied at 0.17 cores
  (Action Cable 0.28); over Pusher, all four servers were at 0.00–0.01 cores.
- **Reconnects:** recovery matches AnyCable (0.8 s / 1.0 s over Action Cable, 0.8 s / 0.8 s over
  Pusher), with slightly lower welcome p99 (88 ms vs 93 ms, and 0.5 ms vs 0.7 ms over Pusher).
- **Idle latency:** a tie with 10,000 Action Cable clients (median p99 1.69 ms for both, though
  Cabby's rounds had a wider upper spread: 1.46–4.84 ms vs 1.54–2.63 ms).
- **Memory per extra Pusher connection:** 4.0 KB for Soketi, 9.4 KB for Cabby, so Soketi would use
  less in total above about 18,000 clients.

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
