# Benchmarks

Every number is the median of 5 runs, in a shuffled server order after a warm-up, on one
DigitalOcean c-16 (CPU-optimized, 16 dedicated vCPUs, Intel Xeon Platinum 8280 at 2.70 GHz, Ubuntu
26.04.1, Linux 7.0), measured 2026-12-01. The server is pinned to 4 vCPUs, or to 2 for the ceiling
(a vCPU is one hardware thread, so 2 are one core's worth); the load generator has 8 others. Every
message is checked by ID, except in the reconnect test, which measures recovery: Cabby lost,
duplicated or reordered none in 115 checked runs. Runs the generator limited are excluded: 5 were,
all AnyCable's in the ceiling at 150k to 400k. Raw results are in [`benchmarks/`](benchmarks);
`soak`, `soak-churn` and `sqlite-results` are earlier runs on an AMD Ryzen 5 PRO 6650H. Cabby is
commit `b0aa3f4`, the 0.6.0 release candidate, and the Go server is AnyCable 1.6.22, both untuned.
Cabby 0.5.11 ran alongside: no difference beyond the rounds' spread, except memory, 1-2% lower in
0.6.0.

## One-core ceiling

The highest rate a server holds with a p99 of at most 50 ms and no message lost
(1,000 clients, 20 streams, 5 subscriptions each). The server has 2 vCPUs (0 and 1) and the
generator 8 threads; `environment.txt` says 4, because the script writes it before raising the
number. AnyCable still delivered everything up to 250k, with a higher p99.

| Offered | AnyCable | Cabby |
|---|---:|---:|
| 100k msg/s | 22.5 ms | **2.4 ms** |
| 150k | 82.0 ms | **4.5 ms** |
| 200k | 97.2 ms | **5.0 ms** |
| 400k (top of the ladder) | not sustained | **7.3 ms** |
| **Highest rate held** | 100k | **at least 400k** |

From 300k, some of AnyCable's runs lost messages or used less CPU than they had. The margin depends
on the host: on another c-16, with a Xeon Platinum 8358 (2026-11-30, raw results not published),
AnyCable held 150k and Cabby at least 400k, so at least 2.7× there against at least 4× here.

<p align="center">
  <img src="benchmarks/ceiling.svg" width="720" alt="Highest load one core can hold, p99 at most 50 ms and no message lost. AnyCable 100 thousand messages per second, Cabby at least 400 thousand." />
</p>

## Action Cable, AnyCable and Cabby

Cabby and AnyCable run as release builds with the same flags and no broker (`--broker=none`, so no
stream history); Action Cable is Rails 8.1.4.1 on Puma (Ruby 4.0.9, YJIT). Messages are about 20
bytes except where noted.

| Workload | Metric | Action Cable | AnyCable | Cabby |
|---|---|---:|---:|---:|
| Idle, 1,000 / 10,000 clients | Memory | 123 / 423 MB | 56 / 287 MB | **24 / 108 MB** |
| | Memory per extra connection | 34.1 KB | 26.3 KB | **9.6 KB** |
| Fan-out 50k msg/s | p99 / CPU | not sustained | 1.26 ms / 0.92 | **0.99 ms / 0.76** |
| 100k | p99 / CPU | not sustained | 3.04 ms / 1.50 | **0.67 ms / 1.33** |
| 150k | p99 / CPU | not sustained | 8.07 ms / 2.05 | **4.72 ms / 1.70** |
| 5,000-client room, 100k msg/s | p99 / memory | not sustained | 37 ms / 182 MB | **32 ms / 63 MB** |
| Reconnects: 2,000 clients, 500 then 1,000 dropped | Recovery, welcome p99 | 2.8 s / 5.8 s, 2.3 s | 0.8 / 1.0 s, 102 ms | 0.8 / 1.0 s, 93 ms |
| | Memory / threads | 179 MB / 22 | 102 MB / **10** | **59 MB** / 403 |
| Idle, 10,000 clients | OS threads | 27 | **10** | 82 |

"Not sustained": Action Cable was limited to one Ruby core and fell behind, dropped or lost
messages. The CPU is average cores used.

### Message size

1,000 clients, 5 streams each, except the room (5,000 clients in one stream).

| | AnyCable CPU / p99 / memory | Cabby CPU / p99 / memory |
|---|---:|---:|
| 1 KiB, 40k msg/s | 1.11 / 1.69 ms / 74 MB | **0.63 / 0.99 ms / 29 MB** |
| 8 KiB, 10k msg/s | 0.35 / 1.61 ms / 74 MB | **0.25 / 1.26 ms / 30 MB** |
| Room, 32 KiB | 0.31 / 66 ms / 175 MB | **0.26 / 52 ms / 63 MB** |

Action Cable did not sustain the 32 KiB room (81% of the rate) and peaked at 664 MB.

<p align="center">
  <img src="benchmarks/memory.svg" width="720" alt="Server memory. 10,000 idle clients: Action Cable 423 MB, AnyCable 287, Cabby 108. 5,000-client room at 100k messages per second: AnyCable 182 MB, Cabby 63. 5,000-client room with 32 KiB messages: AnyCable 175 MB, Cabby 63. Action Cable did not sustain either room." />
  <img src="benchmarks/latency.svg" width="720" alt="Broadcast delivery latency p99 with 1,000 clients. 50k messages per second: AnyCable 1.26 ms, Cabby 0.99. 100k: 3.04 and 0.67 ms. 150k: 8.07 and 4.72 ms. Action Cable did not sustain any of these loads." />
  <img src="benchmarks/cpu.svg" width="720" alt="Server CPU at the same delivered rate. 50k messages per second: AnyCable 0.92 cores, Cabby 0.76. 100k: 1.50 and 1.33. 150k: 2.05 and 1.70. Action Cable did not sustain these loads." />
</p>

## Pusher-protocol servers

The same method over the Pusher protocol, with each server in its production settings
([`bench/pusher`](../bench/pusher)): Soketi 1.6.1 (Node.js), Reverb 1.14 (PHP), AnyCable and Cabby.

| Workload | Metric | Soketi | Reverb | AnyCable | Cabby |
|---|---|---:|---:|---:|---:|
| Idle, 1,000 / 10,000 clients | Memory | 118 / 150 MB | 64 / 233 MB | 56 / 277 MB | **23 / 103 MB** |
| | Memory per extra connection | **3.7 KB** | 19.3 KB | 25.1 KB | 9.1 KB |
| | OS threads, 10,000 clients | 11 | **1** | 10 | 94 |
| Fan-out 50k msg/s | p99 / CPU | 19.4 ms / 0.82 | not sustained | 1.39 ms / 0.95 | **1.04 ms / 0.72** |
| 100k | p99 | not sustained | not sustained | 4.08 ms | **0.81 ms** |
| 150k | p99 | not sustained | not sustained | 10.30 ms | **5.74 ms** |
| 5,000-client room, 100k msg/s | p99 / memory | not sustained | not sustained | 37 ms / 176 MB | **32 ms / 61 MB** |
| Reconnects | Recovery, welcome p99 | 0.8 / 0.9 s, 151 ms | 0.8 / 0.9 s, 137 ms | 0.8 / 0.8 s, 1.1 ms | 0.8 / 0.8 s, 0.9 ms |

Soketi and Reverb run one event loop: fan-out topped out at about 67k and 41k deliveries/s, the room
at 84k and 90k.

<p align="center">
  <img src="benchmarks/pusher-memory.svg" width="720" alt="Server memory over the Pusher protocol, 1,000 and 10,000 idle clients and a 5,000-client room. Soketi 118 and 150 MB, Reverb 64 and 233, AnyCable 56 and 277, Cabby 23 and 103; in the room AnyCable 176 MB and Cabby 61, and Soketi and Reverb did not sustain the load." />
  <img src="benchmarks/pusher-latency.svg" width="720" alt="Broadcast delivery latency p99 over the Pusher protocol, 50k to 150k messages per second. AnyCable 1.39, 4.08 and 10.30 ms; Cabby 1.04, 0.81 and 5.74 ms. Soketi sustained only 50k, at 19.43 ms, and Reverb none." />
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

- **OS threads:** more than every other server in every test (82 against 10 for AnyCable with
  10,000 idle clients). A session that waits on an RPC call holds its own thread, so that a slow
  call can't delay the others: 403 against 10 in the reconnect flood.
- **Idle CPU:** with 1,000 idle clients, Cabby and AnyCable used 0.05 cores, Action Cable 0.03.
- **Reconnects:** recovery as fast as AnyCable's. The ping round trip of the clients outside the
  flood is 0.1 ms longer at p99 (0.6 ms against 0.5; over Pusher 0.5 against 0.4), and over Pusher
  the slowest welcome in a run is 0.7 ms longer (8.7 ms against 8.0).
- **Idle latency:** a tie with 1,000 clients (p99 1.07 ms, AnyCable 1.08 ms) and over Pusher with
  10,000 (2.27 ms, AnyCable 2.38 ms). With 10,000 over the Action Cable protocol, Cabby's p99 is
  higher, 2.90 ms against 1.96 ms, though the rounds overlap (1.87 to 3.88 ms against 1.87 to 2.06).
- **Memory per extra Pusher connection:** 3.7 KB for Soketi, 9.1 KB for Cabby, so Soketi would use
  less in total above about 19,000 clients.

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
