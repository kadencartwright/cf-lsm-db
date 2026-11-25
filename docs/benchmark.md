# Benchmark and operation-count report

Raw data is in `results/bench.json` and the generated table in
`results/bench.md`. To reproduce, run `pnpm --filter @slate/lsm-r2-db bench`, or `… bench -- quick`
for a smaller N. Each configuration runs in its own `alchemy dev` fixture.

## A. Measured locally (emulated; this machine only)

- **Setup.** AMD Ryzen 9 8945HS, 16 logical CPUs, Node 24.19.0. Each
  configuration ran in its own `alchemy dev` (2.0.0-beta.87) process using
  workerd with local R2 and Queue simulators. Client and server shared the
  machine.
- **Workload.** N=400, 128-byte values, keys in one routing segment (one
  shard).
- **What the latencies are.** Latencies are client-observed localhost HTTP
  round-trips through the API Worker and the DO, with the emulator's local
  storage behind them.
- **What the counts are.** Operation counts come from a `CountingStore` that
  wraps the R2 binding in the owner DO, in the snapshot reader and in the
  compaction consumer. DO counters are kept by the DO itself.

### Writes (owner R2 ops per phase)

| config | workload | ops/s | p50 / p95 / p99 ms | commits | avg batches per group | R2 Class A | Class A per logical write | DO SQLite writes |
|---|---|---:|---|---:|---:|---:|---:|---:|
| group-2ms (default) | point write, c=1 (200) | 45.8 | 21.1 / 24.7 / 40.1 | 200 | 1.0 | 406 | 2.03 | 3 |
| no-group | point write, c=1 (200) | 56.3 | 17.1 / 20.3 / 36.8 | 200 | 1.0 | 406 | 2.03 | 3 |
| group-10ms | point write, c=1 (200) | 32.8 | 30.5 / 33.3 / 51.5 | 200 | 1.0 | 406 | 2.03 | 3 |
| group-2ms (default) | point write, c=32 (400) | 629.2 | 46.2 / 73.1 / 77.7 | 29 | 13.8 | 58 | 0.145 | 0 |
| no-group | point write, c=32 (400) | 427.1 | 70.6 / 82.9 / 85.9 | 52 | 7.7 | 104 | 0.26 | 0 |
| group-10ms | point write, c=32 (400) | 775.4 | 35.9 / 58.5 / 64.8 | 17 | 23.5 | 34 | 0.085 | 0 |
| small-blocks (64 KiB flush) | point write, c=32 (400) | 414.5 | 69.4 / 107.7 / 107.9 | 51 | 8.0 | 103 | 0.26 | 0 |
| group-2ms (default) | 10-op batch, c=8 (100 batches) | 241.6 | 32.6 / 49.3 / 53.0 | 22 | 4.6 | 44 | 0.044 per op | 0 |
| no-group | 10-op batch, c=8 (100) | 164.2 | 45.4 / 67.5 / 67.9 | 39 | 2.6 | 80 | 0.08 per op | 1 |
| group-10ms | 10-op batch, c=8 (100) | 237.3 | 32.2 / 34.1 / 34.3 | 13 | 7.7 | 26 | 0.026 per op | 0 |

What the write numbers show:

- **The protocol floor.** Every group costs exactly one WAL PUT plus one
  conditional commit PUT, so 2 Class A operations. The c=1 runs show that
  floor: 2.03 per write, where the 0.03 is periodic checkpoints (checkpoint
  PUT plus head hint).
- **Batching.** Under concurrency, group commit amortizes those 2 operations.
  The 10 ms window cut Class A per write from 0.26 to 0.085 versus no window
  at c=32. It raised serial (c=1) latency from about 17 ms to about 30 ms,
  because a lone write waits out the window.
- **A natural pipeline effect.** `no-group` still batched (7.7 writes per
  group) because new requests queue up while one publication is in flight.
- **Flush pressure.** `small-blocks` flushes every 64 KiB. Flush commits share
  the serial publication chain with write commits, which lowers group sizes
  and throughput in that run.
- **SQLite writes per mutation: 0.** The only SQLite writes were the shard
  binding row and one checkpoint hint per checkpoint (3 per 200 writes at
  c=1). `alarmsSet` (each `setAlarm` is billed as one row written) was 0–5
  per phase.
- **Buffers stayed bounded.** Peak pending bytes were 4.7–11.8 KB. Peak
  memtable size before flush was at most 249 KB.

### Flush and compaction

Each `flush + compaction` phase flushed the hot tail and then ran one L0→L1
merge through the Queue.

| config | owner R2 (A / B) | compaction worker R2 (A / B) | worker bytes read / written | wall ms |
|---|---|---|---|---:|
| group-2ms | 4 / 2 | 1 / 2 | 248 KB / 248 KB | 115 |
| small-blocks | 4 / 2 | 1 / 8 | 259 KB / 258 KB | 127 |

- **Owner cost.** Flush is an SST PUT, a receipt-segment PUT and a commit. The
  install is one commit plus a HEAD and one ranged tail GET to validate the
  candidate output.
- **Read-ahead.** The compaction worker streams its inputs with 1 MiB ranged
  reads. Before read-ahead was added, the same job did one ranged GET per
  4 KiB block, which was 60 Class B operations. Read-ahead brought that down
  to 2.

### Reads

400 reads per row at c=16 for point reads; 40 scans of 100 rows at c=4.

| config | workload | ops/s | p50 / p95 / p99 ms | R2 Class B | DO requests |
|---|---|---:|---|---:|---:|
| group-2ms | owner point read, cold DO cache | 2954 | 4.8 / 9.4 / 12.2 | 15 | 401 |
| group-2ms | owner point read, warm | 3252 | 4.5 / 8.6 / 10.3 | 0 | 401 |
| small-blocks | owner point read, cold (1 KiB blocks, more L0) | 2722 | 4.5 / 14.0 / 16.5 | 58 | 401 |
| group-2ms | snapshot point read (independent reader, cold) | 2749 | 3.5 / 6.9 / 54.7 | 83 | 1 (status only) |
| group-2ms | owner scan, limit 100 | 1659 | 1.8 / 6.9 / 7.1 | 0 | 41 |
| group-2ms | snapshot scan, limit 100 (reader, cold) | 624 | 2.5 / 43.6 / 43.7 | 73 | 1 |
| group-2ms | idempotent retries (dedup hits) | 2752 | 5.0 / 8.7 / 10.7 | 0 | 201 |

- **Snapshot reads bypass the owner.** They made zero DO requests. Their R2
  reads cover manifest discovery and refresh, which probes the next commit
  slot at most once per second, the published WAL tail, SST tails and blocks.
- **Caching.** Repeated reads of immutable ranges hit the cache.
- **Dedupe hits cost no R2 operations.** Receipts are served from memory,
  which was rebuilt from R2 at open.

## B. Cost projection (derived, not measured)

The list prices below come from the Cloudflare pricing pages, which were last
updated 2026-10-30 (R2) and 2026-11-13 (Durable Objects):

- **R2 Class A:** $4.50 per million. This includes conditional PUTs, and
  counts even when one fails with 412.
- **R2 Class B:** $0.36 per million.
- **R2 deletes:** free.
- **DO requests:** $0.15 per million. Alarm invocations count as requests.
- **DO SQLite rows written:** $1.00 per million. Each `setAlarm` counts as one
  row written.

The projection multiplies the operation counts measured above by these prices.
It does not include the free tiers, storage, Worker requests, or DO duration.

| per 1 M logical point writes | R2 Class A | ≈ R2 $ | DO requests $ | SQLite rows $ |
|---|---:|---:|---:|---:|
| serial (c=1, no batching possible) | 2.03 M | $9.14 | $0.15 | ≈ $0.02 |
| c=32, no window | 0.26 M | $1.17 | $0.15 | ≈ 0 |
| c=32, 2 ms window | 0.145 M | $0.65 | $0.15 | ≈ 0 |
| c=32, 10 ms window | 0.085 M | $0.38 | $0.15 | ≈ 0 |

A per-mutation DO SQLite journal would add at least one row write per mutation
(≥ $1.00 per million) on top of these costs, and the R2 operations would
remain. This baseline avoids that cost.

## C. What this does NOT tell you about production

- **Latencies are not production latencies.** Local R2 PUTs take
  sub-millisecond time on local disk. Production R2 PUT latency (often tens of
  ms) adds directly to commit latency. It would also widen batching
  opportunities, so the group sizes measured here are not predictive.
- **DO duration cost is unmodeled.** It depends on how long the owner stays
  awake waiting on R2, which local runs do not represent.
- **Concurrency has a ceiling.** One shard means one serial publication
  chain. Throughput beyond one shard's commit rate needs more shards.
- **Single runs.** Each cell ran once, with no confidence intervals. The p99
  values come from at most 400 samples and are noisy.
- **No eventual-consistency or network effects.** The emulator does not model
  them. These numbers do not validate R2's production conditional-write
  behavior.

## D. Saturation sweep (`pnpm --filter @slate/lsm-r2-db max-throughput`, measured locally)

Closed-loop clients; 4 s measured window per cell (0.5 s warm-up); concurrency raised until two steps add < 5%. Raw: `results/max-throughput.json`.

| workload | peak | at | p50 / p99 ms | machine CPU busy |
|---|---:|---|---|---:|
| point writes | **1,335 writes/s** | 1 shard, c=64, 10 ms window (2 ms window: 1,210/s at c=256) | 40 / 114 | 9% |
| 10-op atomic batches | **704 batches/s ≈ 7,040 keys/s** | 4 shards, c=256, 10 ms window | 203 / 294 | 9% |
| owner point reads (warm) | **3,816 reads/s** | 4 shards, c=32 | 6.9 / 59 | 13% |

Spreading writes over 2 or 4 shards did not raise the ceiling (peaks 1,068/s and 1,056/s), and beyond the peak throughput fell while p99 climbed. With machine CPU at ~10% of 16 cores and the single workerd main thread observed in uninterruptible disk wait (`D` state), the limit is the local emulator's single-threaded runtime doing synchronous storage I/O (DO SQLite + the local R2 simulator's SQLite/blob files), not this engine's per-shard commit chain and not the CPU. On Cloudflare each Durable Object runs independently, so these numbers say nothing about production per-shard or multi-shard throughput.
