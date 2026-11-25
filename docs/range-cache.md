# Persistent range cache (Phase 1)

The owner Durable Object can keep immutable R2 ranges (SST tails and blocks)
in its own SQLite, so a restarted owner answers reads without going back to R2.
R2 stays the only authority. The cache is **opt-in and off by default**: no
deployment enables it. Worker readers and the Rivet host use no tier.

Everything below was measured locally: in process (Node, with `node:sqlite`
standing in for DO SQLite and simulated R2 latency), and under `alchemy dev`
(workerd with emulated DO SQLite and R2). Production replication, output-gate
latency, placement and real R2 latency are **not verified**.

## Design in one picture

```
read ─► RAM (decoded LRU, synchronous) ─► local tier: DO SQLite getSync ─► range source ─► R2
             │ hit: no tier work                 │ hit: 1 row read, no writes      │ (lease guard outermost
             │   (no tier: exactly as before)    │                                 │  for reader sessions)
             └─ admission (core) offers verified bytes ─► bounded queue ─► one-shot background batch
```

- **Core (platform-neutral)** decides what is offered (admission) and tags each
  read with an intent: point, scan (the first blocks of a scan), bulk (the rest
  of a scan) or compaction. See `core/ranges.ts` and `core/tables.ts`.
- **Host adapter** (`cloudflare/range-cache.ts`) stores, bounds and evicts.

## Configuration (`SLATE_RANGE_CACHE`, JSON)

| Key | Default | Notes |
|---|---|---|
| `enabled` | `false` | Opt-in. |
| `schedule` | `background` | One-shot timer while the queue holds work. `alarm` is kept for comparison. |
| `syncProbe` | `none` | Experimental: `tails` / `all` let the synchronous fast path read SQLite. |
| `admission.policy` | `meta-repeat` | Also `all`, `second-fetch`, `meta-second`. |
| `admission.repeat` | 2 | Logical accesses (RAM hits included) before a block is offered. |
| `admission.wal` | `false` | WAL objects are short-lived; the owner never reads them through the cache. |
| `schema` | `single` | WITHOUT ROWID tree (1 billed row per insert); `rowid` is kept for comparison. |
| `capBytes` | 512 MiB | Logical cached bytes, all classes. |
| `metaBytes` / `walBytes` | 64 MiB / 0 | Soft class budgets. Data gets the rest; borrowing is allowed while under the cap. |
| `maxDatabaseBytes` | 1 GiB | Real SQLite size guard (all tables, overhead, free pages); the platform limit is 10 GB. |
| `queueBytes` / `queueEntries` | 4 MiB / 4096 | In-memory, lost on restart; excess is dropped. |
| `batchEntries` / `batchBytes` | 256 / 1 MiB | One `transactionSync` per batch. |
| `flushDelayMs` | 1000 | Delay before the one-shot batch. |
| `maxEntryBytes` | 1 MiB | SQLite rows are limited to 8 MB. |
| `cleanupPerBatch` / `cleanupQueue` | 16 / 1024 | Cleanup after GC. |
| `shortScanBlocks` (core) | 4 | Blocks per scan iterator before reads turn `bulk`. |

**Why a 64 MiB / 448 MiB split.** Tails are 2.4% of SST bytes at 4 KiB blocks
(1.6% at 16 KiB, 1.3% at 64 KiB; measured). So 64 MiB of tails covers about
2.6 GB of tables, and the rest of the cap holds data blocks.

## Decision log (Phase 1)

| # | Decision | Status | Evidence |
|---|---|---|---|
| D1 | Seam A (synchronous local tier inside `TableReader`) plus seam B (async immutable range source, pass-through) | Done | Fast path unchanged with the no-op tier. |
| D1.2 | `syncProbe` none / tails / all, configurable, with the no-repeat memo | **Experimental; `none` by default** | Node: `all` saves about 22% CPU and lowers p99 after restart. workerd: p50 and CPU 8–14% better, no gain under steady load, write p99 about +10 ms (spread overlaps). `tails` ≈ `none`. |
| D5 | Reader sessions check their lease on every read, wherever the bytes come from | Done | Lifecycle test fails without the fix. |
| D2 | Tier in the owner DO's own SQLite, rebuildable tables, no-op elsewhere | Done | – |
| D2.1 | Background one-shot batches by default; alarm kept as an option | Done | Same lag and fill. Alarm set 2–3× more alarms (each a billed, gated write), ran maintenance more often, and had worse steady write p99 (102 vs. 78 ms). |
| D3 | Admission `meta-repeat` (D) by default; A, B and C available | Done | Only D persists a small hot set that RAM never evicts (restart R2 GETs 2,740 → 46 uniform, 1,827 → 771 hot). It matches B/C when the working set exceeds RAM, and writes fewer rows than A when blocks are read once. |
| D3.1 | FIFO by object; 512 MiB cap; meta/data/wal budgets with borrowing; GC-driven cleanup | Done | Tests cover the bounds, borrowing, cleanup after compaction+GC, and the size guard. |
| D3.2 | Schema `single` (WITHOUT ROWID) | Done | workerd: **1.03 billed rows per insert vs. 2.03** for rowid plus index (including object rows); 1 row read per hit in both. |
| D4 | Compaction bypasses both tiers; scans past `shortScanBlocks` are `bulk` (use hits, fill nothing); tails always admissible | Done | Long scans cost about 60 extra GETs per 20k reads and left hot entries in RAM. |
| D4.1 | Bug fix: a scan's merge read ahead about 1,024 versions per source | Done | 20-key scan at 4 KiB blocks: 19.8 → 1.75 GETs, 83 → 7.5 KB, p50 260 → 25 ms. |
| D5.1 | Block size stays 4 KiB | Recommendation; no change | See "Block size" below. |
| D6 | Benchmarks, fault and lifecycle tests | Done locally | Production validation is listed below. |

## Measurements

### Admission (`results/admission-bench.json`)

In process, 100k keys, 20k operations per case, first run then restart. The
table shows R2 GETs on the restart (lower is better) and rows written over both
phases.

| Case | none | A all | B second-fetch | C meta-second | **D meta-repeat** |
|---|---|---|---|---|---|
| Working set < RAM, uniform | 2,740 / 0 | 7 / 2,855 | 2,740 / 0 | 2,734 / 12 | **46 / 2,852** |
| Working set < RAM, hot | 1,827 / 0 | 471 / 2,359 | 1,827 / 0 | 1,821 / 12 | **771 / 1,511** |
| Working set > RAM, uniform | 14,805 / 0 | 7 / 2,858 | 80 / 2,914 | 74 / 2,924 | **58 / 2,919** |
| Working set > RAM, hot | 8,417 / 0 | 471 / 2,368 | 997 / 1,511 | 991 / 1,521 | **963 / 1,557** |
| Working set > RAM, short scans | 3,312 / 0 | 436 / 2,688 | 2,074 / 1,648 | 2,068 / 1,660 | **1,632 / 2,011** |
| Working set > RAM, hot + long scans | 7,720 / 0 | 892 / 1,073 | 949 / 1,004 | 943 / 1,016 | **929 / 1,015** |

- **Write p99 with a concurrent writer** (working set > RAM): none 57.7 ms,
  A 63.3, B 62.4, C 65.8, D 62.0. This is in process and noisy.
- **Cost model.** List prices, beyond included usage: R2 Class B
  $0.36/M; DO rows written $1.00/M, rows read $0.001/M, storage
  $0.20/GB-month.
  - A cached block pays back its write after about **6 hits** (2.8 hits for
    rows only: 1.03 rows at $1/M vs. $0.36/M per GET).
  - In a short two-phase test, caching costs more in dollars than it saves
    unless the working set exceeds RAM. Over a long life (many restarts or
    evictions) the writes amortize.

### Durable Object (workerd, `results/range-cache-bench.json`)

One shard, 30k keys, 2 MiB RAM, 12 ms simulated R2 GET latency, medians of 2
runs. Client latency includes about 6–8 ms of local HTTP.

| Phase | no tier | A | C | **D** | D rowid | D alarm |
|---|---|---|---|---|---|---|
| Cold restart: R2 GETs | 2,937 | 1,216 | 2,180 | 1,920 | 1,921 | 1,919 |
| Warm restart: R2 GETs | 2,937 | 0 | 248 | 162 | 162 | 162 |
| Warm restart: CPU per op (ms) | 1.00 | 0.58 | 0.58 | 0.55 | 0.54 | 0.58 |
| Steady, 400 reads/s + 4 writers: read p50 / p99 (ms) | 32 / 105 | 12 / 73 | 13 / 78 | 13 / 69 | 13 / 66 | 13 / 72 |
| Steady: write p50 / p99 (ms), about 3k writes | 36 / 112 | 24 / 83 | 24 / 78 | 25 / 78 | 25 / 90 | 25 / 102 |
| Steady: alarms set | 7 | 9 | 9 | 12 | 9 | 32 |
| Billed rows per insert | – | 1.03–1.25 | 1.03–1.13 | 1.03–1.15 | **2.03–2.15** | 1.03–1.16 |
| Persistence lag p99 (ms) | – | 1,032 (cold 3,180) | 1,016 | 1,018 (cold 2,021) | 1,044 | 1,018 |
| Idle 5 s: cache timers / armed at end | – | 0 / no | 0 / no | 0 / no | 0 / no | 0 / no |

- **No R2 writes from caching.** A read-only pass with the tier enabled has
  R2 Class A = 0 (asserted in tests).
- **No writes on hits.** A hit pass has 0 SQLite rows written (asserted).

### Block size (`results/block-bench.json`, in process, 4 MiB RAM)

| | 4 KiB | 16 KiB | 64 KiB |
|---|---|---|---|
| Tail bytes per table (share of SST) | 47 KB (2.4%) | 30 KB (1.6%) | 26 KB (1.3%) |
| Point read: bytes per op / CPU µs | 3.1 KB / 88 | 11.4 KB / 138 | 37.9 KB / 271 |
| Hot reads: GETs per op / p50 | **0.43 / 0.016 ms** | 0.64 / 12.3 ms | 0.57 / 12.7 ms |
| Short scan (20 keys): GETs / bytes / p50 | 1.75 / 7.5 KB / 25 ms | 1.02 / 16.7 KB / 13 ms | 0.71 / 45.8 KB / 15 ms |
| Long scan (100k keys): GETs / time | 4,768 / 58.5 s | 1,291 / 15.9 s | **183 / 2.4 s** |
| Cache rows written per cached MiB | 260 | 68 | 21 |
| Write + flush CPU / compaction CPU (ms) | 914 / 269 | 621 / 234 | 544 / 245 |

**Recommendation: keep 4 KiB as the default.** Point reads and hot sets favour
small blocks: 3–12× less transfer and CPU per point read, and a hot set that
fits RAM at 4 KiB doesn't at 16 KiB. Long scans are latency-bound because they
fetch one block per GET in sequence. The fix for that is read-ahead for `bulk`
scans (multi-block ranged GETs, as compaction already does), not bigger
blocks. That is a follow-up, not part of this change. Existing SSTs are
unaffected either way: block size is per table.

## Correctness and failure behaviour (tested)

- **Corruption.** Corrupt bytes (truncated, random, or a wrong sha256) are
  dropped and re-read from R2, on both the synchronous and async paths. The
  good bytes are re-offered whatever the policy, and the bad row is deleted and
  replaced in one batch.
- **Tier failures** (a throwing `getSync` or `offer`, a failed batch) never fail
  a read. A failed batch rolls back and is counted.
- **Cache pressure never holds back the engine.** The queue drops new offers
  when full, and GC cleanup beyond its bound is left to FIFO eviction.
- **Leases.** Reader sessions check their lease on every read. The owner's
  local copies don't depend on R2 objects still existing. Ranges of retired
  tables are removed only after GC deleted those tables, which happens only
  once no lease, snapshot or view needs them.
- **Restart.** The queue and timer are discarded; the tables persist and serve
  hits.
- **Idle.** Nothing is scheduled once the queue is drained. GC of objects that
  were never cached (most are WAL files) creates no work.

## Not verified locally (needs production validation)

- **Output-gate latency.** `sql.exec` has no unconfirmed option, so every
  batch is output-gated. In production, replies sent while a batch is being
  confirmed wait for replicated confirmation. The local confirmation cost is
  near zero, so this needs a measurement on Cloudflare.
- **Unconfirmed write failures.** Per the docs, a write that fails to confirm
  resets the object and discards its outgoing messages. A failed cache batch
  would therefore affect in-flight requests, and this can't be contained in the
  tier.
- **Real latencies.** Real R2 latency and its variance, and real DO SQLite read
  latency (`getSync` µs) and CPU.
- **Billing.** Billed rows and storage on a real account. Local counters
  match the documented rules: index rows count.
- **`syncProbe` production default:** pending the above.
