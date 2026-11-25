# cloudflare-slate

This is a local-only research prototype of a SlateDB-style ordered key-value
LSM, built from Cloudflare primitives:

- one Durable Object owns each shard and is its single writer;
- immutable WAL and SST objects, plus numbered create-if-absent commit
  records, live in R2;
- an independent R2-only reader serves snapshot reads;
- compaction runs as a bounded, idempotent Queue job.

It is written in TypeScript. Infrastructure is defined with Alchemy (v2 beta).
Process orchestration uses Effect, while the core algorithms are plain,
independently testable TypeScript.

> **Local emulation only.** Nothing here is deployed or deployable as-is. The
> stack runs only under `alchemy dev` (workerd plus local R2/Queue/DO
> simulators, `dev:`-prefixed local resource ids, a local state file) or the
> Workers Vitest integration (Miniflare). No Cloudflare account or credentials
> are needed or read. The launcher scrubs the environment, isolates `HOME`,
> sets `CI=true`, and refuses to run if a `.env*` file is present.
> `alchemy.run.ts` throws unless the local launcher started it. This is not a
> production-ready database.

Read [docs/architecture.md](docs/architecture.md) for the publication,
fencing, recovery, snapshot, compaction and GC design. Measured numbers are in
[docs/benchmark.md](docs/benchmark.md).

## Requirements and install

- Node 24+ and pnpm 11 on Linux or macOS. The e2e scripts use POSIX process
  groups.
- Dependency versions are pinned exactly, and `pnpm-lock.yaml` is committed.

```sh
cd /home/agent/code/cloudflare-slate
pnpm install --frozen-lockfile
```

## Commands

| command | what it does |
|---|---|
| `pnpm typecheck` | `tsc` over src, tests, scripts and the Alchemy stack |
| `pnpm test:unit` | Node: codecs (varint/CRC/SST/Bloom/WAL), commit-chain fold and checkpoint validation, retention rules, and a 12-seed randomized model on an in-memory store |
| `pnpm test:workers` | workerd via `@cloudflare/vitest-plugin`: real emulated DO (SQLite), R2 and Queue. Covers the API, the decisive DO-state-loss recovery, crash points, lost acks, fencing, compaction via Queue (including duplicate delivery), alarms, GC/snapshot interleavings, backpressure, and the randomized model against emulated R2 |
| `pnpm test` | typecheck + unit + workers |
| `pnpm test:e2e` | process-level acceptance under `alchemy dev`: write batches, SIGKILL the runtime mid-write, delete only the test shard's DO SQLite files on disk, restart, verify. Writes `results/e2e-recovery.json` |
| `pnpm verify` | `pnpm test && pnpm test:e2e` |
| `pnpm dev` | persistent local fixture (instance `dev`) at http://127.0.0.1:1337. Emulator state persists in `.alchemy/local` |
| `pnpm demo` | runnable client example against a temporary fixture. Use `pnpm demo -- http://127.0.0.1:1337` to run it against `pnpm dev` |
| `pnpm restart-check [-- erase]` | stop and restart the persistent `dev` fixture and verify recovery. `erase` also deletes that shard's DO SQLite while the fixture is stopped. Stop `pnpm dev` first |
| `pnpm bench [-- quick]` | load and operation-count experiment across batching/flush/block settings. Writes `results/bench.{json,md}` |
| `pnpm analytics up` / `down` | local analytics stack: RustFS, the TypeScript Iceberg REST catalog (OAuth2 + vending) and a Python container used only for interop checks |
| `pnpm lake e2e [n]` / `bulk <table> <n>` / `query <table>` | the **zero-Python** analytics data path: engine ingest, TypeScript Parquet/Iceberg export (exactly-once), DuckDB (Node) queries. See [docs/analytics-iceberg.md](docs/analytics-iceberg.md) |
| `pnpm analytics auth-check <table>` / `catalog-crash` | PyIceberg interop checks against our catalog (roles, vending, SIGKILL under concurrent commits) |
| `pnpm rivet:up` / `rivet:bench` / `rivet:max` / `rivet:down`, `pnpm s3-check` | Rivet + RustFS variant and the RustFS CAS check (see [docs/rivet.md](docs/rivet.md)) |
| `pnpm reset` | delete all local emulator state (`.alchemy`, `.local`) |

Tests and benchmarks create their own isolated fixtures (`alchemy dev
--stage local-<instance>`, with distinct worker, bucket and queue names), so
they never touch the `dev` fixture or each other. Do not run the benchmark at
the same time as other CPU-heavy jobs.

### Demo against a persistent fixture

```sh
pnpm dev                                   # terminal 1
pnpm demo -- http://127.0.0.1:1337         # terminal 2
curl -X PUT --data-binary 'hello' http://127.0.0.1:1337/v1/kv/notes/1
curl 'http://127.0.0.1:1337/v1/kv/notes/1'
curl 'http://127.0.0.1:1337/v1/scan?prefix=notes/'
```

To restart: press Ctrl-C and run `pnpm dev` again. The R2 data, DO SQLite and
the Alchemy local state survive in `.alchemy/`. Recovery uses R2 only. The
SQLite hint is optional.

## HTTP API (API Worker)

Keys and values are UTF-8 by default. Add `?enc=base64`, or `"enc":"base64"`
in a batch body, for binary data. The routing segment is the part of the key
before the first `/`. Static routing maps `FNV-1a(segment) mod 4` to a shard.

| method & path | semantics |
|---|---|
| `POST /v1/batch` `{ops:[{op:"put",key,value}\|{op:"delete",key}], requestId?}` | Atomic single-shard batch. Returns a receipt `{shard, seq, gen, epoch, requestId, deduplicated}`. A batch that spans shards returns 400 |
| `PUT/DELETE /v1/kv/<key>` (header `Idempotency-Key` optional) | single-key write |
| `GET /v1/kv/<key>?minSeq=` | Current read through the owner. `minSeq` waits until that seq is published (read-your-writes) |
| `GET /v1/scan?prefix=\|start=&end=&limit=&after=&minSeq=` | Ordered range or prefix scan at one consistent seq. Use `nextAfter` to page; each page is a new view unless you use a snapshot |
| `POST /v1/snapshots {shard, ttlMs}` | Durable snapshot lease at the current committed seq, recorded in the R2 chain |
| `POST /v1/snapshots/<shard>/<id>/renew`, `DELETE /v1/snapshots/<shard>/<id>` | renew or release a lease |
| `GET /v1/snapshots/<shard>/<id>/kv/<key>`, `…/scan?…` | Fixed-snapshot read through the independent reader (R2 only, no DO). Returns 410 `SnapshotExpired` once the lease has expired or been released |
| `GET /v1/published/<shard>/kv/<key>?minSeq=` | latest published state from R2, with bounded staleness |
| `GET /v1/route?key=` | which shard a key routes to |
| `GET /admin/<shard>/status`, `POST /admin/<shard>/{flush,compact,gc,checkpoint,maintain,reset-counters}`, `GET/DELETE /admin/reader` | operations and instrumentation (unauthenticated: local-only) |
| `/test/<shard>/…` | test hooks (fault rules, clock offset, restart, erase local DO state). Enabled only when `TEST_HOOKS=1` |

Error codes:

| code | meaning |
|---|---|
| 400 `InvalidRequest` | malformed or invalid request |
| 422 `IdempotencyKeyReused` | same `requestId`, different contents |
| 503 `Backpressure` | write buffers full |
| 503 `Fenced` / `Ambiguous` / `Crashed` | retry with the same `requestId` |
| 409 `SequenceNotReached` | the requested `minSeq` is not available |
| 410 `SnapshotExpired` | the snapshot lease is gone |

## Guarantees (as implemented and tested locally)

- **Durability.** A write is acknowledged only after its WAL object exists in
  R2 and the next numbered commit record referencing it has been created
  conditionally (If-None-Match:\*). Every acknowledged write, deletion,
  snapshot lease and dedupe receipt can be recovered from R2 alone. DO SQLite
  holds only a shard-binding row and a checkpoint hint, and there are 0 SQLite
  writes per mutation.
- **Atomicity and ordering are per shard only.** Within a shard, batches are
  atomic and totally ordered by `seq`. There are no cross-shard transactions
  and no global snapshot.
- **MVCC.**
  - Snapshot leases (`ttlMs`, up to 24 h) pin versions through compaction.
  - Snapshot reads are stable across flushes, compactions and GC.
  - Reads of an expired or released snapshot fail explicitly.
  - Released snapshots may stay readable for up to the reader's manifest cache
    age, which is at most 1 s.
- **Idempotency.**
  - Within `dedupeWindowMs` (10 minutes by default, measured from the original
    commit), a retry with the same `requestId` and contents returns the
    original receipt, even across crashes and DO-state loss.
  - The same `requestId` with different contents fails.
  - A retry after the window may be applied again.
- **Session consistency.** Every receipt carries `{shard, seq}`, and
  `minSeq` enforces read-your-writes on the owner or on the published reader.
- **Fencing.** Each new incarnation claims an epoch through the commit chain.
  A stale writer cannot publish after a takeover. It observes `Fenced` and
  stops.

## Configuration

Set `SLATE_CONFIG` (JSON, merged over `defaultConfig` in
`src/core/types.ts`) to change any engine setting. The main ones:

| group | settings |
|---|---|
| SST layout | `blockBytes`, `tableBytes`, `bloomBitsPerKey` |
| group commit | `groupBytes`, `groupDelayMs`, `pipelineDepth` |
| buffers and flush | `maxPendingBytes`, `flushBytes`, `maxUnflushedBytes`, `backpressureWaitMs`, `idleFlushMs` |
| checkpoints and dedupe | `checkpointEvery`, `dedupeWindowMs` |
| compaction | `l0CompactTrigger`, `maxCompactionInputBytes`, `compactionReadaheadBytes`, `jobLeaseMs` |
| GC | `gcGraceMs`, `orphanGraceMs`, `orphanScanIntervalMs`, `maxGcDeletes` |
| snapshots | `defaultSnapshotTtlMs`, `maxSnapshotTtlMs` |
| cache | `cacheBytes` |
| limits | `maxKeyBytes`, `maxValueBytes`, `maxBatchBytes`, `maxBatchOps` |

The scripts pass `SLATE_CONFIG` through the Alchemy stack. The Vitest workers
pool uses the smaller sizes in `vitest.config.ts`.

## Layout

```
alchemy.run.ts        Alchemy stack (R2 bucket, Queue + consumer, DO namespace, API Worker); local-dev only
infra/topology.ts     shared binding names used by both alchemy.run.ts and vitest.config.ts
src/worker.ts         API Worker (HTTP routes, independent snapshot reader, queue handler)
src/shard-owner.ts    ShardOwner Durable Object + compaction queue consumer
src/core/             platform-agnostic engine: bytes, sst, log (WAL/receipts), manifest (chain/fold/checkpoints),
                      memtable, merge (MVCC/retention), tables (ranged reads/cache), view, engine, reader, compactor, store
src/client.ts         typed HTTP client used by the scripts
scripts/              local.ts (Effect-managed alchemy dev fixtures), dev, demo, restart, e2e-recovery, bench
test/unit/            Node tests; test/workers/ workerd integration tests; test/support/model.ts reference model
docs/                 architecture.md, benchmark.md; results/ = latest measured outputs
```

## Limitations and remaining gaps

- **Local emulation only.** Fault tests inject failures with an explicit
  `FaultStore` wrapped around the real emulated binding. They do not prove
  behavior under real partitions, real R2 latency or real DO
  duplicate-instance behavior. Benchmarks are local and are not production
  predictions.
- **Commit and checkpoint history is never deleted.** This keeps fencing
  sound. Metadata GC needs a durable low-water-mark protocol and is not
  designed here.
- **Compaction is simple.** It merges the oldest L0 tables into one L1
  sorted run, one job per shard at a time, and its inputs are capped. It does
  not do multi-level leveling, subcompactions or tiered sizing. Flush runs
  inside the owner, in the background.
- **GC relies on time.** Reader safety uses time-based grace (reader manifest
  age < `gcGraceMs`) plus a refresh-on-missing-object retry, not explicit
  per-reader leases. Grace periods assume roughly synchronized clocks.
- **Each owner cold start claims a new epoch.** That costs one Class A PUT
  plus recovery reads.
- **Job state is in memory.** After an owner restart, in-flight compaction
  attempts become stale and are re-planned. This is by design: their tokens
  belong to the old epoch.
- **There is no DO-journal fast-ack mode** (see architecture §1).
- **No auth, multi-tenancy or quotas.** The admin and test endpoints are
  unauthenticated. Static routing cannot reshard.
- **Values are buffered.** Values are capped at 256 KiB, batches at 1 MiB and
  1000 ops. A flush builds its SST in memory, bounded by `maxUnflushedBytes`.
