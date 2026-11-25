# cloudflare-slate

A local-only research workspace with three distinct layers:

| module | what it is | depends on |
|---|---|---|
| [`packages/lsm-r2-db`](packages/lsm-r2-db) (`@slate/lsm-r2-db`) | **The database.** An application-agnostic, SlateDB-style ordered KV LSM whose only durable authority is an object store with create-if-absent (R2, S3, or memory). Single-writer shards, atomic idempotent batches, MVCC snapshots, lease-protected R2-direct readers, compaction, GC, fenced metadata-history reclamation, consumer cursors and opt-in retention. Adapters: R2, S3, memory. Hosts: Cloudflare (Durable Objects + Queues) and an in-process `Database`. | nothing in this repo |
| [`packages/lake-iceberg`](packages/lake-iceberg) (`@slate/lake-iceberg`) | **Generic Apache Iceberg facilities.** A hand-rolled REST catalog (pointer chains in object storage; Worker/DO and Node hosts; OAuth2, revocation, namespace scopes, explicit credential issuers), Parquet writers (TypeScript and Rust→wasm), Avro manifests, an appender with rewrite (compaction) commits, snapshot expiry and file cleanup, a generic DB-cursor → Iceberg exporter, and **lake-compute**: a Rust gRPC container (DataFusion + arrow-rs) for Parquet rewrite and SQL, with a gRPC-web TS client and a container-backed DO + R2 gateway ([docs/lake-compute.md](docs/lake-compute.md)). | `@slate/lsm-r2-db` public API |
| [`apps/product-analytics-poc`](apps/product-analytics-poc) (`@slate/product-analytics-poc`) | **A PostHog-style proof of concept** on top of both: event capture, continuous export coordinator, fresh queries (Iceberg ∪ DB tail), identity merges, tail eviction policy, layout/compaction benchmarks. Not a PostHog replacement; no UI. | both packages |
| [`hosts/rivet`](hosts/rivet) (optional) | The same engine hosted as Rivet actors on a local Docker swarm with RustFS (S3). | `@slate/lsm-r2-db` |

Dependency direction is enforced: **POC → lake → DB**, and the DB imports nothing
above it (`scripts/check-boundaries.ts`, run by `pnpm test`).

> **Local emulation only.** Nothing is deployed or deployable as-is. Stacks run
> only under `alchemy dev` (workerd plus local R2/Queue/DO simulators, local
> state) or Miniflare via `@cloudflare/vitest-plugin`. No Cloudflare account or
> credentials are needed or read: the launcher scrubs the environment, isolates
> `HOME`, sets `CI=true`, refuses to run with a `.env*` file present, and every
> `alchemy.run.ts` throws unless that launcher started it. `pnpm deploy` refuses.
> The Cloudflare R2 temporary-credential issuer is exercised only against a
> mocked API.

Where things run: [docs/runtime-placement.md](docs/runtime-placement.md) (Workers/DOs for everything that can run there, the Rust lake-compute container for the rest, Node only for local orchestration).
Design: [docs/architecture.md](docs/architecture.md) (DB),
[docs/analytics-iceberg.md](docs/analytics-iceberg.md) (lake + POC),
[docs/unit-economics.md](docs/unit-economics.md) (costs). Measurements:
[docs/benchmark.md](docs/benchmark.md), [docs/benchmark-parquet.md](docs/benchmark-parquet.md),
[docs/rivet.md](docs/rivet.md), `results/*.json`.

## Install

Node 24+, pnpm 11, Linux or macOS. Versions are pinned and `pnpm-lock.yaml` is committed.

```sh
pnpm install --frozen-lockfile
```

## Commands

| command | what it does |
|---|---|
| `pnpm test` | typecheck the workspace, module-boundary check (+ its tests), then every package's tests |
| `pnpm test:db` / `test:lake` / `test:analytics` | one layer's tests (Node unit + workerd) |
| **engine only** (`pnpm --filter @slate/lsm-r2-db …`) | needs no RustFS, DuckDB, Python, catalog or Parquet codec |
| `… dev` | persistent engine-only stack at http://127.0.0.1:1337 (prints a local dev admin token) |
| `… demo` | client demo against a temporary engine stack (or `SLATE_TOKEN=… pnpm … demo -- <url>`) |
| `… example` | the non-analytics consumer: a document store with a secondary index on `Database` |
| `… test:e2e` | process-level recovery: SIGKILL the runtime mid-write, delete DO SQLite, restart, verify |
| `… lifecycle-bench` | lease / history-reclamation / recovery / pinned-storage overheads → `results/lifecycle.json` |
| `… bench`, `max-throughput`, `restart-check`, `s3-check` | earlier engine experiments |
| **analytics POC** (`pnpm --filter @slate/product-analytics-poc …`) | |
| `… demo` | analytics Alchemy stack: capture over HTTP, automatic export to Iceberg (no manual call), exactly-once check, tail eviction, auth refusal → `results/analytics-demo.json` |
| `… stack up` / `down` | local RustFS + the TS Iceberg catalog (Node host) + a Python container used only for PyIceberg interop checks |
| `… lake e2e [n]` / `bulk <table> <n>` / `query <table>` / `layout [n] [batch]` | zero-Python data path on RustFS; `layout` = small-file export layout → clustered compaction → maintenance, with before/after query bytes and requests |
| `… parquet-bench` | TS vs Rust→wasm Parquet writers |
| **lake** (`pnpm --filter @slate/lake-iceberg …`) `wasm:build` | rebuild the Rust→wasm Parquet writer |
| `… compute:test` / `compute:image` | Rust lake-compute tests (incl. native gRPC) / build its Docker image |
| `… test:container` | opt-in: lake-compute as a container-backed DO under Miniflare (currently blocked locally, see docs/lake-compute.md) |
| `pnpm --filter @slate/product-analytics-poc stack compute-up` then `… lake compute-layout [n]` | run the container (2 vCPU / 8 GiB) and compare Node vs Rust compaction and DuckDB vs DataFusion queries |
| **rivet** (`pnpm --filter @slate/lsm-r2-db-rivet-host …`) `up` / `bench` / `max` / `down` | optional Rivet host |

## Public engine API (summary)

Everything is Effect 4 (`effect@4.1.4`): operations return `Effect`s with typed,
schema-backed errors (`SlateError`, `StorageError`), resources (engines, leases,
read sessions) are scoped, and dependencies are services/layers
(docs/effect-migration.md).

```ts
import { Database, memStore, utf8 } from "@slate/lsm-r2-db";   // also r2Store / s3Store adapters
import { createSlateHandler, ShardOwner, shardClient } from "@slate/lsm-r2-db/cloudflare";
import { Effect } from "effect";

const program = Effect.gen(function* () {
  const db = yield* Database.open({ store: memStore(), shards: 4 });           // scoped
  const r = yield* db.write([{ kind: "put", key: utf8("users/doc/1"), value: utf8("{}") }], "req-1"); // atomic, idempotent
  yield* db.get(utf8("users/doc/1"), r.seq);                                    // read-your-writes via receipts
  yield* db.scanPrefix(utf8("users/doc/"), { limit: 100 });                     // ordered, one consistent seq
  const snap = yield* db.snapshot(r.shard, 60_000);                             // durable snapshot lease
  const s = yield* db.openRead(r.shard, { snapshotId: snap.id });               // leased R2-direct read session (scoped)
});
Effect.runPromise(Effect.scoped(program));
// ShardEngine (per shard): write/get/scan, createSnapshot/renew/release,
//   acquireReadLease/renewReadLease/releaseReadLease, registerCursor/consumerPlan/advanceCursor/dropCursor,
//   changes({from,to,prefix}), setRetentionPolicy/dropRetentionPolicy (opt-in),
//   flush/checkpointNow/planCompaction/installCompaction/gc/reclaimHistory/maintain, status
// Worker side: shardClient(env, shard).write(ops) — DO RPC as a typed Effect.
```

Cloudflare hosts compose `createSlateHandler({ routes, passthrough })` (routes are
`effect/http` `HttpRouter` layers) and export `ShardOwner`;
the engine API (`/v1/batch`, `/v1/kv/<key>`, `/v1/scan`, `/v1/snapshots`, `/v1/leases`,
`/v1/changes`, `/v1/published`, `/admin/<shard>/…`) requires a bearer token whose
SHA-256 is listed in `SLATE_API_TOKENS` (roles read < write < admin; unset = all
refused). `/test/…` hooks additionally require `TEST_HOOKS=1`.

## Guarantees (as implemented and tested locally)

- **Durability (R2-authoritative).** A write is acknowledged only after its WAL
  object exists and the next numbered commit record was created with
  create-if-absent. Everything acknowledged — data, deletions, snapshot and
  reader leases, cursors, policies, dedupe receipts — is recoverable from the
  object store alone; DO SQLite holds only a binding row and a checkpoint hint
  (0 SQLite writes per mutation).
- **Per-shard atomicity and order;** no cross-shard transactions, no global snapshot.
- **MVCC and readers.** Snapshot leases pin versions through compaction; reader
  leases pin a view's files through GC. A long or paused read stays protected
  (auto-renewing) or fails with `LeaseExpired` and must reopen — never a silent
  partial view. Leases survive owner replacement.
- **Idempotency** within `dedupeWindowMs`, across crashes and DO-state loss.
- **Fencing.** Owner epochs via the commit chain; metadata history is reclaimed
  behind a create-if-absent floor, and a stalled publisher that lands in
  reclaimed history is fenced instead of acknowledged.
- **Data retention.** Live keys are kept until explicitly deleted. Consumer
  cursors never cause deletion; only an explicitly installed retention policy
  evicts (and never what a live snapshot or an unread cursor needs).

## Layout

```
packages/lsm-r2-db/    src/core (engine), src/adapters (r2, s3, memory), src/cloudflare (ShardOwner, API, auth),
                       src/database.ts, src/client.ts, alchemy.run.ts (engine-only stack), examples/, scripts/, test/
packages/lake-iceberg/ src/catalog (core, worker, server, credentials, config), iceberg.ts, export.ts, parquet*.ts,
                       avro.ts, rest.ts, compute.ts (gRPC-web client), compute-container.ts (DO + R2 gateway),
                       wasm-parquet-writer/ (Rust), compute/ (Rust gRPC service, Dockerfile), test/
apps/product-analytics-poc/  src (schema, events, exporter, coordinator, fresh-query, identity, worker),
                       alchemy.run.ts (analytics stack), scripts (demo, lake, analytics, parquet-bench), py/ (interop only), test/
hosts/rivet/           optional Rivet + RustFS host
scripts/check-boundaries.ts   module-boundary enforcement;  docs/, results/
```

## Limitations

See the "Remaining limitations" sections in [docs/analytics-iceberg.md](docs/analytics-iceberg.md)
and [docs/unit-economics.md](docs/unit-economics.md). In short: everything is
local emulation (fault tests inject failures; no real R2 latency, partitions or
DO duplicate-instance behavior); the Cloudflare credential issuer is verified
against the documented API shape with mocks only; compaction is a simple
L0→L1 scheme; static routing cannot reshard; fresh queries cut each shard
independently (no global snapshot).
