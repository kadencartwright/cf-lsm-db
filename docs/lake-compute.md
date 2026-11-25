# lake-compute: Rust container for the work Workers cannot do

`packages/lake-iceberg/compute` (crate `slate-lake-compute`) is a Rust gRPC
service for the data-heavy Iceberg work that cannot run inside a Worker or
Durable Object:

- **sorting and rewriting Parquet** (layout compaction);
- **SQL over Parquet ∪ in-memory rows** (fresh queries: cold Iceberg files plus
  the unexported DB tail).

Like the rest of `lake-iceberg`, it knows nothing about analytics. Callers pass
Iceberg schemas, file lists, sort keys and SQL.

It replaces the Node-only pieces identified earlier: DuckDB's Node bindings for
compaction reads and sorts, and for queries.

## Split of responsibilities

| | runs where | why |
|---|---|---|
| Manifest reading, file pruning, manifest writing, catalog commit, leases | TypeScript (Worker/DO or Node) | small metadata; needs the catalog and its fencing |
| Read + sort + write Parquet (`Rewrite`) | Rust container | CPU and memory heavy, multi-core |
| SQL over files + tail rows (`Query`) | Rust container (DataFusion) | needs a real query engine |

`Rewrite` commits nothing. It returns per-file Iceberg metrics:

- record count and size;
- per field id: column size, value count, null count, and lower/upper bounds;
- split offsets.

`IcebergAppender.rewrite(paths, { prebuilt, partition })` turns those metrics
into a manifest and makes the same `replace` commit the Node path makes. That
commit is guarded by `assert-ref-snapshot-id`, retries on a conflicting append,
and refuses if the row count would change.

## Interface (`proto/lake_compute.proto`)

- **`Rewrite(RewriteRequest) → RewriteResponse`**
  - input: input paths (and optional sizes), output dir, Iceberg schema, sort
    columns, row-group rows, max rows per file, zstd level;
  - output: written files with their metrics, plus I/O stats.
- **`Query(QueryRequest) → stream QueryChunk`**
  - input: SQL, plus named sources, each made of Parquet paths (with optional
    sizes) and/or NDJSON rows in Iceberg units;
  - output: streams NDJSON result rows, and the final chunk carries stats
    (rows, I/O, row groups pruned or matched).
- **`Health`**

Transport and access:

- **One port (50051), two protocols:**
  - native gRPC over HTTP/2 (h2c);
  - gRPC-web over HTTP/1.1 (`tonic-web`).
- **Clients:**
  - Node uses the TypeScript client (`@slate/lake-iceberg/compute`): gRPC-web
    over any `fetch`, with hand-encoded protobuf and no dependencies;
  - a Durable Object can pass `ctx.container.getTcpPort(50051).fetch` as that
    `fetch`.
- **Optional bearer token:** set with `COMPUTE_TOKEN`; `Health` is exempt.
- **Caller-known file sizes:** the caller already has them from manifests.
  Passing them skips one HEAD per file.

## Cloudflare mapping (from the Containers / inbound-TCP docs, Aug 2026)

- **Worker or Durable Object → container:** a container-backed Durable Object
  calls `ctx.container.getTcpPort(50051).fetch(...)`.
  - That path is HTTP. The docs don't say it supports HTTP/2, so the client uses
    gRPC-web.
  - Raw sockets are available through `getTcpPort(p).connect()`. Using them for
    native gRPC from JavaScript would need an HTTP/2 client in the Worker, which
    we don't have.
- **External gRPC clients → container:** the new inbound TCP `connect(socket)`
  handler (Spectrum → Worker → Durable Object → `getTcpPort().connect()`) pipes
  bytes, so native HTTP/2 gRPC works end to end. This is in beta per the docs.
- **Container → R2:** `src/compute-container.ts` implements this side.
  - `LakeComputeContainer` starts the service with `enableInternet: false`.
  - It points `S3_ENDPOINT` at `http://r2.internal`, and
    `interceptOutboundHttp("r2.internal", R2S3Gateway)` sends that traffic to an
    outbound handler.
  - The handler serves HEAD, ranged GET, PUT and ListObjectsV2 from R2 bindings.
  - The container holds no storage credentials, and can reach only the buckets
    mapped in `R2_GATEWAY_BUCKETS`.
  - The alternative is vended, prefix-scoped R2 credentials (see the catalog's
    `CloudflareR2TempCredentialIssuer`).
- **Instance size:** the local benchmarks pin the container to 2 vCPU / 8 GiB
  (`--cpus 2 --memory 8g`, DataFusion memory pool 6 GiB), roughly `standard-3`.

## Callers (see [runtime-placement.md](runtime-placement.md))

- **`Query`:** fresh queries. `POST /analytics/v1/query` runs in the analytics
  Worker (`apps/product-analytics-poc/src/fresh-query.ts`).
- **`Rewrite`:** the `LayoutCompactor` Durable Object, through
  `compactTable` (`src/compaction.ts`).
- **Node:** calls the service only from benchmarks.

## Local status

| path | status |
|---|---|
| Rust unit + native gRPC (HTTP/2) tests: `pnpm --filter @slate/lake-iceberg compute:test` | **pass** (3) |
| gRPC-web from Node against the Docker container, reading and writing RustFS | **works**: 10M compaction + 8 queries × 3 table states, results equal to DuckDB |
| Container-backed Durable Object under Miniflare (`test:container`, opt-in) | **blocked locally**: see below |

Under `@cloudflare/vitest-plugin` 1.7.0 (workerd 1.20261110.1, Docker 29.7.2),
`ctx.container.start()` behaves like this:

- it creates and starts the `cloudflare/proxy-everything` networking sidecar,
  which logs "Ingress listener accepting CONNECT";
- workerd then logs `kj/timer.c++:30: overloaded: operation timed out`;
- it never creates the application container;
- every `getTcpPort().fetch` fails with
  `connect(): Container ingress proxy is not running.`

This happens with and without egress interception and `enableInternet`. The
plugin ignored the `containerEngine` override, so I could not trace its Docker
API calls.

So the Durable Object and the R2 gateway are written and typechecked, but have
**not** run. The test (`test/container/compute.test.ts`) records the intended
checks:

- start;
- rewrite through the gateway;
- query of Parquet ∪ tail;
- a bucket outside the mapping is refused.

## Results: 10M events (`pnpm lake compute-layout 10000000`, `results/lake.json` → `compute_layout_10000000`)

**Setup**

- Two identical export-shaped tables: same seed, 40 appends of 250k rows, 1,240
  files, 857 MB.
- The Node path runs in-process on the 16-core host, with DuckDB on 8 threads.
- The Rust container is limited to **2 vCPU / 8 GiB**.
- The host was shared with other work (load average 2–10), so treat
  latencies as ±20%.

**Result equality.** Every query result was compared after normalisation
(timestamps reduced to their UTC day; rows sorted). All of these matched:

- DuckDB before compaction, after compaction and after maintenance;
- DataFusion at each of those three stages, against DuckDB.

An earlier `layout` "sameResults" only compared row counts. It now compares
full normalised results.

### Compaction (31 day partitions → 120 clustered files)

| | wall time | object-store requests |
|---|---:|---|
| Node: DuckDB read+sort, wasm writer, TS commit (16 cores) | **142.2 s** | 1,777 GET + 1,422 PUT |
| Rust container (2 vCPU) + TS manifest/commit, 2 days in flight | **30.5 s** | service: 2,511 GET, 120 PUT, 0 HEAD; driver: 1,777 GET, 1,302 PUT |

- The Rust path did the same data work 4.7× faster on 2 vCPU instead of 16
  cores. The service's own time summed to 24.6 s.
- The wall time is now bounded by the serialized TypeScript commits (29.5 s in
  total). These rewrite manifests and touch every manifest that still
  references the day's files.
- PUT counts are the same: 120 data files + 1,302 manifests/lists = 1,422.
- Both paths ended at 120 files and 843 MB after maintenance.

### Queries: DuckDB (Node, in-process, 8 threads) vs DataFusion (container, 2 vCPU)

Each DataFusion figure includes the gRPC-web round trip. The caller reads the
Iceberg manifests once per table state, prunes by day partition and `team_id`
bounds, and sends file paths and sizes. That costs 41–72 metadata GETs and
120–190 ms, and a Durable Object would cache it.

| team, query | DuckDB before → after | DataFusion before → after | requests after (DuckDB / DF) |
|---|---|---|---|
| median, trends 30d | 1,215 → 123 ms | 3,037 → 138 ms | 229 / **157** |
| median, trends 7d | 321 → 66 ms | 819 → **46 ms** | 116 / **44** |
| median, unique users 30d | 1,568 → 116 ms | 3,163 → 137 ms | 271 / **157** |
| median, funnel 30d | 1,206 → 114 ms | 10,548 → 548 ms | 229 / 1,037 |
| biggest, trends 30d | 1,252 → 240 ms | 2,830 → 600 ms | 553 / **481** |
| biggest, funnel 30d | 1,229 → 300 ms | 10,901 → 1,994 ms | 553 / 3,631 |

**Reading the table**

- **After compaction:** DataFusion on 2 vCPU is close to DuckDB on 8 threads
  for the simple queries, and needs **fewer requests**. R2 bills per request,
  so on R2 it is cheaper.
- **Bytes:** DataFusion reads somewhat more bytes (median trends 3.6 vs 2.5
  MiB). It coalesces ranges within 1 MiB and prefetches 64 KiB of footer.
- **Funnel:** DataFusion re-scans the `e` CTE for each reference, because it
  does not materialise CTEs, so the funnel is 4–7× slower. Rewriting the query
  to read the CTE once would fix it.
- **Before compaction:** every file holds every team, so nothing prunes, and
  2 vCPU against 16 cores shows.

### Fixes the benchmark forced

- **DataFusion 56's default `metadata_size_hint` is 512 KiB.** On ~690 KB
  export files that read most of every file just to find the footer (637 MB for
  a `count(*)`). It is now 64 KiB (`PARQUET_METADATA_SIZE_HINT`), which brought
  that query to 82 MB.
- **HEAD per file:** DataFusion HEADs every file for its size. Callers now pass
  sizes from the manifests, which saves 1 request per file.
- **RustFS ran out of file descriptors** (nofile 1024) under DataFusion's
  concurrent ranged reads and returned 500s. The stack now starts RustFS with
  `--ulimit nofile=1048576`.

## Closing the DataFusion gap (`pnpm lake engine-compare`, `results/lake.json` → `engine_compare`)

The first comparison set DuckDB (8 threads) against DataFusion (2 vCPU, default
settings). A controlled matrix ran the same tables (`cmprust_mww72dz8` before
compaction, `cmprust_mww7vjf1` after) with:

- DuckDB at 8 and 2 threads;
- DataFusion at 2 and 8 vCPU, each with default and raised `target_partitions`.

Every result matched DuckDB's (full normalised results).

**Cause 1: read concurrency, not the engine.**

- DataFusion's `target_partitions` defaults to the core count. That is also how
  many Parquet byte ranges it fetches in parallel, so on 2 vCPU it read 2 at a
  time.
- These scans wait on object-store latency, not CPU.
- Raising it to 16 on the same 2 vCPU made every query 2–4× faster.
- The service now defaults to `max(16, 8 × cores)`. `TARGET_PARTITIONS`
  overrides it.

**Cause 2: CTEs are not materialized.**

- DataFusion inlines the funnel's `e` CTE at every reference: 3,631 requests vs
  481 for trends.
- DuckDB reads it once (553 requests, the same as its trends query).
- `Query.setup` statements now run first in the same session. The funnel uses
  `CREATE TABLE e AS SELECT …` and the main query reads `e`, which brings it to
  631 requests.

Best-of-3 latency in ms. DataFusion runs in the 2-vCPU container with the new
default. DuckDB runs in Node.

| stage, team, query | DuckDB 8 threads | DuckDB 2 threads | DataFusion 2 vCPU, old default | **DataFusion 2 vCPU, new default** |
|---|---:|---:|---:|---:|
| after, median, trends 30d | 88 | 238 | 131 | **47** |
| after, median, unique users | 110 | 249 | 126 | **50** |
| after, median, funnel | 97 | 222 | 466 | **62** (materialized) |
| after, biggest, trends 30d | 273 | 639 | 557 | **169** |
| after, biggest, funnel | 251 | 653 | 1,827 | **250** (materialized) |
| before, median, trends 30d | 1,521 | 4,713 | 2,709 | **849** |
| before, biggest, funnel | 1,415 | 4,858 | 10,977 | **1,129** (materialized) |

**What this shows**

- With the new default, DataFusion on 2 vCPU matches or beats DuckDB on 8
  threads for every query, before and after compaction.
- Its request counts are lower or equal: on R2, requests are the cost.
- Giving it 8 vCPU adds little (for example 47 → 43 ms), so 2 vCPU is the right
  size for this workload.
- DuckDB at 2 threads is 2–3× slower than at 8. The original comparison
  (2 vCPU vs 8 threads) was unequal.

**Caveat:** RustFS is local, with sub-millisecond latency. R2's per-request
latency is tens of milliseconds, so concurrency matters more there, and the
right `target_partitions` should be measured against R2.
