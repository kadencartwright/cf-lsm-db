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
