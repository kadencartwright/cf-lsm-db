# Runtime placement: what runs in Workers, what runs in containers, and what runs in Node

**Rule**

- **Workers/Durable Objects:** any code that can run there.
- **Rust in a container:** work that cannot run in a Worker. The lake-compute
  service is at `packages/lake-iceberg/compute`.
- **Node:** local orchestration only (tooling, benchmarks, demos, test
  harnesses). Nothing on the product path runs in Node.

## Workers / Durable Objects

| component | where |
|---|---|
| DB shard owners: writes, group commit, WAL, flush, snapshots, reader leases, cursors, retention, GC, history reclamation, recovery | `ShardOwner` DO (`lsm-r2-db/src/cloudflare`) |
| DB compaction merge (validated and installed by the owner) | Queue consumer, same Worker |
| Engine HTTP API with bearer-token roles | host Worker |
| Iceberg REST catalog: OAuth2, scopes, revocation, commits, query leases, expiry, file cleanup, pointer reclamation, credential vending | `IcebergCatalogDO` |
| Capture; identity facts (identify, alias, merge, unmerge) with guard pre-checks; person point reads | analytics Worker over shard RPCs (`identity.ts`) |
| Identity materialization (option B): facts → stable person ids and overrides, in commit order | `IdentityMaterializer` DO, one per shard (`identity-materializer.ts`) |
| Continuous export: Parquet via Rust→wasm inside the DO, manifests, guarded commit, cursor | `ExportCoordinator` DO |
| Tail eviction | engine compaction under an opt-in retention policy |
| **Fresh-query orchestration** (`POST /analytics/v1/query`): catalog lease, DB snapshot pin, watermark, manifest pruning, tail read | analytics Worker (`fresh-query.ts`) |
| **Layout compaction orchestration and Iceberg maintenance**: plan small-file partitions, `replace` commits, snapshot expiry, file removal; alarm-driven, plus `POST /analytics/v1/compact` | `LayoutCompactor` DO (`layout.ts`, `lake-iceberg/src/compaction.ts`) |
| Container host + R2 gateway (outbound handler) | `LakeComputeContainer` DO + `R2S3Gateway` (`lake-iceberg/src/compute-container.ts`). **Written, not run locally** (see lake-compute.md) |

## Rust container: lake-compute (gRPC and gRPC-web)

| RPC | product caller |
|---|---|
| `Query`: DataFusion SQL over pinned Parquet files ∪ tail rows | fresh queries (Worker) |
| `Rewrite`: read, sort, and write Parquet with Iceberg metrics | `LayoutCompactor` DO |

**How the Worker reaches it**

- **Production shape:** the `LakeComputeContainer` binding (`getTcpPort().fetch`,
  gRPC-web). The container's S3 traffic is served by `R2S3Gateway` from R2
  bindings.
- **Local development:**
  - `LAKE_COMPUTE_URL` points at the Docker container, which runs on the host
    network;
  - the container reaches the Worker's emulated R2 through the dev-only
    `/__lake-s3` route;
  - that route checks that the SigV4 access key id equals `LAKE_GATEWAY_KEY`,
    and is absent unless `LAKE_GATEWAY_KEY` is set.

## Node: local orchestration and tooling only

| what | why it stays |
|---|---|
| `scripts/*`: demos, benchmarks (`lake e2e`, `layout`, `compute-layout`, `engine-compare`, `parquet-bench`, lifecycle bench), stack launchers, `alchemy dev` | orchestration and measurement |
| DuckDB inside those scripts | independent verification and query measurements of the Iceberg tables |
| `compactNode` | comparison baseline in `compute-layout` only; `layout` uses the Rust path |
| `catalog/server.ts` (catalog Node host for the RustFS stack) | local stack for DuckDB/PyIceberg interop; the product catalog is the DO |
| `test/support/duck-compute.ts` | test-only stand-in for `Query`, so `pnpm test` needs no Docker |
| `hosts/rivet` | optional alternative host (Rivet actors run on Node); not the Cloudflare path |

## Verified end to end (`pnpm --filter @slate/product-analytics-poc demo`, `results/analytics-demo.json`)

Setup: `alchemy dev` stack plus the Rust container (2 vCPU / 8 GiB, host
network); 20,000 events across 8 teams and 31 days.

**Export**

- Automatic export caught up 1.8 s after ingest.
- Iceberg holds exactly 20,000 records.

**Fresh queries** (Worker orchestration, container SQL)

- Before compaction: all 8 teams' counts equal the counts captured. 155–649
  files per query, 621–1,200 storage requests, 1.2–2.0 s.
- **Compaction** (`LayoutCompactor` DO → container `Rewrite` → DO commits):
  31 partitions, 651 → 31 files, 12.5 s, no failures. Snapshot expiry and file
  removal followed.
- After compaction: counts still exact. 31 files, 155 requests, 0.25–0.42 s.

**Other checks**

- Trends and funnel results (the funnel with a materialized `setup`) are
  identical before and after compaction.
- Read-your-writes: 300 events captured, then queried immediately with the
  write receipt. Count exact; all 300 were served from the DB tail.
- Identity: `identify` + `person` resolve correctly in the Worker.

**Caveat:** latencies include `alchemy dev` emulation. Every container S3
request goes through the Worker route to the R2 simulator.
