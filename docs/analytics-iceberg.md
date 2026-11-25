# Prototype: PostHog-style analytics on the engine + Apache Iceberg

Everything here ran locally on Docker:

- RustFS 1.0.6 as the S3 store
- **Our own Iceberg REST catalog** (`src/catalog/`; see below). The first runs used `apache/iceberg-rest-fixture:1.10.1`, which `CATALOG_IMPL=fixture` still selects.
- A Python worker image with PyIceberg 0.12.0, pyiceberg-core 0.10.1, pyarrow 26.0.0 and DuckDB 1.5.6
- The TypeScript `ShardEngine` running in Node over `S3Store`

Measurements come from one machine (Ryzen 9 8945HS). Treat them as relative evidence, not production numbers.

Commands: `pnpm analytics up | e2e [n] | bulk <table> <n> | query <table> | down`. Raw results are in `results/analytics-iceberg.json`.

## Design

1. **Ingest (unchanged engine).** SDK-style requests carry 50 events each and go to one shard. The key is `t<team>/<ts>/<uuid>`, so the team is the routing segment. Each request becomes one atomic, idempotent batch (WAL, then the numbered commit, then flush to SST).
2. **Export job.** The owner hands out `planExport()`, a contiguous seq range from `exportedSeq + 1` up to `flushedSeq`, plus the tables that cover it. The job reads those versions from the SSTs with 1 MiB ranged read-ahead, then calls `append.py`. `append.py` builds a sorted Arrow table and commits one Iceberg snapshot with `slate.shard`, `slate.seq_from` and `slate.seq_to` in the snapshot summary. The owner then records the result in its commit chain (`exported{from, upTo, ref}`, which the chain validates as contiguous and within flushed data).
3. **Exactly-once.** Before committing, `append.py` checks the shard's highest committed `seq_to`:
   - A range that is already covered is a no-op.
   - A gap is refused.
   - The commit must find `main` at the snapshot it checked against. A concurrent commit fails ours, we re-check, and the duplicate becomes `already-committed`.

   **Finding:** PyIceberg 0.12 rebases a conflicting append and retries it automatically, and it drops the assert-current-snapshot requirement when it does (`Transaction._rebuild_for_retry`). In our first race test, two duplicate exporters both committed. Tables therefore set `commit.retry.num-retries=0`.
4. **Table layout.** The table is partitioned by `day(timestamp)`, with rows sorted by `(team_id, timestamp)` inside each append. It uses zstd Parquet with 16,384-row row groups, so DuckDB can skip row groups by `team_id` statistics. Columns are uuid, team_id, event, distinct_id, timestamp, session_id, browser, os, country, current_url, and the properties JSON, plus `_shard` and `_seq` lineage.
5. **Queries.** DuckDB attaches the REST catalog. Four PostHog-style insights run per team: daily pageview trends over 30 and 7 days, unique users by browser, and a 3-step funnel within 1 hour. S3 bytes and requests are counted by an in-process forwarding proxy.

## Results

### End to end through the engine (1M events, 100 teams, 4 shards)

| step | result |
|---|---|
| ingest | 1,000,000 events in 20,003 requests in 59.5 s, **16,820 events/s**. 4,158 commits; 8,517 R2/S3 Class A operations (**0.0085 per event**, about $0.038 per M events at R2 list price); 1.19 GB written to WAL+SST (about 1.2 KB per event, uncompressed). |
| export | 4 snapshots, one per shard. It read 616 MB of SSTs with 702 ranged GETs. |
| duplicate exporters racing (shard 0) | one `committed`, one `already-committed` |
| commit landed, owner record lost, export rerun (shard 1) | `already-committed`, a no-op |
| verify | **1,000,000 rows, 1,000,000 distinct uuids, per-shard counts exact** |

The 20k-event run produced the same exactly-once results.

### Same trends query, engine KV scan vs. Iceberg (1M events, biggest team, 233,696 events)

| | latency | bytes read | GET requests |
|---|---:|---:|---:|
| KV range scan through the engine (parse JSON per event) | **118 s** | 147 MB | 32,072 |
| DuckDB over Iceberg | **0.07–2.1 s** | 3.3 MiB | 129 |

### Scaling (bulk-generated tables with the same schema and the same 100-team Zipf distribution)

These tables were generated directly into Iceberg, not through the engine. They use realistic random property payloads (`_r`).

| table | data size | files | bytes per event |
|---|---:|---:|---:|
| 10M (`events_10m_r`) | 880 MiB | 155 | ~92 B |
| 100M (`events_100m_r`) | 8.5 GiB | 620 | ~92 B |

Earlier tables (`events_e2e`, `events_10m`) padded properties with `"xxx…"`, which compresses unrealistically well (about 30 B per event). Don't use them for storage estimates.

30-day queries on 100M events, through the counting proxy:

| team | events | trends 30d | trends 7d | unique users by browser | funnel |
|---|---:|---|---|---|---|
| biggest | 23.4M | 190 MiB, 6.6k req | 47 MiB, 1.6k req | 311 MiB, 8.4k req | 310 MiB, 6.6k req |
| median | 308k | 105 MiB, 3.1k req | 27 MiB, 0.8k req | 118 MiB, 3.7k req | 118 MiB, 3.1k req |

With DuckDB connected straight to RustFS and no proxy, trends queries took **2.0 s (biggest team, 30d), 0.56 s (7d), 1.4 s (median team, 30d) and 0.49 s (7d)**. The Python proxy inflated latency by about 7×, so use its numbers for bytes and requests only.

## What this means for the unit economics

- **Ingest:** at 0.0085 Class A ops per event, ingest costs about $0.04 per M events, in line with the earlier estimate.
- **Storage:** the earlier estimate assumed about 1 KB per event. Iceberg zstd Parquet with realistic properties came to about 92 B per event, roughly 11× smaller. Two years of retention would cost about $0.033 per M events, against $0.36 per M uncompressed. Storage also stops dominating the bill. Engine SSTs only need to hold the unexported tail plus the dedupe window.
- **Queries:**
  - Bytes read: a 30-day insight on a 23M-event team reads about 190–310 MiB, about 6–8k GETs. At R2 Class B prices ($0.36 per M) that is about $0.002–0.003 of request cost per query, and egress is free.
  - Compute: about 2 s of 8-thread DuckDB per query (not production-calibrated).
  - Result: thousands of insight queries per day for a large team stay under about $10/month in object-store requests. Compute placement (containers or nodes vs. Workers) becomes the main question.
- **Small files are the main lever.** Request counts scale with files × row groups. Catalog compaction to about 128 MiB files would cut GETs sharply.
- **Small teams pay for big ones.** The median team still reads a large share of the bytes. Next steps would be a per-team layout: `bucket(team_id)` partitioning plus sorted files, or per-team rollup tables.

## Hand-rolled Iceberg REST catalog (`src/catalog/`)

- **Core (`core.ts`, platform-agnostic, over `ObjectStore`):**
  - **Pointer chain.** Each table is a chain of numbered pointer records `catalog/t/<ns>/<table>/v/<N>`, created with If-None-Match:*. A commit loads head N, checks the client's requirements, applies the updates, writes a uniquely named `NNNNN-<uuid>.metadata.json`, then conditionally creates pointer N+1. A writer that loses the race gets 409 `CommitFailedException`.
  - **Versions are never reused**, including across drop/re-create, so fencing stays sound.
  - **Head pointers are cached in memory.** Loads probe `v/<N+1>` with a GET instead of listing.
- **Server-side exactly-once export guard.** A snapshot whose summary carries `slate.shard/seq_from/seq_to` must start at that shard's watermark + 1. The catalog keeps the watermark in table property `slate.export.shard.<n>`, and clients cannot set or remove it. Duplicates, overlaps and gaps are rejected with 409, whatever the client's retry or rebase behaviour.
- **Hosts:**
  - **Node (`server.ts`)** runs in the local Docker stack, against RustFS.
  - **Cloudflare (`worker.ts`)**: the API Worker forwards `/iceberg/v1/...` to one Durable Object per table, or a root object for namespace operations, with R2 as storage.
- **REST subset.** It implements what PyIceberg 0.12 and DuckDB 1.5 use: config, namespaces (list/create/load/exists/drop/properties), tables (list/create/load/exists/commit/drop/metrics), the v2 requirements, and these updates: assign-uuid, upgrade-format-version, add/set schema, spec and sort order, add-snapshot, set/remove ref, remove-snapshots, set-location, set/remove properties, set/remove statistics.
- **Not implemented:** views, rename, register, multi-table transactions, credential vending, auth, and metadata-file GC.
- **Tests:**
  - `test/unit/catalog.test.ts`: lifecycle, stale-requirement 409, two catalog instances racing over one store (exactly one winner), the export guard, and version numbers never reused.
  - `test/workers/catalog.test.ts`: the same behaviour through the Worker and DOs over emulated R2.
- **End-to-end on the hand-rolled catalog (1M events):**
  - **Duplicate exporters, retries off:** one `committed`, one `already-committed`.
  - **Duplicate exporters with PyIceberg's auto-rebase re-enabled:** still exactly one commit (`rebaseRace.exactlyOnce: true`). This time the catalog guard is what stops the duplicate.
  - **Verify:** 1,000,000 rows, all distinct, per-shard counts exact.
  - **Queries:** DuckDB queries match the fixture runs (same bytes and request counts).

## Gaps and caveats

- The bulk tables bypass the engine. Only 1M events took the full engine → export → Iceberg path.
- There is one RustFS container. The hand-rolled catalog is durable in object storage, but crash and recovery of the catalog host were not fault-tested (only concurrent-writer races). RustFS durability was not tested.
- There is no Iceberg compaction or snapshot expiration. Idempotency scans all snapshots for the shard's last range, and that check would need the engine's `exportedSeq` (already in the chain) once snapshots expire.
- **Not built yet:**
  - The export job is driven by `scripts/analytics.ts`. It is not a Queue or alarm job, and it does not GC exported SSTs.
  - Query routing does not yet union the unexported engine tail.
  - There are no identity merges or person tables.
- The cost figures above are projections from list prices and local operation counts. Latencies are local and approximate. Every component and the load generator share one machine.
