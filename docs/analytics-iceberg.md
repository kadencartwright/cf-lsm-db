# Lake (`@slate/lake-iceberg`) and the analytics POC (`apps/product-analytics-poc`)

> **Module boundary.** The database (`packages/lsm-r2-db`) knows nothing on this
> page. The lake package is generic Iceberg tooling (catalog, writers,
> manifests, maintenance, a cursor exporter); the analytics POC supplies the
> schema, keys, row mapping, export scheduling, identity and eviction policy,
> and composes everything in its own Worker (`apps/product-analytics-poc/src/worker.ts`)
> and Alchemy stack. Python remains only in explicit PyIceberg interop checks.

## Analytics lifecycle on the DB's public API

### Keys and layout (POC-owned)

- `ev:<team>/<ts:13>/<uuid>` → event JSON. The routing segment `ev:<team>` keeps a
  team on one shard. `pid:<team>/edge/<a>\0<b>` → identity facts.
- Iceberg `analytics.events`: partitioned by `day(timestamp)`, clustered by
  `(team_id, timestamp)`; columns include lineage `_shard`, `_seq`.

### Continuous export (`src/coordinator.ts`, `src/exporter.ts`, lake `src/export.ts`)

- **ExportCoordinator** Durable Object per shard, driven by its own alarm. Capture
  pokes it (throttled per isolate); while it is behind it re-arms immediately,
  otherwise it polls every `EXPORT_IDLE_MS` for up to 10 minutes after the last
  poke, then sleeps.
- **Each step is bounded** (`maxSeqs`, default 20k seqs): reconcile → plan the
  next contiguous flushed range after the DB cursor → read the range straight
  from R2 (`readChanges`) → write Parquet (Rust→wasm, zstd3) + manifests →
  commit with `slate.shard/seq_from/seq_to` → advance the DB cursor. Memory is
  bounded however far behind it is.
- **Authoritative state is not in the coordinator**: the DB cursor (R2 commit
  chain) and the catalog watermark (`slate.export.shard.<n>`) are. Coordinator
  storage holds only backoff bookkeeping.
- **Exactly-once catalog acceptance**: the catalog guard accepts each range once
  regardless of racing exporters; a crash after the catalog commit but before
  the cursor advance is reconciled on the next step (`reconciledFrom`).
- **Retries**: exponential backoff with jitter (250 ms … 60 s); `status`
  reports attempts and the last error. A trapped wasm instance is never reused.
- **Node loop**: the same `exportEvents` runs in Node for large backfills
  (`scripts/lake.ts`).
- **Demonstrated automatically** in workerd tests and on the local Alchemy stack
  (`pnpm --filter @slate/product-analytics-poc demo`): 20,000 events captured over
  HTTP reached Iceberg exactly once (`total-records = 20000`) 2.8 s after ingest
  finished, with no export call; per-shard cursor = watermark = lastSeq.

### Fresh queries (`src/fresh-query.ts`)

Contract, per shard *i* (no global atomic snapshot):

1. Pin an Iceberg snapshot *S* with a catalog **query lease** (expiry keeps *S*
   and its files). Read the watermark *Wᵢ* from *S*'s metadata.
2. Pin a **per-shard cut**: a durable DB snapshot at *cutᵢ* ≥ every write
   receipt the caller passes (read-your-writes). The DB snapshot also stops
   opt-in eviction from dropping anything visible at *cutᵢ*.
3. Rows = *S* rows with `_shard = i AND _seq ≤ min(Wᵢ, cutᵢ)` ∪ DB changes with
   seq in (*Wᵢ*, *cutᵢ*] (event keys only).
4. Release both.

Every acknowledged event with seq ≤ *cutᵢ* appears exactly once: exports are
contiguous and exactly-once, eviction never passes the export cursor (≤ *Wᵢ*),
and the pinned snapshot protects the tail. Shards are cut independently.
Tests: exact row sets across 6 rounds of racing exports, crashed exports with
reconciliation, eviction, snapshot expiry and file cleanup; and a query whose
tail read is preceded by a full export + eviction still returns all rows from
the DB (the cut blocked eviction).

### Retention and maintenance

- **Tail eviction (opt-in)**: with `ANALYTICS_TAIL_EVICTION=1` the app installs
  the DB retention policy `{prefix: "ev:", cursor: "iceberg-events"}`. Events are
  evicted by compaction only after catalog publication and cursor advance,
  never beyond a live snapshot or another consumer's pin; dedupe receipts are
  unaffected. Identity facts and other keys are never evicted.
- **Iceberg** (catalog admin endpoint `POST /v1/slate/maintenance {op}`):
  `expire-snapshots` (keeps refs/tags, the newest `min-snapshots-to-keep`,
  snapshots younger than `max-snapshot-age-ms`, snapshots pinned by query
  leases; guarded by `assert-ref-snapshot-id(main)`), `remove-files` (deletes
  data files/manifests/manifest lists unreachable from **every** retained
  snapshot and from undecided transactions, older than a grace; never because a
  file is absent from the latest snapshot; re-checks the head after listing),
  `orphan-metadata` (metadata JSON), `reclaim-pointers` (fenced pointer-history
  reclamation). Appenders abort commits older than `maxCommitAgeMs` (< grace),
  so cleanup cannot delete files of a slow in-flight commit.

### Identity (`src/identity.ts`)

Grow-only link facts per team; person = connected component; canonical id =
`person:` + smallest distinct_id. Idempotent (fact keys + derived request ids),
order-independent (concurrent merges converge without read-modify-write),
transitive, permanent (no unmerge), applied at query time (events keep raw
distinct_ids). Tested with concurrent merges in 3 orders, reopen from storage,
and a DuckDB person count.

## Zero-Python data path (`pnpm lake …`)

- **Parquet writer.** Flat schemas; INT32, INT64, UTF-8 BYTE_ARRAY and TIMESTAMP(MICROS, UTC); required and optional fields with RLE definition levels; PLAIN plus RLE_DICTIONARY for low-cardinality strings; data page v1; GZIP through the standard `CompressionStream`, so it works unchanged in Workers. The footer carries Iceberg field ids, row-group min/max/null statistics and TypeDefinedOrder.
- **Avro.** An OCF writer (null codec) and reader (null and deflate codecs), plus re-keying by field id so manifest lists written by other engines can be carried forward.
- **Appender.** For each partition (day), it sorts rows by `(team_id, timestamp)` and writes the Parquet files. It then writes one manifest whose entries inherit snapshot id and sequence number, and a manifest list made of our manifest plus the parent's manifests. Finally it commits `add-snapshot` + `set-snapshot-ref` with `assert-ref-snapshot-id`.
  - **Exactly-once.** The appender checks the shard watermark first, and the catalog's server-side guard rejects duplicates. On a conflict it rebuilds only the manifest list; on a terminal outcome it deletes its unreferenced files.
- **Tests.** `test/unit/lake.test.ts` reads TS-written Parquet back through DuckDB and checks types, nulls, dictionary, row groups, statistics and field ids. It also covers an Avro roundtrip and appends against the TS catalog: partitioning, manifest carry-forward, racing appenders where exactly one commits, and losers' files being cleaned up. `test/workers/lake.test.ts` covers the export inside the DO in workerd.
- **Interop.** Stock PyIceberg reads TS-written tables, including partition and team filters.

### Results (TypeScript writer, GZIP, realistic payloads)

| run | rows | data | files | bytes per event | notes |
|---|---:|---:|---:|---:|---|
| end-to-end through the engine (`pnpm lake e2e 1000000`) | 1,000,000 | 72.3 MiB | 124 | ~76 B | ingest ~18k events/s, 7,548 Class A; racing exporters: committed + already-committed; lost-record rerun is a no-op; DuckDB (Node) verify gives 1,000,000 rows, all distinct, per-shard exact, 4 snapshots |
| bulk (`pnpm lake bulk lake_10m 10000000`) | 10,000,000 | 726 MiB | 155 | ~76 B | writer throughput ~33k rows/s in one Node process (PyIceberg/pyarrow's C++ writer managed ~85k rows/s) |

**Queries on the 1M table, DuckDB via `@duckdb/node-api`:**

| query | latency | bytes read | requests |
|---|---|---|---|
| biggest team (234k events) | 24–73 ms | 0.7–3.5 MiB | 37–160 |
| median team | 29–106 ms | 0.9–6.4 MiB | 85–408 |
| the same trends query as an engine KV scan | **108 s** | 141 MB | 29,423 |

**Queries on the 10M table:**

| query | latency | bytes read |
|---|---|---|
| 30-day insights | 241–339 ms | 13–20 MiB |
| 7-day insights | 72–83 ms | 3.5–4 MiB |

The PyIceberg-written zstd table of the same size read 19–30 MiB per 30-day query. The TypeScript writer's sorted-by-team files with row-group statistics, plus dictionary encoding, read less.

### Default writer: Rust→wasm with zstd level 3

See [benchmark-parquet.md](benchmark-parquet.md) for the writer comparison.

| run | rows | data | files | bytes per event | write time |
|---|---:|---:|---:|---:|---|
| end-to-end, 1M (`pnpm lake e2e`) | 1,000,000 | 79.2 MiB | 124 | ~83 B | exactly-once export and DuckDB verify passed |
| bulk, 10M | 10,000,000 | 808 MiB | 155 | ~85 B | 163.5 s, ~61k rows/s (TS gzip writer 305 s; Python 117.5 s) |
| bulk, 100M | 100,000,000 | 7.9 GiB | 620 | ~85 B | 2,444 s, ~41k rows/s (Python 1,260 s) |

**Queries on 100M events** (DuckDB via Node, counting proxy):

| team | events | 30-day queries | 7-day trends |
|---|---:|---|---|
| biggest | 23.4M | 2.1–2.9 s, 169–293 MiB | 0.52 s, 42 MiB |
| median | 309k | 0.86–1.1 s, 81–95 MiB | 0.23 s, 21 MiB |

In these bulk loads, generating the synthetic events in TypeScript costs more than writing Parquet. The bulk numbers therefore understate the writer's gain for exports, which read existing rows.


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

### Storage

All catalog state lives in one object store, and nothing else is authoritative. It holds:

- namespace records;
- one numbered pointer chain per table or view (`catalog/<t|v>/<ns>/<name>/v/<N>`), each record created with If-None-Match:*;
- rename intents, keyed by destination;
- transaction records plus create-if-absent decision records;
- uniquely named `NNNNN-<uuid>.metadata.json` documents.

Version numbers are never reused, including across drop, re-create and rename, and pointer records are never deleted. That keeps fencing sound.

### Operations

- **Single-object commit.** The catalog loads head N and checks the requirements. It then applies the updates, writes the metadata file and conditionally creates pointer N+1. The loser of a race gets 409, and its metadata file is deleted.
- **Multi-table transactions** (`POST /v1/transactions/commit`):
  1. Write every metadata file.
  2. Write the transaction record.
  3. Create a *pending* pointer in each table.
  4. Create the decision record `committed` with create-if-absent. This is the atomic commit point.

  Readers only ever see a pending version once its decision says `committed`. Aborted versions are skipped forever. While a transaction is undecided, commits on its tables get 409. Anyone may abort a transaction after `TXN_TIMEOUT_MS` (30 s), and a coordinator that loses that race finds `aborted` and fails.
- **Rename (tables and views)** happens in four steps:
  1. Reserve the destination with an intent record.
  2. Place a `movedTo` tombstone at source N+1.
  3. Create the destination pointer.
  4. Release the intent.

  Accessing the destination and any table listing settle interrupted renames. If our tombstone exists, the rename rolls forward. If the source moved on instead, it is aborted. A listing never shows both names.
- **Views.** Iceberg view metadata v1 covers create, load, list, drop, rename, `assert-view-uuid`, add-schema, add/set view version, location and properties. Tables and views share one name space.
- **Register.** It adopts an existing metadata file.
- **Metadata cleanup.**
  - The catalog honours Iceberg's `write.metadata.delete-after-commit.enabled` and `write.metadata.previous-versions-max`.
  - It deletes the metadata files of failed commits immediately.
  - An admin-only orphan sweep, `POST /v1/slate/maintenance {namespace, table, graceMs}`, removes crash leftovers older than the grace period that no pointer or metadata-log entry references.
- **Exactly-once export guard.** A snapshot whose summary carries `slate.shard/seq_from/seq_to` must start at that shard's watermark + 1. The catalog keeps the watermark in table property `slate.export.shard.<n>`, and clients get 400 if they try to set or remove it.

### Auth and credential vending

- **Auth.** OAuth2 client credentials (`POST /v1/oauth/tokens`) issue HMAC-signed bearer tokens. Clients have `read`, `write` or `admin` roles: reads need `read`, mutations need `write`, maintenance needs `admin`. Missing or forged tokens get 401, and an insufficient role gets 403.
- **Credential vending.** With `X-Iceberg-Access-Delegation: vended-credentials`, the catalog returns `config` and `storage-credentials` per table.
  - The local Node host vends its configured RustFS keys.
  - **On Cloudflare the hook must mint short-lived R2 credentials scoped to the table prefix** (R2 temporary access credentials API). The Worker host currently vends only static keys passed as secrets, which is acceptable for local testing and nothing else.

### Hosts

- **Node (`server.ts`)** serves the local Docker stack.
- **Cloudflare (`worker.ts`)**: `/iceberg/v1/...` in the API Worker, with one Durable Object per table or view and a root object for namespaces, renames, transactions and tokens. Its env carries R2 plus `CATALOG_AUTH_SECRET`, `CATALOG_CLIENTS` and the `CATALOG_VEND_*` settings.

### Verification

- **Unit tests (`test/unit/catalog.test.ts`, 20 tests)** cover the protocol and crash recovery. Each crash test kills the catalog at a storage step with FaultStore, then recovers with a fresh instance:
  - **Commit:** a crash before the pointer leaves the commit invisible, and the orphan is swept after grace. A crash after the pointer means it committed, and a blind retry gets 409.
  - **Rename:** for three crash points, the rename is completed on next access with no leftover intent. If the source moved on first, the rename is aborted.
  - **Transaction:** for four crash points the result is all-or-nothing, and stale transactions are aborted after the timeout. A paused coordinator cannot commit after being timed out.
- **workerd tests (`test/workers/catalog.test.ts`)** cover lifecycle, conflicts and the guard through the Worker and Durable Objects. They also race a transaction (root DO) against a single-table commit (per-table DO), and the result is never half a transaction.
- **Real clients against the authenticated catalog (`pnpm analytics auth-check`, `results/analytics-iceberg.json`):**
  - A PyIceberg read-only client's write is refused (403).
  - A bad secret is refused.
  - PyIceberg with no S3 keys reads through vended credentials.
  - DuckDB with only OAuth2 and vended credentials counts all 20,000 rows.
  - The 20k end-to-end run (export races, verify, queries) passes with auth on.
- **Process-level crash (`pnpm analytics catalog-crash`).** Six PyIceberg writers made exactly-once appends of 40 ranges each while the catalog container was **SIGKILLed 3 times** and restarted. Writers retried 989 times across 53 ranges. The result was 2,400 rows with 2,400 distinct ids, 240 snapshots (one per range), and exact per-shard watermarks (`exactlyOnce: true`).

### File layout and analytics compaction (`pnpm lake layout 10000000 250000`)

Same 10M events, same queries, measured through the counting S3 proxy:
- **Before** — what continuous export produces: 40 appends of 250k rows, each split per day →
  1,240 data files (857 MB), every file containing every team.
- **Compaction** — per day partition, DuckDB reads the day's files, the wasm writer re-emits them
  sorted by `(team_id, timestamp)`, ≤ 100k rows/file, 16k-row row groups, committed as one Iceberg
  `replace` snapshot per day (DELETED/EXISTING manifest entries; `IcebergAppender.rewrite`): 31
  commits, 130 s, 1,422 PUTs.
- **Maintenance** — expire 70 snapshots, `remove-files` deleted 2,550 unreachable objects (871 MB),
  leaving 120 data files (842 MB); 28.5 s, 8 Class A + 165 Class B on the catalog.
- Query results were identical before, after compaction, and after maintenance. Median-team 30-day
  trends: 83.1 MiB / 5,001 requests / 1.2 s → **2.4 MiB / 229 requests / 0.08 s**; biggest team:
  83.1 MiB / 5,001 → 12.9 MiB / 553. Full table in [unit-economics.md](unit-economics.md).

## Catalog lifecycle and auth additions

- **Pointer-history reclamation** with per-object floor markers and the same
  stale-publisher fencing as the DB (tested: a paused commit whose version was
  reclaimed gets 409, never a silent commit).
- **Transactional create**: `assert-create` commits (PyIceberg
  `create_table_transaction`, staged create) create the table with all updates
  in one pointer create; a second one conflicts.
- **Revocation**: per-client `notBefore` and per-token (`jti`) revocation records
  in the catalog store, cached ≤ 5 s per host (the revocation delay bound); a
  client can revoke its own token (logout), admins any token or client. Already
  vended storage credentials are **not** revoked: they stay valid until their
  own expiry (R2 temporary credentials: `ttlSeconds`, default 900 s; dev-static
  keys: until rotated).
- **Scopes**: clients may be restricted to namespaces
  (`CATALOG_CLIENTS=id:secret:role:ns1|ns2`); read < write < admin; query
  leases and self-logout are read-level.
- **Credential issuers** (`src/catalog/credentials.ts`), selected explicitly by
  `CATALOG_VEND_MODE`; a misconfigured mode never falls back, and vended-credential
  requests then get 503:
  - `dev-static` (local RustFS/Miniflare) requires `CATALOG_DEV_ONLY=1`;
  - `cloudflare-r2-temp` calls `POST /accounts/{account_id}/r2/temp-access-credentials`
    with `{bucket, parentAccessKeyId, permission: object-read-only|object-read-write,
    ttlSeconds, prefixes: [<table prefix>/]}` and returns
    `s3.access-key-id/secret-access-key/session-token`. Field names and envelope
    were checked against the current developers.cloudflare.com API reference and
    temporary-credentials page (2026-11); tested only with mocked responses
    (request shape, least privilege per role, error envelope, incomplete result,
    network failure, bad scope). **Not live-verified.**
- **Engine/admin endpoints** of the POC Worker require engine bearer tokens;
  `/iceberg` requires catalog OAuth2 when configured, else an engine admin token;
  test-fault routes require `TEST_HOOKS=1`.

## Remaining limitations

- Everything ran on local emulators and one RustFS container. The R2 temporary
  credential issuer is unexercised against the real API.
- Compaction of Iceberg data runs in Node (DuckDB reads the day's files); Workers
  only export. Rewrites are per-day and single-writer by convention (concurrent
  rewrites of the same files abort, they never double-delete).
- Partitioning is `day` + sort clustering; no `bucket(team_id)` transform in
  the TS appender.
- Fresh queries download the pinned snapshot's pruned files in the Node query
  layer (tests/tools); production would push the cold part to DuckDB's Iceberg
  scan with the same lease/watermark contract.
- Identity has no unmerge and no person properties.
- Export lag is not used to throttle ingestion (the DB's own backpressure
  applies); with eviction enabled, an export outage grows the DB tail.

<details><summary>Earlier notes (pre-split)</summary>

## Gaps and caveats

- The bulk tables bypass the engine. Only 1M events took the full engine → export → Iceberg path.
- There is one RustFS container, and RustFS's own durability was not tested.
- Catalog gaps:
  - Credential vending on Cloudflare still needs the scoped temporary R2 credential minting described above.
  - There is no snapshot expiration or data/manifest-file GC. The orphan sweep covers metadata JSON only. Snapshot expiration and data-file cleanup need manifest (Avro) reading, or client-side maintenance.
  - Pointer chains grow forever, as the engine's commit chain does.
  - Tokens are bearer HMAC tokens with no revocation list.
  - The commit endpoint does not support PyIceberg's create-table transaction (`assert-create`); create through `POST /tables` first.
- There is no Iceberg compaction or snapshot expiration. Idempotency scans all snapshots for the shard's last range, and that check would need the engine's `exportedSeq` (already in the chain) once snapshots expire.
- **Not built yet:**
  - The export job is driven by `scripts/analytics.ts`. It is not a Queue or alarm job, and it does not GC exported SSTs.
  - Query routing does not yet union the unexported engine tail.
  - There are no identity merges or person tables.
- The cost figures above are projections from list prices and local operation counts. Latencies are local and approximate. Every component and the load generator share one machine.

</details>
