# Unit economics (analytics POC on lsm-r2-db + Iceberg)

**Read this first.** All operation counts come from local runs: workerd/Miniflare,
`alchemy dev`, and one RustFS container. Dollar figures are **projections**: those
counts multiplied by Cloudflare list prices. They are not bills. The prices are
the ones recorded in [benchmark.md](benchmark.md) §B: R2 storage $0.015/GB-month,
Class A $4.50/M, Class B $0.36/M, deletes free; DO requests $0.15/M; Workers
requests $0.30/M. Free tiers are ignored.

Compute is **not** modelled: DO duration, Worker CPU, and the CPU time of
DuckDB or compaction. Local latencies do not predict production.

The PostHog reference prices come from the earlier pricing lookup in this
project and were not re-verified this session:

- anonymous events: about $50/M at 1–2M, $34.3/M at 2–15M, falling to $9/M above 250M;
- identified events: priced higher, from about $248/M.

## Per million events, by component

| component | what is counted | observed locally | projected $ / M events |
|---|---|---|---:|
| **Ingest** (DB writes) | 50-event capture batches with group commit: WAL PUT + commit create-if-absent | 1,328 Class A per 200k events (`pnpm lake e2e 200000`) → 6,640 Class A / M | **$0.030** |
| capture requests | 1 Worker request + 1 DO request per 50 events | 20k each / M | $0.006 + $0.003 |
| **Export** (DB → Iceberg) | SST ranged reads, Parquet/manifest/list PUTs, catalog pointer + metadata, cursor commit | 159 ranged GETs + 8 cursor commits per 200k events; 1,320 Parquet/manifest PUTs per 10M (40 × 250k-row steps) | ≈ $0.0003 (B) + ≈ $0.0008 (A) |
| **Iceberg storage** | zstd-3 Parquet, realistic properties | 85.7 B/event before compaction, 84.2 B after; metadata ≈ 0.3% | $0.00126 / month; **≈ $0.030 for a 2-year cohort** |
| **DB tail storage, eviction ON** | only the unexported tail plus the dedupe window | the demo evicted every exported `ev:` key (0 left per team) | ≈ 0 |
| **DB tail storage, eviction OFF (retained copy)** | WAL/SST copy kept indefinitely (the DB default: live keys are never dropped) | ~1.1 KB/event written to WAL+SST (uncompressed) | $0.016 / month; ≈ $0.40 for a 2-year cohort: **13× the Iceberg copy** |
| **Analytics compaction** (one-time rewrite) | DuckDB reads the day's files; the writer re-emits clustered files; replace commits | 10M rows in 130 s (Node), 1,422 Class A (PUTs) + 1,777 Class B (manifest reads) per 10M; DuckDB reads (~857 MB) not separately counted | ≈ $0.0007 |
| **Transient double storage** | old and new files coexist until expiry + cleanup | 1.70 GB, then 0.84 GB after cleanup (10M events) | until maintenance runs |
| **Iceberg maintenance** | expire 70 snapshots, delete 2,550 unreachable files (871 MB), orphan-metadata sweep | 8 Class A + 165 Class B on the catalog for the whole 10M table; deletes free | ≈ $0 |

**Pipeline subtotal**, with eviction on and 2-year Iceberg retention: about
**$0.07 per M events** in object-store operations, requests and storage. That is
two to three orders of magnitude below PostHog's per-event list prices.
Whether the margin is real depends on what is not modelled here: compute, query
fan-out, operations, and the real R2 latency effect on DO duration.

Compaction in the Rust lake-compute container ([lake-compute.md](lake-compute.md)) takes 30.5 s on 2 vCPU for the 10M events, against 142 s in Node on 16 cores, with the same PUT count. At Containers pricing that would be about 1 vCPU-minute per 10M events. This is not priced here.

## Queries (layout matters more than anything else)

These runs used the same 10M events and the same four PostHog-style queries.
DuckDB read through a counting S3 proxy (`pnpm lake layout`,
`results/lake.json` → `layout_10000000`). The query results were identical
before compaction, after compaction and after maintenance.

| team (events) | query | before: export-shaped small files (1,240 files) | after: clustered compaction (120 files) |
|---|---|---|---|
| biggest (2.34M) | trends 30d | 83.1 MiB, 5,001 req, 1.24 s | 12.9 MiB, 553 req, 0.18 s |
| biggest | unique users 30d | 117 MiB, 6,241 req | 23.5 MiB, 703 req |
| median (30.7k) | trends 30d | 83.1 MiB, 5,001 req, 1.20 s | **2.4 MiB, 229 req, 0.08 s** |
| median | funnel 30d | 116.8 MiB, 5,001 req | 2.8 MiB, 229 req |

Request cost per query at Class B prices:

- median team, 30-day trends: $0.0018 before compaction, $0.00008 after;
- biggest team: $0.0002 after.

Before compaction a small team paid as much as the biggest one, because every
file held every team. Sorting by `team_id` within each day lets DuckDB skip
whole files using the manifest bounds and skip row groups using footer
statistics.

Fresh queries add:

- one DB snapshot create and release (2 commits, about 4 Class A);
- one catalog query lease (1 PUT plus 1 delete);
- one owner `changes` read of the unexported tail.

## Metadata, pinning and recovery

These figures come from `pnpm --filter @slate/lsm-r2-db lifecycle-bench`
(`results/lifecycle.json`).

| mechanism | cost observed | projection |
|---|---|---|
| reader leases, **shared** (default) | 10,000 reads over 10 min → 20 lease commits (0.002 Class A per read) | $0.009 per M reads |
| reader leases, dedicated | 2 commits per read (acquire + release) | $9 per M reads; avoid |
| storage pinned by a long lease | 30-min lease over a compaction pinned 0.95 MB of retired tables until expiry (1.19 MB → 0.24 MB afterwards) | proportional to lease TTL × churn |
| commit history without reclamation | 1 object per commit (5,002 slots for 5,000 writes) | grows forever (previous behaviour) |
| history reclamation | 1,363 objects deleted for 6 Class A + 59 Class B; history bounded to `historyRetainMs` (1 h) | ≈ $0 |
| stale-publisher fencing | 0 extra ops per commit in steady state; 1 LIST after more than 1 h idle | ≈ $0 |
| recovery (cold start, R2 only) | 3 Class A + 5–6 Class B, plus WAL replay | ≈ $0.00002 per cold start |

## Local observations vs projections

- **Observed:**
  - operation counts, file sizes, row counts and byte counts;
  - exactly-once totals and query equality;
  - the automatic export catch-up time, 2.8 s for 20k events on the alchemy dev stack;
  - compaction time, 130 s for 10M rows in Node.
- **Projected:** every dollar figure, and everything at production latency or scale.
- **Not measured:**
  - DO duration and Worker CPU;
  - DuckDB compute;
  - real R2 request latency and its effect on group-commit batching;
  - PostHog's current prices.
