# Warehouse sources (apps/warehouse-sources)

A PostHog-style "data warehouse sources" POC: external systems are synced into
the DB, which is the system of record for the synced tables, and projected into
Iceberg tables that query engines read. It uses only the public APIs of
`@slate/lsm-r2-db` (ordered-change contract, ViewRunner) and
`@slate/lake-iceberg` (catalog, appender). Neither package knows it exists.

## Data flow

```
source API ──(SyncRunner DO, one per table)──► DB rows + checkpoint (one atomic batch)
DB changes ──(ViewRunner "wh-projection", one per shard)──► Iceberg overwrite of touched buckets
```

### Layout (one ordering domain per table)

| Key | Content |
|---|---|
| `wh:<source>.<table>/b<NN>/<pk>` | current row (JSON); a deleted row is a DB delete |
| `wh:<source>.<table>/~ckpt` | the sync checkpoint, written in the same batch as the page it covers |

The routing segment `wh:<source>.<table>` keeps a table on one shard, so a page
and its checkpoint commit atomically and changes arrive in commit order.

### Sync (source → DB)

- One step pulls one page after the checkpoint and writes rows + checkpoint in
  one batch. A crash before the write repeats the page (upserts and deletes are
  idempotent); a crash after it continues from the new checkpoint.
- The SaaS connector pages objects by `(updated, id)` (timestamps tie on
  purpose in the fake API) and then reads the deletion feed. It retries 429
  (honoring `Retry-After`), 5xx and transport errors with backoff.
- Continuous: each SyncRunner keeps an alarm armed (immediate while behind,
  `SYNC_INTERVAL_MS` when caught up, exponential backoff on errors) and pokes
  the projection after every write.

### Projection (DB → Iceberg)

- Iceberg table `warehouse.<source>_<table>`, partitioned by `identity(_bucket)`
  (16 buckets by primary-key hash), plus `_synced_seq`.
- For each ViewRunner batch, every touched bucket is rebuilt from the current
  DB rows and swapped in with one Iceberg `overwrite` commit per table
  (`IcebergAppender.overwrite`). Replays rebuild the same buckets, so the
  projection is idempotent; deletes need no delete files; every snapshot shows
  each bucket at some DB state (`wh.as_of_seq` in the snapshot summary).
- Cost: a change rewrites its bucket (rows / 16). Right for SaaS dimension
  tables. Append-heavy fact sources (files, CDC of large tables) will need
  append + equality deletes instead (later phases).

## Status

| Phase | Source | State |
|---|---|---|
| 1 | Fake SaaS API (Stripe-like) | done: unit test (in process, DuckDB verifies Iceberg row for row against the source, with rate limits, 5xx, ties, updates, deletes, lost writes, projection replay) and workerd test (DOs, catalog, continuous sync converging by itself) |
| 2 | Files on R2 / S3 | next |
| 3 | Postgres incremental queries | planned |
| 4 | Postgres CDC (logical replication) | planned |
