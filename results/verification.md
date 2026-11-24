# Verification run (local emulators only)

Date: 2026-11-24T23:30:25.724Z (UTC). Host: Linux, Node 24.19.0, pnpm 11.20.0. No Cloudflare credentials, remote bindings or deploys were used.

| command | result |
|---|---|
| `pnpm typecheck` | pass (tsc 7.0.2, strict) |
| `pnpm test:unit` | 3 files, 25 tests passed (codecs, chain fold/checkpoint validation, retention, 12-seed randomized model x 300 steps on MemStore) |
| `pnpm test:workers` | 5 files, 26 tests passed in workerd via @cloudflare/vitest-plugin 1.7.0 (real emulated DO SQLite + R2 + Queue) |
| `pnpm test:e2e` | PASS under `alchemy dev` 2.0.0-beta.87 — see `results/e2e-recovery.json` |
| `pnpm demo` | completed (batch, dedupe retry, snapshot, read-your-writes, flush, Queue compaction, snapshot read after compaction) |
| `pnpm restart-check -- erase` | verified=true, r2FilesPreserved=true |
| `pnpm bench` | completed; `results/bench.md`, `docs/benchmark.md` |

Mutation checks (run manually during development, then reverted): removing snapshot retention from the compactor, or dropping the newest instead of the trailing tombstone, makes the randomized model fail on every seed; disabling tombstone dropping fails the retention unit test.

## Decisive recovery evidence (process-level, `pnpm test:e2e`)

- Shard 1: 190 batches tracked (40 in flight at SIGKILL: 13 acknowledged before the kill, 27 lost acknowledgements, of which 27 had in fact committed — each verified atomic (all keys or none) and deduplicated on retry).
- Deleted only `b33c777e69e1693a200baff0ac20d03db6cdbf3ad708c16ba3111ffbbdec3539.sqlite, b33c777e69e1693a200baff0ac20d03db6cdbf3ad708c16ba3111ffbbdec3539.sqlite-shm, b33c777e69e1693a200baff0ac20d03db6cdbf3ad708c16ba3111ffbbdec3539.sqlite-wal` from the stopped runtime's DO directory; other DO files kept: 6; files under the shared emulated R2 store (`.alchemy/local/r2`) unchanged: 5048.
- After restart the DO had empty SQLite; recovery: {"replayedRecords": 3, "walsReplayed": 6, "checkpointGen": 16, "ms": 29}, R2 ops 2 Class A / 16 Class B. Epoch 1 → 2.
- Verified: 550 keys equal to the reference model (all acknowledged batches and deletions), snapshot `d61d009558f3c17e` at seq 120 (343 keys) identical via the independent reader, 190 dedupe receipts returned the original seq, requestId reuse with other contents → 422, other shard untouched.

The in-runtime variant (`test/workers/durable.test.ts`, "DECISIVE") additionally deletes the DO's SQLite via `ctx.storage.deleteAll()` + abort and checks the same properties plus that only the `meta` table (≤2 rows) exists afterwards.
