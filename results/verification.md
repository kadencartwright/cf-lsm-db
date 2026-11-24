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

Latest run (2026-11-24T23:32:20.010Z), recorded in `results/e2e-recovery.json`:

- **Batches.** Shard 1 had 190 batches tracked. 40 were in flight when the runtime was SIGKILLed: 20 were acknowledged before the kill, and 20 lost their acknowledgement. Of those 20, 0 had actually committed. Every lost-ack batch was checked for atomicity (all of its keys or none) and then retried with the same requestId. Retries of committed batches were deduplicated; retries of uncommitted ones were applied fresh.
- **An earlier run** of the same script (before a launcher fix that kills orphaned workerd processes) hit the other branch. 13 batches were acknowledged before the kill and 27 acknowledgements were lost; all 27 of those batches had in fact committed and deduplicated on retry. Together the two runs cover both lost-ack outcomes.
- **What was deleted.** With the runtime stopped, only `0914d39827d0182d09284d8c7e031ce50823f898e8bff3d1dc7c2f76505fb161.sqlite, 0914d39827d0182d09284d8c7e031ce50823f898e8bff3d1dc7c2f76505fb161.sqlite-shm, 0914d39827d0182d09284d8c7e031ce50823f898e8bff3d1dc7c2f76505fb161.sqlite-wal` was deleted. 6 other DO files were kept. The 5257 files under the shared emulated R2 store (`.alchemy/local/r2`) were unchanged.
- **Recovery.** After the restart the DO's SQLite was empty. Recovery reported `{"replayedRecords": 1, "walsReplayed": 4, "checkpointGen": 16, "ms": 29}` and cost 2 Class A and 12 Class B R2 operations. The owner epoch went from 1 to 2.
- **Verified after recovery:**
  - 550 keys matched the reference model, covering every acknowledged batch and deletion.
  - Snapshot `0a5d402ef2530b1f` at seq 120 (343 keys) read back identically through the independent reader.
  - 190 dedupe receipts returned their original seq.
  - Reusing a requestId with different contents returned 422.
  - The other shard was untouched.

The in-runtime variant (`test/workers/durable.test.ts`, "DECISIVE") additionally deletes the DO's SQLite via `ctx.storage.deleteAll()` + abort and checks the same properties plus that only the `meta` table (≤2 rows) exists afterwards.
