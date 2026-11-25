# Sorted-run layout format (D8)

The LSM below L0 is recorded as **sorted runs**: immutable, ordered lists of
non-overlapping tables, each with a stable id and a `level`. That replaces a
manifest hardwired to "L0 + one L1".

Today only the leveled shape is validated (one run per level), and the
production planner still writes the old layout (L0 → level 1). This change is
about the representation and a safe format transition, not a new compaction
strategy.

## Representation

- **`ShardState.v`** is the layout format:
  - **1**: L0 plus exactly run `L1` at level 1.
  - **2**: L0 plus any set of runs with unique levels.
- **`SortedRun { id, level, tables }`** (`core/runs.ts`).
  - `level` is the **recency rank**: for any key, a lower level holds newer
    versions than a higher level, and every L0 table is newer than every run.
  - Reads use L0 newest-first, then runs by level; the first hit is the newest
    version.
- **Membership changes** (`RunChange`) cover compaction outputs and trivial
  moves. They are validated by `applyRunChange`, separately from any planner:
  - L0 inputs are the oldest L0 tables.
  - Every run stays sorted and non-overlapping, and levels stay unique.
  - Tables move only to a deeper level, keeping their identity (object key,
    size, CRC). A moved table is never retired.
  - **Recency rule:** data placed at level L whose newest source was at level S
    may not pass a remaining run R (S < R < L) that holds any of the same keys.
  - Inputs that leave the live set are retired, and GC deletes them only after
    no lease, snapshot or view needs them.
- **Object identity is unchanged by moves,** so the range cache (ids
  `objectKey#crc@…`), snapshots, leases, consumer pins and GC see the same
  objects.

## Persisted and wire formats

| | Format 1 (before activation) | Format 2 (from the activation record on) |
|---|---|---|
| Commit records | `v: 1`, `compact {removeL0, removeL1, add}`: exactly what v1 binaries write | `v: 2`; `activate: 2` (first v2 record), `runChange` |
| Checkpoints | `v: 1`, `state.l1` and no `runs`: exactly the v1 shape | `v: 2`, `state.runs` and no `l1` |
| Lease grant, v1 request (no `view`) | `{l0, l1, wals}`: a complete format-1 view | **Refused: `IncompatibleFormat` (426)**. No view, not even the cached shared grant. |
| Lease grant, `view: 2` request | `{format: 1, l0, runs, wals}` | `{format: 2, l0, runs, wals}` |
| Compaction job, bottommost (absent flag) | Unchanged message; v1 workers handle it correctly | Same |
| Compaction job, `bottommost: false` | – | Registers only with workers declaring `runs: 2`; v1 workers are refused before any work |

New code reads both formats and accepts v1 records only before activation and
v2 records only from activation on, checked in the chain fold.

## Activation protocol: explicit, one fenced commit

`ShardEngine.activateRunFormat()` (admin: `POST /admin/<shard>/activate-runs`)
publishes one `v: 2` record `{activate: 2}`.
- It is a normal commit: a create-if-absent numbered slot under the owner's
  epoch. So it is **atomic, fenced and monotonic**. Repeating it is a no-op.
- Nothing activates automatically. Production never calls it, and no planner
  needs format 2 yet. Lazy activation on demand is deferred to the planner
  decision.
- **Lease grants decide from the state they commit on.** The format check and
  the view come from the same state (inside the commit builder). A lease that
  races activation therefore either commits before it, receiving a complete
  format-1 view, or is refused. Activation also drops the cached shared grant.

### How each old (v1) component fails after activation

Verified against a frozen copy of the v1 core (`test/compat/v1`):

| v1 component | Behaviour after activation |
|---|---|
| Owner (writer) opening the shard | Chain load fails: the decoder rejects `v: 2` records and skips v2 checkpoints. It never returns a state. |
| Stale v1 owner already running | Fenced by the claiming owner (existing epoch fencing). Its reload then fails as above. |
| Best-effort reader (R2 only) | Same chain load failure; never a value. |
| Above a history floor (history reclaimed behind v2 checkpoints) | "No valid checkpoint at or above the floor": fails. |
| Protected reader, `acquireReadLease` without `view` | Owner refuses with `IncompatibleFormat`. v1 code predates the tag and surfaces it as `Unavailable`: it still fails, with no view. |
| Lease acquired before activation | Keeps its immutable format-1 view and GC protection (protection is by generation). Renewal works until expiry; then `LeaseExpired`. |
| Compaction worker (v1) | Registers without capabilities. Bottommost jobs (unchanged messages) still work; non-bottommost jobs are refused at registration. |

**Rollback.** Before activation, every persisted byte is v1. A v1 binary
recovers the shard completely (keys, snapshots, receipts), and the new code
can take it back (tested both ways). After activation there is no rollback: v1
binaries fail closed, as above. There is no downgrade path and nothing
converts format 2 back to format 1.

## Compatibility matrix (tests)

`test/unit/compat.test.ts`, `test/unit/runs.test.ts`, `test/workers/format.test.ts`:

| Case | Result |
|---|---|
| New writer, pre-activation → v1 owner | Recovers every key, snapshot and receipt; all records and checkpoints are v1-shaped |
| v1 writer (with v1 compaction) → new code | Loads, reads and continues; dedupe receipts honoured |
| Activation → v1 owner / v1 chain loader / v1 best-effort reader | All fail, also above a reclaimed history floor; new code loads from v2 checkpoints and stale v1 hints |
| v1 lease request after activation (new and cached shared grant) | `IncompatibleFormat` at the owner; `Unavailable` in v1 code; never a view |
| v1 lease held across activation, moves, compaction, GC | Its view stays readable, objects stay, renewal works |
| Activation racing v1 lease requests | Each grant is pre-activation and complete, or refused |
| Stale v1 writer / stale pre-activation incarnation | Cannot publish |
| Crash before / after (reply lost) the activation commit | Before: still format 1 (v1 opens). After: format 2 on recovery (v1 fails) |
| Compaction above a deeper run | Tombstones kept (hides older versions); v1 worker refused; new worker installs |
| Invalid changes (move up, overlap, recency, identity, L0 order) | Refused before publication |
| Property/oracle, 12 seeds | Random writes and deletes, flushes, compaction, activation, random moves, restarts and GC; reads (owner, v2 reader, recovery) match the oracle |
| workerd wire | Admin activation; v1-shaped DO RPC refused with the typed error; API Worker snapshot and published reads correct after a move to level 2 |

Mutation check: with the owner's refusal of v1 lease requests disabled, 3
matrix tests fail.

## Limitations (explicit)

- **One run per level.** L0 sublevels, and tiered or hybrid layouts with
  several runs per level, would need an explicit recency rank beyond `level`.
  They are not supported, and the validator refuses them.
- **No production planner uses format 2.** Format-2 shards are reached only by
  explicit activation, and deeper runs only by trivial moves (a test hook).
  L0 → level 1 compaction works on both formats. Compactions that merge deeper
  runs, bounded key-range jobs and parallel jobs are the next decisions.
- **Retention evictions** (opt-in policies) only rewrite level-1 tables with no
  deeper overlap. With deeper runs, those keys are not evicted until a
  bottom-level compaction exists.
- **No mixed-version deployment beyond the cases above has been exercised on
  Cloudflare.** For example, an old API Worker isolate calling a new owner
  over RPC during a deploy is covered by the owner-side refusal, but has not
  been run on the platform.
