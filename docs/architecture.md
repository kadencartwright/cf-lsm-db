# Architecture and decision notes

> Module layout: this document describes **`packages/lsm-r2-db`**, the
> application-agnostic database (`@slate/lsm-r2-db`). The Iceberg lake layer
> (`packages/lake-iceberg`) and the product-analytics POC
> (`apps/product-analytics-poc`) are separate modules built only on its public
> API (§14); they are described in [analytics-iceberg.md](analytics-iceberg.md).

This is a research prototype of an ordered key-value LSM in the style of
SlateDB, built natively on Cloudflare primitives: one Durable Object (DO) owns
each shard and is its single writer, immutable WAL/SST objects live in R2,
fixed-snapshot reads run in a separate reader that needs only R2, and
compaction runs as a bounded Queue job. Everything here was run and tested
only against local emulators (`alchemy dev` / Miniflare / workerd). Nothing in
this document is evidence of production behavior.

## 1. Durability contract (R2-authoritative baseline)

A write is acknowledged only after both of these happen:

1. Its immutable WAL object `s/<shard>/wal/<epoch>-<firstSeq>-<rand>.wal` is
   fully uploaded to R2.
2. The next numbered commit record `s/<shard>/commit/<gen>` that references
   that WAL is created with `If-None-Match: *`. In the Workers API this is
   `onlyIf: { etagDoesNotMatch: "*" }`.

R2 alone is enough to reconstruct every acknowledged mutation, every dedupe
receipt still inside its window, and every snapshot lease. The DO keeps two
rows in SQLite, neither of them authoritative:

- `meta.shard`: which shard this object instance is bound to.
- `meta.checkpointGen`: a hint for bootstrap. It is written once per
  checkpoint, never once per mutation.

In-memory state (memtables, the receipt map, the job registry) is disposable.
The decisive tests delete the DO's SQLite and memory, keep R2, and verify that
everything comes back (§9).

There is no DO-journal fast-ack mode. A mode that acknowledged after a DO
SQLite write and uploaded to R2 later would be a different contract: SQLite
would then be the sole home of acknowledged data until upload, and an "erase
DO state" test would lose data by design. It would have to be a separate,
opt-in mode with its own name and its own tests. It is not implemented here.

## 2. Publication protocol

```
client ─► API Worker ─► ShardOwner DO (single writer)
                         │ 1. queue request (bounded buffer, dedupe check)
                         │ 2. seal group: assign seqs, encode WAL
                         │ 3. PUT wal/<unique>          ← overlaps earlier groups
                         │ 4. PUT-IF-ABSENT commit/<g+1> (serial; waits for 3 and for g)
                         │ 5. apply to memtable, record receipts, resolve clients
```

- **Upload the artifact first, publish second, reclaim later.** An object that
  exists in R2 is not live because it exists. It is live only when the folded
  commit chain references it. Orphans of crashed uploads stay invisible and are
  collected after `orphanGraceMs`.
- **Metadata is published serially.** Each commit step is chained after the
  previous one (`enqueueCommit`), so generation g+2 is never attempted before
  g+1 resolves. WAL uploads of later groups overlap, up to `pipelineDepth`.
- **Logical sequence and generation are separate.** `seq` numbers user
  batches. One seq per batch, and every key in the batch shares it. `gen`
  numbers commit records. Flush, compaction, snapshot, GC and claim records
  advance `gen` but not `seq`.
- **Group commit.** Requests accumulate for up to `groupDelayMs` or
  `groupBytes`. Each sealed group becomes one WAL object and one commit record,
  which costs 2 R2 Class A operations however many batches the group holds.
- **Pending data stays invisible.** The memtable and receipts change only after
  step 4 succeeds. If the process dies after step 4 but before step 5, the
  write is recovered forward from R2 (tested).

### Ambiguous outcomes

Every storage error is treated as ambiguous. The engine retries the same
idempotent operation. A WAL retry re-sends the same bytes to the same unique
key. A commit retry re-issues the same conditional create. If the create
reports the key as already present, the engine reads the slot and compares
hashes. Equal bytes mean an earlier attempt landed, so the write is a success.
Different bytes mean another writer owns the slot, so this writer is fenced.

The engine never takes a negative read as proof that an in-flight PUT failed.
If retries run out (`storageRetries`), the incarnation poisons itself
(`Ambiguous`) and refuses all further work. The next incarnation resolves the
outcome from R2, and clients resolve it by retrying with their `requestId`.

## 3. Fencing and owner epochs

Every new engine incarnation does the following:

1. Folds the chain.
2. Publishes a `claim` record at the next slot, with `epoch = prev + 1` and a
   random owner token.

After that, the fold rejects any non-claim record whose epoch or owner does
not match the latest claim. Fencing comes from create-if-absent on numbered
slots. Here is what happens to a stale writer that resumes after a takeover:

- Its commit targets a slot that already holds the newcomer's claim (or a
  later record), so the create fails.
- Its next read of the slot shows a foreign owner, so it stops with `Fenced`.
- It cannot skip ahead, because it never creates g+2 before it has resolved
  g+1 as its own.

DO single-threading is not relied on for atomicity across `await R2` calls, and
it does not fence in-flight I/O. The test "paused old writer resuming after
replacement" pauses writer A after its WAL upload and immediately before its
commit. Writer B then claims and writes. When A is released, its commit is
rejected and its WAL stays an orphan.

There are some deliberate costs:

- Each DO cold start costs one claim PUT plus the recovery reads (§8).
- A fenced incarnation drops its engine, and the next request opens a fresh
  incarnation.
- A permanently split-brained pair of live instances would leapfrog each
  other's claims. Each would still fail safely (no lost acknowledged writes),
  but neither would make progress. The single-instance guarantee of Durable
  Objects is what prevents that in normal operation.

Commit slots below the head are only deleted behind the fenced history floor
of §12: a removed slot could otherwise be recreated by a stale writer's
create-if-absent. The floor (create-if-absent markers that only rise) plus the
publisher's floor re-check after long unconfirmed periods restore that
fencing; recovery and readers never look below the floor.

## 4. Recovery and head discovery

`loadChain` performs these steps:

0. **Read the history floor** (§12): one LIST of `floor/`. Commit slots and
   checkpoints below the floor may be reclaimed or may hold a stale
   publisher's garbage, so only checkpoints at or above the floor are
   candidates. A floor without a valid checkpoint at or above it is
   corruption.
1. **Pick a checkpoint candidate.** Candidates come from the DO SQLite hint,
   then the mutable R2 `head` hint, then a listing of `ckpt/`. Every candidate
   is validated: `ckpt/<g>` must parse, and its `commitHash` must equal the
   SHA-256 of the canonical `commit/<g>`. A forged or stale checkpoint (tested
   with `ckpt/99` plus a lying `head`) is ignored. The largest filename is
   never trusted.
2. **Fold the tail.** List `commit/` after the checkpoint and fold each record.
   Each one needs `gen = prev+1`, `parent = prev.hash`, and a valid
   owner/epoch. A gap is treated as corruption, not as the end of history.
   Finally, probe the next slot.
3. **Replay the hot tail.** GET every live WAL, verify its SHA-256 against the
   manifest, and apply it to a fresh memtable. Rebuild dedupe receipts from the
   WAL entries and from live receipt segments, keeping only those inside the
   window.
4. **Claim** a new epoch (§3). If another claimant won the slot, reload and
   retry.

A checkpoint (`ckpt/<g>`, a create-if-absent copy of the folded state) is
written every `checkpointEvery` generations. A checkpoint is also written right
after a recovery that had to replay a long tail. Checkpoints bound normal
replay. Their absence never affects correctness.

## 5. Read path

- **Current reads go through the owner DO.** They read
  `memtable (active + frozen) → L0 newest-first → L1` at
  `atSeq = lastSeq` and return the shard's committed `seq`.
- **Session reads.** `minSeq` waits until the owner has published that seq,
  for at most 5 s. A seq that was never assigned fails at once with
  `SequenceNotReached` (409).
- **Receipts.** Each receipt carries `{shard, seq, gen, epoch, requestId}`.
- **Fixed-snapshot and published reads go through `SnapshotReader`** (the
  API Worker uses it; so can any reader-only client). Data never flows through
  the owner. In **protected mode** (the default in the Worker) the reader takes
  a persisted **reader lease** (§8a) from the owner, which hands over the exact
  view at the lease generation (L0/L1 tables + WAL tail); the reader then reads
  only R2. In **best-effort mode** (no lease port, R2-only) it folds the chain
  itself, caches the manifest for at most `min(1 s, gcGraceMs/4)`, refreshes by
  probing `commit/<gen+1>` (reloading from a checkpoint instead when its copy is
  older than the history retention), and relies on `gcGraceMs`.
- **Expired or released snapshots.** A snapshot that is absent or past
  `expiresAt` when a read session opens fails with `SnapshotExpired` (410).
  An open session keeps reading its leased view at the snapshot seq even if
  the snapshot expires meanwhile: the leased files still contain the versions.
- **Published reads.** `GET /v1/published/<shard>/kv/<key>?minSeq=` reads the
  latest published state from R2 without the owner, with bounded staleness.
- **SST access.** One ranged GET reads the table tail (bloom + index + meta +
  footer), using `tailOffset` from the manifest. One ranged GET then reads each
  needed block. Both are cached in a byte-bounded LRU keyed by
  `objectKey@offset+length`. Object keys are unique and never rewritten, so the
  cache never needs invalidation and can be dropped at any time. Concurrent
  misses share one GET.
- **Tiers below the RAM cache (`core/ranges.ts`).** Only immutable ranges reach
  them: SST tails and blocks, and whole WAL objects. Manifests, commit probes and
  leases never do. Both tiers are optional, and with neither the reads behave as
  before.
  - **Range ids.** A range is identified by `objectKey#check@offset+length`.
    `check` is the footer CRC for SSTs and the sha256 for WALs.
  - **Local tier (seam A).** `getSync` / `offer` / `drop`, synchronous and
    colocated (for example Durable Object SQLite). It is consulted after a RAM
    miss.
    - Bytes from it go through the same decode, CRC and sha256 checks as R2
      bytes. Bytes that fail are dropped and re-read from the source.
    - A tier that throws counts as a miss, and `offer` never blocks.
    - `syncProbe` (`none` | `tails` | `all`) decides what the synchronous
      `getCached` fast path may read from it. It defaults to `none`, and stays
      experimental (see docs/range-cache.md).
  - **Admission (core, platform-neutral).** Reads carry an intent: `point`;
    `scan` (the first `shortScanBlocks`, default 4, of each scan iterator);
    `bulk` (the rest of a scan); `compaction`.
    - Only `point` and `scan` reads are offered. `bulk` reads use RAM and local
      hits but fill neither. Compaction bypasses both tiers.
    - Policies: `all`, `second-fetch`, `meta-second`, and **`meta-repeat`
      (default)**. Tails are offered at once. A block is offered on its second
      logical access, RAM hits included, from the bytes RAM already holds: no
      refetch or re-encoding.
    - WAL objects are offered only with `wal: true`.
    - Second-fetch tracking is a bounded FIFO of 32-bit id hashes.
    - A range found corrupt is re-offered once its good bytes are read,
      whatever the policy.
  - **Range source (seam B).** It reads ranges on a local miss. The default is
    the object store, and remote caches decorate it. A reader session's lease
    guard wraps the outermost source.
- **Scan pages read only what they need.** `viewScan` bounds the merge's chunk
  to `limit + 1` versions. A short scan used to read about 1,024 versions per
  source (fixed in Phase 1).
- **The owner's DO SQLite range tier** (`cloudflare/range-cache.ts`) is
  experimental and **off unless configured**: `SLATE_RANGE_CACHE` JSON, or the
  `/test/<shard>/range-cache` hook. It holds R2 ranges in rebuildable tables
  beside `meta`; R2 stays the only authority. Details, measurements and
  limitations are in docs/range-cache.md.
  - **Storage.** One WITHOUT ROWID tree per range (`single`, default; one billed
    row per insert), plus one row per (class, object) for FIFO order and bytes.
  - **Bounds.** 512 MiB total cap. Soft class budgets: meta (tails) 64 MiB, wal
    0, data the rest; a class may borrow while under the cap. Eviction is FIFO
    by object, from the class furthest over its budget. `maxDatabaseBytes`
    (1 GiB) guards the real SQLite size.
  - **Writes.** A bounded, deduplicated in-memory queue is lost on restart, and
    is dropped rather than slowing the engine. Batches are bounded, one
    `transactionSync` each, on a **one-shot `background` timer (default)**, or
    on the shared alarm (`alarm`, kept for comparison). Nothing is scheduled
    once the queue is drained: strict scale-to-zero. No writes on hits.
  - **Output gate.** `sql.exec` has no unconfirmed option, so cache writes are
    output-gated like every other write of the object. A write that fails to
    confirm resets the object (platform behaviour).
  - **Cleanup.** GC calls `onObjectsDeleted` after deleting retired tables,
    which only happens once no lease, snapshot or view needs them. The tier then
    removes those objects' ranges in bounded steps.
- **Reader sessions check their lifetime on every read.** `ReadSession.get` /
  `scan` check the lease (renewing it if allowed) before answering, even when
  RAM or the local tier holds every byte. They also check before each fetch. A
  closed or expired session never answers.
  - The owner's synchronous fast path is unchanged. It reads the owner's
    current view, which nothing can collect while the owner is live.

- **Layout format.** L0 plus sorted runs (`core/runs.ts`): format 1 is L0 + run
  "L1" (v1 records and checkpoints); format 2 is explicit, irreversible
  activation. v1 readers are refused with `IncompatibleFormat` rather than
  given partial views. See docs/runs-format.md.

## 6. SST format v1

- **Data blocks.** Each block holds records `[varint klen][key][u64 seq][u8 kind][varint vlen][value]`
  sorted by (key asc, seq desc), then a CRC32. Every version, including
  tombstones, is a separate record.
- **Bloom section.** Double-hashed FNV-1a with an fmix32 finalizer, at
  `bloomBitsPerKey` bits per key (default 10; the measured false-positive
  rate is under 3%).
- **Sparse index section.** One entry per block: first and last (key, seq),
  plus the block's offset and length.
- **Meta section.** JSON with counts, the min/max key and min/max seq.
- **Footer.** 56 bytes: magic, version, section offsets and a footer CRC.
- **Configuration.** Block size (`blockBytes`), compaction table size
  (`tableBytes`) and flush threshold (`flushBytes`) can all be set through
  `SLATE_CONFIG`.
- **Bounded memory.** A flush writes one L0 table from a frozen memtable. Its
  size is bounded by `maxUnflushedBytes`.

## 7. Flush, compaction, retention

**Flush (owner, background).** A flush freezes the active memtable and builds
one L0 SST. It also writes a receipt segment (`rcpt/…`) holding the dedupe
receipts of the flushed range that are still inside the window. It then
publishes `flush{upTo, sst, walKeys, receipts}`. The flushed WALs are retired
in the same record. Frozen memtables are never mutated, and iterators over the
active memtable are stable because its key array and version lists are
copy-on-write.

**Compaction (Queue job, outside the write path):**

1. **Plan (owner).** Choose the oldest L0 tables, up to
   `maxCompactionInputBytes`, plus every overlapping L1 table. Record the
   retention set (unexpired snapshot seqs below the job's `maxInputSeq`).
   Assign a job token `epoch:owner:jobId` and a lease.
2. **Execute (consumer).** Register a unique attempt id with the owner, which
   protects the attempt's outputs from orphan GC. Stream a k-way merge with
   bounded memory: one read-ahead chunk per input (1 MiB by default), plus the
   one output table being built. Apply snapshot-aware retention. Split outputs
   at `tableBytes` without ever splitting one key's versions. Name each output
   `sst/c-<jobId>-<attempt>-<n>.sst`.
3. **Install (owner).** Validate the token, the job state and the attempt
   registration. Read each output's tail from R2 and check its metadata against
   the claimed reference (existence is not enough). Check coverage: outputs
   must be within the input key range, sorted and non-overlapping, have
   `maxSeq ≤ maxInputSeq`, and hold no more records than the inputs. Then,
   inside the serial publication step, check against the current state that
   the input set is still exactly live, that the L0 inputs are still the
   oldest tables, that no unexpected L1 overlap exists, and that every live
   snapshot below `maxInputSeq` is in the job's retention set.

The validation compares sets, not generations, so unrelated foreground commits
and new flushes during a job do not starve it (tested).

**Retention.** For each key, compaction keeps the newest version, plus the
newest version at or below each retained snapshot seq. L1 is the bottom level,
so a trailing tombstone with nothing older retained is dropped. A tombstone
that shadows a retained older value is kept, so values are never resurrected.
A mutation test that breaks either rule makes the randomized model fail.

**Duplicates and staleness.** These outcomes are idempotent:

- A second delivery of an installed job is rejected before it starts.
- A concurrent duplicate attempt loses at install time.
- A job whose token belongs to an old epoch, or whose lease expired, is
  rejected, and its outputs become orphans.
- Once a job is aborted, its outputs can never be adopted.

**Dispatch reconciliation.** The DO alarm runs `maintain()`. It re-plans when
L0 is over the trigger. It re-dispatches active jobs that were never
dispatched, or that have shown no progress for 30 s, and it aborts expired
leases. Alarms are sparse: one is armed only when work becomes due earlier
than the alarm already armed.

## 8. Garbage collection

The owner runs GC in bounded passes (`maxGcDeletes` per pass).

1. **Retired objects** (flushed WALs, compacted inputs, expired receipt
   segments) record the generation `r` that retired them. Object `x` retired at
   `r` is deleted only when **all** of these hold:
   - no live reader lease (§8a) has `gen < r` — lease expiry is compared with
     `expiresAt + clockSkewMs`;
   - no in-flight owner read pins a view generation `< r` (owner reads register
     their view generation in memory for their duration);
   - no active compaction job uses it as an input;
   - it has been retired for `gcGraceMs` (protection for best-effort,
     lease-less readers only).
   The deletion is then recorded in the chain (`gc{deleted}`).
2. **Orphans** are unreferenced objects under `wal/`, `sst/` and `rcpt/` older
   than `orphanGraceMs`, skipping in-flight uploads and registered attempt
   outputs. Scans LIST (Class A), so they run at most every
   `orphanScanIntervalMs`.
3. **Commit/checkpoint history** is reclaimed separately, behind a fenced
   floor (§12).

**Snapshot safety comes from retention, not file pinning.** A snapshot keeps
its versions alive inside whatever tables hold them. **Reader safety comes
from leases**: a leased view's files are pinned until the lease expires.

### 8a. Reader leases

- `acquireReadLease({ttlMs, minSeq, minGen, shared})` commits
  `leaseAdd{id, expiresAt}`; the lease records the generation and committed
  seq of its view and is part of the folded state, so **it survives owner
  crashes and replacement** (a new owner adopts every live lease from the
  chain).
- **Amortized:** shared grants reuse the newest shared lease while it has at
  least `ttl/2` left and satisfies `minSeq`/`minGen` — one commit per ~`ttl/2`
  regardless of read rate (measured: 10,000 reads over 10 minutes → 20 lease
  commits, 0.002 Class A per read; dedicated leases cost 2 commits per read).
  `renewReadLease` commits only when less than `ttl/2` remains.
- **Expiry fails loudly.** A `ReadSession` checks its lease before every
  object fetch, treating it as expired `clockSkewMs` early. If expired it
  renews (when allowed) or throws `LeaseExpired` (410); an expired lease can
  never be renewed. A missing object in a live leased view is reported as
  corruption, never silently skipped. A long or paused read is therefore
  either protected for its whole duration or fails and must reopen.
- **Crashed readers** simply stop renewing; their leases expire and GC
  proceeds. Clock assumption: skew between owner and readers is below
  `clockSkewMs` (default 2 s).

## 9. Idempotency

The dedupe scope is a shard plus a `requestId`, of at most 128 bytes. Each WAL
entry stores the requestId, the SHA-256 of the canonical normalized ops, and
the commit timestamp.

- A retry with the same id and contents returns the original receipt, marked
  `deduplicated: true`.
- A retry with the same id and different contents fails with
  `IdempotencyKeyReused` (422).
- A concurrent retry while the original is still pending attaches to the same
  promise.

The retention window is `dedupeWindowMs`, 10 minutes by default, measured from
the original commit. Receipts outlive the WALs they came from because flush
copies them into receipt segments, which expire through `receiptExpire`
records. A retry after the window may be applied again. This is documented
behavior, not a bug.

## 10. Static routing

The routing segment is the key bytes before the first `/`. A key's shard is
`FNV-1a(segment) mod SHARD_COUNT`, with 4 shards by default. A batch that
spans shards is rejected. Ordered scans route by prefix. There are no
cross-shard transactions and no global snapshot. Every `seq` is per shard.

## 11. Testing scope and fidelity

- **Real emulation.** The workerd tests use the real emulated bindings
  (DO SQLite, R2, Queues) through `@cloudflare/vitest-plugin`.
- **Distributed failures are injected, not emulated.** The emulator cannot
  naturally produce crashes at precise points, lost responses or paused
  writers. Those scenarios wrap the real R2 binding in `FaultStore`, which
  throws before or after a specific operation, delays it, or pauses it on a
  gate. These tests model those failures. They do not prove behavior under
  real network partitions or under R2's production consistency.
- **Process-level failures.** `pnpm test:e2e` runs `alchemy dev` and
  SIGKILLs the whole process group while writes are in flight. It then
  deletes the shard's DO SQLite files on disk and restarts the runtime.

## 12. Metadata history reclamation (fenced floor)

The commit chain grows by one object per commit. `reclaimHistory()` (run by
`maintain()` every `historyGcEveryGens`) bounds it:

1. Pick the newest durable checkpoint `C` above the current floor whose commit
   record is older than `historyRetainMs + clockSkewMs` (the restore/audit
   window; default 1 h).
2. Create the floor marker `floor/<C>` with create-if-absent. Markers are never
   overwritten; the floor is the largest marker, so it only rises (no CAS
   needed).
3. Delete `commit/` slots, checkpoints and older floor markers below `C`.

What still needs history is all inside checkpoint `C`'s state: snapshots,
reader leases, cursors, policies, live WAL/SST/receipt refs and jobs' inputs.
Dedupe receipts live in WALs and receipt segments, not in history, so the
R2-only recovery contract (including dedupe) is unchanged — tested by deleting
DO state after reclamation.

**Stale publishers.** A writer that stalls (or idles) and then creates slot
`g` with create-if-absent could succeed on a *reclaimed* slot. Fencing: slot
`g` was empty when the writer last confirmed the head (its last successful
publish or load). Anyone else's record at `g` is newer than that moment, and a
slot is reclaimed only once its record is older than `historyRetainMs`. So if
the writer confirmed within `historyRetainMs − 2·clockSkewMs`, its create is
genuine and needs no extra request (steady state: **zero** extra operations).
Otherwise it LISTs `floor/` after `g` once; a marker above `g` means the
create landed in reclaimed history, and the writer reports `Fenced` instead of
acknowledging. The garbage slot is below the floor, so recovery never reads it
and the next pass deletes it. Tested: a writer paused inside its commit while
a new owner writes, checkpoints and reclaims; on release its create succeeds,
it is fenced, and a fresh R2-only recovery never sees its write.

Measured (`pnpm --filter @slate/lsm-r2-db lifecycle-bench`, 5,000 commits over
83 simulated minutes, 1 h retention): reclamation deleted 1,363 objects for 6
Class A + 59 Class B; recovery cost is unchanged (3 Class A, 5–6 Class B); a
commit after 2 h idle cost 1 extra LIST.

## 13. Consumer cursors and opt-in retention

- **Cursors** (`registerCursor`, `consumerPlan`, `advanceCursor`,
  `dropCursor`; `readChanges(store, plan)` reads the range straight from R2)
  are durable, contiguous per-shard watermarks in the commit chain. A *pinning*
  cursor makes compaction keep every version above it (`keepAbove`), so the
  consumer sees each change, not just the newest value per key.
  `changes({from, to, prefix})` reads a seq range from the owner's current
  view including the unflushed tail.
- **The DB never deletes data because a consumer processed it.** Live keys are
  kept until explicitly deleted.
- **Retention policies are opt-in** (`setRetentionPolicy({id, prefix,
  cursor})`): compaction drops versions under `prefix` with
  `seq ≤ min(cursor, every pinning cursor)` unless a live snapshot could see
  them (`seq ≤ max snapshot seq`). Installation is validated against snapshots
  created during the job. L1 tables are rewritten by retention compaction when
  a cursor advances (`evictedThrough` prevents rework). Dedupe receipts are
  independent of data and survive eviction.

## 14. Module boundaries and hosts

- `@slate/lsm-r2-db` exports: `ShardEngine`, `Database` (in-process
  multi-shard facade), `SnapshotReader`/`ReadSession`/`LeasePort`,
  `readChanges`, `runCompaction`, the `ObjectStore` interface with adapters
  `R2Store` (`/adapters/r2`), `S3Store` (`/adapters/s3`), `MemStore`
  (`/adapters/memory`), and the Cloudflare host (`/cloudflare`:
  `ShardOwner`, `createSlateHandler({routes})`, `authenticate`,
  `ownerLeasePort`, `consumeCompactions`). `hosts/rivet` hosts the same engine
  on Rivet + S3.
- It imports nothing from the lake or the app, has no analytics/Iceberg/DuckDB
  dependency, and mentions no analytics identifiers.
  `scripts/check-boundaries.ts` enforces this (and public-entry-only imports
  everywhere) in `pnpm test`.
- **Auth.** Every `/v1`, `/admin` and `/test` route requires a bearer token
  whose SHA-256 is configured in `SLATE_API_TOKENS` (roles read < write <
  admin; unset = everything refused). Test hooks additionally need
  `TEST_HOOKS=1`, which only local fixtures and test configs set.


## Consumers: the ordered-change contract (generic; used by every app)

Applications that derive state from a shard's changes (materialized views,
syncs, exports) rely only on the guarantees below. Each is tested in
`packages/lsm-r2-db` (`test/unit/consumers.test.ts`,
`test/views/view-runner.test.ts`). Nothing else about compaction, paging or
flushing is part of the contract.

### 1. Ordering domains

- A key's **routing segment** (everything before its first `/`) is its
  ordering domain.
- All keys of a domain live on one shard. Their commits are totally ordered by
  `seq`, and a batch within one shard is atomic.
- Any future resharding must move whole domains and preserve this.

### 2. In-order delivery

`changesInOrder({from, to, prefix})` returns **every version** with
`seq ∈ [from, to]` under the prefix:

- in commit order (`seq` ascending; key order within one `seq`);
- deletes included (value `null`);
- unflushed versions included;
- the caller bounds the range.

### 3. Consumer cursors with scoped history pins

- `registerCursor(name, {from, pinsChanges, prefix})` registers a cursor.
- A pinning cursor keeps every version above its position readable until it
  advances.
- With `prefix`, the pin covers **only keys under that prefix**. A slow
  consumer never holds back compaction, or opt-in retention, of unrelated keys.
- Cursors without a prefix pin the whole shard (the previous behavior).
- Cursors and pins are recovered from the object store like every other
  metadata.

### 4. ViewRunner

`ViewRunner` (`@slate/lsm-r2-db/cloudflare`) is the supported way to consume
changes. An application defines `{name, prefix, apply(batch, read) → ops}` and
the runner owns everything else:

- the scoped cursor;
- batches in commit order;
- flushing when poked;
- committing `apply`'s writes **atomically** with a per-domain applied-through
  marker (`<segment>/\0view\0<name>`), so a replay after a crash or a lost
  cursor is skipped;
- the alarm loop and backoff;
- status.

The rules for `apply`:

- Its writes must stay on the view's shard.
- External side effects (lake commits, webhooks) must be idempotent on their
  own.

**Rule for applications:** consume changes through `ViewRunner`. Do not call
the low-level consumer RPCs directly.
