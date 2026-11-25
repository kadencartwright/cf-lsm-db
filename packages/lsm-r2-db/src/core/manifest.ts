/**
 * The authoritative commit chain. Each shard's history is a sequence of
 * immutable, numbered commit records `commit/<gen>` created with
 * If-None-Match:* (create-if-absent). A record names its parent's hash, so the
 * chain is self-validating. `ShardState` (the "manifest") is a pure fold of
 * the chain; checkpoints are cached folds validated against the chain.
 *
 * Formats. `ShardState.v` is the layout format. Format 1: L0 plus one sorted run
 * "L1"; records and checkpoints are v1, byte-compatible with v1 binaries.
 * Format 2: L0 plus sorted runs (runs.ts); it begins with an explicit `activate`
 * record (v2), and every later record and checkpoint is v2. v1 code cannot
 * load past it: its decoder rejects v2 records, skips v2 checkpoints, and
 * fails when no v1 checkpoint is left above the history floor. The transition
 * is a normal fenced commit (create-if-absent slot, owner epoch), so it is
 * atomic and monotonic; there is no way back to format 1.
 */
import { Effect } from "effect";
import { CorruptionError, fromUtf8, sha256Hex, utf8 } from "./bytes.ts";
import type { Corruption, StorageError } from "./errors.ts";
import { applyRunChange, checkRuns, type RunChange, RunChangeError, type SortedRun, V1_RUN_ID, v1Runs } from "./runs.ts";
import type { SstRef } from "./sst.ts";
import type { ObjectStoreShape } from "./store.ts";
import { decode } from "./tables.ts";

export const GENESIS_HASH = "0".repeat(64);

export interface WalRef {
  key: string;
  sha256: string;
  bytes: number;
  first: number;
  last: number;
  count: number;
  maxTs: number;
  /** Generation that published this WAL (set by the fold, absent in the record itself). */
  gen?: number;
}
export interface RcptRef {
  key: string;
  sha256: string;
  bytes: number;
  count: number;
  maxTs: number;
}
export interface SnapshotRec {
  id: string;
  seq: number;
  createdAt: number;
  expiresAt: number;
}
export interface RetiredRec {
  key: string;
  at: number;
  gen: number;
}
/**
 * Persisted reader lease: protects every object live at generation `gen` until
 * `expiresAt`. Readers are handed that generation's view; GC never deletes an
 * object retired after `gen` while the lease (plus the clock-skew margin) is live.
 */
export interface ReaderLeaseRec {
  id: string;
  gen: number;
  seq: number;
  expiresAt: number;
}
/** Durable consumer cursor: the consumer has processed every change with seq <= `seq`. */
export interface CursorRec {
  seq: number;
  ref: string;
  at: number;
  /** While set, compaction keeps every version with seq > `seq` so the consumer can read each change. */
  pinsChanges: boolean;
  /** Hex key prefix the consumer reads; when set, the pin applies only to keys under it. */
  prefix?: string;
}
/**
 * Opt-in retention: versions of keys under `prefix` (hex) whose seq <= the named
 * cursor's seq are evicted by compaction, unless a live snapshot could see them.
 * Never present unless a caller installs one explicitly.
 */
export interface RetentionPolicyRec {
  id: string;
  prefix: string;
  cursor: string;
}

export interface ShardState {
  /** Layout format: 1 (L0 + run "L1", v1 records) or 2 (L0 + sorted runs, v2 records). */
  v: 1 | 2;
  shard: number;
  gen: number;
  hash: string;
  epoch: number;
  owner: string;
  ts: number;
  lastSeq: number;
  flushedSeq: number;
  /** Unflushed, live WAL objects ordered by sequence. */
  wals: WalRef[];
  /** Overlapping flush outputs, newest first. */
  l0: SstRef[];
  /** Sorted runs by level (format 1: exactly run "L1" at level 1). */
  runs: SortedRun[];
  /** Idempotency receipts of flushed WALs, retained for the dedupe window. */
  receipts: RcptRef[];
  snapshots: SnapshotRec[];
  /** Persisted reader leases (see ReaderLeaseRec). */
  readers: ReaderLeaseRec[];
  cursors: Record<string, CursorRec>;
  policies: RetentionPolicyRec[];
  /** Objects removed from the live set and awaiting grace-period deletion. */
  retired: RetiredRec[];
}

export interface CommitRecord {
  /** 1 while the state is format 1; 2 for the activation record and everything after it. */
  v: 1 | 2;
  shard: number;
  gen: number;
  parent: string;
  epoch: number;
  owner: string;
  ts: number;
  claim?: { previousEpoch: number };
  wal?: WalRef;
  flush?: { upTo: number; sst: SstRef | null; walKeys: string[]; receipts: RcptRef | null };
  /** v1 only: L0 inputs and run "L1" inputs replaced by outputs in "L1". */
  compact?: { jobId: string; removeL0: string[]; removeL1: string[]; add: SstRef[] };
  /** v2 only: switch the layout to format 2 (runs unchanged). Must be the first v2 record. */
  activate?: 2;
  /** v2 only: run membership change (compaction outputs, trivial moves). */
  runChange?: RunChange;
  receiptExpire?: string[];
  gc?: { deleted: string[] };
  /** Register (or re-register) a consumer cursor starting after `seq`. */
  cursorRegister?: { name: string; seq: number; pinsChanges: boolean; prefix?: string };
  /** A consumer processed seqs (prev, upTo]; `ref` is the consumer's own receipt (e.g. a table snapshot id). */
  cursorAdvance?: { name: string; from: number; upTo: number; ref: string };
  cursorDrop?: string[];
  policySet?: RetentionPolicyRec[];
  policyDrop?: string[];
  leaseAdd?: { id: string; expiresAt: number }[];
  leaseRenew?: { id: string; expiresAt: number }[];
  leaseRelease?: string[];
  /** Informational: commit/checkpoint history below `floor` has been reclaimed. */
  historyFloor?: number;
  snapCreate?: { id: string; expiresAt: number }[];
  snapRenew?: { id: string; expiresAt: number }[];
  snapRelease?: string[];
}

export const emptyState = (shard: number): ShardState => ({
  v: 1,
  shard,
  gen: 0,
  hash: GENESIS_HASH,
  epoch: 0,
  owner: "",
  ts: 0,
  lastSeq: 0,
  flushedSeq: 0,
  wals: [],
  l0: [],
  runs: v1Runs([]),
  receipts: [],
  snapshots: [],
  readers: [],
  cursors: {},
  policies: [],
  retired: [],
});

/** A state as persisted in a checkpoint: format 1 keeps the exact v1 shape (`l1`, no `runs`). */
export type PersistedState = Omit<ShardState, "runs"> & { l1?: SstRef[]; runs?: SortedRun[] };

export function toPersisted(s: ShardState): PersistedState {
  if (s.v === 2) return s;
  if (s.runs.length !== 1 || s.runs[0]!.id !== V1_RUN_ID || s.runs[0]!.level !== 1) throw new CorruptionError("format-1 state must have exactly run L1");
  const { runs, ...rest } = s;
  return { ...rest, l1: runs[0]!.tables };
}

export function fromPersisted(p: PersistedState): ShardState {
  const { l1, runs, ...rest } = p;
  if (p.v === 2) {
    if (!runs || l1 !== undefined) throw new CorruptionError("format-2 state must list runs (and no l1)");
    try {
      checkRuns(runs);
    } catch (e) {
      throw new CorruptionError(`format-2 state: ${(e as Error).message}`);
    }
    return { ...rest, runs } as ShardState;
  }
  if (p.v !== 1 || runs !== undefined) throw new CorruptionError(`unknown state format ${String(p.v)}`);
  return { ...rest, runs: v1Runs(l1 ?? []) } as ShardState;
}

/** Older checkpoints lack the lifecycle fields; fill defaults. */
export function normalizeState(s: ShardState): ShardState {
  s.readers ??= [];
  s.cursors ??= {};
  s.policies ??= [];
  return s;
}

export const shardPrefix = (shard: number) => `s/${String(shard).padStart(4, "0")}/`;
const pad = (n: number) => String(n).padStart(16, "0");
export const keys = {
  commit: (shard: number, gen: number) => `${shardPrefix(shard)}commit/${pad(gen)}`,
  commitPrefix: (shard: number) => `${shardPrefix(shard)}commit/`,
  ckpt: (shard: number, gen: number) => `${shardPrefix(shard)}ckpt/${pad(gen)}`,
  ckptPrefix: (shard: number) => `${shardPrefix(shard)}ckpt/`,
  head: (shard: number) => `${shardPrefix(shard)}head`,
  /** Create-if-absent markers; the history floor is the largest marker (monotonic without CAS). */
  floor: (shard: number, gen: number) => `${shardPrefix(shard)}floor/${pad(gen)}`,
  floorPrefix: (shard: number) => `${shardPrefix(shard)}floor/`,
  wal: (shard: number, epoch: number, first: number, rand: string) =>
    `${shardPrefix(shard)}wal/${epoch}-${pad(first)}-${rand}.wal`,
  flushSst: (shard: number, epoch: number, upTo: number, rand: string) =>
    `${shardPrefix(shard)}sst/f-${epoch}-${pad(upTo)}-${rand}.sst`,
  compactSst: (shard: number, jobId: string, attempt: string, n: number) =>
    `${shardPrefix(shard)}sst/c-${jobId}-${attempt}-${String(n).padStart(4, "0")}.sst`,
  compactAttemptPrefix: (shard: number, jobId: string, attempt: string) => `${shardPrefix(shard)}sst/c-${jobId}-${attempt}-`,
  rcpt: (shard: number, epoch: number, upTo: number, rand: string) =>
    `${shardPrefix(shard)}rcpt/${epoch}-${pad(upTo)}-${rand}.rcp`,
  dataPrefixes: (shard: number) => ["wal/", "sst/", "rcpt/"].map((p) => shardPrefix(shard) + p),
};
export const genFromKey = (key: string) => Number(key.slice(key.lastIndexOf("/") + 1));

export const encodeRecord = (r: CommitRecord) => utf8(JSON.stringify(r));

export function decodeRecord(b: Uint8Array): CommitRecord {
  const r = JSON.parse(fromUtf8(b)) as CommitRecord;
  if (r.v !== 1 && r.v !== 2) throw new CorruptionError("unknown commit record version");
  if (r.v === 1 && (r.activate !== undefined || r.runChange !== undefined)) throw new CorruptionError("v1 record with v2 fields");
  if (r.v === 2 && r.compact !== undefined) throw new CorruptionError("v2 record with a v1 compact");
  return r;
}

function fail(m: string): never {
  throw new CorruptionError(`invalid commit chain: ${m}`);
}

/** Pure fold step. Rejects any record that is not a valid successor. */
export function applyRecord(prev: ShardState, r: CommitRecord, hash: string): ShardState {
  if (r.shard !== prev.shard) fail("shard mismatch");
  if (r.gen !== prev.gen + 1) fail(`gen ${r.gen} does not follow ${prev.gen}`);
  if (r.parent !== prev.hash) fail(`gen ${r.gen} parent hash mismatch`);
  // Format boundary: v1 records only before activation, v2 records only from it on.
  if (r.v === 1 && prev.v !== 1) fail(`gen ${r.gen}: v1 record after format activation`);
  if (r.v === 2 && prev.v === 1 && r.activate !== 2) fail(`gen ${r.gen}: v2 record before format activation`);
  if (r.activate !== undefined && prev.v !== 1) fail(`gen ${r.gen}: format already activated`);
  const s: ShardState = normalizeState(structuredClone(prev));
  s.gen = r.gen;
  s.hash = hash;
  s.ts = Math.max(prev.ts, r.ts);
  if (r.claim) {
    if (r.epoch !== prev.epoch + 1 || r.claim.previousEpoch !== prev.epoch) fail("claim epoch must increment");
    s.epoch = r.epoch;
    s.owner = r.owner;
  } else if (r.epoch !== prev.epoch || r.owner !== prev.owner) {
    fail(`gen ${r.gen} written by non-owner epoch ${r.epoch}`);
  }
  // Leases expire deterministically by commit time.
  s.snapshots = s.snapshots.filter((x) => x.expiresAt > r.ts);
  s.readers = s.readers.filter((x) => x.expiresAt > r.ts);
  const retire = (key: string) => s.retired.push({ key, at: r.ts, gen: r.gen });
  if (r.activate === 2) s.v = 2;

  if (r.wal) {
    if (r.wal.first !== s.lastSeq + 1 || r.wal.last < r.wal.first) fail("WAL sequence gap");
    s.lastSeq = r.wal.last;
    s.wals.push({ ...r.wal, gen: r.gen });
  }
  if (r.flush) {
    const f = r.flush;
    const n = f.walKeys.length;
    if (n === 0 || n > s.wals.length) fail("flush WAL set");
    for (let i = 0; i < n; i++) if (s.wals[i]!.key !== f.walKeys[i]) fail("flush must cover the oldest WALs in order");
    if (s.wals[n - 1]!.last !== f.upTo || f.upTo <= s.flushedSeq) fail("flush upTo");
    s.wals.splice(0, n);
    s.flushedSeq = f.upTo;
    if (f.sst) s.l0.unshift(f.sst);
    if (f.receipts) s.receipts.push(f.receipts);
    f.walKeys.forEach(retire);
  }
  if (r.compact) {
    const c = r.compact;
    const l1 = s.runs[0]!.tables;
    for (const id of c.removeL0) {
      const i = s.l0.findIndex((t) => t.id === id);
      if (i < 0) fail(`compaction input ${id} not live in L0`);
      retire(s.l0[i]!.key);
      s.l0.splice(i, 1);
    }
    for (const id of c.removeL1) {
      const i = l1.findIndex((t) => t.id === id);
      if (i < 0) fail(`compaction input ${id} not live in L1`);
      retire(l1[i]!.key);
      l1.splice(i, 1);
    }
    l1.push(...c.add);
    l1.sort((a, b) => (a.minKey < b.minKey ? -1 : a.minKey > b.minKey ? 1 : 0));
    for (let i = 1; i < l1.length; i++) if (l1[i - 1]!.maxKey >= l1[i]!.minKey) fail("L1 overlap");
  }
  if (r.runChange) {
    try {
      const out = applyRunChange(s.l0, s.runs, r.runChange);
      s.l0 = out.l0;
      s.runs = out.runs;
      out.retired.forEach(retire);
    } catch (e) {
      if (e instanceof RunChangeError) fail(`gen ${r.gen}: ${e.message}`);
      throw e;
    }
  }
  for (const key of r.receiptExpire ?? []) {
    const i = s.receipts.findIndex((x) => x.key === key);
    if (i < 0) fail("expired receipt segment not live");
    s.receipts.splice(i, 1);
    retire(key);
  }
  if (r.cursorRegister) {
    const c = r.cursorRegister;
    if (c.seq < 0 || c.seq > s.lastSeq) fail("cursor start beyond committed data");
    s.cursors[c.name] = { seq: c.seq, ref: "", at: r.ts, pinsChanges: c.pinsChanges, ...(c.prefix ? { prefix: c.prefix } : {}) };
  }
  if (r.cursorAdvance) {
    const a = r.cursorAdvance;
    const c = s.cursors[a.name];
    if (!c) fail(`unknown cursor ${a.name}`);
    if (a.from !== c.seq + 1 || a.upTo < a.from || a.upTo > s.flushedSeq) fail("cursor range must continue the cursor and stay within flushed data");
    s.cursors[a.name] = { ...c, seq: a.upTo, ref: a.ref, at: r.ts };
  }
  for (const n of r.cursorDrop ?? []) {
    if (s.policies.some((p) => p.cursor === n)) fail(`cursor ${n} is used by a retention policy`);
    delete s.cursors[n];
  }
  for (const p of r.policySet ?? []) {
    if (!s.cursors[p.cursor]) fail(`retention policy ${p.id} names unknown cursor ${p.cursor}`);
    if (!/^([0-9a-f]{2})+$/.test(p.prefix)) fail("retention prefix must be non-empty hex");
    s.policies = [...s.policies.filter((x) => x.id !== p.id), p];
  }
  if (r.policyDrop) s.policies = s.policies.filter((x) => !r.policyDrop!.includes(x.id));
  for (const l of r.leaseAdd ?? []) {
    if (s.readers.some((x) => x.id === l.id)) fail("duplicate reader lease id");
    if (l.expiresAt > r.ts) s.readers.push({ id: l.id, gen: r.gen, seq: s.lastSeq, expiresAt: l.expiresAt });
  }
  for (const l of r.leaseRenew ?? []) {
    const x = s.readers.find((y) => y.id === l.id);
    if (x) x.expiresAt = Math.max(x.expiresAt, l.expiresAt);
  }
  if (r.leaseRelease) s.readers = s.readers.filter((x) => !r.leaseRelease!.includes(x.id));
  if (r.gc) {
    const del = new Set(r.gc.deleted);
    s.retired = s.retired.filter((x) => !del.has(x.key));
  }
  for (const c of r.snapCreate ?? []) {
    if (s.snapshots.some((x) => x.id === c.id)) fail("duplicate snapshot id");
    if (c.expiresAt > r.ts) s.snapshots.push({ id: c.id, seq: s.lastSeq, createdAt: r.ts, expiresAt: c.expiresAt });
  }
  for (const c of r.snapRenew ?? []) {
    const x = s.snapshots.find((y) => y.id === c.id);
    if (x) x.expiresAt = Math.max(x.expiresAt, c.expiresAt);
  }
  if (r.snapRelease) s.snapshots = s.snapshots.filter((x) => !r.snapRelease!.includes(x.id));
  return s;
}

// ---------------- checkpoints ----------------
/** A checkpoint's `v` is its state's format: v1 checkpoints are exactly what v1 binaries wrote. */
export interface Checkpoint {
  v: 1 | 2;
  shard: number;
  gen: number;
  commitHash: string;
  state: PersistedState;
}

export const encodeCheckpoint = (s: ShardState): Uint8Array =>
  utf8(JSON.stringify({ v: s.v, shard: s.shard, gen: s.gen, commitHash: s.hash, state: toPersisted(s) } satisfies Checkpoint));

// ---------------- chain reading / discovery ----------------
export interface ChainLoad {
  state: ShardState;
  checkpointGen: number;
  /** Commit records replayed after the checkpoint. */
  replayed: number;
  /** History floor in force when loaded. */
  floor: number;
}

type LoadError = StorageError | Corruption;

/** Fetch and verify commit `gen`; null when the slot is empty. */
export const readCommit = (store: ObjectStoreShape, shard: number, gen: number): Effect.Effect<{ record: CommitRecord; hash: string; bytes: Uint8Array } | null, LoadError> =>
  Effect.gen(function* () {
    const b = yield* store.get(keys.commit(shard, gen));
    if (!b) return null;
    const hash = yield* sha256Hex(b);
    const record = yield* decode(() => decodeRecord(b));
    return { record, hash, bytes: b };
  });

/** Load and validate a checkpoint against the canonical chain slot it claims to summarize. */
const loadCheckpoint = (store: ObjectStoreShape, shard: number, gen: number): Effect.Effect<ShardState | null, LoadError> =>
  Effect.gen(function* () {
    const b = yield* store.get(keys.ckpt(shard, gen));
    if (!b) return null;
    let c: Checkpoint;
    try {
      c = JSON.parse(fromUtf8(b)) as Checkpoint;
    } catch {
      return null;
    }
    if ((c.v !== 1 && c.v !== 2) || c.state?.v !== c.v || c.shard !== shard || c.gen !== gen || c.state.gen !== gen || c.state.hash !== c.commitHash) return null;
    const commit = yield* readCommit(store, shard, gen);
    if (!commit || commit.hash !== c.commitHash) return null;
    return normalizeState(yield* decode(() => fromPersisted(c.state)));
  });

/** Current history floor: the largest create-if-absent floor marker (0 = none). */
export const readFloor = (store: ObjectStoreShape, shard: number): Effect.Effect<number, StorageError> =>
  Effect.gen(function* () {
    let floor = 0;
    let cursor: string | undefined;
    do {
      const page = yield* store.list(keys.floorPrefix(shard), { cursor });
      for (const o of page.objects) floor = Math.max(floor, genFromKey(o.key));
      cursor = page.cursor;
    } while (cursor);
    return floor;
  });

/** True when some floor marker is above `gen`: a commit slot at `gen` is then reclaimed history, never live. */
export const floorAbove = (store: ObjectStoreShape, shard: number, gen: number): Effect.Effect<boolean, StorageError> =>
  store.list(keys.floorPrefix(shard), { startAfter: keys.floor(shard, gen), limit: 1 }).pipe(Effect.map((p) => p.objects.length > 0));

/**
 * Discover head and fold the chain. Checkpoint hints (from DO SQLite, the R2
 * head object, or a listing of `ckpt/`) are only accelerators: every
 * checkpoint is validated against its numbered commit slot, and every
 * subsequent record must link by parent hash with no gaps.
 */
export const loadChain = (store: ObjectStoreShape, shard: number, hints: number[] = []): Effect.Effect<ChainLoad, LoadError> =>
  Effect.gen(function* () {
    let state: ShardState | null = null;
    let checkpointGen = 0;
    const tried = new Set<number>();
    // History below the floor may be partially reclaimed (or hold a stale publisher's
    // garbage slot), so only checkpoints at or above it are acceptable starting points.
    const floor = yield* readFloor(store, shard);
    const tryGen = (g: number) =>
      Effect.gen(function* () {
        if (g <= 0 || g < floor || tried.has(g)) return false;
        tried.add(g);
        const st = yield* loadCheckpoint(store, shard, g);
        if (!st) return false;
        state = st;
        checkpointGen = g;
        return true;
      });
    for (const g of [...hints].sort((a, b) => b - a)) if (yield* tryGen(g)) break;
    if (!state) {
      const head = yield* store.get(keys.head(shard)).pipe(Effect.orElseSucceed(() => null));
      if (head) {
        const g = (() => {
          try {
            return Number(JSON.parse(fromUtf8(head)).checkpointGen);
          } catch {
            return 0; // advisory only
          }
        })();
        yield* tryGen(g);
      }
    }
    if (!state) {
      const gens: number[] = [];
      let cursor: string | undefined;
      do {
        const page = yield* store.list(keys.ckptPrefix(shard), { cursor });
        for (const o of page.objects) gens.push(genFromKey(o.key));
        cursor = page.cursor;
      } while (cursor);
      gens.sort((a, b) => b - a);
      for (const g of gens) if (yield* tryGen(g)) break;
    }
    if (!state && floor > 0) yield* decode(() => fail(`shard ${shard}: no valid checkpoint at or above history floor ${floor}`));
    let s: ShardState = state ?? emptyState(shard);
    let replayed = 0;
    // Enumerate the tail by listing (strongly consistent in R2), then verify each link.
    let cursor: string | undefined;
    let startAfter = s.gen > 0 ? keys.commit(shard, s.gen) : undefined;
    do {
      const page = yield* store.list(keys.commitPrefix(shard), cursor ? { cursor } : { startAfter });
      for (const o of page.objects) {
        const gen = genFromKey(o.key);
        if (gen <= s.gen) continue;
        if (gen !== s.gen + 1) yield* decode(() => fail(`gap before gen ${gen}`));
        const c = yield* readCommit(store, shard, gen);
        if (!c) return yield* decode(() => fail(`listed commit ${gen} vanished`));
        const prev = s;
        s = yield* decode(() => applyRecord(prev, c.record, c.hash));
        replayed++;
      }
      cursor = page.cursor;
      startAfter = undefined;
    } while (cursor);
    // A record created after the listing snapshot is picked up by probing the next slot.
    for (;;) {
      const c = yield* readCommit(store, shard, s.gen + 1);
      if (!c) break;
      const prev = s;
      s = yield* decode(() => applyRecord(prev, c.record, c.hash));
      replayed++;
    }
    return { state: s, checkpointGen, replayed, floor };
  });

/** Objects referenced by the live state (never deletable). */
export function liveKeys(s: ShardState): Set<string> {
  const k = new Set<string>();
  for (const w of s.wals) k.add(w.key);
  for (const t of s.l0) k.add(t.key);
  for (const r of s.runs) for (const t of r.tables) k.add(t.key);
  for (const r of s.receipts) k.add(r.key);
  return k;
}
