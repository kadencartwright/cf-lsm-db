/**
 * The authoritative commit chain. Each shard's history is a sequence of
 * immutable, numbered commit records `commit/<gen>` created with
 * If-None-Match:* (create-if-absent). A record names its parent's hash, so the
 * chain is self-validating. `ShardState` (the "manifest") is a pure fold of
 * the chain; checkpoints are cached folds validated against the chain.
 */
import { CorruptionError, fromUtf8, sha256Hex, utf8 } from "./bytes.ts";
import type { SstRef } from "./sst.ts";
import type { ObjectStore } from "./store.ts";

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

export interface ShardState {
  v: 1;
  shard: number;
  gen: number;
  hash: string;
  epoch: number;
  owner: string;
  ts: number;
  lastSeq: number;
  flushedSeq: number;
  /** Highest seq durably exported to the external table format (e.g. Iceberg); optional for older checkpoints. */
  exportedSeq?: number;
  exportRef?: string;
  /** Unflushed, live WAL objects ordered by sequence. */
  wals: WalRef[];
  /** Overlapping flush outputs, newest first. */
  l0: SstRef[];
  /** Non-overlapping sorted run, ordered by minKey. */
  l1: SstRef[];
  /** Idempotency receipts of flushed WALs, retained for the dedupe window. */
  receipts: RcptRef[];
  snapshots: SnapshotRec[];
  /** Objects removed from the live set and awaiting grace-period deletion. */
  retired: RetiredRec[];
}

export interface CommitRecord {
  v: 1;
  shard: number;
  gen: number;
  parent: string;
  epoch: number;
  owner: string;
  ts: number;
  claim?: { previousEpoch: number };
  wal?: WalRef;
  flush?: { upTo: number; sst: SstRef | null; walKeys: string[]; receipts: RcptRef | null };
  compact?: { jobId: string; removeL0: string[]; removeL1: string[]; add: SstRef[] };
  receiptExpire?: string[];
  gc?: { deleted: string[] };
  /** An export job committed seqs (prev exportedSeq, upTo] to an external table; `ref` = e.g. Iceberg snapshot id. */
  exported?: { from: number; upTo: number; ref: string };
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
  l1: [],
  receipts: [],
  snapshots: [],
  retired: [],
});

export const shardPrefix = (shard: number) => `s/${String(shard).padStart(4, "0")}/`;
const pad = (n: number) => String(n).padStart(16, "0");
export const keys = {
  commit: (shard: number, gen: number) => `${shardPrefix(shard)}commit/${pad(gen)}`,
  commitPrefix: (shard: number) => `${shardPrefix(shard)}commit/`,
  ckpt: (shard: number, gen: number) => `${shardPrefix(shard)}ckpt/${pad(gen)}`,
  ckptPrefix: (shard: number) => `${shardPrefix(shard)}ckpt/`,
  head: (shard: number) => `${shardPrefix(shard)}head`,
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
  if (r.v !== 1) throw new CorruptionError("unknown commit record version");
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
  const s: ShardState = structuredClone(prev);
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
  const retire = (key: string) => s.retired.push({ key, at: r.ts, gen: r.gen });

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
    for (const id of c.removeL0) {
      const i = s.l0.findIndex((t) => t.id === id);
      if (i < 0) fail(`compaction input ${id} not live in L0`);
      retire(s.l0[i]!.key);
      s.l0.splice(i, 1);
    }
    for (const id of c.removeL1) {
      const i = s.l1.findIndex((t) => t.id === id);
      if (i < 0) fail(`compaction input ${id} not live in L1`);
      retire(s.l1[i]!.key);
      s.l1.splice(i, 1);
    }
    s.l1.push(...c.add);
    s.l1.sort((a, b) => (a.minKey < b.minKey ? -1 : a.minKey > b.minKey ? 1 : 0));
    for (let i = 1; i < s.l1.length; i++) if (s.l1[i - 1]!.maxKey >= s.l1[i]!.minKey) fail("L1 overlap");
  }
  for (const key of r.receiptExpire ?? []) {
    const i = s.receipts.findIndex((x) => x.key === key);
    if (i < 0) fail("expired receipt segment not live");
    s.receipts.splice(i, 1);
    retire(key);
  }
  if (r.exported) {
    const prevExp = s.exportedSeq ?? 0;
    if (r.exported.from !== prevExp + 1 || r.exported.upTo < r.exported.from || r.exported.upTo > s.flushedSeq) fail("export range must continue the watermark and stay within flushed data");
    s.exportedSeq = r.exported.upTo;
    s.exportRef = r.exported.ref;
  }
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
export interface Checkpoint {
  v: 1;
  shard: number;
  gen: number;
  commitHash: string;
  state: ShardState;
}

export const encodeCheckpoint = (s: ShardState): Uint8Array =>
  utf8(JSON.stringify({ v: 1, shard: s.shard, gen: s.gen, commitHash: s.hash, state: s } satisfies Checkpoint));

// ---------------- chain reading / discovery ----------------
export interface ChainLoad {
  state: ShardState;
  checkpointGen: number;
  /** Commit records replayed after the checkpoint. */
  replayed: number;
}

/** Fetch and verify commit `gen`; returns null when the slot is empty. */
export async function readCommit(store: ObjectStore, shard: number, gen: number) {
  const b = await store.get(keys.commit(shard, gen));
  if (!b) return null;
  const hash = await sha256Hex(b);
  return { record: decodeRecord(b), hash, bytes: b };
}

/** Load and validate a checkpoint against the canonical chain slot it claims to summarize. */
async function loadCheckpoint(store: ObjectStore, shard: number, gen: number): Promise<ShardState | null> {
  const b = await store.get(keys.ckpt(shard, gen));
  if (!b) return null;
  let c: Checkpoint;
  try {
    c = JSON.parse(fromUtf8(b)) as Checkpoint;
  } catch {
    return null;
  }
  if (c.v !== 1 || c.shard !== shard || c.gen !== gen || c.state.gen !== gen || c.state.hash !== c.commitHash) return null;
  const commit = await readCommit(store, shard, gen);
  if (!commit || commit.hash !== c.commitHash) return null;
  return c.state;
}

/**
 * Discover head and fold the chain. Checkpoint hints (from DO SQLite, the R2
 * head object, or a listing of `ckpt/`) are only accelerators: every
 * checkpoint is validated against its numbered commit slot, and every
 * subsequent record must link by parent hash with no gaps.
 */
export async function loadChain(store: ObjectStore, shard: number, hints: number[] = []): Promise<ChainLoad> {
  let state: ShardState | null = null;
  let checkpointGen = 0;
  const tried = new Set<number>();
  const tryGen = async (g: number) => {
    if (g <= 0 || tried.has(g)) return false;
    tried.add(g);
    const s = await loadCheckpoint(store, shard, g);
    if (s) {
      state = s;
      checkpointGen = g;
      return true;
    }
    return false;
  };
  for (const g of [...hints].sort((a, b) => b - a)) if (await tryGen(g)) break;
  if (!state) {
    try {
      const head = await store.get(keys.head(shard));
      if (head) await tryGen(Number(JSON.parse(fromUtf8(head)).checkpointGen));
    } catch {
      /* advisory only */
    }
  }
  if (!state) {
    const gens: number[] = [];
    let cursor: string | undefined;
    do {
      const page = await store.list(keys.ckptPrefix(shard), { cursor });
      for (const o of page.objects) gens.push(genFromKey(o.key));
      cursor = page.cursor;
    } while (cursor);
    gens.sort((a, b) => b - a);
    for (const g of gens) if (await tryGen(g)) break;
  }
  let s: ShardState = state ?? emptyState(shard);
  let replayed = 0;
  // Enumerate the tail by listing (strongly consistent in R2), then verify each link.
  let cursor: string | undefined;
  let startAfter = s.gen > 0 ? keys.commit(shard, s.gen) : undefined;
  do {
    const page = await store.list(keys.commitPrefix(shard), cursor ? { cursor } : { startAfter });
    for (const o of page.objects) {
      const gen = genFromKey(o.key);
      if (gen <= s.gen) continue;
      if (gen !== s.gen + 1) fail(`gap before gen ${gen}`);
      const c = await readCommit(store, shard, gen);
      if (!c) fail(`listed commit ${gen} vanished`);
      s = applyRecord(s, c.record, c.hash);
      replayed++;
    }
    cursor = page.cursor;
    startAfter = undefined;
  } while (cursor);
  // A record created after the listing snapshot is picked up by probing the next slot.
  for (;;) {
    const c = await readCommit(store, shard, s.gen + 1);
    if (!c) break;
    s = applyRecord(s, c.record, c.hash);
    replayed++;
  }
  return { state: s, checkpointGen, replayed };
}

/** Objects referenced by the live state (never deletable). */
export function liveKeys(s: ShardState): Set<string> {
  const k = new Set<string>();
  for (const w of s.wals) k.add(w.key);
  for (const t of s.l0) k.add(t.key);
  for (const t of s.l1) k.add(t.key);
  for (const r of s.receipts) k.add(r.key);
  return k;
}
