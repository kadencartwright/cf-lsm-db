/**
 * ShardEngine: the single writer for one shard. It is platform-agnostic: the
 * Durable Object wraps it with the real R2 binding; tests may wrap R2 with a
 * FaultStore or run it on MemStore.
 *
 * Durability contract (R2-authoritative): a write is acknowledged only after
 * (1) its immutable WAL object exists in R2 and (2) the next numbered commit
 * record referencing that WAL was created with If-None-Match:*. Nothing in
 * local (DO) memory or SQLite is required to recover acknowledged state.
 */
import { CorruptionError, compareBytes, randomId, sha256Hex, toHex } from "./bytes.ts";
import { decodeReceipts, decodeWal, encodeReceipts, encodeWal, opBytes, payloadHash, type Receipt, type WalEntry } from "./log.ts";
import {
  applyRecord,
  type CommitRecord,
  decodeRecord,
  encodeCheckpoint,
  encodeRecord,
  keys,
  liveKeys,
  loadChain,
  type RcptRef,
  type ShardState,
  type WalRef,
} from "./manifest.ts";
import { Memtable } from "./memtable.ts";
import { SstBuilder, SstTail, type SstRef } from "./sst.ts";
import { CrashFault, type ObjectStore } from "./store.ts";
import { MissingObjectError, RangeCache, TableReader, isolateCache } from "./tables.ts";
import { type EngineConfig, err, type Op, SlateError, type WriteReceipt } from "./types.ts";
import { type ReadView, type ScanOptions, viewGet, viewScan } from "./view.ts";

export interface EngineDeps {
  store: ObjectStore;
  shard: number;
  config: EngineConfig;
  clock?: () => number;
  cache?: RangeCache;
  /** Non-authoritative checkpoint hints (e.g. from DO SQLite). */
  checkpointHints?: number[];
  /** Called after a checkpoint is durably in R2 (sparse local bookkeeping). */
  onCheckpoint?: (gen: number) => void;
  /** Called when maintenance becomes due (the DO arms an alarm only if earlier than already armed). */
  onDue?: (at: number) => void;
  /** Called when a compaction job needs (re)dispatch. */
  dispatch?: (job: CompactionMessage) => Promise<void>;
  log?: (event: string, data?: unknown) => void;
}

export interface CompactionMessage {
  shard: number;
  jobId: string;
  token: string;
  l0: SstRef[];
  l1: SstRef[];
  /** Snapshot seqs (descending) whose views must be preserved. */
  retention: number[];
  maxInputSeq: number;
  blockBytes: number;
  tableBytes: number;
  bloomBitsPerKey: number;
  /** Compaction read-ahead per input (bytes per ranged GET). */
  readaheadBytes?: number;
}

export interface CompactionJob extends CompactionMessage {
  createdAt: number;
  leaseUntil: number;
  status: "active" | "installed" | "aborted";
  dispatchedAt: number;
  attempts: Set<string>;
  installedAttempt?: string;
}

export type InstallResult =
  | { status: "installed"; gen: number }
  | { status: "already-installed"; gen: number }
  | { status: "stale"; reason: string };

interface PendingWrite {
  ops: Op[];
  hash: string;
  requestId: string;
  bytes: number;
  promise: Promise<WriteReceipt>;
  resolve: (r: WriteReceipt) => void;
  reject: (e: unknown) => void;
}

export interface EngineMetrics {
  writeRequests: number;
  dedupHits: number;
  groups: number;
  commits: number;
  commitConflicts: number;
  ambiguousRetries: number;
  flushes: number;
  compactionsInstalled: number;
  compactionsRejected: number;
  checkpoints: number;
  gcDeleted: number;
  orphansDeleted: number;
  backpressureRejects: number;
  maxPendingBytesSeen: number;
  maxMemBytesSeen: number;
  groupSizes: number[];
  recovery: { replayedRecords: number; walsReplayed: number; checkpointGen: number; ms: number };
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

export class ShardEngine {
  readonly shard: number;
  readonly cfg: EngineConfig;
  readonly store: ObjectStore;
  private readonly now: () => number;
  readonly reader: TableReader;

  state!: ShardState;
  /** Owner token for this incarnation (written in the claim record). */
  readonly owner = randomId(12);
  private active = new Memtable();
  /** Frozen memtables being flushed, newest first. Never mutated. */
  private frozen: Memtable[] = [];
  private receipts = new Map<string, Receipt>();
  private pendingById = new Map<string, PendingWrite>();
  private queue: PendingWrite[] = [];
  private pendingBytes = 0;
  private assignedSeq = 0;
  private inflight = 0;
  private sealTimer: ReturnType<typeof setTimeout> | null = null;
  private chain: Promise<unknown> = Promise.resolve();
  private flushing: Promise<boolean> | null = null;
  private readonly inflightUploads = new Set<string>();
  private lastCheckpointGen = 0;
  /** Orphan scans LIST the shard's data prefixes, so they are sparse (orphanScanIntervalMs). */
  private lastOrphanScan = 0;
  private progressWaiters: (() => void)[] = [];
  readonly jobs = new Map<string, CompactionJob>();
  /** Set once the engine must not perform further work (fenced, crashed, ambiguous). */
  dead: SlateError | null = null;
  private background = new Set<Promise<unknown>>();

  resetMetrics() {
    const recovery = this.metrics.recovery;
    this.metrics = ShardEngine.freshMetrics();
    this.metrics.recovery = recovery;
  }
  static freshMetrics(): EngineMetrics {
    return {
      writeRequests: 0, dedupHits: 0, groups: 0, commits: 0, commitConflicts: 0, ambiguousRetries: 0, flushes: 0,
      compactionsInstalled: 0, compactionsRejected: 0, checkpoints: 0, gcDeleted: 0, orphansDeleted: 0,
      backpressureRejects: 0, maxPendingBytesSeen: 0, maxMemBytesSeen: 0, groupSizes: [],
      recovery: { replayedRecords: 0, walsReplayed: 0, checkpointGen: 0, ms: 0 },
    };
  }
  metrics: EngineMetrics = {
    writeRequests: 0,
    dedupHits: 0,
    groups: 0,
    commits: 0,
    commitConflicts: 0,
    ambiguousRetries: 0,
    flushes: 0,
    compactionsInstalled: 0,
    compactionsRejected: 0,
    checkpoints: 0,
    gcDeleted: 0,
    orphansDeleted: 0,
    backpressureRejects: 0,
    maxPendingBytesSeen: 0,
    maxMemBytesSeen: 0,
    groupSizes: [],
    recovery: { replayedRecords: 0, walsReplayed: 0, checkpointGen: 0, ms: 0 },
  };

  private constructor(private readonly deps: EngineDeps) {
    this.shard = deps.shard;
    this.cfg = deps.config;
    this.store = deps.store;
    this.now = deps.clock ?? Date.now;
    this.reader = new TableReader(deps.store, deps.cache ?? isolateCache);
  }

  // ======================= open / recovery / claim =======================

  /**
   * Rebuild from R2 alone: validated checkpoint (if any) + linked commit tail +
   * live WAL replay + receipt segments; then claim a new owner epoch by
   * creating the next commit slot. A concurrent claimant makes us reload.
   */
  static async open(deps: EngineDeps): Promise<ShardEngine> {
    const e = new ShardEngine(deps);
    const t0 = Date.now();
    let load = await e.retry(() => loadChain(e.store, e.shard, deps.checkpointHints ?? []));
    for (let attempt = 0; ; attempt++) {
      const s = load.state;
      const rec: CommitRecord = {
        v: 1,
        shard: e.shard,
        gen: s.gen + 1,
        parent: s.hash,
        epoch: s.epoch + 1,
        owner: e.owner,
        ts: Math.max(e.now(), s.ts),
        claim: { previousEpoch: s.epoch },
      };
      try {
        const hash = await e.publish(rec);
        e.state = applyRecord(s, rec, hash);
        break;
      } catch (x) {
        if (!(x instanceof SlateError && x.code === "Fenced") || attempt >= 5) throw x;
        load = await e.retry(() => loadChain(e.store, e.shard, [load.checkpointGen]));
      }
    }
    e.metrics.recovery.replayedRecords = load.replayed;
    e.metrics.recovery.checkpointGen = load.checkpointGen;
    e.lastCheckpointGen = load.checkpointGen;
    e.assignedSeq = e.state.lastSeq;
    const now = e.now();
    // Receipt segments for flushed WALs.
    for (const r of e.state.receipts) {
      const b = await e.retry(() => e.store.get(r.key));
      if (!b) throw new CorruptionError(`live receipt segment ${r.key} missing`);
      if ((await sha256Hex(b)) !== r.sha256) throw new CorruptionError(`receipt segment ${r.key} hash mismatch`);
      for (const x of decodeReceipts(b)) if (x.ts + e.cfg.dedupeWindowMs > now) e.receipts.set(x.requestId, x);
    }
    // Replay the committed hot tail.
    for (const w of e.state.wals) {
      const b = await e.retry(() => e.store.get(w.key));
      if (!b) throw new CorruptionError(`live WAL ${w.key} missing`);
      if ((await sha256Hex(b)) !== w.sha256) throw new CorruptionError(`WAL ${w.key} hash mismatch`);
      for (const ent of decodeWal(b)) {
        if (ent.seq < w.first || ent.seq > w.last) throw new CorruptionError("WAL entry outside committed range");
        e.active.apply(ent.seq, ent.ops);
        if (ent.requestId && ent.ts + e.cfg.dedupeWindowMs > now)
          e.receipts.set(ent.requestId, { requestId: ent.requestId, payloadHash: ent.payloadHash, seq: ent.seq, gen: w.gen ?? 0, ts: ent.ts });
      }
      e.metrics.recovery.walsReplayed++;
    }
    e.metrics.recovery.ms = Date.now() - t0;
    // Bound future replay: checkpoint right away if the tail was long.
    if (load.replayed >= e.cfg.checkpointEvery) e.spawn(e.writeCheckpoint(e.state));
    deps.log?.("open", { shard: e.shard, gen: e.state.gen, epoch: e.state.epoch, ...e.metrics.recovery });
    return e;
  }

  // ======================= storage helpers =======================

  private isFatal(x: unknown) {
    return x instanceof CrashFault || x instanceof SlateError || x instanceof CorruptionError;
  }

  /** Retry an idempotent operation on transient/ambiguous errors. */
  private async retry<T>(f: () => Promise<T>): Promise<T> {
    for (let i = 0; ; i++) {
      try {
        return await f();
      } catch (x) {
        if (this.isFatal(x) || i >= this.cfg.storageRetries) throw x;
        this.metrics.ambiguousRetries++;
        await sleep(Math.min(200, 5 * 2 ** i));
      }
    }
  }

  /** Upload a uniquely named immutable artifact (safe to retry: same key, same bytes). */
  private async upload(key: string, bytes: Uint8Array) {
    this.inflightUploads.add(key);
    try {
      await this.retry(() => this.store.put(key, bytes));
    } catch (x) {
      this.inflightUploads.delete(key);
      throw x;
    }
  }

  /**
   * Conditionally create commit slot `rec.gen`. Lost responses are resolved by
   * retrying the same conditional create and, on conflict, comparing the
   * canonical slot's bytes with ours: equal bytes mean our earlier attempt won.
   */
  private async publish(rec: CommitRecord): Promise<string> {
    const bytes = encodeRecord(rec);
    const hash = await sha256Hex(bytes);
    const key = keys.commit(this.shard, rec.gen);
    for (let i = 0; ; i++) {
      try {
        if (await this.store.putIfAbsent(key, bytes)) return hash;
        const existing = await this.store.get(key);
        if (existing === null) throw new Error("conditional create failed but slot is empty");
        if ((await sha256Hex(existing)) === hash) return hash;
        this.metrics.commitConflicts++;
        const other = decodeRecord(existing);
        throw err.fenced(`commit slot ${rec.gen} owned by epoch ${other.epoch}${other.claim ? " (claim)" : ""}`, {
          gen: rec.gen,
          epoch: other.epoch,
          claim: !!other.claim,
        });
      } catch (x) {
        if (this.isFatal(x)) throw x;
        if (i >= this.cfg.storageRetries) throw err.ambiguous(`commit ${rec.gen} outcome unresolved: ${String(x)}`);
        this.metrics.ambiguousRetries++;
        await sleep(Math.min(200, 5 * 2 ** i));
      }
    }
  }

  private kill(x: unknown): SlateError {
    if (!this.dead) {
      this.dead =
        x instanceof SlateError
          ? x
          : x instanceof CrashFault
            ? new SlateError("Crashed", String(x), 503)
            : x instanceof CorruptionError
              ? err.corrupt(String(x))
              : err.unavailable(String(x));
      this.deps.log?.("dead", { shard: this.shard, error: this.dead.toJSON() });
      for (const p of this.queue) p.reject(this.dead);
      this.queue = [];
      this.notifyProgress();
    }
    return this.dead;
  }
  private assertAlive() {
    if (this.dead) throw this.dead;
  }

  private spawn(p: Promise<unknown>) {
    const q = p.catch((x) => this.deps.log?.("background-error", String(x))).finally(() => this.background.delete(q));
    this.background.add(q);
  }
  /** Await background work (tests and orderly shutdown only; durability never depends on it). */
  async idle() {
    while (this.background.size || this.inflight) {
      await Promise.allSettled([...this.background, this.chain]);
      if (this.inflight) await sleep(1);
    }
  }

  private notifyProgress() {
    const w = this.progressWaiters;
    this.progressWaiters = [];
    for (const f of w) f();
  }
  private waitProgress(ms: number) {
    return new Promise<void>((resolve) => {
      const t = setTimeout(resolve, ms);
      this.progressWaiters.push(() => {
        clearTimeout(t);
        resolve();
      });
    });
  }

  /**
   * Serialize a metadata publication behind all earlier ones. `build` runs at
   * publication time against the then-current state and may return null to
   * abort (e.g. a stale compaction).
   */
  private enqueueCommit<T>(
    build: (s: ShardState) => Omit<CommitRecord, "v" | "shard" | "gen" | "parent" | "epoch" | "owner" | "ts"> | null,
    after: (s: ShardState) => T,
    prereq?: () => Promise<void>,
  ): Promise<T | null> {
    const step = this.chain.then(async () => {
      this.assertAlive();
      if (prereq) {
        try {
          await prereq();
        } catch (x) {
          throw this.kill(x);
        }
        this.assertAlive();
      }
      let fields: ReturnType<typeof build>;
      try {
        fields = build(this.state);
      } catch (x) {
        if (x instanceof SlateError && x.status < 500) throw x;
        throw this.kill(x);
      }
      if (!fields) return null;
      const s = this.state;
      const rec: CommitRecord = { v: 1, shard: this.shard, gen: s.gen + 1, parent: s.hash, epoch: s.epoch, owner: this.owner, ts: Math.max(this.now(), s.ts), ...fields };
      let hash: string;
      try {
        hash = await this.publish(rec);
      } catch (x) {
        throw this.kill(x);
      }
      try {
        this.state = applyRecord(s, rec, hash);
      } catch (x) {
        // Published but cannot apply locally: recover forward from R2 in a new incarnation.
        throw this.kill(x);
      }
      this.metrics.commits++;
      const r = after(this.state);
      this.afterCommit();
      return r;
    });
    this.chain = step.catch(() => undefined);
    return step;
  }

  private afterCommit() {
    this.notifyProgress();
    if (this.state.gen - this.lastCheckpointGen >= this.cfg.checkpointEvery) {
      this.lastCheckpointGen = this.state.gen;
      this.spawn(this.writeCheckpoint(this.state));
    }
    if (this.memBytes() >= this.cfg.flushBytes && !this.flushing) this.spawn(this.flush());
    if (this.deps.onDue) {
      const at = this.nextMaintenanceAt();
      if (at !== null) this.deps.onDue(at);
    }
  }

  // ======================= writes / group commit =======================

  private normalize(raw: readonly Op[]): Op[] {
    const c = this.cfg;
    if (!Array.isArray(raw) || raw.length === 0) throw err.invalid("batch must contain at least one op");
    if (raw.length > c.maxBatchOps) throw err.invalid(`batch exceeds ${c.maxBatchOps} ops`);
    const last = new Map<string, Op>();
    for (const op of raw) {
      if (!(op.key instanceof Uint8Array) || op.key.length === 0 || op.key.length > c.maxKeyBytes)
        throw err.invalid(`key must be 1..${c.maxKeyBytes} bytes`);
      if (op.kind === "put") {
        if (!(op.value instanceof Uint8Array) || op.value.length > c.maxValueBytes) throw err.invalid(`value exceeds ${c.maxValueBytes} bytes`);
      } else if (op.kind !== "del") throw err.invalid("op must be put or del");
      last.set(toHex(op.key), op);
    }
    const ops = [...last.values()].sort((a, b) => compareBytes(a.key, b.key));
    if (opBytes(ops) > c.maxBatchBytes) throw err.invalid(`batch exceeds ${c.maxBatchBytes} bytes`);
    return ops;
  }

  memBytes() {
    let n = this.active.bytes;
    for (const f of this.frozen) n += f.bytes;
    return n;
  }

  private receiptFor(r: Receipt, deduplicated: boolean): WriteReceipt {
    return { shard: this.shard, seq: r.seq, gen: r.gen, epoch: this.state.epoch, requestId: r.requestId || null, deduplicated };
  }

  /**
   * Atomic batch write. With `requestId`, retries within the dedupe window
   * return the original receipt; the same id with different contents fails.
   */
  async write(rawOps: readonly Op[], requestId = ""): Promise<WriteReceipt> {
    this.assertAlive();
    this.metrics.writeRequests++;
    if (requestId.length > 128) throw err.invalid("requestId too long");
    const ops = this.normalize(rawOps);
    const hash = await payloadHash(ops);
    const bytes = opBytes(ops);
    // Backpressure: bounded pending + unflushed memory.
    const deadline = Date.now() + this.cfg.backpressureWaitMs;
    while (this.pendingBytes + bytes > this.cfg.maxPendingBytes || this.memBytes() + this.pendingBytes + bytes > this.cfg.maxUnflushedBytes) {
      this.assertAlive();
      if (!this.flushing && this.memBytes() > 0) this.spawn(this.flush());
      const left = deadline - Date.now();
      if (left <= 0) {
        this.metrics.backpressureRejects++;
        throw err.backpressure(`shard ${this.shard} write buffer full (pending ${this.pendingBytes}B, unflushed ${this.memBytes()}B)`);
      }
      await this.waitProgress(Math.min(left, 50));
    }
    this.assertAlive();
    // Synchronous from here until enqueued: no interleaving between the dedupe check and registration.
    if (requestId) {
      const r = this.receipts.get(requestId);
      if (r) {
        if (r.payloadHash !== hash) throw err.idem(`requestId ${requestId} was used with different contents`);
        this.metrics.dedupHits++;
        return this.receiptFor(r, true);
      }
      const p = this.pendingById.get(requestId);
      if (p) {
        if (p.hash !== hash) throw err.idem(`requestId ${requestId} was used with different contents`);
        this.metrics.dedupHits++;
        return p.promise.then((x) => ({ ...x, deduplicated: true }));
      }
    }
    let resolve!: (r: WriteReceipt) => void;
    let reject!: (e: unknown) => void;
    const promise = new Promise<WriteReceipt>((a, b) => {
      resolve = a;
      reject = b;
    });
    const pw: PendingWrite = { ops, hash, requestId, bytes, promise, resolve, reject };
    promise.catch(() => undefined).finally(() => requestId && this.pendingById.get(requestId) === pw && this.pendingById.delete(requestId));
    if (requestId) this.pendingById.set(requestId, pw);
    this.queue.push(pw);
    this.pendingBytes += bytes;
    this.metrics.maxPendingBytesSeen = Math.max(this.metrics.maxPendingBytesSeen, this.pendingBytes);
    this.schedule();
    return promise;
  }

  private queuedBytes() {
    let n = 0;
    for (const p of this.queue) n += p.bytes;
    return n;
  }

  private schedule() {
    if (this.dead || this.queue.length === 0 || this.inflight >= this.cfg.pipelineDepth) return;
    if (this.queuedBytes() >= this.cfg.groupBytes || this.cfg.groupDelayMs <= 0) {
      if (this.sealTimer) clearTimeout(this.sealTimer);
      this.sealTimer = null;
      queueMicrotask(() => this.seal());
    } else if (!this.sealTimer) {
      this.sealTimer = setTimeout(() => {
        this.sealTimer = null;
        this.seal();
      }, this.cfg.groupDelayMs);
    }
  }

  /** Seal one group: assign seqs, start the WAL upload now, publish its commit serially. */
  private seal() {
    if (this.dead || this.queue.length === 0 || this.inflight >= this.cfg.pipelineDepth) return;
    const group: PendingWrite[] = [];
    let gb = 0;
    while (this.queue.length && (group.length === 0 || gb + this.queue[0]!.bytes <= this.cfg.groupBytes)) {
      const p = this.queue.shift()!;
      group.push(p);
      gb += p.bytes;
    }
    this.inflight++;
    this.metrics.groups++;
    this.metrics.groupSizes.push(group.length);
    if (this.metrics.groupSizes.length > 4096) this.metrics.groupSizes.splice(0, 2048);
    const epoch = this.state.epoch;
    const ts = this.now();
    const entries: WalEntry[] = group.map((p) => ({ seq: ++this.assignedSeq, ts, requestId: p.requestId, payloadHash: p.hash, ops: p.ops }));
    const first = entries[0]!.seq;
    const last = entries[entries.length - 1]!.seq;
    const walBytes = encodeWal(entries);
    const walKey = keys.wal(this.shard, epoch, first, randomId(6));
    // The artifact upload starts now and overlaps earlier groups' publication;
    // this group's commit (serial) waits for it.
    const uploaded = this.upload(walKey, walBytes).then(() => sha256Hex(walBytes));
    uploaded.catch(() => undefined);
    let walRef: WalRef | null = null;
    const done = this.enqueueCommit(
      (s) => {
        if (s.lastSeq + 1 !== first) throw new Error("sequence continuity violated");
        return { wal: walRef! };
      },
      (s) => {
        for (const e of entries) {
          this.active.apply(e.seq, e.ops);
          if (e.requestId) this.receipts.set(e.requestId, { requestId: e.requestId, payloadHash: e.payloadHash, seq: e.seq, gen: s.gen, ts: e.ts });
        }
        this.inflightUploads.delete(walKey);
        this.metrics.maxMemBytesSeen = Math.max(this.metrics.maxMemBytesSeen, this.memBytes());
        return s.gen;
      },
      async () => {
        const sha = await uploaded;
        walRef = { key: walKey, sha256: sha, bytes: walBytes.length, first, last, count: entries.length, maxTs: ts };
      },
    );
    this.finishGroup(group, gb, entries, done);
  }

  private finishGroup(group: PendingWrite[], gb: number, entries: WalEntry[], done: Promise<number | null>) {
    done.then(
      (gen) => {
        for (let i = 0; i < group.length; i++)
          group[i]!.resolve({ shard: this.shard, seq: entries[i]!.seq, gen: gen!, epoch: this.state.epoch, requestId: group[i]!.requestId || null, deduplicated: false });
      },
      (x) => {
        const e = this.kill(x);
        for (const p of group) p.reject(e);
      },
    ).finally(() => {
      this.inflight--;
      this.pendingBytes -= gb;
      this.schedule();
    });
  }

  // ======================= snapshots =======================

  private ttl(ms: number | undefined) {
    const t = ms ?? this.cfg.defaultSnapshotTtlMs;
    if (!(t > 0) || t > this.cfg.maxSnapshotTtlMs) throw err.invalid(`ttlMs must be in (0, ${this.cfg.maxSnapshotTtlMs}]`);
    return t;
  }

  /** Durable snapshot lease at the current committed sequence. Stored in the R2 commit chain. */
  async createSnapshot(ttlMs?: number) {
    this.assertAlive();
    const t = this.ttl(ttlMs);
    const id = randomId(8);
    const r = await this.enqueueCommit(
      (s) => ({ snapCreate: [{ id, expiresAt: Math.max(this.now(), s.ts) + t }] }),
      (s) => s.snapshots.find((x) => x.id === id)!,
    );
    return { shard: this.shard, id, seq: r!.seq, expiresAt: r!.expiresAt, gen: this.state.gen };
  }

  async renewSnapshot(id: string, ttlMs?: number) {
    this.assertAlive();
    const t = this.ttl(ttlMs);
    const cur = this.state.snapshots.find((x) => x.id === id);
    if (!cur) throw err.snapMissing(`snapshot ${id} not found`);
    if (cur.expiresAt <= this.now()) throw err.snapExpired(`snapshot ${id} expired`);
    const r = await this.enqueueCommit(
      (s) => {
        const x = s.snapshots.find((y) => y.id === id);
        if (!x || x.expiresAt <= this.now()) throw err.snapExpired(`snapshot ${id} expired`);
        return { snapRenew: [{ id, expiresAt: Math.max(this.now(), s.ts) + t }] };
      },
      (s) => s.snapshots.find((x) => x.id === id)!,
    );
    return { shard: this.shard, id, seq: r!.seq, expiresAt: r!.expiresAt };
  }

  async releaseSnapshot(id: string) {
    this.assertAlive();
    if (!this.state.snapshots.some((x) => x.id === id)) return { released: false };
    await this.enqueueCommit((s) => (s.snapshots.some((x) => x.id === id) ? { snapRelease: [id] } : null), () => true);
    return { released: true };
  }

  /** Unexpired snapshot seqs (descending) — the retention set compaction must honor. */
  retainedSeqs(): number[] {
    const now = this.now();
    return [...new Set(this.state.snapshots.filter((s) => s.expiresAt > now).map((s) => s.seq))].sort((a, b) => b - a);
  }

  // ======================= reads =======================

  private async waitSeq(minSeq: number | undefined) {
    if (minSeq === undefined || this.state.lastSeq >= minSeq) return;
    if (minSeq > this.assignedSeq) throw err.seq(`shard ${this.shard} has not assigned seq ${minSeq} (committed ${this.state.lastSeq}, epoch ${this.state.epoch})`);
    const deadline = Date.now() + 5000;
    while (this.state.lastSeq < minSeq) {
      this.assertAlive();
      if (Date.now() > deadline) throw err.seq(`timed out waiting for seq ${minSeq}`);
      await this.waitProgress(50);
    }
  }

  currentView(): ReadView {
    return { mem: [this.active, ...this.frozen], l0: this.state.l0, l1: this.state.l1, atSeq: this.state.lastSeq };
  }

  private async withView<T>(f: (v: ReadView) => Promise<T>): Promise<T> {
    for (let i = 0; ; i++) {
      try {
        return await f(this.currentView());
      } catch (x) {
        // A table retired and collected under a long read: retry on the current manifest.
        if (x instanceof MissingObjectError && i < 2) continue;
        throw x;
      }
    }
  }

  async get(key: Uint8Array, minSeq?: number) {
    this.assertAlive();
    await this.waitSeq(minSeq);
    return this.withView(async (v) => {
      const r = await viewGet(this.reader, v, key);
      return { value: r && r.value !== null ? r.value : null, versionSeq: r?.seq ?? null, seq: v.atSeq, shard: this.shard };
    });
  }

  async scan(o: ScanOptions, minSeq?: number) {
    this.assertAlive();
    await this.waitSeq(minSeq);
    return this.withView(async (v) => ({ ...(await viewScan(this.reader, v, o)), seq: v.atSeq, shard: this.shard }));
  }

  // ======================= flush =======================

  /** Flush the oldest committed hot tail into one L0 SST. Runs outside the write handler. */
  flush(): Promise<boolean> {
    if (this.flushing) return this.flushing;
    if (this.dead) return Promise.reject(this.dead);
    const p = this.doFlush().finally(() => {
      this.flushing = null;
      this.notifyProgress();
    });
    this.flushing = p;
    return p;
  }

  private async doFlush(): Promise<boolean> {
    let target = this.frozen[this.frozen.length - 1];
    if (!target) {
      if (this.active.versions === 0) return false;
      target = this.active;
      this.frozen.unshift(target);
      this.active = new Memtable();
    }
    const upTo = target.maxSeq;
    const from = this.state.flushedSeq;
    const walKeys = this.state.wals.filter((w) => w.last <= upTo).map((w) => w.key);
    if (walKeys.length === 0 || this.state.wals[walKeys.length - 1]!.last !== upTo) throw new Error("flush boundary does not align with WALs");
    const epoch = this.state.epoch;
    const b = new SstBuilder(this.cfg.blockBytes, this.cfg.bloomBitsPerKey);
    for (const v of target.range(undefined, undefined, upTo, from)) b.add(v);
    let sst: SstRef | null = null;
    if (b.entries > 0) {
      const f = b.finish();
      const key = keys.flushSst(this.shard, epoch, upTo, randomId(6));
      await this.upload(key, f.bytes);
      sst = { id: key.slice(key.lastIndexOf("/") + 1), key, bytes: f.bytes.length, tailOffset: f.tailOffset, footerCrc: f.footerCrc, count: f.meta.count, minKey: f.meta.minKey, maxKey: f.meta.maxKey, minSeq: f.meta.minSeq, maxSeq: f.meta.maxSeq };
    }
    // Move receipts of the flushed range into an immutable segment so the WALs can be retired.
    const now = this.now();
    const rs = [...this.receipts.values()].filter((r) => r.seq > from && r.seq <= upTo && r.ts + this.cfg.dedupeWindowMs > now);
    let receipts: RcptRef | null = null;
    if (rs.length) {
      const rb = encodeReceipts(rs);
      const key = keys.rcpt(this.shard, epoch, upTo, randomId(6));
      await this.upload(key, rb);
      receipts = { key, sha256: await sha256Hex(rb), bytes: rb.length, count: rs.length, maxTs: Math.max(...rs.map((r) => r.ts)) };
    }
    try {
      const r = await this.enqueueCommit(
        () => ({ flush: { upTo, sst, walKeys, receipts } }),
        () => {
          this.frozen = this.frozen.filter((m) => m !== target);
          this.metrics.flushes++;
          return true;
        },
      );
      return r === true;
    } finally {
      if (sst) this.inflightUploads.delete(sst.key);
      if (receipts) this.inflightUploads.delete(receipts.key);
    }
  }

  // ======================= checkpoints =======================

  private async writeCheckpoint(s: ShardState) {
    const b = encodeCheckpoint(s);
    await this.retry(() => this.store.putIfAbsent(keys.ckpt(this.shard, s.gen), b));
    // Advisory accelerators only; recovery validates whatever they point at.
    await this.retry(() => this.store.put(keys.head(this.shard), new TextEncoder().encode(JSON.stringify({ checkpointGen: s.gen }))));
    this.metrics.checkpoints++;
    this.deps.onCheckpoint?.(s.gen);
  }

  async checkpointNow() {
    this.assertAlive();
    await this.chain;
    this.lastCheckpointGen = this.state.gen;
    await this.writeCheckpoint(this.state);
    return this.state.gen;
  }

  // ======================= compaction (owner side) =======================

  activeJob(): CompactionJob | undefined {
    for (const j of this.jobs.values()) if (j.status === "active") return j;
    return undefined;
  }

  /** Plan an L0->L1 merge of the oldest L0 tables (bounded input), if due. */
  planCompaction(force = false): CompactionJob | null {
    this.assertAlive();
    if (this.activeJob()) return null;
    const s = this.state;
    if (s.l0.length === 0 || (!force && s.l0.length < this.cfg.l0CompactTrigger)) return null;
    const l0: SstRef[] = [];
    let bytes = 0;
    for (let i = s.l0.length - 1; i >= 0; i--) {
      const t = s.l0[i]!;
      if (l0.length && bytes + t.bytes > this.cfg.maxCompactionInputBytes) break;
      l0.unshift(t); // keep newest-first order
      bytes += t.bytes;
    }
    const minKey = l0.reduce((m, t) => (t.minKey < m ? t.minKey : m), l0[0]!.minKey);
    const maxKey = l0.reduce((m, t) => (t.maxKey > m ? t.maxKey : m), l0[0]!.maxKey);
    const l1 = s.l1.filter((t) => t.maxKey >= minKey && t.minKey <= maxKey);
    const maxInputSeq = Math.max(...l0.map((t) => t.maxSeq), ...l1.map((t) => t.maxSeq));
    const jobId = `${s.epoch}x${randomId(5)}`;
    const now = this.now();
    const job: CompactionJob = {
      shard: this.shard,
      jobId,
      token: `${s.epoch}:${this.owner}:${jobId}`,
      l0,
      l1,
      retention: this.retainedSeqs().filter((q) => q < maxInputSeq),
      maxInputSeq,
      blockBytes: this.cfg.blockBytes,
      tableBytes: this.cfg.tableBytes,
      bloomBitsPerKey: this.cfg.bloomBitsPerKey,
      readaheadBytes: this.cfg.compactionReadaheadBytes,
      createdAt: now,
      leaseUntil: now + this.cfg.jobLeaseMs,
      status: "active",
      dispatchedAt: 0,
      attempts: new Set(),
    };
    this.jobs.set(jobId, job);
    return job;
  }

  static message(j: CompactionJob): CompactionMessage {
    const { shard, jobId, token, l0, l1, retention, maxInputSeq, blockBytes, tableBytes, bloomBitsPerKey, readaheadBytes } = j;
    return { shard, jobId, token, l0, l1, retention, maxInputSeq, blockBytes, tableBytes, bloomBitsPerKey, readaheadBytes };
  }

  /** A worker announces an attempt before uploading; its outputs are then protected from orphan GC. */
  registerAttempt(jobId: string, token: string, attempt: string): { ok: true } | { ok: false; reason: string } {
    this.assertAlive();
    const j = this.jobs.get(jobId);
    if (!j || j.token !== token) return { ok: false, reason: "unknown job or token (owner epoch changed?)" };
    if (j.status !== "active") return { ok: false, reason: `job ${j.status}` };
    if (j.leaseUntil <= this.now()) return { ok: false, reason: "job lease expired" };
    j.attempts.add(attempt);
    return { ok: true };
  }

  async installCompaction(jobId: string, token: string, attempt: string, outputs: SstRef[]): Promise<InstallResult> {
    this.assertAlive();
    const reject = (reason: string): InstallResult => {
      this.metrics.compactionsRejected++;
      return { status: "stale", reason };
    };
    const j = this.jobs.get(jobId);
    if (!j || j.token !== token) return reject("unknown job or token");
    if (j.status === "installed") return j.installedAttempt === attempt ? { status: "already-installed", gen: this.state.gen } : reject("job installed by another attempt");
    if (j.status === "aborted") return reject("job aborted");
    if (!j.attempts.has(attempt)) return reject("attempt not registered");
    // Validate candidate outputs by reading their tails from R2 (existence alone proves nothing).
    const prefix = keys.compactAttemptPrefix(this.shard, jobId, attempt);
    const inCount = [...j.l0, ...j.l1].reduce((n, t) => n + t.count, 0);
    const inMin = [...j.l0, ...j.l1].reduce((m, t) => (t.minKey < m ? t.minKey : m), "￿");
    const inMax = [...j.l0, ...j.l1].reduce((m, t) => (t.maxKey > m ? t.maxKey : m), "");
    let outCount = 0;
    for (let i = 0; i < outputs.length; i++) {
      const o = outputs[i]!;
      if (!o.key.startsWith(prefix)) return reject("output outside attempt namespace");
      if (i > 0 && outputs[i - 1]!.maxKey >= o.minKey) return reject("outputs overlap");
      if (o.minKey < inMin || o.maxKey > inMax || o.maxSeq > j.maxInputSeq) return reject("output outside input coverage");
      let t: SstTail;
      try {
        const head = await this.retry(() => this.store.head(o.key));
        if (!head || head.size !== o.bytes) return reject(`output ${o.key} missing or wrong size`);
        t = await this.reader.tail(o);
      } catch (x) {
        if (this.isFatal(x)) throw x;
        return reject(`output ${o.key} unreadable: ${String(x)}`);
      }
      if (t.meta.count !== o.count || t.meta.minKey !== o.minKey || t.meta.maxKey !== o.maxKey || t.meta.minSeq !== o.minSeq || t.meta.maxSeq !== o.maxSeq)
        return reject("output metadata mismatch");
      outCount += o.count;
    }
    if (outCount > inCount) return reject("outputs contain more records than inputs");
    let reason = "";
    const r = await this.enqueueCommit(
      (s) => {
        // Exact live input set, validated against the state at publication time.
        const l0Ids = new Set(s.l0.map((t) => t.id));
        const l1Ids = new Set(s.l1.map((t) => t.id));
        if (j.status !== "active") return ((reason = `job ${j.status}`), null);
        if (!j.l0.every((t) => l0Ids.has(t.id)) || !j.l1.every((t) => l1Ids.has(t.id))) return ((reason = "inputs no longer live"), null);
        const tail = s.l0.slice(s.l0.length - j.l0.length).map((t) => t.id);
        if (tail.join() !== j.l0.map((t) => t.id).join()) return ((reason = "L0 inputs are not the oldest tables"), null);
        const overl = s.l1.filter((t) => t.maxKey >= inMin && t.minKey <= inMax && !j.l1.some((x) => x.id === t.id));
        if (overl.length) return ((reason = "unexpected overlapping L1 table"), null);
        const now = this.now();
        const missing = s.snapshots.filter((x) => x.expiresAt > now && x.seq < j.maxInputSeq && !j.retention.includes(x.seq));
        if (missing.length) return ((reason = `retention assumption violated for snapshots ${missing.map((x) => x.id)}`), null);
        if (j.leaseUntil <= now) return ((reason = "job lease expired"), null);
        return { compact: { jobId, removeL0: j.l0.map((t) => t.id), removeL1: j.l1.map((t) => t.id), add: outputs } };
      },
      (s) => {
        j.status = "installed";
        j.installedAttempt = attempt;
        this.metrics.compactionsInstalled++;
        return s.gen;
      },
    );
    if (r === null) {
      if (j.status === "active") j.status = "aborted";
      return reject(reason);
    }
    return { status: "installed", gen: r };
  }

  /** Abort jobs past their lease; returns jobs that need (re)dispatch. */
  reconcileJobs(redispatchAfterMs: number): CompactionJob[] {
    const now = this.now();
    const out: CompactionJob[] = [];
    for (const j of this.jobs.values()) {
      if (j.status !== "active") continue;
      if (j.leaseUntil <= now) j.status = "aborted";
      else if (j.dispatchedAt === 0 || now - j.dispatchedAt >= redispatchAfterMs) out.push(j);
    }
    // Forget old finished jobs (their outputs are either live or orphans).
    for (const [id, j] of this.jobs) if (j.status !== "active" && j.leaseUntil + this.cfg.orphanGraceMs < now) this.jobs.delete(id);
    return out;
  }

  // ======================= receipts / GC =======================

  /** Drop in-memory receipts past the window and retire expired receipt segments. */
  async expireReceipts() {
    const now = this.now();
    for (const [id, r] of this.receipts) if (r.ts + this.cfg.dedupeWindowMs <= now) this.receipts.delete(id);
    const expired = this.state.receipts.filter((r) => r.maxTs + this.cfg.dedupeWindowMs <= now).map((r) => r.key);
    if (expired.length)
      await this.enqueueCommit(
        (s) => {
          const live = new Set(s.receipts.map((r) => r.key));
          const ks = expired.filter((k) => live.has(k));
          return ks.length ? { receiptExpire: ks } : null;
        },
        () => true,
      );
    return expired.length;
  }

  /** Keys that GC must never delete right now. */
  private protectedKeys(): { keys: Set<string>; prefixes: string[] } {
    const k = new Set<string>(this.inflightUploads);
    const prefixes: string[] = [];
    for (const j of this.jobs.values()) {
      if (j.status !== "active") continue;
      for (const t of [...j.l0, ...j.l1]) k.add(t.key);
      for (const a of j.attempts) prefixes.push(keys.compactAttemptPrefix(this.shard, j.jobId, a));
    }
    return { keys: k, prefixes };
  }

  /**
   * Bounded GC. (1) Delete retired objects after the grace period unless an
   * active job pins them, then record the deletion in the chain. (2) Delete
   * unreferenced objects (crashed uploads, abandoned attempts) older than the
   * orphan grace. Commit/checkpoint slots are never deleted.
   */
  async gc(opts: { orphans?: boolean; maxListPages?: number } = {}) {
    const maxListPages = opts.maxListPages ?? 4;
    this.assertAlive();
    await this.chain;
    const now = this.now();
    const prot = this.protectedKeys();
    const isProtected = (key: string) => prot.keys.has(key) || prot.prefixes.some((p) => key.startsWith(p));
    const retired = this.state.retired.filter((r) => r.at + this.cfg.gcGraceMs <= now && !isProtected(r.key)).slice(0, this.cfg.maxGcDeletes);
    if (retired.length) {
      const ks = retired.map((r) => r.key);
      await this.retry(() => this.store.delete(ks));
      await this.enqueueCommit((s) => {
        const still = new Set(s.retired.map((r) => r.key));
        const del = ks.filter((k) => still.has(k));
        return del.length ? { gc: { deleted: del } } : null;
      }, () => true);
      this.metrics.gcDeleted += ks.length;
    }
    let budget = this.cfg.maxGcDeletes - retired.length;
    let orphans = 0;
    if (opts.orphans === false) return { retiredDeleted: retired.length, orphansDeleted: 0 };
    this.lastOrphanScan = now;
    for (const prefix of keys.dataPrefixes(this.shard)) {
      let cursor: string | undefined;
      let pages = 0;
      do {
        if (budget <= 0) break;
        const page = await this.retry(() => this.store.list(prefix, { cursor }));
        pages++;
        // Live/retired sets are read *after* the listing so a just-published object is never an orphan.
        const live = liveKeys(this.state);
        for (const r of this.state.retired) live.add(r.key);
        const dead = page.objects.filter((o) => !live.has(o.key) && !isProtected(o.key) && o.uploaded + this.cfg.orphanGraceMs <= now).map((o) => o.key).slice(0, budget);
        if (dead.length) {
          await this.retry(() => this.store.delete(dead));
          budget -= dead.length;
          orphans += dead.length;
        }
        cursor = page.cursor;
      } while (cursor && pages < maxListPages);
    }
    this.metrics.orphansDeleted += orphans;
    return { retiredDeleted: retired.length, orphansDeleted: orphans };
  }

  /** One bounded maintenance pass (alarm). Idempotent; safe to repeat. */
  async maintain(opts: { redispatchAfterMs?: number } = {}) {
    this.assertAlive();
    const did: string[] = [];
    const redispatch = opts.redispatchAfterMs ?? 30_000;
    if (this.memBytes() >= this.cfg.flushBytes || (this.memBytes() > 0 && this.state.wals.length >= 64)) {
      await this.flush();
      did.push("flush");
    }
    if (await this.expireReceipts()) did.push("receipts");
    if (this.planCompaction()) did.push("plan");
    for (const j of this.reconcileJobs(redispatch)) {
      if (!this.deps.dispatch) break;
      await this.deps.dispatch(ShardEngine.message(j));
      j.dispatchedAt = this.now();
      did.push(`dispatch:${j.jobId}`);
    }
    const now = this.now();
    if (this.lastOrphanScan === 0) this.lastOrphanScan = now; // first scan one interval after open
    const scanOrphans = now - this.lastOrphanScan >= this.cfg.orphanScanIntervalMs;
    const g = await this.gc({ orphans: scanOrphans });
    if (g.retiredDeleted || g.orphansDeleted) did.push(`gc:${g.retiredDeleted}+${g.orphansDeleted}`);
    if (this.state.gen - this.lastCheckpointGen >= this.cfg.checkpointEvery) {
      await this.checkpointNow();
      did.push("checkpoint");
    }
    return { did, nextAt: this.nextMaintenanceAt(redispatch) };
  }

  /** Earliest time maintenance has something to do (drives sparse alarms; null = nothing pending). */
  nextMaintenanceAt(redispatchAfterMs = 30_000): number | null {
    const now = this.now();
    const c: number[] = [];
    if (this.memBytes() >= this.cfg.flushBytes) c.push(now + 50);
    else if (this.memBytes() > 0) c.push(now + this.cfg.idleFlushMs);
    if (this.state.l0.length >= this.cfg.l0CompactTrigger && !this.activeJob()) c.push(now + 50);
    for (const j of this.jobs.values()) if (j.status === "active") c.push(Math.min(j.leaseUntil, j.dispatchedAt ? j.dispatchedAt + redispatchAfterMs : now + 50));
    for (const r of this.state.retired) c.push(r.at + this.cfg.gcGraceMs);
    for (const r of this.state.receipts) c.push(r.maxTs + this.cfg.dedupeWindowMs);
    if (this.state.gen - this.lastCheckpointGen >= this.cfg.checkpointEvery) c.push(now + 50);
    if (c.length) c.push(this.lastOrphanScan + this.cfg.orphanScanIntervalMs); // piggyback sparse orphan scans
    return c.length ? Math.max(now, Math.min(...c)) : null;
  }

  // ======================= export to an external table format =======================

  /** Next contiguous flushed seq range to export, with the tables that may contain it. */
  planExport(maxSeqs = Number.MAX_SAFE_INTEGER) {
    this.assertAlive();
    const from = (this.state.exportedSeq ?? 0) + 1;
    const upTo = Math.min(this.state.flushedSeq, from - 1 + maxSeqs);
    if (upTo < from) return null;
    const tables = [...this.state.l0, ...this.state.l1].filter((t) => t.maxSeq >= from && t.minSeq <= upTo);
    return { shard: this.shard, from, upTo, tables, epoch: this.state.epoch };
  }

  /** Record a completed export in the commit chain (idempotent for an already-recorded range). */
  async recordExport(from: number, upTo: number, ref: string) {
    this.assertAlive();
    const r = await this.enqueueCommit(
      (s) => {
        const prev = s.exportedSeq ?? 0;
        if (upTo <= prev) return null; // already recorded
        if (from !== prev + 1) throw err.invalid(`export from ${from} does not continue watermark ${prev}`);
        return { exported: { from, upTo, ref } };
      },
      (s) => s.exportedSeq,
    );
    return { exportedSeq: r ?? this.state.exportedSeq ?? 0 };
  }

  status() {
    const s = this.state;
    return {
      shard: this.shard,
      gen: s.gen,
      epoch: s.epoch,
      owner: this.owner,
      lastSeq: s.lastSeq,
      flushedSeq: s.flushedSeq,
      assignedSeq: this.assignedSeq,
      wals: s.wals.length,
      l0: s.l0.length,
      l1: s.l1.length,
      l0Keys: s.l0.map((t) => t.id),
      l1Keys: s.l1.map((t) => t.id),
      receiptsSegments: s.receipts.length,
      receiptsInMemory: this.receipts.size,
      snapshots: s.snapshots,
      retired: s.retired.length,
      memBytes: this.memBytes(),
      frozen: this.frozen.length,
      pendingBytes: this.pendingBytes,
      inflightGroups: this.inflight,
      jobs: [...this.jobs.values()].map((j) => ({ jobId: j.jobId, status: j.status, attempts: [...j.attempts], l0: j.l0.length, l1: j.l1.length })),
      dead: this.dead?.toJSON() ?? null,
      lastCheckpointGen: this.lastCheckpointGen,
      metrics: { ...this.metrics, groupSizes: undefined, avgGroupSize: avg(this.metrics.groupSizes) },
    };
  }
}

const avg = (xs: number[]) => (xs.length ? xs.reduce((a, b) => a + b, 0) / xs.length : 0);
