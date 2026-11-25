/**
 * ShardEngine: the single writer for one shard. It is platform-agnostic: the
 * Durable Object runs it with the real R2 binding; tests run it on a memory store
 * (optionally wrapped with fault injection).
 *
 * Durability contract (R2-authoritative): a write is acknowledged only after
 * (1) its immutable WAL object exists in R2 and (2) the next numbered commit
 * record referencing that WAL was created with If-None-Match:*. Nothing in
 * local (DO) memory or SQLite is required to recover acknowledged state.
 *
 * Concurrency (Effect): publications are serialized by one commit worker fiber
 * (strict enqueue order); group sealing, WAL uploads, flushes and checkpoints run
 * as fibers in the engine's scope; writers wait on Deferreds. Synchronous code
 * between yields is atomic, which the group-commit and dedupe logic relies on.
 */
import { Cause, Clock, Deferred, Effect, Exit, Fiber, FiberSet, Queue, type Scope } from "effect";
import { CorruptionError, compareBytes, randomId, sha256Hex, toHex } from "./bytes.ts";
import { errorBody, isSlateError, statusOf } from "./errors.ts";
import { decodeReceipts, decodeWal, encodeReceipts, encodeWal, opBytes, payloadHash, type Receipt, type WalEntry } from "./log.ts";
import {
  applyRecord,
  type CommitRecord,
  decodeRecord,
  encodeCheckpoint,
  encodeRecord,
  floorAbove,
  genFromKey,
  keys,
  liveKeys,
  loadChain,
  type RcptRef,
  readCommit,
  type RetentionPolicyRec,
  type ShardState,
  type SnapshotRec,
  type WalRef,
} from "./manifest.ts";
import { Memtable } from "./memtable.ts";
import { hasPrefix, mergeSources } from "./merge.ts";
import { collect, fromIterator, type Pull } from "./pull.ts";
import { applyRunChange, type RunChange, RunChangeError, type SortedRun } from "./runs.ts";
import type { SstRef } from "./sst.ts";
import { SstBuilder } from "./sst.ts";
import type { ObjectStoreShape } from "./store.ts";
import type { TableTiers } from "./ranges.ts";
import { decode, isolateCache, MISS, type RangeCache, type ReadError, TableReader } from "./tables.ts";
import { type EngineConfig, err, type Op, type SlateError, type Version, type WriteReceipt } from "./types.ts";
import { type ReadView, type ScanOptions, viewGet, viewGetSync, viewScan } from "./view.ts";

export { type ReadView };

export interface EngineDeps {
  store: ObjectStoreShape;
  shard: number;
  config: EngineConfig;
  /** Semantic time override (tests); default: the Effect Clock. */
  clock?: () => number;
  cache?: RangeCache;
  /** Tiers below the RAM cache (local tier, range source, sync-probe mode). Default: none. */
  tiers?: TableTiers;
  /** Non-authoritative checkpoint hints (e.g. from DO SQLite). */
  checkpointHints?: number[];
  /** Called after a checkpoint is durably in R2 (sparse local bookkeeping). */
  onCheckpoint?: (gen: number) => void;
  /** Called when maintenance becomes due (the DO arms an alarm only if earlier than already armed). */
  onDue?: (at: number) => void;
  /** Called after GC deleted retired objects from the store (no lease, snapshot or view needs them). */
  onObjectsDeleted?: (keys: readonly string[]) => void;
  /** Called when a compaction job needs (re)dispatch. */
  dispatch?: (job: CompactionMessage) => Effect.Effect<void, unknown>;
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
  /** Keep every version above this seq (unread changes of registered consumers without a prefix). */
  keepAbove?: number;
  /** Per-prefix pins of prefix-scoped consumers: keep versions of keys under `prefix` (hex) above `seq`. */
  keepAboveFor?: { prefix: string; seq: number }[];
  /** Highest live snapshot seq at planning time (eviction never removes a version a snapshot may see). */
  maxSnapshotSeq?: number;
  /** Opt-in retention evictions: hex key prefix and seq cutoff. */
  evict?: { prefix: string; cutoff: number }[];
  /**
   * False when deeper runs hold keys of the job's span: trailing tombstones must
   * then be kept and nothing evicted. Absent (v1 messages) means true. Such jobs
   * only register with workers that declare `runs: 2` (v1 workers ignore it).
   */
  bottommost?: boolean;
}

/** What a compaction worker supports (sent when it registers an attempt). */
export interface WorkerCaps {
  runs?: 2;
}

/** The layout a reader asks for: `view: 2` = it understands sorted runs. Absent = a v1 reader (L0 + L1 only). */
export interface ViewCaps {
  view?: 2;
}

/**
 * A grant's view. v1 readers read exactly `l0` + `l1` (and are only ever given
 * format-1 views, which are complete). Readers that asked for `view: 2` get
 * `format` and `runs` (and no `l1`).
 */
export type GrantView = { l0: SstRef[]; l1: SstRef[]; wals: WalRef[] } | { format: 1 | 2; l0: SstRef[]; runs: SortedRun[]; wals: WalRef[] };
export const grantRuns = (v: GrantView): SstRef[][] => ("runs" in v ? v.runs.map((r) => r.tables) : [v.l1]);

/** A reader lease grant: the protected view at `gen` plus its lease. */
export interface LeaseGrant {
  shard: number;
  id: string;
  gen: number;
  /** Committed seq visible in the view. */
  seq: number;
  expiresAt: number;
  /** Readers must treat the lease as expired this long before `expiresAt`. */
  skewMs: number;
  shared: boolean;
  view: GrantView;
  /** Snapshots live in this view (a snapshot reader may read at their seq). */
  snapshots: SnapshotRec[];
}

/** A contiguous change range for a named consumer. */
export interface ConsumerPlan {
  shard: number;
  name: string;
  from: number;
  upTo: number;
  tables: SstRef[];
  epoch: number;
}

export interface CompactionJob extends CompactionMessage {
  /** The level-1 run the job writes to (id at planning time; created if absent). */
  runId: string;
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
  done: Deferred.Deferred<WriteReceipt, SlateError>;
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
  gcLeaseBlocked: number;
  leaseCommits: number;
  leaseShares: number;
  historyFloorChecks: number;
  historyReclaimed: number;
  orphansDeleted: number;
  backpressureRejects: number;
  maxPendingBytesSeen: number;
  maxMemBytesSeen: number;
  groupSizes: number[];
  recovery: { replayedRecords: number; walsReplayed: number; checkpointGen: number; ms: number };
}

type CommitFields = Omit<CommitRecord, "v" | "shard" | "gen" | "parent" | "epoch" | "owner" | "ts">;
interface CommitJob {
  run: Effect.Effect<unknown, SlateError>;
  done: Deferred.Deferred<unknown, SlateError>;
}

/** Classify any failure into the error the engine reports once it stops. */
function deathOf(x: unknown): SlateError {
  if (isSlateError(x)) return x;
  const tag = (x as { _tag?: string } | null)?._tag;
  if (tag === "CrashFault") return err.crashed(String((x as { message?: string }).message ?? x));
  if (x instanceof CorruptionError) return err.corrupt(x.message);
  return err.unavailable(String((x as { message?: string })?.message ?? x));
}
const isFatal = (x: unknown) => isSlateError(x) || (x as { _tag?: string } | null)?._tag === "CrashFault" || x instanceof CorruptionError;
/** Read-path failures as engine errors (a missing pinned object means this owner was replaced or storage lost data). */
const readFailure = (gen: number) => (x: ReadError): SlateError =>
  x._tag === "MissingObject" ? err.unavailable(`read view at gen ${gen} lost object ${x.key}: owner was replaced or storage lost data`) : isSlateError(x) ? x : err.unavailable(`storage: ${x.message}`);

export class ShardEngine {
  readonly shard: number;
  readonly cfg: EngineConfig;
  readonly store: ObjectStoreShape;
  readonly reader: TableReader;
  readonly now: () => number;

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
  /** Seal timers are tokens: a stale timer (superseded by an immediate seal) does nothing. */
  private sealTimer = 0;
  private sealTimerArmed = false;
  private commits: Queue.Queue<CommitJob>;
  private pendingCommits = 0;
  private flushing: Deferred.Deferred<boolean, SlateError> | null = null;
  private readonly inflightUploads = new Set<string>();
  private lastCheckpointGen = 0;
  /** Orphan scans LIST the shard's data prefixes, so they are sparse (orphanScanIntervalMs). */
  private lastOrphanScan = 0;
  private progress: Deferred.Deferred<void> = Deferred.makeUnsafe<void>();
  readonly jobs = new Map<string, CompactionJob>();
  /** Set once the engine must not perform further work (fenced, crashed, ambiguous). */
  dead: SlateError | null = null;
  metrics: EngineMetrics = ShardEngine.freshMetrics();
  /** Time this incarnation last confirmed the chain head (load or successful publish). */
  private confirmedAt = 0;
  /** History floor as last observed (from load or our own reclamation). */
  floor = 0;
  private lastHistoryGcGen = 0;
  /** In-memory owner reads in flight, by view generation (they pin like leases, without a commit). */
  private readonly views = new Map<number, number>();
  /** The newest shared grant, kept in the v2 view shape and narrowed per requester. */
  private sharedLease: LeaseGrant | null = null;
  /** When the newest WAL group was committed (drives the idle flush). */
  private lastWalAt = 0;

  private constructor(
    private readonly deps: EngineDeps,
    private readonly fibers: FiberSet.FiberSet<unknown, unknown>,
    private readonly run: (e: Effect.Effect<unknown, unknown>) => Fiber.Fiber<unknown, unknown>,
    clock: Clock.Clock,
    commits: Queue.Queue<CommitJob>,
  ) {
    this.shard = deps.shard;
    this.cfg = deps.config;
    this.store = deps.store;
    this.now = deps.clock ?? (() => clock.currentTimeMillisUnsafe());
    this.reader = new TableReader(deps.store, deps.cache ?? isolateCache, deps.tiers);
    this.commits = commits;
  }

  resetMetrics() {
    const recovery = this.metrics.recovery;
    this.metrics = ShardEngine.freshMetrics();
    this.metrics.recovery = recovery;
  }
  static freshMetrics(): EngineMetrics {
    return {
      writeRequests: 0, dedupHits: 0, groups: 0, commits: 0, commitConflicts: 0, ambiguousRetries: 0, flushes: 0,
      compactionsInstalled: 0, compactionsRejected: 0, checkpoints: 0, gcDeleted: 0, orphansDeleted: 0,
      gcLeaseBlocked: 0, leaseCommits: 0, leaseShares: 0, historyFloorChecks: 0, historyReclaimed: 0,
      backpressureRejects: 0, maxPendingBytesSeen: 0, maxMemBytesSeen: 0, groupSizes: [],
      recovery: { replayedRecords: 0, walsReplayed: 0, checkpointGen: 0, ms: 0 },
    };
  }

  // ======================= open / recovery / claim =======================

  /**
   * Rebuild from R2 alone: validated checkpoint (if any) + linked commit tail +
   * live WAL replay + receipt segments; then claim a new owner epoch by creating
   * the next commit slot. A concurrent claimant makes us reload. The engine's
   * background work (commit worker, group sealing, flushes, checkpoints) runs in
   * the caller's Scope and stops when it closes.
   */
  static open(deps: EngineDeps): Effect.Effect<ShardEngine, SlateError, Scope.Scope> {
    return Effect.gen(function* () {
      const clock = yield* Clock.Clock;
      const fibers = yield* FiberSet.make<unknown, unknown>();
      const run = yield* FiberSet.runtime(fibers)<never>();
      const commits = yield* Queue.unbounded<CommitJob>();
      const e = new ShardEngine(deps, fibers, run as (e: Effect.Effect<unknown, unknown>) => Fiber.Fiber<unknown, unknown>, clock, commits);
      yield* FiberSet.run(fibers, e.commitWorker());
      const t0 = clock.currentTimeMillisUnsafe();
      let load = yield* e.retry(loadChain(e.store, e.shard, deps.checkpointHints ?? []));
      e.confirmedAt = e.now();
      for (let attempt = 0; ; attempt++) {
        const s = load.state;
        const rec: CommitRecord = { v: s.v, shard: e.shard, gen: s.gen + 1, parent: s.hash, epoch: s.epoch + 1, owner: e.owner, ts: Math.max(e.now(), s.ts), claim: { previousEpoch: s.epoch } };
        const r = yield* Effect.exit(e.publish(rec));
        if (r._tag === "Success") {
          e.state = yield* decode(() => applyRecord(s, rec, r.value));
          break;
        }
        const x = Cause.squash(r.cause) as SlateError;
        if (!(isSlateError(x) && x._tag === "Fenced") || attempt >= 5) return yield* Effect.fail(x);
        load = yield* e.retry(loadChain(e.store, e.shard, [load.checkpointGen]));
        e.confirmedAt = e.now();
      }
      e.floor = load.floor;
      e.lastHistoryGcGen = e.state.gen;
      e.metrics.recovery.replayedRecords = load.replayed;
      e.metrics.recovery.checkpointGen = load.checkpointGen;
      e.lastCheckpointGen = load.checkpointGen;
      e.assignedSeq = e.state.lastSeq;
      const now = e.now();
      // Receipt segments for flushed WALs.
      for (const r of e.state.receipts) {
        const b = yield* e.retry(e.store.get(r.key));
        if (!b) return yield* Effect.fail(err.corrupt(`live receipt segment ${r.key} missing`));
        if ((yield* sha256Hex(b)) !== r.sha256) return yield* Effect.fail(err.corrupt(`receipt segment ${r.key} hash mismatch`));
        for (const x of yield* decode(() => decodeReceipts(b))) if (x.ts + e.cfg.dedupeWindowMs > now) e.receipts.set(x.requestId, x);
      }
      // Replay the committed hot tail.
      for (const w of e.state.wals) {
        const b = yield* e.retry(e.store.get(w.key));
        if (!b) return yield* Effect.fail(err.corrupt(`live WAL ${w.key} missing`));
        if ((yield* sha256Hex(b)) !== w.sha256) return yield* Effect.fail(err.corrupt(`WAL ${w.key} hash mismatch`));
        for (const ent of yield* decode(() => decodeWal(b))) {
          if (ent.seq < w.first || ent.seq > w.last) return yield* Effect.fail(err.corrupt("WAL entry outside committed range"));
          e.active.apply(ent.seq, ent.ops);
          if (ent.requestId && ent.ts + e.cfg.dedupeWindowMs > now) e.receipts.set(ent.requestId, { requestId: ent.requestId, payloadHash: ent.payloadHash, seq: ent.seq, gen: w.gen ?? 0, ts: ent.ts });
        }
        e.metrics.recovery.walsReplayed++;
      }
      e.metrics.recovery.ms = clock.currentTimeMillisUnsafe() - t0;
      // Bound future replay: checkpoint right away if the tail was long.
      if (load.replayed >= e.cfg.checkpointEvery) e.spawn(e.writeCheckpoint(e.state));
      deps.log?.("open", { shard: e.shard, gen: e.state.gen, epoch: e.state.epoch, ...e.metrics.recovery });
      return e;
    }).pipe(Effect.mapError(deathOf));
  }

  // ======================= storage helpers =======================

  /** Retry an idempotent operation on transient/ambiguous errors. */
  private retry<A, E>(f: Effect.Effect<A, E>): Effect.Effect<A, E> {
    const self = this;
    return Effect.gen(function* () {
      for (let i = 0; ; i++) {
        const r = yield* Effect.exit(f);
        if (r._tag === "Success") return r.value;
        const x = Cause.squash(r.cause);
        if (isFatal(x) || i >= self.cfg.storageRetries) return yield* Effect.failCause(r.cause);
        self.metrics.ambiguousRetries++;
        yield* Effect.sleep(Math.min(200, 5 * 2 ** i));
      }
    });
  }

  /** Upload a uniquely named immutable artifact (safe to retry: same key, same bytes). */
  private upload(key: string, bytes: Uint8Array) {
    return Effect.suspend(() => {
      this.inflightUploads.add(key);
      return this.retry(this.store.put(key, bytes)).pipe(Effect.tapError(() => Effect.sync(() => this.inflightUploads.delete(key))));
    });
  }

  /**
   * Conditionally create commit slot `rec.gen`. Lost responses are resolved by
   * retrying the same conditional create and, on conflict, comparing the
   * canonical slot's bytes with ours: equal bytes mean our earlier attempt won.
   */
  private publish(rec: CommitRecord): Effect.Effect<string, unknown> {
    const self = this;
    return Effect.gen(function* () {
      const bytes = encodeRecord(rec);
      const hash = yield* sha256Hex(bytes);
      const key = keys.commit(self.shard, rec.gen);
      // Lower bound on when the slot was created (a safe value for the next freshness check).
      const issuedAt = self.now();
      for (let i = 0; ; i++) {
        const attempt = Effect.gen(function* () {
          if (yield* self.store.putIfAbsent(key, bytes)) return yield* self.confirm(rec.gen, hash, issuedAt);
          const existing = yield* self.store.get(key);
          if (existing === null) return yield* Effect.fail(err.unavailable("conditional create failed but slot is empty") as unknown);
          if ((yield* sha256Hex(existing)) === hash) return yield* self.confirm(rec.gen, hash, issuedAt);
          self.metrics.commitConflicts++;
          const other = yield* decode(() => decodeRecord(existing));
          return yield* Effect.fail(err.fenced(`commit slot ${rec.gen} owned by epoch ${other.epoch}${other.claim ? " (claim)" : ""}`, { gen: rec.gen, epoch: other.epoch, claim: !!other.claim }) as unknown);
        });
        const r = yield* Effect.exit(attempt);
        if (r._tag === "Success") return r.value;
        const x = Cause.squash(r.cause);
        // An "unavailable: slot empty" after a failed create is transient; everything else typed is final.
        if (isFatal(x) && !(isSlateError(x) && x._tag === "Unavailable")) return yield* Effect.fail(x);
        if (i >= self.cfg.storageRetries) return yield* Effect.fail(err.ambiguous(`commit ${rec.gen} outcome unresolved: ${String((x as { message?: string })?.message ?? x)}`) as unknown);
        self.metrics.ambiguousRetries++;
        yield* Effect.sleep(Math.min(200, 5 * 2 ** i));
      }
    });
  }

  /**
   * Fencing against reclaimed history. A slot is reclaimed only after its record
   * is older than historyRetainMs and a floor marker above it exists. Slot `gen`
   * was empty when this incarnation last confirmed the head, so if we confirmed
   * recently (< historyRetainMs - 2·skew ago) nobody's record at `gen` can have
   * been old enough to reclaim: the create is genuine. Otherwise (a stalled or
   * long-idle publisher) one LIST of the floor markers decides; a marker above
   * `gen` means our "successful" create landed in reclaimed history: fenced.
   */
  private confirm(gen: number, hash: string, issuedAt: number) {
    const self = this;
    return Effect.gen(function* () {
      if (self.now() - self.confirmedAt >= self.cfg.historyRetainMs - 2 * self.cfg.clockSkewMs) {
        self.metrics.historyFloorChecks++;
        if (yield* floorAbove(self.store, self.shard, gen)) return yield* Effect.fail(err.fenced(`commit slot ${gen} is below the reclaimed-history floor: this publisher is stale`, { gen, staleBelowFloor: true }));
      }
      self.confirmedAt = Math.max(self.confirmedAt, issuedAt);
      return hash;
    });
  }

  private kill(x: unknown): SlateError {
    if (!this.dead) {
      this.dead = deathOf(x);
      this.deps.log?.("dead", { shard: this.shard, error: errorBody(this.dead) });
      for (const p of this.queue) Deferred.doneUnsafe(p.done, Exit.fail(this.dead));
      this.queue = [];
      this.notifyProgress();
    }
    return this.dead;
  }
  private alive(): Effect.Effect<void, SlateError> {
    return Effect.suspend(() => (this.dead ? Effect.fail(this.dead) : Effect.void));
  }

  /** Run in the engine's scope (not the caller's); failures are logged, never lost silently. */
  private spawn(e: Effect.Effect<unknown, unknown>) {
    this.run(e.pipe(Effect.catchCause((c) => Effect.sync(() => this.deps.log?.("background-error", String(Cause.squash(c)))))));
  }
  /** Wait for background work (tests and orderly shutdown only; durability never depends on it). */
  idle(): Effect.Effect<void> {
    const self = this;
    return Effect.gen(function* () {
      for (;;) {
        yield* FiberSet.awaitEmpty(self.fibers).pipe(Effect.timeout(1)).pipe(Effect.ignore);
        if ((yield* FiberSet.size(self.fibers)) <= 1 && self.pendingCommits === 0 && self.inflight === 0) return;
        yield* Effect.sleep(1);
      }
    });
  }

  private notifyProgress() {
    const d = this.progress;
    this.progress = Deferred.makeUnsafe<void>();
    Deferred.doneUnsafe(d, Exit.void);
  }
  private waitProgress(ms: number) {
    return Effect.suspend(() => Effect.raceFirst(Deferred.await(this.progress), Effect.sleep(ms)));
  }

  /** The single commit worker: publications happen strictly in enqueue order. */
  private commitWorker() {
    const self = this;
    return Effect.forever(
      Effect.gen(function* () {
        const job = yield* Queue.take(self.commits);
        const r = yield* Effect.exit(job.run);
        self.pendingCommits--;
        Deferred.doneUnsafe(job.done, r);
      }),
    );
  }

  /**
   * Serialize a metadata publication behind all earlier ones. `build` runs at
   * publication time against the then-current state and may return null to abort
   * (e.g. a stale compaction). `prereq` (e.g. the group's WAL upload) completes first.
   */
  private enqueueCommit<T>(build: (s: ShardState) => CommitFields | null | SlateError, after: (s: ShardState) => T, prereq?: Effect.Effect<void, unknown>): Effect.Effect<T | null, SlateError> {
    const self = this;
    const step: Effect.Effect<T | null, SlateError> = Effect.gen(function* () {
      yield* self.alive();
      if (prereq) {
        const p = yield* Effect.exit(prereq);
        if (p._tag === "Failure") return yield* Effect.fail(self.kill(Cause.squash(p.cause)));
        yield* self.alive();
      }
      let fields: CommitFields | null | SlateError;
      try {
        fields = build(self.state);
      } catch (x) {
        return yield* Effect.fail(self.kill(x));
      }
      if (isSlateError(fields)) {
        if (statusOf[fields._tag] < 500) return yield* Effect.fail(fields);
        return yield* Effect.fail(self.kill(fields));
      }
      if (!fields) return null;
      const s = self.state;
      // Records follow the state's format; the activation record is the first v2 record.
      const rec: CommitRecord = { v: s.v === 2 || fields.activate === 2 ? 2 : 1, shard: self.shard, gen: s.gen + 1, parent: s.hash, epoch: s.epoch, owner: self.owner, ts: Math.max(self.now(), s.ts), ...fields };
      const pub = yield* Effect.exit(self.publish(rec));
      if (pub._tag === "Failure") return yield* Effect.fail(self.kill(Cause.squash(pub.cause)));
      try {
        self.state = applyRecord(s, rec, pub.value);
      } catch (x) {
        // Published but cannot apply locally: recover forward from R2 in a new incarnation.
        return yield* Effect.fail(self.kill(x));
      }
      self.metrics.commits++;
      const r = after(self.state);
      self.afterCommit();
      return r;
    });
    return Effect.suspend(() => {
      const done = Deferred.makeUnsafe<unknown, SlateError>();
      this.pendingCommits++;
      Queue.offerUnsafe(this.commits, { run: step, done });
      return Deferred.await(done) as Effect.Effect<T | null, SlateError>;
    });
  }
  /** Wait until every publication enqueued so far has finished. */
  private barrier() {
    return this.enqueueCommit(() => null, () => null).pipe(Effect.asVoid);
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

  private normalize(raw: readonly Op[]): Op[] | SlateError {
    const c = this.cfg;
    if (!Array.isArray(raw) || raw.length === 0) return err.invalid("batch must contain at least one op");
    if (raw.length > c.maxBatchOps) return err.invalid(`batch exceeds ${c.maxBatchOps} ops`);
    const last = new Map<string, Op>();
    for (const op of raw) {
      if (!(op.key instanceof Uint8Array) || op.key.length === 0 || op.key.length > c.maxKeyBytes) return err.invalid(`key must be 1..${c.maxKeyBytes} bytes`);
      if (op.kind === "put") {
        if (!(op.value instanceof Uint8Array) || op.value.length > c.maxValueBytes) return err.invalid(`value exceeds ${c.maxValueBytes} bytes`);
      } else if (op.kind !== "del") return err.invalid("op must be put or del");
      last.set(toHex(op.key), op);
    }
    const ops = [...last.values()].sort((a, b) => compareBytes(a.key, b.key));
    if (opBytes(ops) > c.maxBatchBytes) return err.invalid(`batch exceeds ${c.maxBatchBytes} bytes`);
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
   * Atomic batch write. With `requestId`, retries within the dedupe window return
   * the original receipt; the same id with different contents fails.
   */
  write(rawOps: readonly Op[], requestId = ""): Effect.Effect<WriteReceipt, SlateError> {
    const self = this;
    return Effect.gen(function* () {
      yield* self.alive();
      self.metrics.writeRequests++;
      if (requestId.length > 128) return yield* Effect.fail(err.invalid("requestId too long"));
      const ops = self.normalize(rawOps);
      if (isSlateError(ops)) return yield* Effect.fail(ops);
      const hash = yield* payloadHash(ops);
      const bytes = opBytes(ops);
      // Backpressure: bounded pending + unflushed memory.
      const deadline = Date.now() + self.cfg.backpressureWaitMs;
      while (self.pendingBytes + bytes > self.cfg.maxPendingBytes || self.memBytes() + self.pendingBytes + bytes > self.cfg.maxUnflushedBytes) {
        yield* self.alive();
        if (!self.flushing && self.memBytes() > 0) self.spawn(self.flush());
        const left = deadline - Date.now();
        if (left <= 0) {
          self.metrics.backpressureRejects++;
          return yield* Effect.fail(err.backpressure(`shard ${self.shard} write buffer full (pending ${self.pendingBytes}B, unflushed ${self.memBytes()}B)`));
        }
        yield* self.waitProgress(Math.min(left, 50));
      }
      yield* self.alive();
      // Synchronous from here until enqueued: no interleaving between the dedupe check and registration.
      if (requestId) {
        const r = self.receipts.get(requestId);
        if (r) {
          if (r.payloadHash !== hash) return yield* Effect.fail(err.idem(`requestId ${requestId} was used with different contents`));
          self.metrics.dedupHits++;
          return self.receiptFor(r, true);
        }
        const p = self.pendingById.get(requestId);
        if (p) {
          if (p.hash !== hash) return yield* Effect.fail(err.idem(`requestId ${requestId} was used with different contents`));
          self.metrics.dedupHits++;
          const x = yield* Deferred.await(p.done);
          return { ...x, deduplicated: true };
        }
      }
      const pw: PendingWrite = { ops, hash, requestId, bytes, done: Deferred.makeUnsafe<WriteReceipt, SlateError>() };
      if (requestId) self.pendingById.set(requestId, pw);
      self.queue.push(pw);
      self.pendingBytes += bytes;
      self.metrics.maxPendingBytesSeen = Math.max(self.metrics.maxPendingBytesSeen, self.pendingBytes);
      self.schedule();
      return yield* Deferred.await(pw.done);
    });
  }

  private queuedBytes() {
    let n = 0;
    for (const p of this.queue) n += p.bytes;
    return n;
  }

  private schedule() {
    if (this.dead || this.queue.length === 0 || this.inflight >= this.cfg.pipelineDepth) return;
    if (this.queuedBytes() >= this.cfg.groupBytes || this.cfg.groupDelayMs <= 0) {
      this.sealTimer++;
      this.sealTimerArmed = false;
      // Next turn of the scheduler, so writes arriving together share a group.
      this.run(Effect.yieldNow.pipe(Effect.andThen(Effect.sync(() => this.seal()))));
    } else if (!this.sealTimerArmed) {
      const token = ++this.sealTimer;
      this.sealTimerArmed = true;
      this.run(
        Effect.sleep(this.cfg.groupDelayMs).pipe(
          Effect.andThen(
            Effect.sync(() => {
              if (token !== this.sealTimer) return;
              this.sealTimerArmed = false;
              this.seal();
            }),
          ),
        ),
      );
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
    // The artifact upload starts now and overlaps earlier groups' publication; this group's commit (serial) waits for it.
    const uploaded = this.run(this.upload(walKey, walBytes).pipe(Effect.andThen(sha256Hex(walBytes)))) as Fiber.Fiber<string, unknown>;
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
        this.lastWalAt = this.now();
        this.metrics.maxMemBytesSeen = Math.max(this.metrics.maxMemBytesSeen, this.memBytes());
        return s.gen;
      },
      Fiber.join(uploaded).pipe(
        Effect.map((sha) => {
          walRef = { key: walKey, sha256: sha, bytes: walBytes.length, first, last, count: entries.length, maxTs: ts };
        }),
      ),
    );
    this.run(
      Effect.exit(done).pipe(
        Effect.map((r) => {
          if (r._tag === "Success")
            for (let i = 0; i < group.length; i++) Deferred.doneUnsafe(group[i]!.done, Exit.succeed({ shard: this.shard, seq: entries[i]!.seq, gen: r.value!, epoch: this.state.epoch, requestId: group[i]!.requestId || null, deduplicated: false }));
          else {
            const e = this.kill(Cause.squash(r.cause));
            for (const p of group) Deferred.doneUnsafe(p.done, Exit.fail(e));
          }
          for (const p of group) if (p.requestId && this.pendingById.get(p.requestId) === p) this.pendingById.delete(p.requestId);
          this.inflight--;
          this.pendingBytes -= gb;
          this.schedule();
        }),
      ),
    );
  }

  // ======================= snapshots =======================

  private ttl(ms: number | undefined): number | SlateError {
    const t = ms ?? this.cfg.defaultSnapshotTtlMs;
    if (!(t > 0) || t > this.cfg.maxSnapshotTtlMs) return err.invalid(`ttlMs must be in (0, ${this.cfg.maxSnapshotTtlMs}]`);
    return t;
  }

  /** Durable snapshot lease at the current committed sequence. Stored in the R2 commit chain. */
  createSnapshot(ttlMs?: number, minSeq?: number) {
    const self = this;
    return Effect.gen(function* () {
      yield* self.alive();
      const t = self.ttl(ttlMs);
      if (isSlateError(t)) return yield* Effect.fail(t);
      yield* self.waitSeq(minSeq);
      const id = randomId(8);
      const r = yield* self.enqueueCommit(
        (s) => ({ snapCreate: [{ id, expiresAt: Math.max(self.now(), s.ts) + t }] }),
        (s) => s.snapshots.find((x) => x.id === id)!,
      );
      return { shard: self.shard, id, seq: r!.seq, expiresAt: r!.expiresAt, gen: self.state.gen };
    });
  }

  renewSnapshot(id: string, ttlMs?: number) {
    const self = this;
    return Effect.gen(function* () {
      yield* self.alive();
      const t = self.ttl(ttlMs);
      if (isSlateError(t)) return yield* Effect.fail(t);
      const cur = self.state.snapshots.find((x) => x.id === id);
      if (!cur) return yield* Effect.fail(err.snapMissing(`snapshot ${id} not found`));
      if (cur.expiresAt <= self.now()) return yield* Effect.fail(err.snapExpired(`snapshot ${id} expired`));
      const r = yield* self.enqueueCommit(
        (s) => {
          const x = s.snapshots.find((y) => y.id === id);
          if (!x || x.expiresAt <= self.now()) return err.snapExpired(`snapshot ${id} expired`);
          return { snapRenew: [{ id, expiresAt: Math.max(self.now(), s.ts) + t }] };
        },
        (s) => s.snapshots.find((x) => x.id === id)!,
      );
      return { shard: self.shard, id, seq: r!.seq, expiresAt: r!.expiresAt };
    });
  }

  releaseSnapshot(id: string) {
    const self = this;
    return Effect.gen(function* () {
      yield* self.alive();
      if (!self.state.snapshots.some((x) => x.id === id)) return { released: false };
      yield* self.enqueueCommit((s) => (s.snapshots.some((x) => x.id === id) ? { snapRelease: [id] } : null), () => true);
      return { released: true };
    });
  }

  /** Unexpired snapshot seqs (descending) — the retention set compaction must honor. */
  retainedSeqs(): number[] {
    const now = this.now();
    return [...new Set(this.state.snapshots.filter((s) => s.expiresAt > now).map((s) => s.seq))].sort((a, b) => b - a);
  }

  // ======================= reads =======================

  private waitSeq(minSeq: number | undefined): Effect.Effect<void, SlateError> {
    const self = this;
    return Effect.gen(function* () {
      if (minSeq === undefined || self.state.lastSeq >= minSeq) return;
      if (minSeq > self.assignedSeq) return yield* Effect.fail(err.seq(`shard ${self.shard} has not assigned seq ${minSeq} (committed ${self.state.lastSeq}, epoch ${self.state.epoch})`));
      const deadline = Date.now() + 5000;
      while (self.state.lastSeq < minSeq) {
        yield* self.alive();
        if (Date.now() > deadline) return yield* Effect.fail(err.seq(`timed out waiting for seq ${minSeq}`));
        yield* self.waitProgress(50);
      }
    });
  }

  currentView(): ReadView {
    return { mem: [this.active, ...this.frozen], l0: this.state.l0, runs: this.state.runs.map((r) => r.tables), atSeq: this.state.lastSeq };
  }

  /** Owner reads pin their view generation in memory, so GC never deletes under them. */
  private withView<A>(f: (v: ReadView) => Effect.Effect<A, ReadError | SlateError>): Effect.Effect<A, SlateError> {
    return Effect.suspend(() => {
      const gen = this.state.gen;
      return Effect.acquireUseRelease(
        Effect.sync(() => void this.views.set(gen, (this.views.get(gen) ?? 0) + 1)),
        () => f(this.currentView()).pipe(Effect.mapError((x) => (isSlateError(x) ? x : readFailure(gen)(x as ReadError)))),
        () =>
          Effect.sync(() => {
            const n = this.views.get(gen)! - 1;
            if (n) this.views.set(gen, n);
            else this.views.delete(gen);
          }),
      );
    });
  }

  // ======================= reader leases =======================

  private leaseTtl(ms: number | undefined): number | SlateError {
    const t = ms ?? this.cfg.readerLeaseTtlMs;
    if (!(t > 0) || t > this.cfg.maxReaderLeaseTtlMs) return err.invalid(`lease ttlMs must be in (0, ${this.cfg.maxReaderLeaseTtlMs}]`);
    return t;
  }

  private grantFrom(s: ShardState, id: string, shared: boolean): LeaseGrant {
    const l = s.readers.find((x) => x.id === id)!;
    return {
      shard: this.shard, id, gen: l.gen, seq: l.seq, expiresAt: l.expiresAt, skewMs: this.cfg.clockSkewMs, shared,
      view: { format: s.v, l0: s.l0, runs: s.runs, wals: s.wals },
      snapshots: s.snapshots.filter((x) => x.expiresAt > this.now()),
    };
  }

  /**
   * Shape a grant for its requester. A v1 reader (no `view: 2`) reads only l0 + l1,
   * so it may only receive a format-1 view, which is complete; anything else is
   * refused (never a partial view).
   */
  private forRequester(g: LeaseGrant, caps: ViewCaps): LeaseGrant | SlateError {
    if (caps.view === 2) return g;
    const v = g.view;
    if (!("runs" in v)) return g;
    if (v.format !== 1 || v.runs.length !== 1 || v.runs[0]!.level !== 1) return legacyRefused(this.shard);
    return { ...g, view: { l0: v.l0, l1: v.runs[0]!.tables, wals: v.wals } };
  }

  /**
   * Persisted reader lease over the current published view. Shared grants are
   * amortized: while the newest shared lease still has >= ttl/2 left and satisfies
   * minSeq/minGen, callers receive it without any metadata write.
   */
  acquireReadLease(o: { ttlMs?: number; minSeq?: number; minGen?: number; shared?: boolean } & ViewCaps = {}): Effect.Effect<LeaseGrant, SlateError> {
    const self = this;
    return Effect.gen(function* () {
      yield* self.alive();
      const ttl = self.leaseTtl(o.ttlMs);
      if (isSlateError(ttl)) return yield* Effect.fail(ttl);
      const shared = o.shared ?? true;
      // A v1 reader is refused before anything else once the shard left format 1.
      if (o.view !== 2 && self.state.v !== 1) return yield* Effect.fail(legacyRefused(self.shard));
      yield* self.waitSeq(o.minSeq);
      const sl = self.sharedLease;
      if (shared && sl && sl.expiresAt - self.now() >= ttl / 2 && sl.seq >= (o.minSeq ?? 0) && sl.gen >= (o.minGen ?? 0) && self.state.readers.some((x) => x.id === sl.id)) {
        const g = self.forRequester(sl, o);
        if (isSlateError(g)) return yield* Effect.fail(g);
        self.metrics.leaseShares++;
        return g;
      }
      const id = randomId(8);
      // The format check and the view come from the same state (the one this lease commits on).
      const g = yield* self.enqueueCommit(
        (s) => (o.view !== 2 && s.v !== 1 ? legacyRefused(self.shard) : { leaseAdd: [{ id, expiresAt: Math.max(self.now(), s.ts) + ttl }] }),
        (s) => self.grantFrom(s, id, shared),
      );
      self.metrics.leaseCommits++;
      if (shared) self.sharedLease = g!;
      const out = self.forRequester(g!, o);
      if (isSlateError(out)) return yield* Effect.fail(out);
      return out;
    });
  }

  /** Extend a live lease. An expired lease can never be renewed: its view may already be collected. */
  renewReadLease(id: string, ttlMs?: number) {
    const self = this;
    return Effect.gen(function* () {
      yield* self.alive();
      const ttl = self.leaseTtl(ttlMs);
      if (isSlateError(ttl)) return yield* Effect.fail(ttl);
      const cur = self.state.readers.find((x) => x.id === id);
      if (!cur || cur.expiresAt <= self.now()) return yield* Effect.fail(err.leaseExpired(`reader lease ${id} expired or unknown; reopen the read`));
      if (cur.expiresAt - self.now() >= ttl / 2) {
        self.metrics.leaseShares++;
        return { id, gen: cur.gen, expiresAt: cur.expiresAt, skewMs: self.cfg.clockSkewMs };
      }
      const r = yield* self.enqueueCommit(
        (s) => {
          const x = s.readers.find((y) => y.id === id);
          if (!x || x.expiresAt <= self.now()) return err.leaseExpired(`reader lease ${id} expired; reopen the read`);
          return { leaseRenew: [{ id, expiresAt: Math.max(self.now(), s.ts) + ttl }] };
        },
        (s) => s.readers.find((x) => x.id === id)!,
      );
      self.metrics.leaseCommits++;
      if (self.sharedLease?.id === id) self.sharedLease = { ...self.sharedLease, expiresAt: r!.expiresAt };
      return { id, gen: r!.gen, expiresAt: r!.expiresAt, skewMs: self.cfg.clockSkewMs };
    });
  }

  /** Release a dedicated lease (shared leases simply expire: others may hold them). */
  releaseReadLease(id: string) {
    const self = this;
    return Effect.gen(function* () {
      yield* self.alive();
      if (self.sharedLease?.id === id || !self.state.readers.some((x) => x.id === id)) return { released: false };
      yield* self.enqueueCommit((s) => (s.readers.some((x) => x.id === id) ? { leaseRelease: [id] } : null), () => true);
      self.metrics.leaseCommits++;
      return { released: true };
    });
  }

  /** Lowest generation still protected by a lease (persisted, with skew margin) or an in-flight owner read. */
  private protectedViewGens(now: number): number[] {
    const g = this.state.readers.filter((l) => l.expiresAt + this.cfg.clockSkewMs > now).map((l) => l.gen);
    for (const v of this.views.keys()) g.push(v);
    return g;
  }

  get(key: Uint8Array, minSeq?: number): Effect.Effect<{ value: Uint8Array | null; versionSeq: number | null; seq: number; shard: number }, SlateError> {
    return Effect.suspend(() => {
      if (this.dead) return Effect.fail(this.dead);
      if (minSeq !== undefined && this.state.lastSeq < minSeq) return this.waitSeq(minSeq).pipe(Effect.andThen(this.get(key, minSeq)));
      const v = this.currentView();
      const done = (r: Version | undefined) => ({ value: r && r.value !== null ? r.value : null, versionSeq: r?.seq ?? null, seq: v.atSeq, shard: this.shard });
      // Memory and cached ranges answer synchronously and need no view pin: nothing can be collected under them.
      const hit = viewGetSync(this.reader, v, key);
      if (hit !== MISS) return Effect.succeed(done(hit));
      const read = viewGet(this.reader, v, key);
      return this.withView(() => read).pipe(Effect.map(done));
    });
  }

  scan(o: ScanOptions, minSeq?: number) {
    const self = this;
    return Effect.gen(function* () {
      yield* self.alive();
      yield* self.waitSeq(minSeq);
      return yield* self.withView((v) => viewScan(self.reader, v, o).pipe(Effect.map((r) => ({ ...r, seq: v.atSeq, shard: self.shard }))));
    });
  }

  // ======================= flush =======================

  /** Flush the oldest committed hot tail into one L0 SST. Runs in the engine's scope; callers wait for it. */
  flush(): Effect.Effect<boolean, SlateError> {
    return Effect.suspend(() => {
      if (this.flushing) return Deferred.await(this.flushing);
      if (this.dead) return Effect.fail(this.dead);
      const d = Deferred.makeUnsafe<boolean, SlateError>();
      this.flushing = d;
      this.run(
        Effect.exit(this.doFlush()).pipe(
          Effect.map((r) => {
            this.flushing = null;
            this.notifyProgress();
            const out: Exit.Exit<boolean, SlateError> = r._tag === "Success" ? Exit.succeed(r.value) : Exit.fail(isSlateError(Cause.squash(r.cause)) ? (Cause.squash(r.cause) as SlateError) : this.kill(Cause.squash(r.cause)));
            Deferred.doneUnsafe(d, out);
          }),
        ),
      );
      return Deferred.await(d);
    });
  }

  private doFlush(): Effect.Effect<boolean, unknown> {
    const self = this;
    return Effect.gen(function* () {
      let target = self.frozen[self.frozen.length - 1];
      if (!target) {
        if (self.active.versions === 0) return false;
        target = self.active;
        self.frozen.unshift(target);
        self.active = new Memtable();
      }
      const t = target;
      const upTo = t.maxSeq;
      const from = self.state.flushedSeq;
      const walKeys = self.state.wals.filter((w) => w.last <= upTo).map((w) => w.key);
      if (walKeys.length === 0 || self.state.wals[walKeys.length - 1]!.last !== upTo) return yield* Effect.fail(err.corrupt("flush boundary does not align with WALs"));
      const epoch = self.state.epoch;
      const b = new SstBuilder(self.cfg.blockBytes, self.cfg.bloomBitsPerKey);
      for (const v of t.range(undefined, undefined, upTo, from)) b.add(v);
      let sst: SstRef | null = null;
      let receipts: RcptRef | null = null;
      return yield* Effect.gen(function* () {
        if (b.entries > 0) {
          const f = b.finish();
          const key = keys.flushSst(self.shard, epoch, upTo, randomId(6));
          yield* self.upload(key, f.bytes);
          sst = { id: key.slice(key.lastIndexOf("/") + 1), key, bytes: f.bytes.length, tailOffset: f.tailOffset, footerCrc: f.footerCrc, count: f.meta.count, minKey: f.meta.minKey, maxKey: f.meta.maxKey, minSeq: f.meta.minSeq, maxSeq: f.meta.maxSeq };
        }
        // Move receipts of the flushed range into an immutable segment so the WALs can be retired.
        const now = self.now();
        const rs = [...self.receipts.values()].filter((r) => r.seq > from && r.seq <= upTo && r.ts + self.cfg.dedupeWindowMs > now);
        if (rs.length) {
          const rb = encodeReceipts(rs);
          const key = keys.rcpt(self.shard, epoch, upTo, randomId(6));
          yield* self.upload(key, rb);
          receipts = { key, sha256: yield* sha256Hex(rb), bytes: rb.length, count: rs.length, maxTs: Math.max(...rs.map((r) => r.ts)) };
        }
        const s0 = sst;
        const r0 = receipts;
        const r = yield* self.enqueueCommit(
          () => ({ flush: { upTo, sst: s0, walKeys, receipts: r0 } }),
          () => {
            self.frozen = self.frozen.filter((m) => m !== t);
            self.metrics.flushes++;
            return true;
          },
        );
        return r === true;
      }).pipe(
        Effect.ensuring(
          Effect.sync(() => {
            if (sst) self.inflightUploads.delete((sst as SstRef).key);
            if (receipts) self.inflightUploads.delete((receipts as RcptRef).key);
          }),
        ),
      );
    });
  }

  // ======================= checkpoints =======================

  private writeCheckpoint(s: ShardState) {
    const self = this;
    return Effect.gen(function* () {
      const b = encodeCheckpoint(s);
      yield* self.retry(self.store.putIfAbsent(keys.ckpt(self.shard, s.gen), b));
      // Advisory accelerators only; recovery validates whatever they point at.
      yield* self.retry(self.store.put(keys.head(self.shard), new TextEncoder().encode(JSON.stringify({ checkpointGen: s.gen }))));
      self.metrics.checkpoints++;
      self.deps.onCheckpoint?.(s.gen);
    });
  }

  checkpointNow(): Effect.Effect<number, SlateError> {
    const self = this;
    return Effect.gen(function* () {
      yield* self.alive();
      yield* self.barrier();
      self.lastCheckpointGen = self.state.gen;
      yield* self.writeCheckpoint(self.state).pipe(Effect.mapError(deathOf));
      return self.state.gen;
    });
  }

  // ======================= layout format =======================

  /**
   * Switch this shard to format 2 (sorted runs): one fenced v2 commit. Explicit
   * and irreversible: from then on v1 binaries can neither load the chain nor
   * obtain a lease grant. Idempotent.
   */
  activateRunFormat(): Effect.Effect<{ gen: number; activated: boolean }, SlateError> {
    const self = this;
    return Effect.gen(function* () {
      yield* self.alive();
      yield* self.barrier();
      const r = yield* self.enqueueCommit((s) => (s.v === 2 ? null : { activate: 2 as const }), (s) => s.gen);
      // New shared grants reflect the new format (a cached pre-activation grant stays valid for its holders).
      if (r !== null) self.sharedLease = null;
      return { gen: r ?? self.state.gen, activated: r !== null };
    });
  }

  /**
   * Trivial move (format 2): re-link tables, unchanged, to a deeper level. From
   * L0 only the oldest tables may move. The run change is validated (recency,
   * non-overlap) before it is published; object identity is preserved, so no
   * object is retired.
   */
  moveTables(o: { ids: string[]; toLevel: number }): Effect.Effect<{ gen: number }, SlateError> {
    const self = this;
    return Effect.gen(function* () {
      yield* self.alive();
      if (self.activeJob()) return yield* Effect.fail(err.invalid("a compaction job is active"));
      const r = yield* self.enqueueCommit(
        (s) => {
          if (s.v !== 2) return err.incompatible("trivial moves need format 2 (activate sorted runs first)");
          const fromL0 = s.l0.filter((t) => o.ids.includes(t.id));
          const change: RunChange = { removeL0: fromL0.map((t) => t.id), runs: [] };
          const target = s.runs.find((x) => x.level === o.toLevel);
          const add: SstRef[] = [...fromL0];
          for (const run of s.runs) {
            const ts = run.tables.filter((t) => o.ids.includes(t.id));
            if (!ts.length) continue;
            if (run.level >= o.toLevel) return err.invalid(`tables of level ${run.level} cannot move to level ${o.toLevel}`);
            change.runs.push({ id: run.id, level: run.level, remove: ts.map((t) => t.id), add: [] });
            add.push(...ts);
          }
          if (add.length !== o.ids.length) return err.invalid("unknown table id");
          change.runs.push({ id: target?.id ?? `r${s.gen + 1}`, level: o.toLevel, remove: [], add });
          try {
            const out = applyRunChange(s.l0, s.runs, change);
            if (out.retired.length) return err.invalid("a move must not retire objects");
          } catch (e) {
            if (e instanceof RunChangeError) return err.invalid(`invalid move: ${e.message}`);
            throw e;
          }
          return { runChange: change };
        },
        (s) => s.gen,
      );
      return { gen: r ?? self.state.gen };
    });
  }

  /** The level-1 run (where L0 compacts to). */
  private level1(s = this.state): SortedRun | undefined {
    return s.runs.find((r) => r.level === 1);
  }

  /** True when no run below level 1 holds keys in [lo, hi] (tombstones and evictions are then final). */
  private bottommostFor(lo: string, hi: string, s = this.state) {
    return !s.runs.some((r) => r.level > 1 && r.tables.some((t) => t.maxKey >= lo && t.minKey <= hi));
  }

  // ======================= compaction (owner side) =======================

  activeJob(): CompactionJob | undefined {
    for (const j of this.jobs.values()) if (j.status === "active") return j;
    return undefined;
  }

  /** Lowest seq whose later changes some registered consumer still needs (Infinity = none). */
  private changePin(s = this.state): number {
    let m = Infinity;
    for (const c of Object.values(s.cursors)) if (c.pinsChanges && !c.prefix) m = Math.min(m, c.seq);
    return m;
  }

  /** Pins of prefix-scoped consumers, merged per prefix (lowest seq wins). */
  private prefixPins(s = this.state): { prefix: string; seq: number }[] {
    const m = new Map<string, number>();
    for (const c of Object.values(s.cursors)) if (c.pinsChanges && c.prefix) m.set(c.prefix, Math.min(m.get(c.prefix) ?? Infinity, c.seq));
    return [...m].map(([prefix, seq]) => ({ prefix, seq }));
  }

  /** Effective opt-in evictions: each policy's cursor, never past any consumer's unread changes. */
  private evictions(s = this.state): { prefix: string; cutoff: number }[] {
    const pin = this.changePin(s);
    const scoped = this.prefixPins(s);
    const out: { prefix: string; cutoff: number }[] = [];
    for (const p of s.policies) {
      const c = s.cursors[p.cursor];
      if (!c) continue;
      // Only consumers whose prefix overlaps the policy's keys hold its eviction back.
      const overlap = scoped.filter((x) => x.prefix.startsWith(p.prefix) || p.prefix.startsWith(x.prefix)).reduce((a, x) => Math.min(a, x.seq), Infinity);
      const cutoff = Math.min(c.seq, pin, overlap);
      if (cutoff > 0) out.push({ prefix: p.prefix, cutoff });
    }
    return out;
  }

  /** L1 tables holding versions an active policy could now evict (contiguous run, bounded input). */
  private retentionCandidates(): SstRef[] {
    const ev = this.evictions();
    if (!ev.length) return [];
    // Keys under the prefix sort in [prefix, prefix+ff...]; compare on the hex encoding.
    const overlaps = (t: SstRef, e: { prefix: string }) => t.maxKey >= e.prefix && t.minKey.slice(0, e.prefix.length) <= e.prefix;
    const want = (t: SstRef) => ev.some((e) => overlaps(t, e) && t.minSeq <= e.cutoff && (t.evictedThrough ?? 0) < e.cutoff);
    // Evictions are final only where nothing older lies below: L1 tables with deeper overlap are skipped.
    const l1 = (this.level1()?.tables ?? []).map((t) => (this.bottommostFor(t.minKey, t.maxKey) ? t : null));
    const first = l1.findIndex((t) => t !== null && want(t));
    if (first < 0) return [];
    const run: SstRef[] = [];
    let bytes = 0;
    for (let i = first; i < l1.length && l1[i] && want(l1[i]!); i++) {
      if (run.length && bytes + l1[i]!.bytes > this.cfg.maxCompactionInputBytes) break;
      run.push(l1[i]!);
      bytes += l1[i]!.bytes;
    }
    return run;
  }

  /** Plan an L0->L1 merge of the oldest L0 tables (bounded input), or a retention rewrite of L1, if due. */
  planCompaction(force = false): CompactionJob | null {
    if (this.dead || this.activeJob()) return null;
    const s = this.state;
    let l0: SstRef[] = [];
    let l1: SstRef[];
    if (s.l0.length === 0 || (!force && s.l0.length < this.cfg.l0CompactTrigger)) {
      // No L0 work: opt-in retention may still need to rewrite L1 tables.
      l1 = this.retentionCandidates();
      if (!l1.length) return null;
    } else {
      let bytes = 0;
      for (let i = s.l0.length - 1; i >= 0; i--) {
        const t = s.l0[i]!;
        if (l0.length && bytes + t.bytes > this.cfg.maxCompactionInputBytes) break;
        l0.unshift(t); // keep newest-first order
        bytes += t.bytes;
      }
      const minKey = l0.reduce((m, t) => (t.minKey < m ? t.minKey : m), l0[0]!.minKey);
      const maxKey = l0.reduce((m, t) => (t.maxKey > m ? t.maxKey : m), l0[0]!.maxKey);
      l1 = (this.level1(s)?.tables ?? []).filter((t) => t.maxKey >= minKey && t.minKey <= maxKey);
    }
    const inputs = [...l0, ...l1];
    const spanLo = inputs.reduce((m, t) => (t.minKey < m ? t.minKey : m), inputs[0]!.minKey);
    const spanHi = inputs.reduce((m, t) => (t.maxKey > m ? t.maxKey : m), inputs[0]!.maxKey);
    const bottommost = this.bottommostFor(spanLo, spanHi, s);
    const maxInputSeq = Math.max(...l0.map((t) => t.maxSeq), ...l1.map((t) => t.maxSeq));
    const pin = this.changePin();
    const now = this.now();
    const snaps = this.state.snapshots.filter((x) => x.expiresAt > now).map((x) => x.seq);
    const jobId = `${s.epoch}x${randomId(5)}`;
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
      ...(pin < Infinity ? { keepAbove: pin } : {}),
      ...(this.prefixPins().length ? { keepAboveFor: this.prefixPins() } : {}),
      maxSnapshotSeq: snaps.length ? Math.max(...snaps) : -1,
      // Evictions and tombstone removal are final only at the bottom.
      evict: bottommost ? this.evictions() : [],
      bottommost,
      runId: this.level1(s)?.id ?? `r${s.gen + 1}`,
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
    const { shard, jobId, token, l0, l1, retention, maxInputSeq, blockBytes, tableBytes, bloomBitsPerKey, readaheadBytes, keepAbove, keepAboveFor, maxSnapshotSeq, evict, bottommost } = j;
    // v1 messages (bottommost jobs) stay byte-identical: v1 workers handle them correctly.
    return { shard, jobId, token, l0, l1, retention, maxInputSeq, blockBytes, tableBytes, bloomBitsPerKey, readaheadBytes, keepAbove, keepAboveFor, maxSnapshotSeq, evict, ...(bottommost === false ? { bottommost } : {}) };
  }

  /** A worker announces an attempt before uploading; its outputs are then protected from orphan GC. */
  registerAttempt(jobId: string, token: string, attempt: string, caps: WorkerCaps = {}): { ok: true } | { ok: false; reason: string } {
    if (this.dead) return { ok: false, reason: `owner stopped: ${this.dead._tag}` };
    const j = this.jobs.get(jobId);
    if (!j || j.token !== token) return { ok: false, reason: "unknown job or token (owner epoch changed?)" };
    // A v1 worker would treat the output as bottommost (dropping tombstones that hide deeper versions).
    if (j.bottommost === false && caps.runs !== 2) return { ok: false, reason: "IncompatibleFormat: job needs a worker that supports sorted runs" };
    if (j.status !== "active") return { ok: false, reason: `job ${j.status}` };
    if (j.leaseUntil <= this.now()) return { ok: false, reason: "job lease expired" };
    j.attempts.add(attempt);
    return { ok: true };
  }

  installCompaction(jobId: string, token: string, attempt: string, outputs: SstRef[]): Effect.Effect<InstallResult, SlateError> {
    const self = this;
    return Effect.gen(function* () {
      yield* self.alive();
      const reject = (reason: string): InstallResult => {
        self.metrics.compactionsRejected++;
        return { status: "stale", reason };
      };
      const j = self.jobs.get(jobId);
      if (!j || j.token !== token) return reject("unknown job or token");
      if (j.status === "installed") return j.installedAttempt === attempt ? { status: "already-installed", gen: self.state.gen } : reject("job installed by another attempt");
      if (j.status === "aborted") return reject("job aborted");
      if (!j.attempts.has(attempt)) return reject("attempt not registered");
      // Validate candidate outputs by reading their tails from R2 (existence alone proves nothing).
      const prefix = keys.compactAttemptPrefix(self.shard, jobId, attempt);
      const inCount = [...j.l0, ...j.l1].reduce((n, t) => n + t.count, 0);
      const inMin = [...j.l0, ...j.l1].reduce((m, t) => (t.minKey < m ? t.minKey : m), "￿");
      const inMax = [...j.l0, ...j.l1].reduce((m, t) => (t.maxKey > m ? t.maxKey : m), "");
      let outCount = 0;
      for (let i = 0; i < outputs.length; i++) {
        const o = outputs[i]!;
        if (!o.key.startsWith(prefix)) return reject("output outside attempt namespace");
        if (i > 0 && outputs[i - 1]!.maxKey >= o.minKey) return reject("outputs overlap");
        if (o.minKey < inMin || o.maxKey > inMax || o.maxSeq > j.maxInputSeq) return reject("output outside input coverage");
        const checked = yield* Effect.exit(
          Effect.gen(function* () {
            const head = yield* self.retry(self.store.head(o.key));
            if (!head || head.size !== o.bytes) return null;
            return yield* self.reader.tail(o);
          }),
        );
        if (checked._tag === "Failure") {
          const x = Cause.squash(checked.cause);
          if (isFatal(x)) return yield* Effect.fail(self.kill(x));
          return reject(`output ${o.key} unreadable: ${String((x as { message?: string })?.message ?? x)}`);
        }
        const t = checked.value;
        if (!t) return reject(`output ${o.key} missing or wrong size`);
        if (t.meta.count !== o.count || t.meta.minKey !== o.minKey || t.meta.maxKey !== o.maxKey || t.meta.minSeq !== o.minSeq || t.meta.maxSeq !== o.maxSeq) return reject("output metadata mismatch");
        outCount += o.count;
      }
      if (outCount > inCount) return reject("outputs contain more records than inputs");
      let reason = "";
      const r = yield* self.enqueueCommit(
        (s) => {
          // Exact live input set, validated against the state at publication time.
          const l0Ids = new Set(s.l0.map((t) => t.id));
          const run1 = s.runs.find((x) => x.level === 1);
          const l1Ids = new Set((run1?.tables ?? []).map((t) => t.id));
          if (j.status !== "active") return ((reason = `job ${j.status}`), null);
          if (!j.l0.every((t) => l0Ids.has(t.id)) || !j.l1.every((t) => l1Ids.has(t.id))) return ((reason = "inputs no longer live"), null);
          const tail = s.l0.slice(s.l0.length - j.l0.length).map((t) => t.id);
          if (tail.join() !== j.l0.map((t) => t.id).join()) return ((reason = "L0 inputs are not the oldest tables"), null);
          const overl = (run1?.tables ?? []).filter((t) => t.maxKey >= inMin && t.minKey <= inMax && !j.l1.some((x) => x.id === t.id));
          if (overl.length) return ((reason = "unexpected overlapping L1 table"), null);
          // The job decided tombstones/evictions on its bottommost assumption: it must still hold.
          if (j.bottommost !== false && !self.bottommostFor(inMin, inMax, s)) return ((reason = "a deeper run now overlaps a bottommost job"), null);
          const now = self.now();
          const missing = s.snapshots.filter((x) => x.expiresAt > now && x.seq < j.maxInputSeq && !j.retention.includes(x.seq));
          if (missing.length) return ((reason = `retention assumption violated for snapshots ${missing.map((x) => x.id)}`), null);
          // A snapshot created after planning could see versions the job evicted.
          if (j.evict?.length && s.snapshots.some((x) => x.expiresAt > now && x.seq > (j.maxSnapshotSeq ?? -1))) return ((reason = "snapshot created during an evicting job"), null);
          // A consumer (re-)registered behind the job's change pin could miss collapsed versions.
          if (self.changePin(s) < (j.keepAbove ?? Infinity)) return ((reason = "consumer cursor moved behind the job's change pin"), null);
          for (const p of self.prefixPins(s)) if (p.seq < (j.keepAboveFor?.find((x) => x.prefix === p.prefix)?.seq ?? Infinity)) return ((reason = `consumer cursor (prefix ${p.prefix}) is behind the job's change pin`), null);
          if (j.leaseUntil <= now) return ((reason = "job lease expired"), null);
          if (s.v === 1) return { compact: { jobId, removeL0: j.l0.map((t) => t.id), removeL1: j.l1.map((t) => t.id), add: outputs } };
          const change: RunChange = { jobId, removeL0: j.l0.map((t) => t.id), runs: [{ id: run1?.id ?? j.runId, level: 1, remove: j.l1.map((t) => t.id), add: outputs }] };
          try {
            applyRunChange(s.l0, s.runs, change);
          } catch (e) {
            if (e instanceof RunChangeError) return ((reason = `invalid run change: ${e.message}`), null);
            throw e;
          }
          return { runChange: change };
        },
        (s) => {
          j.status = "installed";
          j.installedAttempt = attempt;
          self.metrics.compactionsInstalled++;
          return s.gen;
        },
      );
      if (r === null) {
        if (j.status === "active") j.status = "aborted";
        return reject(reason);
      }
      return { status: "installed", gen: r } as InstallResult;
    });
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
  expireReceipts(): Effect.Effect<number, SlateError> {
    const self = this;
    return Effect.gen(function* () {
      const now = self.now();
      for (const [id, r] of self.receipts) if (r.ts + self.cfg.dedupeWindowMs <= now) self.receipts.delete(id);
      const expired = self.state.receipts.filter((r) => r.maxTs + self.cfg.dedupeWindowMs <= now).map((r) => r.key);
      if (expired.length)
        yield* self.enqueueCommit(
          (s) => {
            const live = new Set(s.receipts.map((r) => r.key));
            const ks = expired.filter((k) => live.has(k));
            return ks.length ? { receiptExpire: ks } : null;
          },
          () => true,
        );
      return expired.length;
    });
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
   * Bounded GC. (1) Delete retired objects after the grace period unless an active
   * job pins them, then record the deletion in the chain. (2) Delete unreferenced
   * objects (crashed uploads, abandoned attempts) older than the orphan grace.
   * Commit/checkpoint history is reclaimed separately (reclaimHistory).
   */
  gc(opts: { orphans?: boolean; maxListPages?: number } = {}): Effect.Effect<{ retiredDeleted: number; orphansDeleted: number }, SlateError> {
    const self = this;
    return Effect.gen(function* () {
      const maxListPages = opts.maxListPages ?? 4;
      yield* self.alive();
      yield* self.barrier();
      const now = self.now();
      const prot = self.protectedKeys();
      const isProtected = (key: string) => prot.keys.has(key) || prot.prefixes.some((p) => key.startsWith(p));
      const viewGens = self.protectedViewGens(now);
      // An object retired at gen r was live in every view older than r.
      const leased = (r: { gen: number }) => viewGens.some((g) => g < r.gen);
      const due = self.state.retired.filter((r) => r.at + self.cfg.gcGraceMs <= now && !isProtected(r.key));
      self.metrics.gcLeaseBlocked += due.filter(leased).length;
      const retired = due.filter((r) => !leased(r)).slice(0, self.cfg.maxGcDeletes);
      if (retired.length) {
        const ks = retired.map((r) => r.key);
        yield* self.retry(self.store.delete(ks)).pipe(Effect.mapError(deathOf));
        self.deps.onObjectsDeleted?.(ks);
        yield* self.enqueueCommit((s) => {
          const still = new Set(s.retired.map((r) => r.key));
          const del = ks.filter((k) => still.has(k));
          return del.length ? { gc: { deleted: del } } : null;
        }, () => true);
        self.metrics.gcDeleted += ks.length;
      }
      let budget = self.cfg.maxGcDeletes - retired.length;
      let orphans = 0;
      if (opts.orphans === false) return { retiredDeleted: retired.length, orphansDeleted: 0 };
      self.lastOrphanScan = now;
      for (const prefix of keys.dataPrefixes(self.shard)) {
        let cursor: string | undefined;
        let pages = 0;
        do {
          if (budget <= 0) break;
          const page = yield* self.retry(self.store.list(prefix, { cursor })).pipe(Effect.mapError(deathOf));
          pages++;
          // Live/retired sets are read *after* the listing so a just-published object is never an orphan.
          const live = liveKeys(self.state);
          for (const r of self.state.retired) live.add(r.key);
          const dead = page.objects.filter((o) => !live.has(o.key) && !isProtected(o.key) && o.uploaded + self.cfg.orphanGraceMs <= now).map((o) => o.key).slice(0, budget);
          if (dead.length) {
            yield* self.retry(self.store.delete(dead)).pipe(Effect.mapError(deathOf));
            budget -= dead.length;
            orphans += dead.length;
          }
          cursor = page.cursor;
        } while (cursor && pages < maxListPages);
      }
      self.metrics.orphansDeleted += orphans;
      return { retiredDeleted: retired.length, orphansDeleted: orphans };
    });
  }

  /** One bounded maintenance pass (alarm). Idempotent; safe to repeat. */
  maintain(opts: { redispatchAfterMs?: number } = {}): Effect.Effect<{ did: string[]; nextAt: number | null }, SlateError> {
    const self = this;
    return Effect.gen(function* () {
      yield* self.alive();
      const did: string[] = [];
      const redispatch = opts.redispatchAfterMs ?? 30_000;
      const idle = self.memBytes() > 0 && self.now() - self.lastWalAt >= self.cfg.idleFlushMs;
      if (self.memBytes() >= self.cfg.flushBytes || idle || (self.memBytes() > 0 && self.state.wals.length >= 64)) {
        yield* self.flush();
        did.push("flush");
      }
      if (yield* self.expireReceipts()) did.push("receipts");
      if (self.planCompaction()) did.push("plan");
      for (const j of self.reconcileJobs(redispatch)) {
        if (!self.deps.dispatch) break;
        yield* self.deps.dispatch(ShardEngine.message(j)).pipe(Effect.mapError(deathOf));
        j.dispatchedAt = self.now();
        did.push(`dispatch:${j.jobId}`);
      }
      const now = self.now();
      if (self.lastOrphanScan === 0) self.lastOrphanScan = now; // first scan one interval after open
      const scanOrphans = now - self.lastOrphanScan >= self.cfg.orphanScanIntervalMs;
      const g = yield* self.gc({ orphans: scanOrphans });
      if (g.retiredDeleted || g.orphansDeleted) did.push(`gc:${g.retiredDeleted}+${g.orphansDeleted}`);
      if (self.state.gen - self.lastCheckpointGen >= self.cfg.checkpointEvery) {
        yield* self.checkpointNow();
        did.push("checkpoint");
      }
      if (self.state.gen - self.lastHistoryGcGen >= self.cfg.historyGcEveryGens) {
        const h = yield* self.reclaimHistory();
        if (h.deleted) did.push(`history:${h.floor}:${h.deleted}`);
      }
      return { did, nextAt: self.nextMaintenanceAt(redispatch) };
    });
  }

  /** Earliest time maintenance has something to do (drives sparse alarms; null = nothing pending). */
  nextMaintenanceAt(redispatchAfterMs = 30_000): number | null {
    const now = this.now();
    const c: number[] = [];
    if (this.memBytes() >= this.cfg.flushBytes) c.push(now + 50);
    else if (this.memBytes() > 0) c.push(Math.max(now, this.lastWalAt + this.cfg.idleFlushMs));
    if (this.state.l0.length >= this.cfg.l0CompactTrigger && !this.activeJob()) c.push(now + 50);
    for (const j of this.jobs.values()) if (j.status === "active") c.push(Math.min(j.leaseUntil, j.dispatchedAt ? j.dispatchedAt + redispatchAfterMs : now + 50));
    for (const r of this.state.retired) {
      let at = r.at + this.cfg.gcGraceMs;
      for (const l of this.state.readers) if (l.gen < r.gen) at = Math.max(at, l.expiresAt + this.cfg.clockSkewMs + 1);
      c.push(at);
    }
    if (this.state.gen - this.lastHistoryGcGen >= this.cfg.historyGcEveryGens) c.push(now + 1000);
    for (const r of this.state.receipts) c.push(r.maxTs + this.cfg.dedupeWindowMs);
    if (this.state.gen - this.lastCheckpointGen >= this.cfg.checkpointEvery) c.push(now + 50);
    if (c.length) c.push(this.lastOrphanScan + this.cfg.orphanScanIntervalMs); // piggyback sparse orphan scans
    return c.length ? Math.max(now, Math.min(...c)) : null;
  }

  // ======================= consumer cursors / retention =======================

  /**
   * Register a consumer cursor. `pinsChanges` (default true) makes compaction keep
   * every version above the cursor so the consumer reads each change, deletes
   * included. With `prefix`, the pin covers only keys under that prefix, so a slow
   * consumer never holds back compaction or retention of unrelated keys. Idempotent.
   */
  registerCursor(name: string, o: { from?: "now" | number; pinsChanges?: boolean; prefix?: Uint8Array } = {}) {
    const self = this;
    return Effect.gen(function* () {
      yield* self.alive();
      if (!/^[\w.:-]{1,64}$/.test(name)) return yield* Effect.fail(err.invalid("cursor name must be 1-64 of [A-Za-z0-9_.:-]"));
      yield* self.enqueueCommit(
        (s) => {
          if (s.cursors[name]) return null;
          const seq = o.from === undefined || o.from === "now" ? s.lastSeq : o.from;
          if (!(seq >= 0 && seq <= s.lastSeq)) return err.invalid(`cursor start ${seq} outside [0, ${s.lastSeq}]`);
          return { cursorRegister: { name, seq, pinsChanges: o.pinsChanges ?? true, ...(o.prefix?.length ? { prefix: toHex(o.prefix) } : {}) } };
        },
        () => true,
      );
      return self.state.cursors[name]!;
    });
  }

  dropCursor(name: string) {
    const self = this;
    return Effect.gen(function* () {
      yield* self.alive();
      if (self.state.policies.some((p) => p.cursor === name)) return yield* Effect.fail(err.invalid(`cursor ${name} is used by a retention policy`));
      yield* self.enqueueCommit((s) => (s.cursors[name] ? { cursorDrop: [name] } : null), () => true);
      return { dropped: true };
    });
  }

  /** Next contiguous flushed range for a consumer, with the tables that may contain it. */
  consumerPlan(name: string, maxSeqs = Number.MAX_SAFE_INTEGER): Effect.Effect<ConsumerPlan | null, SlateError> {
    return Effect.suspend(() => {
      if (this.dead) return Effect.fail(this.dead);
      const c = this.state.cursors[name];
      if (!c) return Effect.fail(err.invalid(`unknown cursor ${name}`));
      const from = c.seq + 1;
      const upTo = Math.min(this.state.flushedSeq, from - 1 + maxSeqs);
      if (upTo < from) return Effect.succeed(null);
      const tables = [...this.state.l0, ...this.state.runs.flatMap((r) => r.tables)].filter((t) => t.maxSeq >= from && t.minSeq <= upTo);
      return Effect.succeed({ shard: this.shard, name, from, upTo, tables, epoch: this.state.epoch });
    });
  }

  /** Durably advance a cursor over (from-1, upTo]. Idempotent for an already-covered range. */
  advanceCursor(name: string, from: number, upTo: number, ref: string) {
    const self = this;
    return Effect.gen(function* () {
      yield* self.alive();
      const r = yield* self.enqueueCommit(
        (s) => {
          const c = s.cursors[name];
          if (!c) return err.invalid(`unknown cursor ${name}`);
          if (upTo <= c.seq) return null; // already recorded
          if (from !== c.seq + 1) return err.invalid(`cursor ${name}: range from ${from} does not continue ${c.seq}`);
          if (upTo > s.flushedSeq) return err.invalid(`cursor ${name}: ${upTo} is beyond flushed seq ${s.flushedSeq}`);
          return { cursorAdvance: { name, from, upTo, ref } };
        },
        (s) => s.cursors[name]!.seq,
      );
      return { seq: r ?? self.state.cursors[name]?.seq ?? 0 };
    });
  }

  /**
   * Install an opt-in retention policy: versions under `prefix` at or below the
   * named cursor become evictable by compaction (unless a live snapshot may see
   * them, or another consumer has not read them). Without a policy, live keys are
   * kept indefinitely whatever any consumer does.
   */
  setRetentionPolicy(p: { id: string; prefix: Uint8Array; cursor: string }) {
    const self = this;
    return Effect.gen(function* () {
      yield* self.alive();
      if (!p.prefix.length) return yield* Effect.fail(err.invalid("retention prefix must be non-empty"));
      const rec: RetentionPolicyRec = { id: p.id, prefix: toHex(p.prefix), cursor: p.cursor };
      yield* self.enqueueCommit((s) => (s.cursors[p.cursor] ? { policySet: [rec] } : err.invalid(`unknown cursor ${p.cursor}`)), () => true);
      return rec;
    });
  }

  dropRetentionPolicy(id: string) {
    const self = this;
    return Effect.gen(function* () {
      yield* self.alive();
      yield* self.enqueueCommit((s) => (s.policies.some((x) => x.id === id) ? { policyDrop: [id] } : null), () => true);
      return { dropped: true };
    });
  }

  /**
   * Changes with seq in [from, to] from the owner's current view, including the
   * unflushed tail, in key order. Bounded pages: resume with `after` = last key.
   */
  changes(o: { from: number; to: number; limit?: number; after?: Uint8Array; prefix?: Uint8Array }) {
    const self = this;
    return Effect.gen(function* () {
      yield* self.alive();
      const limit = Math.min(o.limit ?? 1000, 10_000);
      return yield* self.withView((v) => {
        const to = Math.min(o.to, v.atSeq);
        return collect(changeStream(self.reader, v, o.from, to, o.after, o.prefix), limit).pipe(Effect.map((r) => ({ ...r, seq: to, shard: self.shard })));
      });
    });
  }

  /**
   * Every version with seq in [from, to] (optionally under `prefix`), in commit
   * order (seq ascending; key order within one seq). Includes unflushed versions.
   * The whole range is materialized: callers bound it (`maxVersions`).
   */
  changesInOrder(o: { from: number; to: number; prefix?: Uint8Array; maxVersions?: number }) {
    const self = this;
    return Effect.gen(function* () {
      yield* self.alive();
      const max = o.maxVersions ?? 100_000;
      return yield* self.withView((v) =>
        Effect.gen(function* () {
          const to = Math.min(o.to, v.atSeq);
          const r = yield* collect(changeStream(self.reader, v, o.from, to, undefined, o.prefix), max);
          if (r.more) return yield* Effect.fail(err.invalid(`more than ${max} versions in [${o.from}, ${to}]: request a smaller range`));
          const items = r.items.slice().sort((a, b) => a.seq - b.seq);
          return { items, seq: to, shard: self.shard };
        }),
      );
    });
  }

  // ======================= metadata history reclamation =======================

  /**
   * Reclaim commit/checkpoint history below a durable checkpoint C that is older
   * than historyRetainMs: (1) create floor marker C (create-if-absent, so the
   * floor only rises), (2) delete commit slots, checkpoints and floor markers
   * below C. Recovery starts from a checkpoint >= floor; stale publishers re-check
   * the floor before acknowledging (see confirm()). Snapshots, leases, cursors,
   * receipts and live files are all part of checkpoint C's state, so nothing a
   * reader, consumer or dedupe window needs is lost.
   */
  reclaimHistory(opts: { maxDeletes?: number } = {}): Effect.Effect<{ floor: number; deleted: number }, SlateError> {
    const self = this;
    return Effect.gen(function* () {
      yield* self.alive();
      yield* self.barrier();
      const now = self.now();
      self.lastHistoryGcGen = self.state.gen;
      const ckpts: number[] = [];
      let cursor: string | undefined;
      do {
        const page = yield* self.retry(self.store.list(keys.ckptPrefix(self.shard), { cursor }));
        for (const o of page.objects) ckpts.push(genFromKey(o.key));
        cursor = page.cursor;
      } while (cursor);
      ckpts.sort((a, b) => b - a);
      let target = 0;
      for (const g of ckpts) {
        if (g <= self.floor || g > self.state.gen) continue;
        const c = yield* self.retry(readCommit(self.store, self.shard, g));
        if (c && c.record.ts + self.cfg.historyRetainMs + self.cfg.clockSkewMs <= now) {
          target = g;
          break;
        }
      }
      if (!target) return { floor: self.floor, deleted: 0 };
      yield* self.retry(self.store.putIfAbsent(keys.floor(self.shard, target), new TextEncoder().encode(JSON.stringify({ floor: target, at: now, epoch: self.state.epoch }))));
      self.floor = target;
      let budget = opts.maxDeletes ?? 4096;
      let deleted = 0;
      for (const [prefix, keyOf] of [
        [keys.commitPrefix(self.shard), (g: number) => keys.commit(self.shard, g)],
        [keys.ckptPrefix(self.shard), (g: number) => keys.ckpt(self.shard, g)],
        [keys.floorPrefix(self.shard), (g: number) => keys.floor(self.shard, g)],
      ] as const) {
        const stop = keyOf(target);
        let cur: string | undefined;
        do {
          if (budget <= 0) break;
          const page = yield* self.retry(self.store.list(prefix, { cursor: cur, limit: 1000 }));
          const ks = page.objects.map((o) => o.key).filter((k) => k < stop).slice(0, budget);
          if (ks.length) {
            yield* self.retry(self.store.delete(ks));
            deleted += ks.length;
            budget -= ks.length;
          }
          cur = page.objects.length && page.objects[page.objects.length - 1]!.key < stop ? page.cursor : undefined;
        } while (cur);
      }
      self.metrics.historyReclaimed += deleted;
      return { floor: target, deleted };
    }).pipe(Effect.mapError((x) => (isSlateError(x) ? x : deathOf(x))));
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
      format: s.v,
      l0: s.l0.length,
      l1: this.level1(s)?.tables.length ?? 0,
      l0Keys: s.l0.map((t) => t.id),
      l1Keys: (this.level1(s)?.tables ?? []).map((t) => t.id),
      runs: s.runs.map((r) => ({ id: r.id, level: r.level, tables: r.tables.map((t) => t.id) })),
      receiptsSegments: s.receipts.length,
      receiptsInMemory: this.receipts.size,
      snapshots: s.snapshots,
      readers: s.readers,
      cursors: s.cursors,
      policies: s.policies,
      historyFloor: this.floor,
      ownerViews: [...this.views.entries()],
      retired: s.retired.length,
      memBytes: this.memBytes(),
      frozen: this.frozen.length,
      pendingBytes: this.pendingBytes,
      inflightGroups: this.inflight,
      jobs: [...this.jobs.values()].map((j) => ({ jobId: j.jobId, status: j.status, attempts: [...j.attempts], l0: j.l0.length, l1: j.l1.length })),
      dead: this.dead ? errorBody(this.dead) : null,
      lastCheckpointGen: this.lastCheckpointGen,
      metrics: { ...this.metrics, groupSizes: undefined, avgGroupSize: avg(this.metrics.groupSizes) },
    };
  }
}

const avg = (xs: number[]) => (xs.length ? xs.reduce((a, b) => a + b, 0) / xs.length : 0);

/** Merge all sources of a view and yield versions with seq in [from, to] (key order). */
export function changeStream(reader: TableReader, v: ReadView, from: number, to: number, after?: Uint8Array, prefix?: Uint8Array): Pull<Version, ReadError> {
  const start = after ? Uint8Array.from([...after, 0]) : prefix;
  const inRange = (t: SstRef) => t.maxSeq >= from && t.minSeq <= to;
  const merged = mergeSources<ReadError>([
    ...v.mem.map((m) => fromIterator(m.range(start, undefined, to, from - 1))),
    ...v.l0.filter(inRange).map((t) => reader.iterate(t, start, undefined)),
    ...v.runs.flat().filter(inRange).map((t) => reader.iterate(t, start, undefined)),
  ]);
  let ended = false;
  return Effect.gen(function* () {
    while (!ended) {
      const c = yield* merged;
      if (c === undefined) return undefined;
      const out: Version[] = [];
      for (const x of c) {
        if (prefix && !hasPrefix(x.key, prefix)) {
          if (compareBytes(x.key, prefix) > 0) {
            ended = true;
            break;
          }
          continue;
        }
        if (x.seq >= from && x.seq <= to) out.push(x);
      }
      if (out.length) return out;
    }
    return undefined;
  });
}

/** The refusal a v1 reader gets once a shard left format 1 (never a partial view). */
const legacyRefused = (shard: number) =>
  err.incompatible(`shard ${shard} uses the sorted-run layout; this reader only understands L0 + L1 views and must be upgraded (request view: 2)`, { shard, required: { view: 2 } });
