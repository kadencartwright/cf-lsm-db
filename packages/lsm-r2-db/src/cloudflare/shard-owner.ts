/**
 * ShardOwner Durable Object: owns exactly one shard's ShardEngine.
 *
 * Local SQLite holds only rebuildable state: the shard binding check, a sparse
 * checkpoint hint written once per checkpoint (not per mutation), and, when the
 * experimental range tier is enabled, a cache of immutable R2 ranges
 * (range-cache.ts). Every acknowledged mutation, receipt and snapshot lease
 * lives in R2.
 *
 * Each engine incarnation lives in its own Scope (its commit worker, group
 * sealing, flushes and checkpoints are fibers there); a restart or a dead engine
 * closes that scope and the next request opens a new incarnation from R2.
 * Every RPC method runs an Effect and returns its encoded Exit (see wire.ts);
 * callers use `shardClient` to get typed Effects back.
 */
import { DurableObject } from "cloudflare:workers";
import { Effect, Exit, Scope, Semaphore } from "effect";
import { runCompaction } from "../core/compactor.ts";
import { type CompactionMessage, ShardEngine, type ViewCaps, type WorkerCaps } from "../core/engine.ts";
import { err, type SlateError } from "../core/errors.ts";
import type { SstRef } from "../core/sst.ts";
import { countingStore, type CountingStore, type FaultRule, faultStore, type FaultStore, r2Store } from "../core/store.ts";
import { emptyTierStats } from "../core/ranges.ts";
import { isolateCache } from "../core/tables.ts";
import { defaultConfig, type EngineConfig, type Op } from "../core/types.ts";
import type { ScanOptions } from "../core/view.ts";
import { DoRangeTier, type RangeCacheConfig, rangeCacheConfigFromEnv } from "./range-cache.ts";
import { fromWire, runWire, type Wire } from "./wire.ts";

export interface Env {
  SLATE_BUCKET: R2Bucket;
  COMPACTION_QUEUE: Queue<CompactionMessage>;
  SHARD: DurableObjectNamespace<ShardOwner>;
  SHARD_COUNT: string;
  SLATE_CONFIG?: string;
  /** JSON [{name, sha256, role}] of accepted bearer tokens (see auth.ts). Unset = every API call is refused. */
  SLATE_API_TOKENS?: string;
  /** "1" only in local tests/fixtures: enables destructive fault-injection hooks. */
  TEST_HOOKS?: string;
  /** JSON RangeCacheConfig for the experimental persistent range tier (off unless `enabled`). */
  SLATE_RANGE_CACHE?: string;
}

export function configFromEnv(env: { SLATE_CONFIG?: string }, over: Partial<EngineConfig> = {}): EngineConfig {
  let fromEnv: Partial<EngineConfig> = {};
  if (env.SLATE_CONFIG) fromEnv = JSON.parse(env.SLATE_CONFIG);
  return { ...defaultConfig, ...fromEnv, ...over };
}

/** Serializable fault rule (test hooks only). */
export type WireFaultRule = Omit<FaultRule, "gate" | "onFire">;

interface Incarnation {
  engine: ShardEngine;
  scope: Scope.Closeable;
}

export class ShardOwner extends DurableObject<Env> {
  private current: Incarnation | null = null;
  private readonly opening = Semaphore.makeUnsafe(1);
  private shard: number | null = null;
  private readonly faults: FaultStore;
  private readonly store: CountingStore;
  private configOverride: Partial<EngineConfig> = {};
  /** The persistent range tier (null = off), created with the first incarnation. */
  private tier: DoRangeTier | null = null;
  private tierConfigOverride: Partial<RangeCacheConfig> | null = null;
  private tierReady = false;
  private clockOffset = 0;
  /** Instrumentation for cost reports. */
  private counters = { doRequests: 0, sqliteWrites: 0, alarmsSet: 0, alarmsRun: 0, incarnationsOpened: 0, dispatches: 0, tierAlarmFlushes: 0 };
  /** In-memory copy of the armed alarm time; storage is written only when work becomes due earlier. */
  private armedAt: number | null = null;

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    this.faults = faultStore(r2Store(env.SLATE_BUCKET));
    this.store = countingStore(this.faults);
    ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT NOT NULL)");
  }

  private meta(k: string): string | undefined {
    return this.ctx.storage.sql.exec<{ v: string }>("SELECT v FROM meta WHERE k = ?", k).toArray()[0]?.v;
  }
  private setMeta(k: string, v: string) {
    this.ctx.storage.sql.exec("INSERT INTO meta (k, v) VALUES (?, ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v", k, v);
    this.counters.sqliteWrites++;
  }

  private now = () => Date.now() + this.clockOffset;

  /** Stop the current incarnation (its fibers are interrupted; R2 is the only authority). */
  private retire(): Effect.Effect<void> {
    return Effect.suspend(() => {
      const c = this.current;
      this.current = null;
      return c ? Scope.close(c.scope, Exit.void) : Effect.void;
    });
  }

  /** The live engine for `shard`, opening (recovering) a new incarnation when needed. */
  private eng(shard: number): Effect.Effect<ShardEngine, SlateError> {
    const self = this;
    return Effect.gen(function* () {
      self.counters.doRequests++;
      if (self.shard === null) {
        const bound = self.meta("shard");
        if (bound === undefined) self.setMeta("shard", String(shard));
        else if (Number(bound) !== shard) return yield* Effect.fail(err.invalid(`object is bound to shard ${bound}, not ${shard}`));
        self.shard = shard;
      } else if (self.shard !== shard) return yield* Effect.fail(err.invalid(`object is bound to shard ${self.shard}`));
      if (self.current && !self.current.engine.dead) return self.current.engine;
      return yield* self.opening.withPermits(1)(
        Effect.gen(function* () {
          if (self.current && !self.current.engine.dead) return self.current.engine;
          yield* self.retire(); // dead or never opened: the next incarnation recovers from R2
          const hint = Number(self.meta("checkpointGen") ?? 0);
          const config = configFromEnv(self.env, self.configOverride);
          isolateCache.capacity = config.cacheBytes;
          const tier = self.rangeTier();
          const scope = yield* Scope.make();
          const engine = yield* ShardEngine.open({
            store: self.store,
            shard,
            config,
            clock: self.now,
            checkpointHints: hint ? [hint] : [],
            ...(tier ? { tiers: { local: tier, syncProbe: tier.cfg.syncProbe, admission: tier.cfg.admission }, onObjectsDeleted: (ks: readonly string[]) => tier.forget(ks) } : {}),
            onCheckpoint: (gen) => self.setMeta("checkpointGen", String(gen)),
            onDue: (at) => self.scheduleAt(at),
            dispatch: (msg) =>
              Effect.tryPromise(() => self.env.COMPACTION_QUEUE.send(msg)).pipe(Effect.tap(() => Effect.sync(() => void self.counters.dispatches++))),
          }).pipe(Scope.provide(scope), Effect.tapError(() => Scope.close(scope, Exit.void)));
          self.current = { engine, scope };
          self.counters.incarnationsOpened++;
          self.armedAt = null; // unknown after a restart: re-arm on first due work
          self.scheduleAt(engine.nextMaintenanceAt()); // a recovered hot tail still needs its idle flush
          return engine;
        }),
      );
    });
  }

  /** The range tier per configuration (env, or the test hook's override); null when off. */
  private rangeTier(): DoRangeTier | null {
    if (this.tierReady) return this.tier;
    this.tierReady = true;
    const cfg = rangeCacheConfigFromEnv(this.env.SLATE_RANGE_CACHE, this.tierConfigOverride ?? {});
    this.tier = cfg.enabled ? new DoRangeTier(this.ctx.storage.sql, (f) => this.ctx.storage.transactionSync(f), cfg, (at) => this.scheduleAt(at), this.now) : null;
    return this.tier;
  }

  private with<A>(shard: number, f: (e: ShardEngine) => Effect.Effect<A, SlateError>): Promise<Wire<A>> {
    return runWire(this.eng(shard).pipe(Effect.flatMap(f)));
  }

  /** Maintenance when due; a failure rejects, so the platform retries the alarm. */
  override alarm() {
    return Effect.runPromise(
      Effect.gen({ self: this }, function* () {
        this.counters.alarmsRun++;
        this.armedAt = null;
        // Alarm schedule: one bounded batch of cached ranges before maintenance (best-effort, never fails the alarm).
        const tier = this.tier;
        if (tier && tier.cfg.schedule === "alarm" && tier.hasWork) {
          this.counters.tierAlarmFlushes++;
          tier.flushBatch();
          if (tier.hasWork) this.scheduleAt(this.now() + tier.cfg.flushDelayMs);
        }
        if (this.shard === null) {
          const bound = this.meta("shard");
          if (bound === undefined) return;
          this.shard = Number(bound);
        }
        const r = yield* this.eng(this.shard).pipe(Effect.flatMap((e) => e.maintain()));
        // Sparse alarms: wake only when something is due (each setAlarm is a storage write).
        this.scheduleAt(r.nextAt);
      }),
    );
  }

  private scheduleAt(at: number | null) {
    if (at === null) return;
    const wall = Math.max(Date.now() + 20, at - this.clockOffset);
    if (this.armedAt !== null && this.armedAt <= wall) return;
    this.armedAt = wall;
    this.counters.alarmsSet++;
    void this.ctx.storage.setAlarm(wall);
  }

  // ---------------- data plane ----------------
  write(shard: number, ops: Op[], requestId?: string) {
    return this.with(shard, (e) => e.write(ops, requestId ?? ""));
  }
  get(shard: number, key: Uint8Array, minSeq?: number) {
    return this.with(shard, (e) => e.get(key, minSeq));
  }
  scan(shard: number, o: ScanOptions, minSeq?: number) {
    return this.with(shard, (e) => e.scan(o, minSeq));
  }
  createSnapshot(shard: number, ttlMs?: number, minSeq?: number) {
    return this.with(shard, (e) => e.createSnapshot(ttlMs, minSeq));
  }
  renewSnapshot(shard: number, id: string, ttlMs?: number) {
    return this.with(shard, (e) => e.renewSnapshot(id, ttlMs));
  }
  releaseSnapshot(shard: number, id: string) {
    return this.with(shard, (e) => e.releaseSnapshot(id));
  }

  // ---------------- control plane ----------------
  status(shard: number) {
    return this.with(shard, (e) => Effect.sync(() => ({ ...e.status(), r2: this.store.counts, do: this.counters, doId: this.ctx.id.toString(), rangeCache: this.tier ? { config: this.tier.cfg, ...this.tier.report() } : null, tables: e.reader.stats })));
  }
  resetCounters(shard: number) {
    return this.with(shard, (e) =>
      Effect.sync(() => {
        this.store.reset();
        for (const k of Object.keys(this.counters) as (keyof typeof this.counters)[]) this.counters[k] = 0;
        e.resetMetrics();
        this.tier?.resetStats();
        e.reader.stats = emptyTierStats();
        return true;
      }),
    );
  }
  flush(shard: number) {
    return this.with(shard, (e) => e.flush());
  }
  checkpoint(shard: number) {
    return this.with(shard, (e) => e.checkpointNow());
  }
  gc(shard: number) {
    return this.with(shard, (e) => e.gc());
  }
  maintain(shard: number) {
    return this.with(shard, (e) => e.maintain());
  }
  /** Plan (if due or forced) and dispatch a compaction job to the queue. */
  compact(shard: number, force = true) {
    return this.with(shard, (e) =>
      Effect.gen({ self: this }, function* () {
        const job = e.planCompaction(force) ?? e.activeJob();
        if (!job) return { planned: false as const };
        if (!job.dispatchedAt) {
          yield* Effect.tryPromise({ try: () => this.env.COMPACTION_QUEUE.send(ShardEngine.message(job)), catch: (x) => err.unavailable(`queue send failed: ${String(x)}`) });
          this.counters.dispatches++;
          job.dispatchedAt = this.now();
        }
        return { planned: true as const, jobId: job.jobId, message: ShardEngine.message(job) };
      }),
    );
  }
  /** Plan without dispatching (tests drive delivery explicitly). */
  planCompaction(shard: number, force = true) {
    return this.with(shard, (e) =>
      Effect.sync(() => {
        const job = e.planCompaction(force);
        return job ? ShardEngine.message(job) : null;
      }),
    );
  }
  registerAttempt(shard: number, jobId: string, token: string, attempt: string, caps?: WorkerCaps) {
    return this.with(shard, (e) => Effect.sync(() => e.registerAttempt(jobId, token, attempt, caps)));
  }
  installCompaction(shard: number, jobId: string, token: string, attempt: string, outputs: SstRef[]) {
    return this.with(shard, (e) => e.installCompaction(jobId, token, attempt, outputs));
  }
  /** Switch the shard to the sorted-run format (explicit, irreversible; see docs/runs-format.md). */
  activateRunFormat(shard: number) {
    return this.with(shard, (e) => e.activateRunFormat());
  }
  reclaimHistory(shard: number) {
    return this.with(shard, (e) => e.reclaimHistory());
  }

  // ---------------- reader leases ----------------
  /** `view: 2` = the caller reads sorted-run views; absent = a v1 reader (refused once the shard left format 1). */
  acquireReadLease(shard: number, o: { ttlMs?: number; minSeq?: number; minGen?: number; shared?: boolean } & ViewCaps = {}) {
    return this.with(shard, (e) => e.acquireReadLease(o));
  }
  renewReadLease(shard: number, id: string, ttlMs?: number) {
    return this.with(shard, (e) => e.renewReadLease(id, ttlMs));
  }
  releaseReadLease(shard: number, id: string) {
    return this.with(shard, (e) => e.releaseReadLease(id));
  }

  // ---------------- consumers / retention (generic; no consumer-specific logic here) ----------------
  registerCursor(shard: number, name: string, o: { from?: "now" | number; pinsChanges?: boolean; prefix?: Uint8Array } = {}) {
    return this.with(shard, (e) => e.registerCursor(name, o));
  }
  dropCursor(shard: number, name: string) {
    return this.with(shard, (e) => e.dropCursor(name));
  }
  consumerPlan(shard: number, name: string, maxSeqs?: number) {
    return this.with(shard, (e) => e.consumerPlan(name, maxSeqs));
  }
  advanceCursor(shard: number, name: string, from: number, upTo: number, ref: string) {
    return this.with(shard, (e) => e.advanceCursor(name, from, upTo, ref));
  }
  setRetentionPolicy(shard: number, p: { id: string; prefix: Uint8Array; cursor: string }) {
    return this.with(shard, (e) => e.setRetentionPolicy(p));
  }
  dropRetentionPolicy(shard: number, id: string) {
    return this.with(shard, (e) => e.dropRetentionPolicy(id));
  }
  changesInOrder(shard: number, o: { from: number; to: number; prefix?: Uint8Array; maxVersions?: number }) {
    return this.with(shard, (e) => e.changesInOrder(o));
  }
  changes(shard: number, o: { from: number; to: number; limit?: number; after?: Uint8Array; prefix?: Uint8Array }) {
    return this.with(shard, (e) => e.changes(o));
  }

  // ---------------- test hooks (TEST_HOOKS=1 only) ----------------
  private hook<A>(f: () => Effect.Effect<A, SlateError>): Promise<Wire<A>> {
    return runWire(this.env.TEST_HOOKS === "1" ? Effect.suspend(f) : Effect.fail(err.invalid("test hooks disabled")));
  }
  testFaults(rules: WireFaultRule[]) {
    return this.hook(() =>
      Effect.sync(() => {
        this.faults.clear();
        for (const r of rules) this.faults.add(r);
        return this.faults.rules.length;
      }),
    );
  }
  testFired() {
    return this.hook(() => Effect.sync(() => this.faults.fired));
  }
  testClock(offsetMs: number) {
    return this.hook(() =>
      Effect.sync(() => {
        this.clockOffset = offsetMs;
        return this.now();
      }),
    );
  }
  /** Drop this incarnation (as a crash would) and optionally change config for the next one. */
  /** Trivial move of tables to a deeper level (format 2; layout experiments before a planner uses it). */
  testMoveTables(shard: number, ids: string[], toLevel: number) {
    return this.env.TEST_HOOKS === "1" ? this.with(shard, (e) => e.moveTables({ ids, toLevel })) : runWire(Effect.fail(err.invalid("test hooks disabled")));
  }
  testRestart(config?: Partial<EngineConfig>) {
    return this.hook(() =>
      Effect.gen({ self: this }, function* () {
        if (config) this.configOverride = config;
        yield* this.retire();
        this.faults.clear();
        return true;
      }),
    );
  }
  /**
   * Range tier experiments: reconfigure the tier (null = env config), optionally
   * wipe its table, and drop the incarnation, the isolate's RAM cache and the
   * tier's queue, as a restart of the object would. Then the next request reopens.
   */
  testRangeCache(o: { config?: Partial<RangeCacheConfig> | null; wipe?: boolean; flush?: boolean; corrupt?: boolean } = {}) {
    return this.hook(() =>
      Effect.gen({ self: this }, function* () {
        if (o.flush) {
          const n = this.tier?.flushAll() ?? 0;
          return { flushed: n, rangeCache: this.tier?.report() ?? null };
        }
        if (o.corrupt) {
          this.tier?.corruptAll();
          return { flushed: 0, rangeCache: this.tier?.report() ?? null };
        }
        yield* this.retire();
        isolateCache.clear();
        this.tier?.discardMemory();
        if (o.config !== undefined) {
          this.tierConfigOverride = o.config;
          this.tierReady = false;
          this.tier = null;
        }
        const tier = this.rangeTier();
        if (o.wipe) {
          // Every cache table (any schema), whether or not a tier is configured now.
          for (const t of this.ctx.storage.sql.exec<{ name: string }>("SELECT name FROM sqlite_master WHERE type = 'table' AND (name LIKE 'range_cache%' OR name LIKE 'range_objects%')").toArray()) this.ctx.storage.sql.exec(`DELETE FROM ${t.name}`);
          tier?.wipe();
        }
        return { flushed: 0, rangeCache: tier?.report() ?? null };
      }),
    );
  }

  /** Erase ALL local DO state (SQLite + alarm) and abort the object. R2 is untouched. */
  testEraseLocal() {
    return Effect.runPromise(
      Effect.gen({ self: this }, function* () {
        if (this.env.TEST_HOOKS !== "1") return yield* Effect.die(new Error("test hooks disabled"));
        yield* Effect.promise(() => this.ctx.storage.deleteAlarm());
        yield* Effect.promise(() => this.ctx.storage.deleteAll());
        yield* this.retire();
        this.shard = null;
        // abort() throws by design (the caller sees a broken object); the next request gets a fresh instance.
        yield* Effect.sync(() => this.ctx.abort("test: local state erased"));
      }),
    );
  }
  /** Local SQLite contents (to prove what is, and is not, kept locally). */
  testLocalState() {
    return this.hook(() =>
      Effect.sync(() => {
        const tables = this.ctx.storage.sql.exec<{ name: string }>("SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE '_cf_%'").toArray().map((r) => r.name);
        const meta = this.ctx.storage.sql.exec<{ k: string; v: string }>("SELECT k, v FROM meta").toArray();
        return { tables, meta, engineLoaded: this.current !== null, doId: this.ctx.id.toString() };
      }),
    );
  }
}

/** Stub for a shard's owner object. */
export function shardStub(env: Pick<Env, "SHARD">, shard: number) {
  return env.SHARD.get(env.SHARD.idFromName(`shard-${shard}`));
}

type Owner = ReturnType<typeof shardStub>;
type Unwire<P> = P extends Promise<Wire<infer A>> ? A : never;
/** A shard owner's RPC methods as typed Effects (`client.write(ops)` → Effect<WriteReceipt, SlateError>). */
export type ShardClient = {
  [K in keyof ShardOwner as ShardOwner[K] extends (shard: number, ...a: never[]) => Promise<Wire<unknown>> ? K : never]: ShardOwner[K] extends (shard: number, ...a: infer P) => Promise<Wire<unknown>>
    ? (...a: P) => Effect.Effect<Unwire<ReturnType<ShardOwner[K]>>, SlateError>
    : never;
};

/** Typed Effect client for one shard's owner (the shard argument is bound). */
export function shardClient(env: Pick<Env, "SHARD">, shard: number): ShardClient {
  const stub = shardStub(env, shard) as unknown as Record<string, (...a: unknown[]) => Promise<Wire<unknown>>>;
  return new Proxy({} as ShardClient, {
    get: (_t, name: string) =>
      (...a: unknown[]) =>
        fromWire(() => stub[name]!(shard, ...a)),
  });
}

/** Unwrap a raw DO RPC reply (prefer `shardClient`). */
export const unwrapRpc = <A>(p: Promise<Wire<A>>): Effect.Effect<A, SlateError> => fromWire(() => p);

/** Per-isolate counters for compaction workers (reported by GET /admin/reader). */
export const compactionCounters = { store: null as CountingStore | null, jobs: 0, retries: 0 };

/** Queue consumer for compaction jobs. Delivery may repeat; jobs are idempotent. */
export const consumeCompactions = (batch: MessageBatch<CompactionMessage>, env: Env): Effect.Effect<void> =>
  Effect.forEach(
    batch.messages,
    (m) =>
      Effect.gen(function* () {
        const store = (compactionCounters.store ??= countingStore(r2Store(env.SLATE_BUCKET)));
        const msg = m.body;
        const owner = shardClient(env, msg.shard);
        const out = yield* Effect.exit(
          runCompaction(store, msg, {
            register: (j, t, a, c) => owner.registerAttempt(j, t, a, c),
            install: (j, t, a, o) => owner.installCompaction(j, t, a, o),
          }),
        );
        if (Exit.isSuccess(out)) {
          yield* Effect.logInfo("compaction", { shard: msg.shard, jobId: msg.jobId, attempt: out.value.attempt, result: out.value.result, inputRecords: out.value.inputRecords, outputRecords: out.value.outputRecords });
          compactionCounters.jobs++;
          m.ack();
        } else {
          compactionCounters.retries++;
          yield* Effect.logWarning("compaction-retry", { jobId: msg.jobId, cause: String(out.cause) });
          m.retry();
        }
      }),
    { discard: true },
  );
