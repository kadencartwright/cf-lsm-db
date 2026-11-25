/**
 * ShardOwner Durable Object: owns exactly one shard's ShardEngine.
 *
 * Local SQLite holds only rebuildable control state: the shard binding check and
 * a sparse checkpoint hint written once per checkpoint (not per mutation). Every
 * acknowledged mutation, receipt and snapshot lease lives in R2.
 */
import { DurableObject } from "cloudflare:workers";
import { runCompaction } from "../core/compactor.ts";
import { type CompactionMessage, ShardEngine } from "../core/engine.ts";
import type { SstRef } from "../core/sst.ts";
import { CountingStore, FaultStore, type FaultRule, R2Store } from "../core/store.ts";
import { isolateCache } from "../core/tables.ts";
import { defaultConfig, type EngineConfig, type Op, SlateError } from "../core/types.ts";
import type { ScanOptions } from "../core/view.ts";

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
}

export interface RpcError {
  code: string;
  message: string;
  status: number;
  details?: string;
}
export type RpcResult<T> = { ok: true; value: T } | { ok: false; error: RpcError };

export function configFromEnv(env: { SLATE_CONFIG?: string }, over: Partial<EngineConfig> = {}): EngineConfig {
  let fromEnv: Partial<EngineConfig> = {};
  if (env.SLATE_CONFIG) fromEnv = JSON.parse(env.SLATE_CONFIG);
  return { ...defaultConfig, ...fromEnv, ...over };
}

async function wrap<T>(f: () => Promise<T>): Promise<RpcResult<T>> {
  try {
    return { ok: true, value: await f() };
  } catch (x) {
    if (x instanceof SlateError) return { ok: false, error: { code: x.code, message: x.message, status: x.status, details: x.details === undefined ? undefined : JSON.stringify(x.details) } };
    return { ok: false, error: { code: "Internal", message: String((x as Error)?.stack ?? x), status: 500 } };
  }
}

/** Serializable fault rule (test hooks only). */
export type WireFaultRule = Omit<FaultRule, "gate" | "onFire">;

export class ShardOwner extends DurableObject<Env> {
  private engine: Promise<ShardEngine> | null = null;
  private shard: number | null = null;
  private readonly faults: FaultStore;
  private readonly store: CountingStore;
  private configOverride: Partial<EngineConfig> = {};
  private clockOffset = 0;
  /** Instrumentation for cost reports. */
  private counters = { doRequests: 0, sqliteWrites: 0, alarmsSet: 0, alarmsRun: 0, incarnationsOpened: 0, dispatches: 0 };

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    this.faults = new FaultStore(new R2Store(env.SLATE_BUCKET));
    this.store = new CountingStore(this.faults);
    ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT NOT NULL)");
  }

  private meta(k: string): string | undefined {
    const rows = this.ctx.storage.sql.exec<{ v: string }>("SELECT v FROM meta WHERE k = ?", k).toArray();
    return rows[0]?.v;
  }
  private setMeta(k: string, v: string) {
    this.ctx.storage.sql.exec("INSERT INTO meta (k, v) VALUES (?, ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v", k, v);
    this.counters.sqliteWrites++;
  }

  private now = () => Date.now() + this.clockOffset;

  private async eng(shard: number): Promise<ShardEngine> {
    this.counters.doRequests++;
    if (this.shard === null) {
      const bound = this.meta("shard");
      if (bound === undefined) this.setMeta("shard", String(shard));
      else if (Number(bound) !== shard) throw new SlateError("InvalidRequest", `object is bound to shard ${bound}, not ${shard}`, 400);
      this.shard = shard;
    } else if (this.shard !== shard) throw new SlateError("InvalidRequest", `object is bound to shard ${this.shard}`, 400);
    if (this.engine) {
      const e = await this.engine.catch(() => null);
      if (e && !e.dead) return e;
      this.engine = null; // dead or failed open: next incarnation recovers from R2
    }
    const hint = Number(this.meta("checkpointGen") ?? 0);
    isolateCache.capacity = configFromEnv(this.env, this.configOverride).cacheBytes;
    const p = ShardEngine.open({
      store: this.store,
      shard,
      config: configFromEnv(this.env, this.configOverride),
      clock: this.now,
      checkpointHints: hint ? [hint] : [],
      onCheckpoint: (gen) => this.setMeta("checkpointGen", String(gen)),
      onDue: (at) => this.scheduleAt(at),
      dispatch: async (msg) => {
        this.counters.dispatches++;
        await this.env.COMPACTION_QUEUE.send(msg);
      },
    });
    this.engine = p;
    p.catch(() => {
      if (this.engine === p) this.engine = null;
    });
    const e = await p;
    this.counters.incarnationsOpened++;
    this.armedAt = null; // unknown after a restart: re-arm on first due work
    this.scheduleAt(e.nextMaintenanceAt()); // a recovered hot tail still needs its idle flush
    return e;
  }

  override async alarm() {
    this.counters.alarmsRun++;
    this.armedAt = null;
    if (this.shard === null) {
      const bound = this.meta("shard");
      if (bound === undefined) return;
      this.shard = Number(bound);
    }
    const e = await this.eng(this.shard);
    const r = await e.maintain();
    // Sparse alarms: wake only when something is due (each setAlarm is a storage write).
    this.scheduleAt(r.nextAt);
  }

  // ---------------- data plane ----------------
  write(shard: number, ops: Op[], requestId?: string) {
    return wrap(async () => {
      return (await this.eng(shard)).write(ops, requestId ?? "");
    });
  }
  get(shard: number, key: Uint8Array, minSeq?: number) {
    return wrap(async () => (await this.eng(shard)).get(key, minSeq));
  }
  scan(shard: number, o: ScanOptions, minSeq?: number) {
    return wrap(async () => (await this.eng(shard)).scan(o, minSeq));
  }
  createSnapshot(shard: number, ttlMs?: number, minSeq?: number) {
    return wrap(async () => (await this.eng(shard)).createSnapshot(ttlMs, minSeq));
  }
  renewSnapshot(shard: number, id: string, ttlMs?: number) {
    return wrap(async () => (await this.eng(shard)).renewSnapshot(id, ttlMs));
  }
  releaseSnapshot(shard: number, id: string) {
    return wrap(async () => (await this.eng(shard)).releaseSnapshot(id));
  }

  // ---------------- control plane ----------------
  status(shard: number) {
    return wrap(async () => {
      const e = await this.eng(shard);
      return { ...e.status(), r2: this.store.counts, do: this.counters, doId: this.ctx.id.toString() };
    });
  }
  resetCounters(shard: number) {
    return wrap(async () => {
      const e = await this.eng(shard);
      this.store.reset();
      for (const k of Object.keys(this.counters) as (keyof typeof this.counters)[]) this.counters[k] = 0;
      e.resetMetrics();
      return true;
    });
  }
  flush(shard: number) {
    return wrap(async () => (await this.eng(shard)).flush());
  }
  checkpoint(shard: number) {
    return wrap(async () => (await this.eng(shard)).checkpointNow());
  }
  gc(shard: number) {
    return wrap(async () => (await this.eng(shard)).gc());
  }
  maintain(shard: number) {
    return wrap(async () => (await this.eng(shard)).maintain());
  }
  /** In-memory copy of the armed alarm time; storage is written only when work becomes due earlier. */
  private armedAt: number | null = null;
  private scheduleAt(at: number | null) {
    if (at === null) return;
    const wall = Math.max(Date.now() + 20, at - this.clockOffset);
    if (this.armedAt !== null && this.armedAt <= wall) return;
    this.armedAt = wall;
    this.counters.alarmsSet++;
    void this.ctx.storage.setAlarm(wall);
  }
  /** Plan (if due or forced) and dispatch a compaction job to the queue. */
  compact(shard: number, force = true) {
    return wrap(async () => {
      const e = await this.eng(shard);
      const job = e.planCompaction(force) ?? e.activeJob();
      if (!job) return { planned: false as const };
      if (!job.dispatchedAt) {
        await this.env.COMPACTION_QUEUE.send(ShardEngine.message(job));
        this.counters.dispatches++;
        job.dispatchedAt = this.now();
      }
      return { planned: true as const, jobId: job.jobId, message: ShardEngine.message(job) };
    });
  }
  /** Plan without dispatching (tests drive delivery explicitly). */
  planCompaction(shard: number, force = true) {
    return wrap(async () => {
      const e = await this.eng(shard);
      const job = e.planCompaction(force);
      return job ? ShardEngine.message(job) : null;
    });
  }
  registerAttempt(shard: number, jobId: string, token: string, attempt: string) {
    return wrap(async () => (await this.eng(shard)).registerAttempt(jobId, token, attempt));
  }
  installCompaction(shard: number, jobId: string, token: string, attempt: string, outputs: SstRef[]) {
    return wrap(async () => (await this.eng(shard)).installCompaction(jobId, token, attempt, outputs));
  }

  reclaimHistory(shard: number) {
    return wrap(async () => (await this.eng(shard)).reclaimHistory());
  }

  // ---------------- reader leases ----------------
  acquireReadLease(shard: number, o: { ttlMs?: number; minSeq?: number; minGen?: number; shared?: boolean } = {}) {
    return wrap(async () => (await this.eng(shard)).acquireReadLease(o));
  }
  renewReadLease(shard: number, id: string, ttlMs?: number) {
    return wrap(async () => (await this.eng(shard)).renewReadLease(id, ttlMs));
  }
  releaseReadLease(shard: number, id: string) {
    return wrap(async () => (await this.eng(shard)).releaseReadLease(id));
  }

  // ---------------- consumers / retention (generic; no consumer-specific logic here) ----------------
  registerCursor(shard: number, name: string, o: { from?: "now" | number; pinsChanges?: boolean; prefix?: Uint8Array } = {}) {
    return wrap(async () => (await this.eng(shard)).registerCursor(name, o));
  }
  dropCursor(shard: number, name: string) {
    return wrap(async () => (await this.eng(shard)).dropCursor(name));
  }
  consumerPlan(shard: number, name: string, maxSeqs?: number) {
    return wrap(async () => (await this.eng(shard)).consumerPlan(name, maxSeqs));
  }
  advanceCursor(shard: number, name: string, from: number, upTo: number, ref: string) {
    return wrap(async () => (await this.eng(shard)).advanceCursor(name, from, upTo, ref));
  }
  setRetentionPolicy(shard: number, p: { id: string; prefix: Uint8Array; cursor: string }) {
    return wrap(async () => (await this.eng(shard)).setRetentionPolicy(p));
  }
  dropRetentionPolicy(shard: number, id: string) {
    return wrap(async () => (await this.eng(shard)).dropRetentionPolicy(id));
  }
  changesInOrder(shard: number, o: { from: number; to: number; prefix?: Uint8Array; maxVersions?: number }) {
    return wrap(async () => (await this.eng(shard)).changesInOrder(o));
  }
  changes(shard: number, o: { from: number; to: number; limit?: number; after?: Uint8Array; prefix?: Uint8Array }) {
    return wrap(async () => (await this.eng(shard)).changes(o));
  }

  // ---------------- test hooks (TEST_HOOKS=1 only) ----------------
  private hooks() {
    if (this.env.TEST_HOOKS !== "1") throw new SlateError("InvalidRequest", "test hooks disabled", 403);
  }
  testFaults(rules: WireFaultRule[]) {
    return wrap(async () => {
      this.hooks();
      this.faults.clear();
      for (const r of rules) this.faults.add(r);
      return this.faults.rules.length;
    });
  }
  testFired() {
    return wrap(async () => (this.hooks(), this.faults.fired));
  }
  testClock(offsetMs: number) {
    return wrap(async () => {
      this.hooks();
      this.clockOffset = offsetMs;
      return this.now();
    });
  }
  /** Drop this incarnation's memory (as a crash would) and optionally change config for the next one. */
  testRestart(config?: Partial<EngineConfig>) {
    return wrap(async () => {
      this.hooks();
      if (config) this.configOverride = config;
      this.engine = null;
      this.faults.clear();
      return true;
    });
  }
  /** Erase ALL local DO state (SQLite + alarm) and abort the object. R2 is untouched. */
  async testEraseLocal() {
    this.hooks();
    await this.ctx.storage.deleteAlarm();
    await this.ctx.storage.deleteAll();
    this.engine = null;
    this.shard = null;
    // Throwing from abort() is expected; the next request gets a fresh instance.
    this.ctx.abort("test: local state erased");
  }
  /** Local SQLite contents (to prove what is, and is not, kept locally). */
  testLocalState() {
    return wrap(async () => {
      this.hooks();
      const tables = this.ctx.storage.sql.exec<{ name: string }>("SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE '_cf_%'").toArray().map((r) => r.name);
      const meta = this.ctx.storage.sql.exec<{ k: string; v: string }>("SELECT k, v FROM meta").toArray();
      return { tables, meta, engineLoaded: this.engine !== null, doId: this.ctx.id.toString() };
    });
  }
}

/** Per-isolate counters for compaction workers (reported by GET /admin/reader). */
export const compactionCounters = { store: null as CountingStore | null, jobs: 0, retries: 0 };

/** Queue consumer for compaction jobs. Delivery may repeat; jobs are idempotent. */
export async function consumeCompactions(batch: MessageBatch<CompactionMessage>, env: Env) {
  const store = (compactionCounters.store ??= new CountingStore(new R2Store(env.SLATE_BUCKET)));
  for (const m of batch.messages) {
    const msg = m.body;
    const stub = env.SHARD.get(env.SHARD.idFromName(`shard-${msg.shard}`));
    const unwrap = async <T>(p: Promise<RpcResult<T>>): Promise<T> => {
      const r = await p;
      if (!r.ok) throw new Error(`${r.error.code}: ${r.error.message}`);
      return r.value;
    };
    try {
      const out = await runCompaction(store, msg, {
        register: (j, t, a) => unwrap(stub.registerAttempt(msg.shard, j, t, a)) as Promise<{ ok: true } | { ok: false; reason: string }>,
        install: (j, t, a, o) => unwrap(stub.installCompaction(msg.shard, j, t, a, o)),
      });
      console.log(JSON.stringify({ event: "compaction", shard: msg.shard, jobId: msg.jobId, attempt: out.attempt, result: out.result, inputRecords: out.inputRecords, outputRecords: out.outputRecords }));
      compactionCounters.jobs++;
      m.ack();
    } catch (x) {
      compactionCounters.retries++;
      console.log(JSON.stringify({ event: "compaction-retry", jobId: msg.jobId, error: String(x) }));
      m.retry();
    }
  }
}

/** Unwrap an RpcResult, rethrowing the owner's error as a SlateError. */
export async function unwrapRpc<T>(p: Promise<RpcResult<T>>): Promise<T> {
  const r = await p;
  if (r.ok) return r.value;
  throw new SlateError(r.error.code as never, r.error.message, r.error.status, r.error.details);
}

/** Stub for a shard's owner object. */
export function shardStub(env: Pick<Env, "SHARD">, shard: number) {
  return env.SHARD.get(env.SHARD.idFromName(`shard-${shard}`));
}
