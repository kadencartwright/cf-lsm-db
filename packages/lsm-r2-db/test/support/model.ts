/**
 * Randomized state-machine check of the engine against a trivially correct
 * reference model (a log of committed batches folded on demand). Runs against
 * any ObjectStore: MemStore in Node, the real emulated R2 binding in workerd.
 */
import { Effect, Exit, Scope } from "effect";
import { compareBytes, fromHex, toHex, utf8 } from "../../src/core/bytes.ts";
import { runCompaction } from "../../src/core/compactor.ts";
import { ShardEngine } from "../../src/core/engine.ts";
import { isSlateError } from "../../src/core/errors.ts";
import { SnapshotReader } from "../../src/core/reader.ts";
import type { ObjectStoreShape } from "../../src/core/store.ts";
import { RangeCache } from "../../src/core/tables.ts";
import { defaultConfig, type EngineConfig, type Op } from "../../src/core/types.ts";

/** Open an engine in its own scope (close it to stop the engine, e.g. on restart). */
export const openEngine = (deps: Parameters<typeof ShardEngine.open>[0]) =>
  Effect.gen(function* () {
    const scope = yield* Scope.make();
    const engine = yield* ShardEngine.open(deps).pipe(Scope.provide(scope));
    return { engine, close: Scope.close(scope, Exit.void) };
  });

/** The error tag an effect fails with (or "success"). */
export const failureTag = <A, E>(e: Effect.Effect<A, E>) =>
  Effect.exit(e).pipe(Effect.map((x) => (x._tag === "Success" ? "success" : (((x.cause.reasons.find((r) => r._tag === "Fail") as { error?: { _tag?: string } } | undefined)?.error?._tag ?? "defect") as string))));

export function rng(seed: number) {
  let s = seed >>> 0 || 1;
  const next = () => {
    s ^= s << 13;
    s >>>= 0;
    s ^= s >>> 17;
    s ^= s << 5;
    s >>>= 0;
    return s / 0x1_0000_0000;
  };
  return { next, int: (n: number) => Math.floor(next() * n), pick: <T>(xs: readonly T[]) => xs[Math.floor(next() * xs.length)]! };
}

export class FakeClock {
  constructor(public t = Date.now()) {}
  now = () => this.t;
  advance(ms: number) {
    this.t += ms;
  }
}

export const smallConfig = (over: Partial<EngineConfig> = {}): EngineConfig => ({
  ...defaultConfig,
  blockBytes: 256,
  tableBytes: 2048,
  groupDelayMs: 0,
  flushBytes: 1 << 30, // flush explicitly in the model
  checkpointEvery: 7,
  l0CompactTrigger: 2,
  gcGraceMs: 1_000,
  orphanGraceMs: 5_000,
  dedupeWindowMs: 60_000,
  jobLeaseMs: 60_000,
  storageRetries: 3,
  ...over,
});

interface Batch {
  seq: number;
  ops: Op[];
}

class Reference {
  log: Batch[] = [];
  at(seq: number): Map<string, Uint8Array> {
    const m = new Map<string, Uint8Array>();
    for (const b of this.log) {
      if (b.seq > seq) break;
      for (const op of b.ops) if (op.kind === "put") m.set(toHex(op.key), op.value);
      else m.delete(toHex(op.key));
    }
    return m;
  }
  commit(seq: number, ops: Op[]) {
    this.log.push({ seq, ops });
    this.log.sort((a, b) => a.seq - b.seq);
  }
}

export interface ModelStats {
  steps: number;
  writes: number;
  reads: number;
  scans: number;
  snapshotReads: number;
  restarts: number;
  flushes: number;
  compactions: number;
  duplicateCompactions: number;
  gcDeleted: number;
  dedupRetries: number;
  expiredSnapshotChecks: number;
}

export function runModel(opts: { seed: number; steps: number; store: ObjectStoreShape | ((now: () => number) => ObjectStoreShape); shard?: number; config?: Partial<EngineConfig> }): Effect.Effect<ModelStats, unknown> {
  return Effect.gen(function* () {
  const r = rng(opts.seed);
  const clock = new FakeClock();
  const store = typeof opts.store === "function" ? opts.store(clock.now) : opts.store;
  const shard = opts.shard ?? 0;
  const cfg = smallConfig(opts.config);
  const cache = new RangeCache(64 * 1024);
  const open = () => openEngine({ store: store, shard, config: cfg, clock: clock.now, cache });
  let handle = yield* open();
  let eng = handle.engine;
  const reader = new SnapshotReader(store, { maxManifestAgeMs: 0, clock: clock.now }, new RangeCache(32 * 1024));
  const ref = new Reference();
  const keySpace = Array.from({ length: 24 }, (_, i) => utf8(`k/${String(i).padStart(2, "0")}${i % 3 === 0 ? "/x" : ""}`));
  const snaps: { id: string; seq: number; expiresAt: number }[] = [];
  const reqs: { id: string; ops: Op[]; seq: number; at: number }[] = [];
  const st: ModelStats = { steps: 0, writes: 0, reads: 0, scans: 0, snapshotReads: 0, restarts: 0, flushes: 0, compactions: 0, duplicateCompactions: 0, gcDeleted: 0, dedupRetries: 0, expiredSnapshotChecks: 0 };
  const fail = (m: string): never => {
    throw new Error(`model seed=${opts.seed} step=${st.steps}: ${m}`);
  };
  const eqBytes = (a: Uint8Array | null | undefined, b: Uint8Array | null | undefined) => (a ?? null) === null ? (b ?? null) === null : !!b && compareBytes(a!, b) === 0;
  const randomOps = (): Op[] => {
    const n = 1 + r.int(4);
    return Array.from({ length: n }, () => {
      const key = r.pick(keySpace);
      return r.next() < 0.3 ? { kind: "del" as const, key } : { kind: "put" as const, key, value: utf8(`v${r.int(1e6)}`.repeat(1 + r.int(6))) };
    });
  };
  const normalized = (ops: Op[]) => {
    const m = new Map<string, Op>();
    for (const o of ops) m.set(toHex(o.key), o);
    return [...m.values()];
  };
  const checkView = (expected: Map<string, Uint8Array>, start: Uint8Array | undefined, end: Uint8Array | undefined, limit: number, got: { key: Uint8Array; value: Uint8Array }[], more: boolean, what: string) => {
    const exp = [...expected.entries()]
      .map(([k, v]) => ({ key: fromHex(k), value: v }))
      .filter((x) => (!start || compareBytes(x.key, start) >= 0) && (!end || compareBytes(x.key, end) < 0))
      .sort((a, b) => compareBytes(a.key, b.key));
    const page = exp.slice(0, limit);
    if (page.length !== got.length || more !== exp.length > limit) fail(`${what}: scan returned ${got.length} (more=${more}), expected ${page.length} (more=${exp.length > limit})`);
    page.forEach((x, i) => {
      if (compareBytes(x.key, got[i]!.key) !== 0 || compareBytes(x.value, got[i]!.value) !== 0) fail(`${what}: scan mismatch at ${i}`);
    });
  };
  const port = () => ({ register: (j: string, t: string, a: string) => Effect.sync(() => eng.registerAttempt(j, t, a)), install: (j: string, t: string, a: string, o: Parameters<ShardEngine["installCompaction"]>[3]) => eng.installCompaction(j, t, a, o) });

  for (st.steps = 0; st.steps < opts.steps; st.steps++) {
    const p = r.next();
    if (p < 0.34) {
      // concurrent writes (group commit)
      const n = 1 + r.int(5);
      const batch = Array.from({ length: n }, () => ({ ops: randomOps(), id: r.next() < 0.6 ? `rq-${opts.seed}-${st.steps}-${r.int(1e9)}` : "" }));
      const rs = yield* Effect.all(batch.map((b) => eng.write(b.ops, b.id)), { concurrency: "unbounded" });
      rs.forEach((rc, i) => {
        ref.commit(rc.seq, normalized(batch[i]!.ops));
        if (batch[i]!.id) reqs.push({ id: batch[i]!.id, ops: batch[i]!.ops, seq: rc.seq, at: clock.t });
      });
      st.writes += n;
    } else if (p < 0.42 && reqs.some((q) => clock.t - q.at < cfg.dedupeWindowMs / 2)) {
      // idempotent retry (lost ack) and key reuse with different contents, inside the window
      const q = r.pick(reqs.filter((q) => clock.t - q.at < cfg.dedupeWindowMs / 2));
      const rc = yield* eng.write(q.ops, q.id);
      if (!rc.deduplicated || rc.seq !== q.seq) fail(`retry of ${q.id} was not deduplicated (seq ${rc.seq} vs ${q.seq})`);
      st.dedupRetries++;
      const tag = yield* failureTag(eng.write(randomOps().concat([{ kind: "put", key: utf8("zz/mismatch"), value: utf8(String(st.steps)) }]), q.id));
      if (tag === "success") fail("reused requestId with different payload was accepted");
      if (tag !== "IdempotencyKeyReused") fail(`reused requestId failed with ${tag}`);
    } else if (p < 0.55) {
      const key = r.pick(keySpace);
      const g = yield* eng.get(key);
      const exp = ref.at(g.seq).get(toHex(key));
      if (!eqBytes(g.value, exp)) fail(`get ${toHex(key)} at ${g.seq}`);
      st.reads++;
    } else if (p < 0.63) {
      const usePrefix = r.next() < 0.5;
      const start = usePrefix ? utf8("k/0") : r.pick(keySpace);
      const end = usePrefix ? utf8("k/1") : r.next() < 0.5 ? undefined : r.pick(keySpace);
      const limit = 1 + r.int(10);
      const s = yield* eng.scan({ start, end, limit });
      checkView(ref.at(s.seq), start, end, limit, s.items, s.more, "owner scan");
      st.scans++;
    } else if (p < 0.68) {
      const s = yield* eng.createSnapshot(5_000 + r.int(20_000));
      if (s.seq !== eng.state.lastSeq && s.seq > eng.state.lastSeq) fail("snapshot seq beyond committed");
      snaps.push({ id: s.id, seq: s.seq, expiresAt: s.expiresAt });
    } else if (p < 0.78 && snaps.length) {
      const sn = r.pick(snaps);
      const expired = sn.expiresAt <= clock.t;
      const read = r.next() < 0.5
        ? Effect.gen(function* () {
            const key = r.pick(keySpace);
            const g = yield* reader.getAt(shard, sn.id, key);
            if (g.seq !== sn.seq) fail("snapshot seq changed");
            if (!eqBytes(g.result, ref.at(sn.seq).get(toHex(key)))) fail(`snapshot get ${toHex(key)} @${sn.seq}`);
          })
        : Effect.gen(function* () {
            const limit = 1 + r.int(30);
            const g = yield* reader.scanAt(shard, sn.id, { limit });
            checkView(ref.at(sn.seq), undefined, undefined, limit, g.result.items, g.result.more, `snapshot scan @${sn.seq}`);
          });
      const x = yield* Effect.exit(read);
      if (x._tag === "Success") {
        if (expired) fail("expired snapshot still readable");
        st.snapshotReads++;
      } else {
        const e = x.cause.reasons.find((r) => r._tag === "Fail") as { error?: unknown } | undefined;
        if (!(e && isSlateError(e.error) && e.error._tag === "SnapshotExpired")) return yield* Effect.failCause(x.cause);
        if (!expired) fail(`live snapshot ${sn.id} reported expired`);
        st.expiredSnapshotChecks++;
      }
    } else if (p < 0.82 && snaps.length) {
      const i = r.int(snaps.length);
      yield* eng.releaseSnapshot(snaps[i]!.id);
      snaps.splice(i, 1);
    } else if (p < 0.88) {
      if (yield* eng.flush()) st.flushes++;
    } else if (p < 0.93) {
      const job = eng.planCompaction(true);
      if (job) {
        const msg = ShardEngine.message(job);
        const res = yield* runCompaction(store, msg, port());
        if (res.result.status !== "installed") fail(`compaction not installed: ${JSON.stringify(res.result)}`);
        st.compactions++;
        if (r.next() < 0.4) {
          // duplicate delivery of the same job must have no effect
          const dup = yield* runCompaction(store, msg, port());
          if (dup.result.status === "installed") fail("duplicate compaction installed twice");
          st.duplicateCompactions++;
        }
      }
    } else if (p < 0.96) {
      clock.advance(r.int(4_000));
      const g = yield* eng.gc();
      st.gcDeleted += g.retiredDeleted + g.orphansDeleted;
    } else {
      // clean restart: lose all engine memory; rebuild from the store only
      yield* eng.idle();
      yield* handle.close;
      handle = yield* open();
      eng = handle.engine;
      st.restarts++;
    }
  }
  // Final full check after a restart.
  yield* eng.idle();
  yield* handle.close;
  handle = yield* open();
  eng = handle.engine;
  const all = yield* eng.scan({ limit: 1000 });
  checkView(ref.at(all.seq), undefined, undefined, 1000, all.items, all.more, "final scan");
  if (all.seq !== ref.log[ref.log.length - 1]?.seq && ref.log.length) fail(`final seq ${all.seq} != ${ref.log[ref.log.length - 1]!.seq}`);
  for (const q of reqs.filter((q) => clock.t - q.at < cfg.dedupeWindowMs / 2).slice(-5)) {
    const rc = yield* eng.write(q.ops, q.id);
    if (!rc.deduplicated || rc.seq !== q.seq) fail("receipt lost across restart");
  }
  yield* handle.close;
  return st;
  });
}
