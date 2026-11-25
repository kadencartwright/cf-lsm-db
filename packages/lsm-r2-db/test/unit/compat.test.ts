/**
 * Format compatibility matrix: the real v1 code (test/compat/v1, a frozen copy
 * of the core before sorted runs) against stores and owners running the current
 * code. Pre-activation everything stays v1 (rollback possible); activation is one
 * fenced v2 commit after which v1 writers, chain loaders, best-effort readers,
 * lease requests and compaction workers all fail closed, never with a partial view.
 */
import { describe, expect, it } from "@effect/vitest";
import { Effect, Exit } from "effect";
import { fromUtf8, utf8 } from "../../src/core/bytes.ts";
import { runCompaction } from "../../src/core/compactor.ts";
import { grantRuns, ShardEngine } from "../../src/core/engine.ts";
import { keys, loadChain } from "../../src/core/manifest.ts";
import { type LeasePort, SnapshotReader } from "../../src/core/reader.ts";
import { faultStore, memStore, type ObjectStoreShape } from "../../src/core/store.ts";
import { RangeCache } from "../../src/core/tables.ts";
import type { Op } from "../../src/core/types.ts";
import { runCompaction as runCompactionV1 } from "../compat/v1/compactor.ts";
import { ShardEngine as ShardEngineV1 } from "../compat/v1/engine.ts";
import { loadChain as loadChainV1 } from "../compat/v1/manifest.ts";
import { type LeasePort as LeasePortV1, SnapshotReader as SnapshotReaderV1 } from "../compat/v1/reader.ts";
import { RangeCache as RangeCacheV1 } from "../compat/v1/tables.ts";
import { FakeClock, smallConfig } from "../support/model.ts";

const put = (k: string, v: string): Op => ({ kind: "put", key: utf8(k), value: utf8(v) });
const del = (k: string): Op => ({ kind: "del", key: utf8(k) });
const str = (b: Uint8Array | null | undefined) => (b ? fromUtf8(b) : null);
const tagOf = <A, E>(e: Effect.Effect<A, E>) => Effect.flip(e).pipe(Effect.map((x) => (x as { _tag?: string })._tag));
const failed = <A, E, R>(e: Effect.Effect<A, E, R>) => Effect.exit(e).pipe(Effect.map((x) => Exit.isFailure(x)));

function setup() {
  const clock = new FakeClock(1_000_000);
  const mem = memStore(clock.now);
  const cfg = smallConfig({ gcGraceMs: 1_000, clockSkewMs: 100, readerLeaseTtlMs: 10_000, historyRetainMs: 20_000, historyGcEveryGens: 1 << 30 });
  const open = (store: ObjectStoreShape = mem) => ShardEngine.open({ store, shard: 0, config: cfg, clock: clock.now, cache: new RangeCache(0) });
  const openV1 = (store: ObjectStoreShape = mem) => ShardEngineV1.open({ store: store as never, shard: 0, config: cfg as never, clock: clock.now, cache: new RangeCacheV1(0) });
  const compact = (e: ShardEngine) =>
    Effect.gen(function* () {
      const job = e.planCompaction(true);
      if (!job) return null;
      return yield* runCompaction(mem, ShardEngine.message(job), { register: (j, t, a, c) => Effect.sync(() => e.registerAttempt(j, t, a, c)), install: (j, t, a, o) => e.installCompaction(j, t, a, o) });
    });
  const compactV1 = (e: ShardEngineV1) =>
    Effect.gen(function* () {
      const job = e.planCompaction(true);
      if (!job) return null;
      return yield* runCompactionV1(mem as never, ShardEngineV1.message(job), { register: (j, t, a) => Effect.sync(() => e.registerAttempt(j, t, a)), install: (j, t, a, o) => e.installCompaction(j, t, a, o) });
    });
  /** A v1 reader-side lease port bound to a (new) owner: it sends exactly what v1 readers send. */
  const v1Port = (get: () => ShardEngine): LeasePortV1<unknown> => ({
    acquire: (_s, o) => get().acquireReadLease(o) as never,
    renew: (_s, id, ttl) => get().renewReadLease(id, ttl) as never,
    release: (_s, id) => get().releaseReadLease(id) as never,
  });
  const v2Port = (get: () => ShardEngine): LeasePort<unknown> => ({
    acquire: (_s, o) => get().acquireReadLease(o),
    renew: (_s, id, ttl) => get().renewReadLease(id, ttl),
    release: (_s, id) => get().releaseReadLease(id),
  });
  const v1Reader = (get: () => ShardEngine, cache = 0) => new SnapshotReaderV1(mem as never, { maxManifestAgeMs: 0, clock: clock.now, leases: v1Port(get) }, new RangeCacheV1(cache));
  const v2Reader = (get: () => ShardEngine) => new SnapshotReader(mem, { maxManifestAgeMs: 0, clock: clock.now, leases: v2Port(get) }, new RangeCache(0));
  return { clock, mem, cfg, open, openV1, compact, compactV1, v1Reader, v2Reader };
}

const opFor = (i: number, tag: string): Op => {
  const k = `k/${String(i % 37).padStart(3, "0")}`;
  return i % 7 === 3 ? del(k) : put(k, `${tag}${i}`);
};
/** Writes with deletes, each with a request id (receipts); records the oracle. */
const fill = (e: { write: (ops: Op[], requestId?: string) => Effect.Effect<unknown, unknown> }, from: number, n: number, oracle: Map<string, string | null>, tag = "v") =>
  Effect.gen(function* () {
    for (let i = from; i < from + n; i++) {
      const op = opFor(i, tag);
      yield* e.write([op], `req-${tag}-${i}`);
      oracle.set(fromUtf8(op.key), op.kind === "del" ? null : `${tag}${i}`);
    }
  });
const checkAll = (get: (k: string) => Effect.Effect<string | null, unknown>, oracle: Map<string, string | null>) =>
  Effect.gen(function* () {
    for (const [k, v] of oracle) expect([k, yield* get(k)]).toEqual([k, v]);
  });
const getNew = (e: ShardEngine) => (k: string) => e.get(utf8(k)).pipe(Effect.map((r) => str(r.value)));
const getV1 = (e: ShardEngineV1) => (k: string) => e.get(utf8(k)).pipe(Effect.map((r) => str(r.value)));

describe("format compatibility (frozen v1 code vs current)", () => {
  it.live("before activation the new writer's history is pure v1: a v1 owner recovers every key, snapshot and receipt (rollback)", () =>
    Effect.gen(function* () {
      const { mem, open, openV1, compact } = setup();
      const oracle = new Map<string, string | null>();
      const e = yield* open();
      yield* fill(e, 0, 80, oracle);
      yield* e.flush();
      yield* fill(e, 80, 80, oracle);
      yield* e.flush();
      expect((yield* compact(e))?.result.status).toBe("installed");
      const snap = yield* e.createSnapshot(60_000);
      yield* fill(e, 160, 20, oracle);
      yield* e.checkpointNow();
      // Every persisted record and checkpoint is v1-shaped.
      for (const [k, o] of mem.objects) {
        if (k.includes("/commit/")) expect(JSON.parse(fromUtf8(o.data)).v).toBe(1);
        if (k.includes("/ckpt/")) {
          const c = JSON.parse(fromUtf8(o.data));
          expect([c.v, c.state.v, "l1" in c.state, "runs" in c.state]).toEqual([1, 1, true, false]);
        }
      }
      const v1 = yield* openV1();
      yield* checkAll(getV1(v1), oracle);
      expect(v1.state.snapshots.map((x) => x.id)).toContain(snap.id);
      // Receipts written by the new code deduplicate in the v1 owner.
      const again = yield* v1.write([opFor(170, "v")], "req-v-170");
      expect(again.deduplicated).toBe(true);
      // ...and the new code takes the shard back, still format 1.
      const e2 = yield* open();
      expect(e2.state.v).toBe(1);
      yield* checkAll(getNew(e2), oracle);
    }),
  );

  it.live("mixed history: a v1 writer's chain (with v1 compaction) loads in the new code, which continues it", () =>
    Effect.gen(function* () {
      const { open, openV1, compactV1 } = setup();
      const oracle = new Map<string, string | null>();
      const v1 = yield* openV1();
      yield* fill(v1, 0, 60, oracle, "a");
      yield* v1.flush();
      yield* fill(v1, 60, 60, oracle, "a");
      yield* v1.flush();
      expect((yield* compactV1(v1))?.result.status).toBe("installed");
      yield* v1.checkpointNow();
      const e = yield* open();
      yield* checkAll(getNew(e), oracle);
      yield* fill(e, 120, 30, oracle, "b");
      yield* e.flush();
      yield* checkAll(getNew(e), oracle);
      expect((yield* e.write([opFor(1, "a")], "req-a-1")).deduplicated).toBe(true);
    }),
  );

  it.live("after activation v1 owners, v1 chain loaders and v1 best-effort readers fail closed (also above a history floor)", () =>
    Effect.gen(function* () {
      const { mem, clock, open, openV1, compact } = setup();
      const oracle = new Map<string, string | null>();
      const e = yield* open();
      yield* fill(e, 0, 60, oracle);
      yield* e.flush();
      yield* compact(e);
      yield* e.checkpointNow();
      const act = yield* e.activateRunFormat();
      expect(act.activated).toBe(true);
      expect(JSON.parse(fromUtf8(mem.objects.get(keys.commit(0, act.gen))!.data)).v).toBe(2);
      expect((yield* e.activateRunFormat()).activated).toBe(false); // idempotent
      yield* fill(e, 60, 10, oracle);
      yield* checkAll(getNew(e), oracle);
      // v1 code never yields a state or a value.
      expect(yield* failed(openV1())).toBe(true);
      expect(yield* failed(loadChainV1(mem as never, 0))).toBe(true);
      const be = new SnapshotReaderV1(mem as never, { maxManifestAgeMs: 0 }, new RangeCacheV1(0));
      expect(yield* failed(be.getPublished(0, utf8("k/001")))).toBe(true);
      // The new code loads it (from the v2 checkpoint too).
      yield* e.checkpointNow();
      const st = yield* loadChain(mem, 0);
      expect(st.state.v).toBe(2);
      // Reclaim history behind a v2 checkpoint: v1 now finds no usable checkpoint at all.
      clock.advance(30_000);
      yield* fill(e, 70, 5, oracle);
      yield* e.checkpointNow();
      yield* e.reclaimHistory();
      const v1Err = yield* Effect.flip(loadChainV1(mem as never, 0));
      expect(String((v1Err as { message?: string }).message)).toMatch(/no valid checkpoint|unknown commit record version/);
      expect(yield* failed(openV1())).toBe(true);
      const e2 = yield* open();
      yield* checkAll(getNew(e2), oracle);
      // Receipts written before activation still deduplicate after it.
      expect((yield* e2.write([opFor(65, "v")], "req-v-65")).deduplicated).toBe(true);
      // Every checkpoint written since activation is v2 (no l1); a stale v1 hint below it still loads forward.
      for (const [k, o] of mem.objects)
        if (k.includes("/ckpt/")) {
          const c = JSON.parse(fromUtf8(o.data));
          if (c.gen >= act.gen) expect([c.v, "runs" in c.state, "l1" in c.state]).toEqual([2, true, false]);
        }
      expect((yield* loadChain(mem, 0, [1])).state.v).toBe(2);
    }),
  );

  it.live("v1 lease requests are refused with a typed error after activation (cached shared grant too); v2 requests get runs", () =>
    Effect.gen(function* () {
      const { open, v1Reader, v2Reader } = setup();
      const oracle = new Map<string, string | null>();
      const e = yield* open();
      yield* fill(e, 0, 40, oracle);
      yield* e.flush();
      // A v1 reader works before activation, through a shared (cached) grant.
      const r1 = v1Reader(() => e);
      const s1 = yield* r1.open(0);
      expect(s1.grant.view).toHaveProperty("l1");
      expect(str(yield* s1.get(utf8("k/001")))).toBe(oracle.get("k/001"));
      yield* e.activateRunFormat();
      // The owner refuses v1 requests with a typed error, for the cached shared grant too...
      expect(yield* tagOf(e.acquireReadLease({}))).toBe("IncompatibleFormat");
      expect(yield* tagOf(e.acquireReadLease({ shared: false }))).toBe("IncompatibleFormat");
      // ...which the real v1 reader (it predates the tag) surfaces as Unavailable: it fails, never reads.
      expect(yield* tagOf(r1.open(0))).toBe("Unavailable");
      expect(yield* failed(v1Reader(() => e).getPublished(0, utf8("k/001")))).toBe(true);
      // v2 readers get a format-2 view with runs.
      const s2 = yield* v2Reader(() => e).open(0);
      expect(s2.grant.view).toMatchObject({ format: 2 });
      expect(s2.grant.view).not.toHaveProperty("l1");
      for (const [k, v] of oracle) expect(str(yield* s2.get(utf8(k)))).toBe(v);
    }),
  );

  it.live("a v1 lease taken before activation keeps its view and protection through moves, compaction and GC; renewal works; expiry is explicit", () =>
    Effect.gen(function* () {
      const { clock, mem, open, compact, v1Reader } = setup();
      const oracle = new Map<string, string | null>();
      const e = yield* open();
      yield* fill(e, 0, 60, oracle);
      yield* e.flush();
      yield* compact(e);
      const before = new Map(oracle);
      const sess = yield* v1Reader(() => e).open(0, { autoRenew: true });
      const leased = [...sess.grant.view.l0, ...(sess.grant.view as { l1: { key: string; id: string }[] }).l1];
      yield* e.activateRunFormat();
      // Move L1 down, write and compact over it, then collect garbage past the grace period.
      yield* e.moveTables({ ids: e.state.runs[0]!.tables.map((t) => t.id), toLevel: 2 });
      yield* fill(e, 60, 60, oracle);
      yield* e.flush();
      yield* compact(e);
      clock.advance(5_000);
      yield* e.gc({ orphans: false });
      for (const t of leased) expect(yield* mem.head(t.key)).not.toBeNull(); // moved or leased: kept
      for (const [k, v] of before) expect(str(yield* sess.get(utf8(k)))).toBe(v); // its own view
      // Inside the skew window the v1 session renews through the owner and keeps reading its view.
      clock.advance(sess.expiresAt - sess.grant.skewMs + 10 - clock.now());
      for (const [k, v] of before) expect(str(yield* sess.get(utf8(k)))).toBe(v);
      expect(sess.stats.renewals).toBeGreaterThan(0);
      yield* sess.close();
      // A v1 session that may not renew fails explicitly once expired.
      const fixed = yield* v1Reader(() => e).open(0, { autoRenew: false }).pipe(Effect.flip);
      expect(fixed._tag).toBe("Unavailable"); // after activation even opening is refused
      yield* checkAll(getNew(e), oracle);
    }),
  );

  it.live("activation racing v1 lease requests: each either gets a complete pre-activation view or is refused", () =>
    Effect.gen(function* () {
      const { open } = setup();
      const oracle = new Map<string, string | null>();
      const e = yield* open();
      yield* fill(e, 0, 30, oracle);
      yield* e.flush();
      const results = yield* Effect.all(
        [
          ...Array.from({ length: 8 }, () => Effect.exit(e.acquireReadLease({ shared: false }))),
          e.activateRunFormat().pipe(Effect.map((x) => x.gen), Effect.exit),
          ...Array.from({ length: 8 }, () => Effect.exit(e.acquireReadLease({ shared: false }))),
        ],
        { concurrency: "unbounded" },
      );
      const act = results[8] as Exit.Exit<number, unknown>;
      const actGen = Exit.isSuccess(act) ? act.value : -1;
      expect(actGen).toBeGreaterThan(0);
      let ok = 0;
      let refused = 0;
      for (const [i, r] of results.entries()) {
        if (i === 8) continue;
        const x = r as Exit.Exit<{ gen: number; view: object }, { _tag?: string }>;
        if (Exit.isSuccess(x)) {
          const g = x.value;
          expect(g.gen).toBeLessThan(actGen);
          expect(g.view).toHaveProperty("l1");
          ok++;
        } else {
          expect((x.cause.reasons[0] as { error?: { _tag?: string } }).error?._tag).toBe("IncompatibleFormat");
          refused++;
        }
      }
      expect(ok + refused).toBe(16);
      // Whatever the interleaving, nothing after the activation reaches a v1 reader.
      expect(yield* tagOf(e.acquireReadLease({ shared: false }))).toBe("IncompatibleFormat");
      expect(yield* tagOf(e.acquireReadLease({}))).toBe("IncompatibleFormat");
    }),
  );

  it.live("a stale writer (v1 or a pre-activation incarnation) cannot publish against an activated shard", () =>
    Effect.gen(function* () {
      const { open, openV1 } = setup();
      const oracle = new Map<string, string | null>();
      const old = yield* openV1();
      yield* fill(old, 0, 10, oracle);
      const stale = yield* open(); // fences `old`
      const e = yield* open(); // fences `stale`
      yield* e.activateRunFormat();
      yield* fill(e, 10, 10, oracle);
      expect(yield* failed(old.write([put("k/001", "zombie")]))).toBe(true);
      expect(yield* failed(stale.write([put("k/001", "zombie")]))).toBe(true);
      expect(yield* failed(openV1())).toBe(true);
      yield* checkAll(getNew(e), oracle);
    }),
  );

  it.live("crash before vs after the activation commit: before, still v1 (v1 can open); after (reply lost), the new owner sees v2", () =>
    Effect.gen(function* () {
      const { mem, open, openV1 } = setup();
      const oracle = new Map<string, string | null>();
      const e = yield* open();
      yield* fill(e, 0, 10, oracle);
      // skip: 1 lets the claim commit through; the crash hits the activation commit.
      const before = faultStore(mem).add({ op: "putIfAbsent", keyIncludes: "/commit/", phase: "before", action: "crash", skip: 1 });
      const e1 = yield* open(before);
      expect(yield* failed(e1.activateRunFormat())).toBe(true);
      const v1 = yield* openV1();
      yield* checkAll(getV1(v1), oracle);
      const after = faultStore(mem);
      const e2 = yield* open(after);
      after.add({ op: "putIfAbsent", keyIncludes: "/commit/", phase: "after", action: "crash" });
      expect(yield* failed(e2.activateRunFormat())).toBe(true);
      const e3 = yield* open();
      expect(e3.state.v).toBe(2);
      yield* checkAll(getNew(e3), oracle);
      expect(yield* failed(openV1())).toBe(true);
    }),
  );

  it.live("compaction above a deeper run keeps tombstones, and such jobs refuse v1 compaction workers", () =>
    Effect.gen(function* () {
      const { mem, open, compact } = setup();
      const e = yield* open();
      yield* e.write([put("k/a", "old"), put("k/b", "old"), put("k/c", "old")]);
      yield* e.flush();
      yield* compact(e);
      yield* e.activateRunFormat();
      yield* e.moveTables({ ids: e.state.runs[0]!.tables.map((t) => t.id), toLevel: 2 });
      expect(e.state.runs.map((r) => r.level)).toEqual([2]);
      yield* e.write([del("k/a"), put("k/b", "new")]);
      yield* e.flush();
      const job = e.planCompaction(true)!;
      expect(job.bottommost).toBe(false);
      const msg = ShardEngine.message(job);
      // A v1 worker registers without capabilities: refused before it does any work.
      const v1 = yield* runCompactionV1(mem as never, msg as never, { register: (j, t, a) => Effect.sync(() => e.registerAttempt(j, t, a)), install: (j, t, a, o) => e.installCompaction(j, t, a, o as never) });
      expect(v1.result).toMatchObject({ status: "rejected-before-start" });
      expect((v1.result as { reason: string }).reason).toMatch(/IncompatibleFormat/);
      const ok = yield* runCompaction(mem, msg, { register: (j, t, a, c) => Effect.sync(() => e.registerAttempt(j, t, a, c)), install: (j, t, a, o) => e.installCompaction(j, t, a, o) });
      expect(ok.result.status).toBe("installed");
      expect(e.state.runs.map((r) => r.level)).toEqual([1, 2]);
      expect(str((yield* e.get(utf8("k/a"))).value)).toBeNull(); // the tombstone still hides L2's version
      expect(str((yield* e.get(utf8("k/b"))).value)).toBe("new");
      expect(str((yield* e.get(utf8("k/c"))).value)).toBe("old");
    }),
  );

  it.live("invalid run changes are refused before publication (moves up, overlap, recency)", () =>
    Effect.gen(function* () {
      const { open, compact } = setup();
      const e = yield* open();
      yield* e.write(Array.from({ length: 40 }, (_, i) => put(`k/${String(i).padStart(3, "0")}`, "x")));
      yield* e.flush();
      yield* compact(e);
      expect(yield* tagOf(e.moveTables({ ids: [e.state.runs[0]!.tables[0]!.id], toLevel: 2 }))).toBe("IncompatibleFormat"); // format 1
      yield* e.activateRunFormat();
      const l1 = e.state.runs[0]!.tables;
      yield* e.moveTables({ ids: [l1[0]!.id], toLevel: 3 });
      // Moving the rest of L1 to level 2 is fine (no overlap with level 3's table)...
      yield* e.moveTables({ ids: l1.slice(1).map((t) => t.id), toLevel: 2 });
      // ...but nothing may move up, and new L0 data may not jump below newer runs it overlaps.
      expect(yield* tagOf(e.moveTables({ ids: [l1[0]!.id], toLevel: 2 }))).toBe("InvalidRequest");
      yield* e.write([put("k/005", "newer")]);
      yield* e.flush();
      expect(yield* tagOf(e.moveTables({ ids: [e.state.l0[0]!.id], toLevel: 3 }))).toBe("InvalidRequest");
      expect(str((yield* e.get(utf8("k/005"))).value)).toBe("newer");
    }),
  );
});

describe("format property test (oracle): random histories across activation, moves, compaction, restarts and GC", () => {
  for (let seed = 1; seed <= 12; seed++)
    it.live(`seed ${seed}`, () =>
      Effect.gen(function* () {
        const { clock, open, compact, v2Reader } = setup();
        let s = seed * 7919;
        const r = () => (s = (s * 16807) % 2147483647) / 2147483647;
        const oracle = new Map<string, string | null>();
        let e = yield* open();
        let activated = false;
        for (let step = 0; step < 40; step++) {
          const x = r();
          if (x < 0.45) {
            const batch = new Map<string, string | null>(); // one op per key
            for (let j = 0; j < 4; j++) batch.set(`k/${String(Math.floor(r() * 50)).padStart(3, "0")}`, r() < 0.25 ? null : `s${step}-${j}`);
            yield* e.write([...batch].map(([k, v]) => (v === null ? del(k) : put(k, v))));
            for (const [k, v] of batch) oracle.set(k, v);
          } else if (x < 0.6) yield* e.flush();
          else if (x < 0.72) yield* compact(e);
          else if (x < 0.78 && !activated) {
            yield* e.activateRunFormat();
            activated = true;
          } else if (x < 0.88 && activated) {
            // Move a random table one or two levels down when valid (the validator decides).
            const all = e.state.runs.flatMap((run) => run.tables.map((t) => ({ t, level: run.level })));
            const pick = all[Math.floor(r() * all.length)];
            if (pick) yield* Effect.exit(e.moveTables({ ids: [pick.t.id], toLevel: pick.level + 1 + Math.floor(r() * 2) }));
          } else if (x < 0.94) e = yield* open(); // restart (the old incarnation is fenced)
          else {
            clock.advance(2_000);
            yield* e.gc({ orphans: false });
          }
        }
        for (const [k, v] of oracle) expect([k, str((yield* e.get(utf8(k))).value)]).toEqual([k, v]);
        const sess = yield* v2Reader(() => e).open(0);
        expect(grantRuns(sess.grant.view).length).toBe(e.state.runs.length);
        for (const [k, v] of oracle) expect([k, str(yield* sess.get(utf8(k)))]).toEqual([k, v]);
        yield* sess.close();
        const reopened = yield* open();
        for (const [k, v] of oracle) expect([k, str((yield* reopened.get(utf8(k))).value)]).toEqual([k, v]);
      }),
    );
});
