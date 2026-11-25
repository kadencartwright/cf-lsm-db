/**
 * Database lifecycle: reader leases vs GC, fenced metadata-history reclamation,
 * consumer cursors, opt-in retention, and R2-only recovery afterwards.
 * Runs the real engine on a memory store (+ fault injection) with a fake clock.
 */
import { describe, expect, it } from "@effect/vitest";
import { Deferred, Effect, Fiber } from "effect";
import { fromUtf8, utf8 } from "../../src/core/bytes.ts";
import { readChanges } from "../../src/core/changes.ts";
import { runCompaction } from "../../src/core/compactor.ts";
import { grantRuns, ShardEngine } from "../../src/core/engine.ts";
import { isSlateError } from "../../src/core/errors.ts";
import { keys, loadChain } from "../../src/core/manifest.ts";
import { collect } from "../../src/core/pull.ts";
import { type LeasePort, SnapshotReader } from "../../src/core/reader.ts";
import { countingStore, faultStore, memStore, type ObjectStoreShape } from "../../src/core/store.ts";
import { RangeCache } from "../../src/core/tables.ts";
import type { EngineConfig, Op } from "../../src/core/types.ts";
import { FakeClock, smallConfig } from "../support/model.ts";

const put = (k: string, v: string): Op => ({ kind: "put", key: utf8(k), value: utf8(v) });
const str = (b: Uint8Array | null | undefined) => (b ? fromUtf8(b) : null);
const tagOf = <A, E>(e: Effect.Effect<A, E>) => Effect.flip(e).pipe(Effect.map((x) => (x as { _tag?: string })._tag));

function setup(over: Partial<EngineConfig> = {}) {
  const clock = new FakeClock(1_000_000);
  const mem = memStore(clock.now);
  const cfg = smallConfig({ gcGraceMs: 1_000, clockSkewMs: 100, readerLeaseTtlMs: 10_000, historyRetainMs: 20_000, historyGcEveryGens: 1 << 30, ...over });
  /** Engines live until the test's scope closes (old owners stay around as zombies, as in production). */
  const open = (store: ObjectStoreShape = mem, hints: number[] = []) => ShardEngine.open({ store, shard: 0, config: cfg, clock: clock.now, cache: new RangeCache(0), checkpointHints: hints });
  const port = (get: () => ShardEngine): LeasePort => ({
    acquire: (_s, o) => get().acquireReadLease(o),
    renew: (_s, id, ttl) => get().renewReadLease(id, ttl),
    release: (_s, id) => get().releaseReadLease(id),
  });
  const reader = (get: () => ShardEngine, cache = new RangeCache(0)) => new SnapshotReader(mem, { maxManifestAgeMs: 0, clock: clock.now, leases: port(get) as LeasePort<unknown> }, cache);
  return { clock, mem, cfg, open, reader };
}

const compact = (e: ShardEngine, store: ObjectStoreShape) =>
  Effect.gen(function* () {
    const job = e.planCompaction(true);
    if (!job) return null;
    return yield* runCompaction(store, ShardEngine.message(job), {
      register: (j, t, a) => Effect.sync(() => e.registerAttempt(j, t, a)),
      install: (j, t, a, o) => e.installCompaction(j, t, a, o),
    });
  });

const fill = (e: ShardEngine, prefix: string, n: number, from = 0) =>
  Effect.gen(function* () {
    for (let i = from; i < from + n; i++) yield* e.write([put(`${prefix}${String(i).padStart(4, "0")}`, `v${i}`)]);
  });

describe("reader leases", () => {
  it.live("protect a leased view from GC through compaction; expiry fails loudly; GC resumes after expiry", () =>
    Effect.gen(function* () {
      const { clock, mem, open, reader } = setup();
      const e = yield* open();
      yield* fill(e, "a/", 40);
      yield* e.flush();
      yield* fill(e, "a/", 40, 40);
      yield* e.flush();
      const sess = yield* reader(() => e).open(0, { autoRenew: false });
      const leasedTables = [...sess.grant.view.l0, ...grantRuns(sess.grant.view).flat()].map((t) => t.key);
      expect(leasedTables.length).toBe(2);
      // Compaction retires the leased tables after the lease generation.
      expect((yield* compact(e, mem))?.result.status).toBe("installed");
      yield* fill(e, "a/", 5, 100); // the current view moves on
      clock.advance(5_000); // past gcGraceMs, within the lease
      yield* e.gc({ orphans: false }); // collects the pre-lease WALs, not the leased tables
      expect(e.metrics.gcLeaseBlocked).toBeGreaterThan(0);
      for (const k of leasedTables) expect(yield* mem.head(k)).not.toBeNull();
      // The leased session still reads its own (older) view from the protected files.
      expect(str(yield* sess.get(utf8("a/0039")))).toBe("v39");
      expect(str(yield* sess.get(utf8("a/0100")))).toBeNull(); // written after the lease
      // Past expiry (minus skew) the session refuses to read rather than risk a collected view.
      clock.advance(4_950);
      expect(yield* tagOf(sess.get(utf8("a/0001")))).toBe("LeaseExpired");
      // GC still waits for expiry + skew, then collects.
      expect((yield* e.gc({ orphans: false })).retiredDeleted).toBe(0);
      for (const k of leasedTables) expect(yield* mem.head(k)).not.toBeNull();
      clock.advance(200);
      expect((yield* e.gc({ orphans: false })).retiredDeleted).toBeGreaterThan(0);
      for (const k of leasedTables) expect(yield* mem.head(k)).toBeNull();
    }),
  );

  it.live("a paused read auto-renews while the lease is live, and must reopen once it has expired", () =>
    Effect.gen(function* () {
      const { clock, open, reader } = setup();
      const e = yield* open();
      yield* fill(e, "p/", 30);
      yield* e.flush();
      const sess = yield* reader(() => e).open(0, { autoRenew: true });
      const page1 = yield* sess.scan({ start: utf8("p/"), limit: 10 });
      expect(page1.items.length).toBe(10);
      clock.advance(9_950); // inside the skew window: the next fetch renews first
      const page2 = yield* sess.scan({ start: utf8("p/0010"), limit: 10 });
      expect(page2.items.map((x) => fromUtf8(x.key))[0]).toBe("p/0010");
      expect(sess.stats.renewals).toBe(1);
      clock.advance(30_000); // paused far beyond the renewed lease
      expect(yield* tagOf(sess.scan({ start: utf8("p/0020"), limit: 10 }))).toBe("LeaseExpired");
      // Reopen = new lease, current view.
      const again = yield* reader(() => e).open(0);
      expect((yield* again.scan({ start: utf8("p/0020"), limit: 10 })).items.length).toBe(10);
    }),
  );

  it.live("a session checks its lifetime on every read, even when RAM holds every byte", () =>
    Effect.gen(function* () {
      const { clock, open, reader } = setup();
      const e = yield* open();
      yield* fill(e, "r/", 20);
      yield* e.flush();
      yield* fill(e, "r/", 5, 100); // an unflushed WAL tail too
      const r = reader(() => e, new RangeCache(1 << 20));
      const sess = yield* r.open(0, { autoRenew: false });
      expect(str(yield* sess.get(utf8("r/0007")))).toBe("v7");
      expect(str(yield* sess.get(utf8("r/0101")))).toBe("v101");
      const fetched = sess.stats.guardChecks;
      expect(str(yield* sess.get(utf8("r/0007")))).toBe("v7"); // RAM answers, the lease is still checked
      expect(sess.stats.guardChecks).toBe(fetched + 1);
      clock.advance(10_000);
      expect(yield* tagOf(sess.get(utf8("r/0007")))).toBe("LeaseExpired");
      expect(yield* tagOf(sess.scan({ start: utf8("r/"), limit: 5 }))).toBe("LeaseExpired");
      // A closed session refuses too.
      const s2 = yield* r.open(0);
      expect(str(yield* s2.get(utf8("r/0003")))).toBe("v3");
      yield* s2.close();
      expect(yield* tagOf(s2.get(utf8("r/0003")))).toBe("LeaseExpired");
      // Auto-renewing sessions renew on a RAM-answered read near expiry instead of failing.
      const s3 = yield* r.open(0, { autoRenew: true });
      expect(str(yield* s3.get(utf8("r/0004")))).toBe("v4");
      clock.advance(9_950);
      expect(str(yield* s3.get(utf8("r/0004")))).toBe("v4");
      expect(s3.stats.renewals).toBe(1);
    }),
  );

  it.live("leases are persisted: a replacement owner adopts them, and crashed readers simply expire", () =>
    Effect.gen(function* () {
      const { clock, mem, open, reader } = setup();
      const e1 = yield* open();
      yield* fill(e1, "o/", 30);
      yield* e1.flush();
      yield* fill(e1, "o/", 30, 30);
      yield* e1.flush();
      let cur = e1;
      const sess = yield* reader(() => cur).open(0, { autoRenew: true });
      // The owner is replaced (crash / migration). The lease lives in the chain.
      const e2 = yield* open();
      cur = e2;
      expect(e2.state.readers.map((x) => x.id)).toContain(sess.grant.id);
      const leasedTables = [...sess.grant.view.l0, ...grantRuns(sess.grant.view).flat()].map((t) => t.key);
      expect((yield* compact(e2, mem))?.result.status).toBe("installed");
      clock.advance(9_950);
      yield* e2.gc({ orphans: false });
      for (const k of leasedTables) expect(yield* mem.head(k)).not.toBeNull();
      // The reader renews against the NEW owner and keeps reading its protected view.
      expect(str(yield* sess.get(utf8("o/0005")))).toBe("v5");
      expect(sess.stats.renewals).toBe(1);
      // A reader that crashes never releases; its lease expires and GC proceeds.
      clock.advance(10_200);
      expect((yield* e2.gc({ orphans: false })).retiredDeleted).toBeGreaterThan(0);
      for (const k of leasedTables) expect(yield* mem.head(k)).toBeNull();
      // The old owner is fenced and cannot grant leases.
      const x = yield* Effect.flip(e1.acquireReadLease({ shared: false }));
      expect(isSlateError(x)).toBe(true);
    }),
  );

  it.live("snapshot reads hold a lease whose view contains the snapshot; reader-only clients never write", () =>
    Effect.gen(function* () {
      const { clock, mem, open, reader } = setup();
      const e = yield* open();
      yield* e.write([put("s/k", "old")]);
      const snap = yield* e.createSnapshot(60_000);
      yield* e.write([put("s/k", "new")]);
      yield* e.flush();
      yield* e.write([put("s/k", "newer")]);
      yield* e.flush();
      yield* compact(e, mem);
      const ro = reader(() => e);
      expect(str((yield* ro.getAt(0, snap.id, utf8("s/k"))).result)).toBe("old");
      expect(str((yield* ro.getPublished(0, utf8("s/k"))).value)).toBe("newer");
      clock.advance(61_000);
      expect(yield* tagOf(ro.getAt(0, snap.id, utf8("s/k")))).toBe("SnapshotExpired");
    }),
  );

  it.live("amortizes lease metadata writes (measured)", () =>
    Effect.gen(function* () {
      const { mem, reader, cfg } = setup({ readerLeaseTtlMs: 60_000 });
      const counting = countingStore(mem);
      const e = yield* ShardEngine.open({ store: counting, shard: 0, config: cfg, cache: new RangeCache(0) });
      yield* fill(e, "m/", 20);
      yield* e.flush();
      const before = { ...counting.counts };
      const commitsBefore = e.metrics.commits;
      const r = reader(() => e);
      const N = 500;
      for (let i = 0; i < N; i++) {
        const s = yield* r.open(0);
        yield* s.get(utf8(`m/${String(i % 20).padStart(4, "0")}`));
        yield* s.close();
        if (i % 50 === 0) yield* e.write([put(`m/x${i}`, "w")]); // concurrent writes move the head
      }
      const leaseCommits = e.metrics.leaseCommits;
      const writeCommits = e.metrics.commits - commitsBefore - leaseCommits;
      const putIfAbsent = counting.counts.putIfAbsent - before.putIfAbsent;
      console.log(JSON.stringify({ measurement: "reader-lease-amortization", reads: N, leaseCommits, shares: e.metrics.leaseShares, writeCommits, commitPutsTotal: putIfAbsent }));
      // One persisted lease per ~ttl/2 of wall time (real clock here: all within one ttl).
      expect(leaseCommits).toBeLessThanOrEqual(2);
      expect(e.metrics.leaseShares).toBeGreaterThanOrEqual(N - 2);
    }),
  );
});

describe("metadata history reclamation (fenced floor)", () => {
  it.live("reclaims commit/checkpoint history behind a durable checkpoint; recovery from R2 alone still works", () =>
    Effect.gen(function* () {
      const { clock, mem, open } = setup({ checkpointEvery: 8 });
      const e = yield* open();
      for (let i = 0; i < 60; i++) yield* e.write([put(`h/${i % 7}`, `v${i}`)], `req-${i}`);
      yield* e.flush();
      yield* e.checkpointNow();
      const slotsBefore = (yield* mem.list(keys.commitPrefix(0))).objects.length;
      clock.advance(30_000);
      yield* e.write([put("h/x", "late")], "req-late");
      const r = yield* e.reclaimHistory();
      expect(r.floor).toBeGreaterThan(1);
      expect(r.deleted).toBeGreaterThan(0);
      const slotsAfter = (yield* mem.list(keys.commitPrefix(0))).objects.map((o) => o.key);
      expect(slotsAfter.length).toBeLessThan(slotsBefore);
      expect(slotsAfter.every((k) => k >= keys.commit(0, r.floor))).toBe(true);
      // Fresh recovery with no hints and no local state: R2 alone.
      const e2 = yield* open(mem, []);
      expect(str((yield* e2.get(utf8("h/3"))).value)).toBe("v59");
      expect(str((yield* e2.get(utf8("h/x"))).value)).toBe("late");
      // Dedupe receipts survive reclamation (they live in WALs / receipt segments, not history).
      expect((yield* e2.write([put("h/x", "late")], "req-late")).deduplicated).toBe(true);
      expect((yield* e2.write([put("h/3", "v59")], "req-59")).deduplicated).toBe(true);
    }),
  );

  it.live("a stalled publisher resuming after its slot was reclaimed is fenced; fresh recovery ignores its garbage slot", () =>
    Effect.gen(function* () {
      const { clock, mem, open } = setup({ checkpointEvery: 4 });
      const fs = faultStore(mem);
      const a = yield* open(fs);
      yield* a.write([put("z/1", "a1")]);
      const g = yield* Deferred.make<void>();
      let paused = false;
      const staleGen = a.state.gen + 1;
      fs.add({ op: "putIfAbsent", keyIncludes: keys.commit(0, staleGen), phase: "before", action: "pause", gate: g, onFire: () => (paused = true) });
      const stale = yield* Effect.forkChild(Effect.flip(a.write([put("z/2", "STALE")])));
      while (!paused) yield* Effect.sleep(1);
      // A new owner takes over (slot staleGen = its claim), writes, checkpoints, and later reclaims history.
      const b = yield* open(mem);
      for (let i = 0; i < 20; i++) yield* b.write([put(`z/b${i}`, `b${i}`)]);
      yield* b.checkpointNow();
      clock.advance(30_000);
      yield* b.write([put("z/b-late", "x")]);
      yield* b.checkpointNow();
      const rec = yield* b.reclaimHistory();
      expect(rec.floor).toBeGreaterThan(staleGen);
      expect(yield* mem.head(keys.commit(0, staleGen))).toBeNull();
      // The stalled publisher resumes: its create-if-absent now SUCCEEDS on the reclaimed slot...
      yield* Deferred.succeed(g, undefined);
      // ...but it re-checks the floor before acknowledging, and is fenced.
      expect((yield* Fiber.join(stale))._tag).toBe("Fenced");
      expect(a.metrics.historyFloorChecks).toBe(1);
      expect(yield* mem.head(keys.commit(0, staleGen))).not.toBeNull(); // the garbage slot exists
      // A fresh R2-only recovery starts at/above the floor and never sees the stale write.
      const c = yield* open(mem, []);
      expect(str((yield* c.get(utf8("z/2"))).value)).toBeNull();
      expect(str((yield* c.get(utf8("z/b19"))).value)).toBe("b19");
      expect((yield* loadChain(mem, 0)).floor).toBe(rec.floor);
      // The next reclamation pass removes the garbage slot below the floor.
      clock.advance(30_000);
      yield* c.write([put("z/c", "c")]);
      yield* c.checkpointNow();
      yield* c.reclaimHistory();
      expect(yield* mem.head(keys.commit(0, staleGen))).toBeNull();
    }),
  );

  it.live("an ambiguous commit (response lost) reconciles by content after history reclamation", () =>
    Effect.gen(function* () {
      const { clock, mem, open } = setup({ checkpointEvery: 4 });
      const e = yield* open(mem);
      for (let i = 0; i < 12; i++) yield* e.write([put(`q/${i}`, "v")]);
      yield* e.checkpointNow();
      clock.advance(30_000);
      yield* e.write([put("q/late", "v")]);
      yield* e.checkpointNow();
      yield* e.reclaimHistory();
      const fs = faultStore(mem);
      const e2 = yield* open(fs);
      fs.add({ op: "putIfAbsent", keyIncludes: "/commit/", phase: "after", action: "error" });
      const r = yield* e2.write([put("q/amb", "x")], "amb-1");
      expect(r.deduplicated).toBe(false);
      expect(e2.metrics.ambiguousRetries).toBeGreaterThan(0);
      const e3 = yield* open(mem, []);
      expect(str((yield* e3.get(utf8("q/amb"))).value)).toBe("x");
      expect((yield* e3.write([put("q/amb", "x")], "amb-1")).deduplicated).toBe(true);
    }),
  );
});

describe("consumer cursors and retention", () => {
  const compactAll = (e: ShardEngine, mem: ObjectStoreShape, force: boolean, max = 10) =>
    Effect.gen(function* () {
      let guard = 0;
      while (e.planCompaction(force) && guard++ < max) {
        const j = e.activeJob()!;
        yield* runCompaction(mem, ShardEngine.message(j), { register: (a, b, c) => Effect.sync(() => e.registerAttempt(a, b, c)), install: (a, b, c, d) => e.installCompaction(a, b, c, d) });
      }
    });

  it.live("live KV values survive compaction + GC regardless of consumer progress (no policy)", () =>
    Effect.gen(function* () {
      const { clock, mem, open } = setup();
      const e = yield* open();
      yield* e.registerCursor("indexer", { from: 0 });
      yield* fill(e, "doc/", 50);
      yield* e.flush();
      const plan = (yield* e.consumerPlan("indexer"))!;
      expect((yield* collect(readChanges(mem, plan))).items.length).toBe(50);
      yield* e.advanceCursor("indexer", plan.from, plan.upTo, "batch-1");
      yield* fill(e, "doc/", 10, 50);
      yield* e.flush();
      yield* compact(e, mem);
      clock.advance(10_000);
      yield* e.gc();
      for (const i of [0, 25, 49, 59]) expect(str((yield* e.get(utf8(`doc/${String(i).padStart(4, "0")}`))).value)).toBe(`v${i}`);
      expect(e.state.cursors.indexer!.seq).toBe(50);
    }),
  );

  it.live("a pinning cursor keeps every unread change through compaction", () =>
    Effect.gen(function* () {
      const run = (withCursor: boolean) =>
        Effect.gen(function* () {
          const { mem, open } = setup();
          const e = yield* open();
          if (withCursor) yield* e.registerCursor("cdc");
          for (let i = 0; i < 5; i++) {
            yield* e.write([put("k", `v${i}`)]);
            yield* e.flush();
          }
          yield* compact(e, mem);
          const tables = [...e.state.l0, ...e.state.runs.flatMap((r) => r.tables)];
          return (yield* collect(readChanges(mem, { from: 1, upTo: e.state.flushedSeq, tables }))).items.length;
        });
      expect(yield* run(true)).toBe(5);
      expect(yield* run(false)).toBe(1);
    }),
  );

  it.live("opt-in retention evicts only its prefix, only through its cursor, never what a snapshot can see; dedupe survives", () =>
    Effect.gen(function* () {
      const { clock, mem, open } = setup();
      const e = yield* open();
      yield* e.registerCursor("export", { from: 0 });
      yield* e.setRetentionPolicy({ id: "ev-tail", prefix: utf8("ev/"), cursor: "export" });
      for (let i = 0; i < 10; i++) yield* e.write([put(`ev/${i}`, `e${i}`), put(`ev/${i}x`, "y")], `ev-req-${i}`);
      const snap = yield* e.createSnapshot(60_000); // sees ev/0..9
      for (let i = 10; i < 30; i++) yield* e.write([put(`ev/${i}`, `e${i}`)], `ev-req-${i}`);
      for (let i = 0; i < 30; i++) yield* e.write([put(`kv/${i}`, `k${i}`)]);
      yield* e.flush();
      const plan = (yield* e.consumerPlan("export"))!;
      // Only advance through the ev/ writes (seq 30): kv/ writes are after, but policy is prefix scoped anyway.
      yield* e.advanceCursor("export", plan.from, 30, "snap-1");
      yield* compact(e, mem);
      // Retention compaction rewrites L1 when the cursor allows.
      yield* compactAll(e, mem, false, 100);
      const evLeft = (yield* e.scan({ start: utf8("ev/"), end: utf8("ev0"), limit: 1000 })).items.map((x) => fromUtf8(x.key));
      // ev/0..9 (+x) were visible to the snapshot: retained. ev/10..29 evicted.
      expect(evLeft.sort()).toEqual([...Array(10).keys()].flatMap((i) => [`ev/${i}`, `ev/${i}x`]).sort());
      expect((yield* e.scan({ start: utf8("kv/"), end: utf8("kv0"), limit: 1000 })).items.length).toBe(30);
      const r = yield* e.acquireReadLease();
      expect(r.snapshots.map((s) => s.id)).toContain(snap.id);
      // Dedupe receipts are independent of the data: retries are still recognized.
      expect((yield* e.write([put("ev/15", "e15")], "ev-req-15")).deduplicated).toBe(true);
      // Once the snapshot is gone, the remaining evictable versions go too.
      yield* e.releaseSnapshot(snap.id);
      clock.advance(1);
      yield* e.write([put("kv/late", "x")]);
      yield* e.flush();
      yield* e.advanceCursor("export", 31, e.state.flushedSeq, "snap-2");
      yield* compactAll(e, mem, true);
      expect((yield* e.scan({ start: utf8("ev/"), end: utf8("ev0"), limit: 1000 })).items.length).toBe(0);
      expect((yield* e.scan({ start: utf8("kv/"), end: utf8("kv0"), limit: 1000 })).items.length).toBe(31);
    }),
  );

  it.live("change reads include the unflushed tail and respect seq bounds", () =>
    Effect.gen(function* () {
      const { open } = setup();
      const e = yield* open();
      yield* fill(e, "t/", 10);
      yield* e.flush();
      yield* fill(e, "t/", 5, 10); // seq 11..15 unflushed
      const r = yield* e.changes({ from: 8, to: 13 });
      expect(r.items.map((x) => x.seq).sort((a, b) => a - b)).toEqual([8, 9, 10, 11, 12, 13]);
      const page = yield* e.changes({ from: 1, to: 15, limit: 4 });
      expect(page.items.length).toBe(4);
      expect(page.more).toBe(true);
      const rest = yield* e.changes({ from: 1, to: 15, after: page.items[3]!.key, limit: 100 });
      expect(page.items.length + rest.items.length).toBe(15);
    }),
  );
});
