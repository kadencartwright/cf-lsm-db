/**
 * Lifecycle overhead measurements (in-process engine on a counting in-memory
 * store, fake clock): what reader leases, history reclamation and recovery cost
 * in object-store operations. Results → results/lifecycle.json.
 *
 *   pnpm --filter @slate/lsm-r2-db lifecycle-bench
 */
import { join, resolve } from "node:path";
import { Console, Effect, FileSystem } from "effect";
import { runCompaction } from "../src/core/compactor.ts";
import { RangeCache } from "../src/core/tables.ts";
import { type CountingStore, countingStore, defaultConfig, keys, memStore, type ObjectStoreShape, ShardEngine, SnapshotReader, utf8 } from "../src/index.ts";
import { runLocal } from "./local.ts";

const clock = { t: 1_800_000_000_000, now: () => clock.t };
const cfg = { ...defaultConfig, groupDelayMs: 0, checkpointEvery: 64, flushBytes: 256 * 1024, historyRetainMs: 3600_000, readerLeaseTtlMs: 60_000, gcGraceMs: 120_000, historyGcEveryGens: 1 << 30 };
const out: Record<string, unknown> = {};
const snap = (c: CountingStore) => ({ classA: c.counts.classA, classB: c.counts.classB, deletes: c.counts.deletedKeys });
const diff = (a: ReturnType<typeof snap>, b: ReturnType<typeof snap>) => ({ classA: b.classA - a.classA, classB: b.classB - a.classB, deletes: b.deletes - a.deletes });
const count = (s: ObjectStoreShape, prefix: string) =>
  Effect.gen(function* () {
    let n = 0;
    let cursor: string | undefined;
    do {
      const p = yield* s.list(prefix, cursor ? { cursor } : {});
      n += p.objects.length;
      cursor = p.cursor;
    } while (cursor);
    return n;
  });
const open = (store: ObjectStoreShape, shard: number, config = cfg) => ShardEngine.open({ store, shard, config, clock: clock.now, cache: new RangeCache(0) });
const put = (k: string, v: string) => ({ kind: "put" as const, key: utf8(k), value: utf8(v) });
const ms = (t0: number) => +(performance.now() - t0).toFixed(1);

// ---- 1. reader leases: shared (amortized) vs dedicated, under a steady write stream ----
const readerLeases = (shared: boolean) =>
  Effect.scoped(
    Effect.gen(function* () {
      const mem = memStore(clock.now);
      const c = countingStore(mem);
      const e = yield* open(c, 0);
      for (let i = 0; i < 200; i++) yield* e.write([put(`k/${i}`, "v")]);
      yield* e.flush();
      const reader = new SnapshotReader(
        mem,
        { maxManifestAgeMs: 0, clock: clock.now, leases: { acquire: (_s, o) => e.acquireReadLease({ ...o, shared }), renew: (_s, id, t) => e.renewReadLease(id, t), release: (_s, id) => e.releaseReadLease(id) } },
        new RangeCache(8 << 20),
      );
      const s0 = snap(c);
      const commits0 = e.metrics.commits;
      const READS = 10_000;
      // 10k reads over 10 simulated minutes, with a write every 20 reads (~ 8 writes/s).
      for (let i = 0; i < READS; i++) {
        const s = yield* reader.open(0);
        yield* s.get(utf8(`k/${i % 200}`));
        yield* s.close();
        clock.t += 60;
        if (i % 20 === 0) yield* e.write([put(`w/${i}`, "x")]);
      }
      const d = diff(s0, snap(c));
      out[`readerLeases_${shared ? "shared" : "dedicated"}`] = { reads: READS, simulatedMinutes: (READS * 60) / 60_000, leaseCommits: e.metrics.leaseCommits, leaseShares: e.metrics.leaseShares, writeCommits: e.metrics.commits - commits0 - e.metrics.leaseCommits, ownerClassA: d.classA, leaseClassAPerRead: +(e.metrics.leaseCommits / READS).toFixed(5), note: "each lease commit = 1 create-if-absent commit slot (Class A); data reads are served by the reader's range cache" };
    }),
  );

// ---- 2. history: growth, reclamation cost, recovery cost before/after ----
const history = Effect.scoped(
  Effect.gen(function* () {
    const mem = memStore(clock.now);
    const c = countingStore(mem);
    const e = yield* open(c, 1);
    for (let i = 0; i < 5000; i++) {
      yield* e.write([put(`h/${i % 500}`, `v${i}`)], `r${i}`);
      clock.t += 1000; // 5000 s ≈ 83 min of history
    }
    yield* e.flush();
    yield* e.checkpointNow();
    const slotsBefore = yield* count(mem, keys.commitPrefix(1));
    const ckptsBefore = yield* count(mem, keys.ckptPrefix(1));
    const r0 = snap(c);
    const t0 = performance.now();
    const fresh0 = yield* open(c, 1);
    const recoverBefore = { ms: ms(t0), ...diff(r0, snap(c)), replayed: fresh0.metrics.recovery.replayedRecords };
    const g0 = snap(c);
    const rec = yield* fresh0.reclaimHistory({ maxDeletes: 1_000_000 });
    const reclaimCost = diff(g0, snap(c));
    const slotsAfter = yield* count(mem, keys.commitPrefix(1));
    const r1 = snap(c);
    const t1 = performance.now();
    const fresh1 = yield* open(c, 1);
    const recoverAfter = { ms: ms(t1), ...diff(r1, snap(c)), replayed: fresh1.metrics.recovery.replayedRecords };
    // Stale-publisher check cost: a publisher idle for > historyRetainMs pays one LIST on its next commit.
    clock.t += 2 * 3600_000;
    const p0 = snap(c);
    yield* fresh1.write([put("late", "x")]);
    const lateCommit = diff(p0, snap(c));
    const p1 = snap(c);
    yield* fresh1.write([put("late2", "x")]);
    const steadyCommit = diff(p1, snap(c));
    out.history = { writes: 5000, simulatedMinutes: 83, commitSlotsBefore: slotsBefore, checkpointsBefore: ckptsBefore, floor: rec.floor, deleted: rec.deleted, commitSlotsAfter: slotsAfter, reclaimCost, recoverBefore, recoverAfter, commitAfterLongIdle: lateCommit, steadyStateCommit: steadyCommit, floorChecks: fresh1.metrics.historyFloorChecks };
  }),
);

// ---- 3. retained storage while a long reader lease pins retired tables ----
const pinnedStorage = Effect.scoped(
  Effect.gen(function* () {
    const mem = memStore(clock.now);
    const e = yield* open(mem, 2, { ...cfg, l0CompactTrigger: 1000 });
    for (let r = 0; r < 4; r++) {
      for (let i = 0; i < 2000; i++) yield* e.write([put(`p/${i}`, "x".repeat(100))]);
      yield* e.flush();
    }
    const lease = yield* e.acquireReadLease({ ttlMs: 30 * 60_000, shared: false });
    const job = e.planCompaction(true)!;
    const res = yield* runCompaction(mem, ShardEngine.message(job), { register: (a, b, c2) => Effect.sync(() => e.registerAttempt(a, b, c2)), install: (a, b, c2, d) => e.installCompaction(a, b, c2, d) });
    if (res.result.status !== "installed") return yield* Effect.fail("compaction not installed");
    const gcAll = Effect.gen(function* () {
      while ((yield* e.gc({ orphans: false })).retiredDeleted > 0);
    });
    const bytes = Effect.gen(function* () {
      let n = 0;
      for (const p of keys.dataPrefixes(2)) for (const o of (yield* mem.list(p)).objects) n += o.size;
      return n;
    });
    clock.t += 10 * 60_000;
    yield* gcAll;
    const pinned = yield* bytes;
    clock.t += 25 * 60_000;
    yield* gcAll;
    const released = yield* bytes;
    out.pinnedStorage = { leaseTtlMin: 30, bytesWhileLeased: pinned, bytesAfterExpiry: released, retainedByLease: pinned - released, leaseId: lease.id };
  }),
);

runLocal(
  Effect.gen(function* () {
    yield* readerLeases(true);
    yield* readerLeases(false);
    yield* history;
    yield* pinnedStorage;
    const fs = yield* FileSystem.FileSystem;
    const file = join(resolve(import.meta.dirname, "../../.."), "results", "lifecycle.json");
    yield* fs.makeDirectory(join(file, ".."), { recursive: true });
    yield* fs.writeFileString(file, JSON.stringify(out, null, 2));
    yield* Console.log(JSON.stringify(out, null, 2));
  }),
);
