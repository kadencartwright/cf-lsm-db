/**
 * Lifecycle overhead measurements (in-process engine on a counting in-memory
 * store, fake clock): what reader leases, history reclamation and recovery cost
 * in object-store operations. Results → results/lifecycle.json.
 *
 *   pnpm --filter @slate/lsm-r2-db lifecycle-bench
 */
import { mkdirSync, writeFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { CountingStore, defaultConfig, keys, MemStore, type ObjectStore, ShardEngine, SnapshotReader, utf8 } from "../src/index.ts";
import { RangeCache } from "../src/core/tables.ts";

const clock = { t: 1_800_000_000_000, now: () => clock.t };
const cfg = { ...defaultConfig, groupDelayMs: 0, checkpointEvery: 64, flushBytes: 256 * 1024, historyRetainMs: 3600_000, readerLeaseTtlMs: 60_000, gcGraceMs: 120_000, historyGcEveryGens: 1 << 30 };
const out: Record<string, unknown> = {};
const snap = (c: CountingStore) => ({ classA: c.counts.classA, classB: c.counts.classB, deletes: c.counts.deletedKeys });
const diff = (a: ReturnType<typeof snap>, b: ReturnType<typeof snap>) => ({ classA: b.classA - a.classA, classB: b.classB - a.classB, deletes: b.deletes - a.deletes });
const count = async (s: ObjectStore, prefix: string) => {
  let n = 0;
  let cursor: string | undefined;
  do {
    const p = await s.list(prefix, { cursor });
    n += p.objects.length;
    cursor = p.cursor;
  } while (cursor);
  return n;
};

// ---- 1. reader leases: shared (amortized) vs dedicated, under a steady write stream ----
for (const shared of [true, false]) {
  const mem = new MemStore(clock.now);
  const c = new CountingStore(mem);
  const e = await ShardEngine.open({ store: c, shard: 0, config: cfg, clock: clock.now, cache: new RangeCache(0) });
  for (let i = 0; i < 200; i++) await e.write([{ kind: "put", key: utf8(`k/${i}`), value: utf8("v") }]);
  await e.flush();
  const reader = new SnapshotReader(mem, { maxManifestAgeMs: 0, clock: clock.now, leases: { acquire: (_s, o) => e.acquireReadLease({ ...o, shared }), renew: (_s, id, t) => e.renewReadLease(id, t), release: (_s, id) => e.releaseReadLease(id) } }, new RangeCache(8 << 20));
  const s0 = snap(c);
  const commits0 = e.metrics.commits;
  const READS = 10_000;
  // 10k reads over 10 simulated minutes, with a write every 20 reads (~ 8 writes/s).
  for (let i = 0; i < READS; i++) {
    const s = await reader.open(0);
    await s.get(utf8(`k/${i % 200}`));
    await s.close();
    clock.t += 60;
    if (i % 20 === 0) await e.write([{ kind: "put", key: utf8(`w/${i}`), value: utf8("x") }]);
  }
  const d = diff(s0, snap(c));
  const writes = READS / 20;
  out[`readerLeases_${shared ? "shared" : "dedicated"}`] = { reads: READS, simulatedMinutes: (READS * 60) / 60_000, leaseCommits: e.metrics.leaseCommits, leaseShares: e.metrics.leaseShares, writeCommits: e.metrics.commits - commits0 - e.metrics.leaseCommits, ownerClassA: d.classA, leaseClassAPerRead: +(((e.metrics.leaseCommits * 1) / READS).toFixed(5)), note: "each lease commit = 1 create-if-absent commit slot (Class A); data reads are served by the reader's range cache" };
}

// ---- 2. history: growth, reclamation cost, recovery cost before/after ----
{
  const mem = new MemStore(clock.now);
  const c = new CountingStore(mem);
  let e = await ShardEngine.open({ store: c, shard: 1, config: cfg, clock: clock.now, cache: new RangeCache(0) });
  for (let i = 0; i < 5000; i++) {
    await e.write([{ kind: "put", key: utf8(`h/${i % 500}`), value: utf8(`v${i}`) }], `r${i}`);
    clock.t += 1000; // 5000 s ≈ 83 min of history
  }
  await e.flush();
  await e.checkpointNow();
  const slotsBefore = await count(mem, keys.commitPrefix(1));
  const ckptsBefore = await count(mem, keys.ckptPrefix(1));
  const r0 = snap(c);
  const t0 = performance.now();
  const fresh0 = await ShardEngine.open({ store: c, shard: 1, config: cfg, clock: clock.now, cache: new RangeCache(0) });
  const recoverBefore = { ms: +(performance.now() - t0).toFixed(1), ...diff(r0, snap(c)), replayed: fresh0.metrics.recovery.replayedRecords };
  e = fresh0;
  const g0 = snap(c);
  const rec = await e.reclaimHistory({ maxDeletes: 1_000_000 });
  const reclaimCost = diff(g0, snap(c));
  const slotsAfter = await count(mem, keys.commitPrefix(1));
  const r1 = snap(c);
  const t1 = performance.now();
  const fresh1 = await ShardEngine.open({ store: c, shard: 1, config: cfg, clock: clock.now, cache: new RangeCache(0) });
  const recoverAfter = { ms: +(performance.now() - t1).toFixed(1), ...diff(r1, snap(c)), replayed: fresh1.metrics.recovery.replayedRecords };
  // Stale-publisher check cost: a publisher idle for > historyRetainMs pays one LIST on its next commit.
  clock.t += 2 * 3600_000;
  const p0 = snap(c);
  await fresh1.write([{ kind: "put", key: utf8("late"), value: utf8("x") }]);
  const lateCommit = diff(p0, snap(c));
  const p1 = snap(c);
  await fresh1.write([{ kind: "put", key: utf8("late2"), value: utf8("x") }]);
  const steadyCommit = diff(p1, snap(c));
  out.history = { writes: 5000, simulatedMinutes: 83, commitSlotsBefore: slotsBefore, checkpointsBefore: ckptsBefore, floor: rec.floor, deleted: rec.deleted, commitSlotsAfter: slotsAfter, reclaimCost, recoverBefore, recoverAfter, commitAfterLongIdle: lateCommit, steadyStateCommit: steadyCommit, floorChecks: fresh1.metrics.historyFloorChecks };
}

// ---- 3. retained storage while a long reader lease pins retired tables ----
{
  const mem = new MemStore(clock.now);
  const e = await ShardEngine.open({ store: mem, shard: 2, config: { ...cfg, l0CompactTrigger: 1000 }, clock: clock.now, cache: new RangeCache(0) });
  for (let r = 0; r < 4; r++) {
    for (let i = 0; i < 2000; i++) await e.write([{ kind: "put", key: utf8(`p/${i}`), value: utf8("x".repeat(100)) }]);
    await e.flush();
  }
  const lease = await e.acquireReadLease({ ttlMs: 30 * 60_000, shared: false });
  const { runCompaction } = await import("../src/core/compactor.ts");
  const job = e.planCompaction(true)!;
  const res = await runCompaction(mem, ShardEngine.message(job), { register: async (a, b, c2) => e.registerAttempt(a, b, c2), install: (a, b, c2, d) => e.installCompaction(a, b, c2, d) });
  if (res.result.status !== "installed") throw new Error("compaction not installed");
  const gcAll = async () => {
    while ((await e.gc({ orphans: false })).retiredDeleted > 0);
  };
  const bytes = async () => {
    let n = 0;
    for (const p of keys.dataPrefixes(2)) {
      const l = await mem.list(p);
      for (const o of l.objects) n += o.size;
    }
    return n;
  };
  clock.t += 10 * 60_000;
  await gcAll();
  const pinned = await bytes();
  clock.t += 25 * 60_000;
  await gcAll();
  const released = await bytes();
  out.pinnedStorage = { leaseTtlMin: 30, bytesWhileLeased: pinned, bytesAfterExpiry: released, retainedByLease: pinned - released, leaseId: lease.id };
}

const file = join(resolve(import.meta.dirname, "../../.."), "results", "lifecycle.json");
mkdirSync(join(file, ".."), { recursive: true });
writeFileSync(file, JSON.stringify(out, null, 2));
console.log(JSON.stringify(out, null, 2));
