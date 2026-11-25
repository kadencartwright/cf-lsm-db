/**
 * Database lifecycle: reader leases vs GC, fenced metadata-history reclamation,
 * consumer cursors, opt-in retention, and R2-only recovery afterwards.
 * Runs the real engine on MemStore (+ fault injection) with a fake clock.
 */
import { describe, expect, it } from "vitest";
import { fromUtf8, utf8 } from "../../src/core/bytes.ts";
import { readChanges } from "../../src/core/changes.ts";
import { runCompaction } from "../../src/core/compactor.ts";
import { ShardEngine } from "../../src/core/engine.ts";
import { keys, loadChain } from "../../src/core/manifest.ts";
import { type LeasePort, SnapshotReader } from "../../src/core/reader.ts";
import { CountingStore, FaultStore, gate, MemStore, type ObjectStore } from "../../src/core/store.ts";
import { RangeCache } from "../../src/core/tables.ts";
import { type EngineConfig, type Op, SlateError } from "../../src/core/types.ts";
import { FakeClock, smallConfig } from "../support/model.ts";

const put = (k: string, v: string): Op => ({ kind: "put", key: utf8(k), value: utf8(v) });
const str = (b: Uint8Array | null | undefined) => (b ? fromUtf8(b) : null);

function setup(over: Partial<EngineConfig> = {}) {
  const clock = new FakeClock(1_000_000);
  const mem = new MemStore(clock.now);
  const cfg = smallConfig({ gcGraceMs: 1_000, clockSkewMs: 100, readerLeaseTtlMs: 10_000, historyRetainMs: 20_000, historyGcEveryGens: 1 << 30, ...over });
  const open = (store: ObjectStore = mem, hints: number[] = []) => ShardEngine.open({ store, shard: 0, config: cfg, clock: clock.now, cache: new RangeCache(0), checkpointHints: hints });
  const port = (get: () => ShardEngine): LeasePort => ({
    acquire: (_s, o) => get().acquireReadLease(o),
    renew: (_s, id, ttl) => get().renewReadLease(id, ttl),
    release: (_s, id) => get().releaseReadLease(id),
  });
  const reader = (get: () => ShardEngine) => new SnapshotReader(mem, { maxManifestAgeMs: 0, clock: clock.now, leases: port(get) }, new RangeCache(0));
  return { clock, mem, cfg, open, reader };
}

async function compact(e: ShardEngine, store: ObjectStore) {
  const job = e.planCompaction(true);
  if (!job) return null;
  return runCompaction(store, ShardEngine.message(job), {
    register: async (j, t, a) => e.registerAttempt(j, t, a),
    install: (j, t, a, o) => e.installCompaction(j, t, a, o),
  });
}

async function fill(e: ShardEngine, prefix: string, n: number, from = 0) {
  for (let i = from; i < from + n; i++) await e.write([put(`${prefix}${String(i).padStart(4, "0")}`, `v${i}`)]);
}

describe("reader leases", () => {
  it("protect a leased view from GC through compaction; expiry fails loudly; GC resumes after expiry", async () => {
    const { clock, mem, open, reader } = setup();
    const e = await open();
    await fill(e, "a/", 40);
    await e.flush();
    await fill(e, "a/", 40, 40);
    await e.flush();
    const r = reader(() => e);
    const sess = await r.open(0, { autoRenew: false });
    const leasedTables = [...sess.grant.view.l0, ...sess.grant.view.l1].map((t) => t.key);
    expect(leasedTables.length).toBe(2);
    // Compaction retires the leased tables after the lease generation.
    expect((await compact(e, mem))?.result.status).toBe("installed");
    await fill(e, "a/", 5, 100); // the current view moves on
    clock.advance(5_000); // past gcGraceMs, within the lease
    await e.gc({ orphans: false }); // collects the pre-lease WALs, not the leased tables
    expect(e.metrics.gcLeaseBlocked).toBeGreaterThan(0);
    for (const k of leasedTables) expect(await mem.head(k)).not.toBeNull();
    // The leased session still reads its own (older) view from the protected files.
    expect(str(await sess.get(utf8("a/0039")))).toBe("v39");
    expect(str(await sess.get(utf8("a/0100")))).toBeNull(); // written after the lease
    // Past expiry (minus skew) the session refuses to read rather than risk a collected view.
    clock.advance(4_950);
    await expect(sess.get(utf8("a/0001"))).rejects.toMatchObject({ code: "LeaseExpired" });
    // GC still waits for expiry + skew, then collects.
    expect((await e.gc({ orphans: false })).retiredDeleted).toBe(0);
    for (const k of leasedTables) expect(await mem.head(k)).not.toBeNull();
    clock.advance(200);
    expect((await e.gc({ orphans: false })).retiredDeleted).toBeGreaterThan(0);
    for (const k of leasedTables) expect(await mem.head(k)).toBeNull();
  });

  it("a paused read auto-renews while the lease is live, and must reopen once it has expired", async () => {
    const { clock, open, reader } = setup();
    const e = await open();
    await fill(e, "p/", 30);
    await e.flush();
    const sess = await reader(() => e).open(0, { autoRenew: true });
    const page1 = await sess.scan({ start: utf8("p/"), limit: 10 });
    expect(page1.items.length).toBe(10);
    clock.advance(9_950); // inside the skew window: the next fetch renews first
    const page2 = await sess.scan({ start: utf8("p/0010"), limit: 10 });
    expect(page2.items.map((x) => fromUtf8(x.key))[0]).toBe("p/0010");
    expect(sess.stats.renewals).toBe(1);
    clock.advance(30_000); // paused far beyond the renewed lease
    await expect(sess.scan({ start: utf8("p/0020"), limit: 10 })).rejects.toMatchObject({ code: "LeaseExpired" });
    // Reopen = new lease, current view.
    const again = await reader(() => e).open(0);
    expect((await again.scan({ start: utf8("p/0020"), limit: 10 })).items.length).toBe(10);
  });

  it("leases are persisted: a replacement owner adopts them, and crashed readers simply expire", async () => {
    const { clock, mem, open, reader } = setup();
    const e1 = await open();
    await fill(e1, "o/", 30);
    await e1.flush();
    await fill(e1, "o/", 30, 30);
    await e1.flush();
    let cur = e1;
    const sess = await reader(() => cur).open(0, { autoRenew: true });
    // The owner is replaced (crash / migration). The lease lives in the chain.
    const e2 = await open();
    cur = e2;
    expect(e2.state.readers.map((x) => x.id)).toContain(sess.grant.id);
    const leasedTables = [...sess.grant.view.l0, ...sess.grant.view.l1].map((t) => t.key);
    expect((await compact(e2, mem))?.result.status).toBe("installed");
    clock.advance(9_950);
    await e2.gc({ orphans: false });
    for (const k of leasedTables) expect(await mem.head(k)).not.toBeNull();
    // The reader renews against the NEW owner and keeps reading its protected view.
    expect(str(await sess.get(utf8("o/0005")))).toBe("v5");
    expect(sess.stats.renewals).toBe(1);
    // A reader that crashes never releases; its lease expires and GC proceeds.
    clock.advance(10_200);
    expect((await e2.gc({ orphans: false })).retiredDeleted).toBeGreaterThan(0);
    for (const k of leasedTables) expect(await mem.head(k)).toBeNull();
    // The old owner is fenced and cannot grant leases.
    await expect(e1.acquireReadLease({ shared: false })).rejects.toBeInstanceOf(SlateError);
  });

  it("snapshot reads hold a lease whose view contains the snapshot; reader-only clients never write", async () => {
    const { clock, mem, open, reader } = setup();
    const e = await open();
    await e.write([put("s/k", "old")]);
    const snap = await e.createSnapshot(60_000);
    await e.write([put("s/k", "new")]);
    await e.flush();
    await e.write([put("s/k", "newer")]);
    await e.flush();
    await compact(e, mem);
    const ro = reader(() => e);
    expect(str((await ro.getAt(0, snap.id, utf8("s/k"))).result)).toBe("old");
    expect(str((await ro.getPublished(0, utf8("s/k"))).value)).toBe("newer");
    clock.advance(61_000);
    await expect(ro.getAt(0, snap.id, utf8("s/k"))).rejects.toMatchObject({ code: "SnapshotExpired" });
  });

  it("amortizes lease metadata writes (measured)", async () => {
    const { mem, open, reader, cfg } = setup({ readerLeaseTtlMs: 60_000 });
    const counting = new CountingStore(mem);
    const e = await ShardEngine.open({ store: counting, shard: 0, config: cfg, cache: new RangeCache(0) });
    await fill(e, "m/", 20);
    await e.flush();
    const before = { ...counting.counts };
    const commitsBefore = e.metrics.commits;
    const r = reader(() => e);
    const N = 500;
    for (let i = 0; i < N; i++) {
      const s = await r.open(0);
      await s.get(utf8(`m/${String(i % 20).padStart(4, "0")}`));
      await s.close();
      if (i % 50 === 0) await e.write([put(`m/x${i}`, "w")]); // concurrent writes move the head
    }
    const leaseCommits = e.metrics.leaseCommits;
    const writeCommits = e.metrics.commits - commitsBefore - leaseCommits;
    const putIfAbsent = counting.counts.putIfAbsent - before.putIfAbsent;
    console.log(JSON.stringify({ measurement: "reader-lease-amortization", reads: N, leaseCommits, shares: e.metrics.leaseShares, writeCommits, commitPutsTotal: putIfAbsent }));
    // One persisted lease per ~ttl/2 of wall time (fake-free clock here: all within one ttl).
    expect(leaseCommits).toBeLessThanOrEqual(2);
    expect(e.metrics.leaseShares).toBeGreaterThanOrEqual(N - 2);
  });
});

describe("metadata history reclamation (fenced floor)", () => {
  it("reclaims commit/checkpoint history behind a durable checkpoint; recovery from R2 alone still works", async () => {
    const { clock, mem, open } = setup({ checkpointEvery: 8 });
    const e = await open();
    for (let i = 0; i < 60; i++) await e.write([put(`h/${i % 7}`, `v${i}`)], `req-${i}`);
    await e.flush();
    await e.checkpointNow();
    const slotsBefore = (await mem.list(keys.commitPrefix(0))).objects.length;
    clock.advance(30_000);
    await e.write([put("h/x", "late")], "req-late");
    const r = await e.reclaimHistory();
    expect(r.floor).toBeGreaterThan(1);
    expect(r.deleted).toBeGreaterThan(0);
    const slotsAfter = (await mem.list(keys.commitPrefix(0))).objects.map((o) => o.key);
    expect(slotsAfter.length).toBeLessThan(slotsBefore);
    expect(slotsAfter.every((k) => k >= keys.commit(0, r.floor))).toBe(true);
    // Fresh recovery with no hints and no local state: R2 alone.
    const e2 = await open(mem, []);
    expect(str((await e2.get(utf8("h/3"))).value)).toBe("v59");
    expect(str((await e2.get(utf8("h/x"))).value)).toBe("late");
    // Dedupe receipts survive reclamation (they live in WALs / receipt segments, not history).
    expect((await e2.write([put("h/x", "late")], "req-late")).deduplicated).toBe(true);
    expect((await e2.write([put("h/3", "v59")], "req-59")).deduplicated).toBe(true);
  });

  it("a stalled publisher resuming after its slot was reclaimed is fenced; fresh recovery ignores its garbage slot", async () => {
    const { clock, mem, open } = setup({ checkpointEvery: 4 });
    const fs = new FaultStore(mem);
    const a = await open(fs);
    await a.write([put("z/1", "a1")]);
    const g = gate();
    let paused = false;
    const staleGen = a.state.gen + 1;
    fs.add({ op: "putIfAbsent", keyIncludes: keys.commit(0, staleGen), phase: "before", action: "pause", gate: g.promise, onFire: () => (paused = true) });
    const stale = a.write([put("z/2", "STALE")]);
    stale.catch(() => undefined);
    while (!paused) await new Promise((r) => setTimeout(r, 1));
    // A new owner takes over (slot staleGen = its claim), writes, checkpoints, and later reclaims history.
    const b = await open(mem);
    for (let i = 0; i < 20; i++) await b.write([put(`z/b${i}`, `b${i}`)]);
    await b.checkpointNow();
    clock.advance(30_000);
    await b.write([put("z/b-late", "x")]);
    await b.checkpointNow();
    const rec = await b.reclaimHistory();
    expect(rec.floor).toBeGreaterThan(staleGen);
    expect(await mem.head(keys.commit(0, staleGen))).toBeNull();
    // The stalled publisher resumes: its create-if-absent now SUCCEEDS on the reclaimed slot...
    g.release();
    // ...but it re-checks the floor before acknowledging, and is fenced.
    await expect(stale).rejects.toMatchObject({ code: "Fenced" });
    expect(a.metrics.historyFloorChecks).toBe(1);
    expect(await mem.head(keys.commit(0, staleGen))).not.toBeNull(); // the garbage slot exists
    // A fresh R2-only recovery starts at/above the floor and never sees the stale write.
    const c = await open(mem, []);
    expect(str((await c.get(utf8("z/2"))).value)).toBeNull();
    expect(str((await c.get(utf8("z/b19"))).value)).toBe("b19");
    expect((await loadChain(mem, 0)).floor).toBe(rec.floor);
    // The next reclamation pass removes the garbage slot below the floor.
    clock.advance(30_000);
    await c.write([put("z/c", "c")]);
    await c.checkpointNow();
    await c.reclaimHistory();
    expect(await mem.head(keys.commit(0, staleGen))).toBeNull();
  });

  it("an ambiguous commit (response lost) reconciles by content after history reclamation", async () => {
    const { clock, mem, open } = setup({ checkpointEvery: 4 });
    const e = await open(mem);
    for (let i = 0; i < 12; i++) await e.write([put(`q/${i}`, "v")]);
    await e.checkpointNow();
    clock.advance(30_000);
    await e.write([put("q/late", "v")]);
    await e.checkpointNow();
    await e.reclaimHistory();
    const fs = new FaultStore(mem);
    const e2 = await open(fs);
    fs.add({ op: "putIfAbsent", keyIncludes: "/commit/", phase: "after", action: "error" });
    const r = await e2.write([put("q/amb", "x")], "amb-1");
    expect(r.deduplicated).toBe(false);
    expect(e2.metrics.ambiguousRetries).toBeGreaterThan(0);
    const e3 = await open(mem, []);
    expect(str((await e3.get(utf8("q/amb"))).value)).toBe("x");
    expect((await e3.write([put("q/amb", "x")], "amb-1")).deduplicated).toBe(true);
  });
});

describe("consumer cursors and retention", () => {
  it("live KV values survive compaction + GC regardless of consumer progress (no policy)", async () => {
    const { clock, mem, open } = setup();
    const e = await open();
    await e.registerCursor("indexer", { from: 0 });
    await fill(e, "doc/", 50);
    await e.flush();
    const plan = e.consumerPlan("indexer")!;
    let n = 0;
    for await (const _ of readChanges(mem, plan)) n++;
    expect(n).toBe(50);
    await e.advanceCursor("indexer", plan.from, plan.upTo, "batch-1");
    await fill(e, "doc/", 10, 50);
    await e.flush();
    await compact(e, mem);
    clock.advance(10_000);
    await e.gc();
    for (const i of [0, 25, 49, 59]) expect(str((await e.get(utf8(`doc/${String(i).padStart(4, "0")}`))).value)).toBe(`v${i}`);
    expect(e.state.cursors.indexer!.seq).toBe(50);
  });

  it("a pinning cursor keeps every unread change through compaction", async () => {
    const run = async (withCursor: boolean) => {
      const { mem, open } = setup();
      const e = await open();
      if (withCursor) await e.registerCursor("cdc");
      for (let i = 0; i < 5; i++) {
        await e.write([put("k", `v${i}`)]);
        await e.flush();
      }
      await compact(e, mem);
      const tables = [...e.state.l0, ...e.state.l1];
      let versions = 0;
      for await (const _ of readChanges(mem, { from: 1, upTo: e.state.flushedSeq, tables })) versions++;
      return versions;
    };
    expect(await run(true)).toBe(5);
    expect(await run(false)).toBe(1);
  });

  it("opt-in retention evicts only its prefix, only through its cursor, never what a snapshot can see; dedupe survives", async () => {
    const { clock, mem, open } = setup();
    const e = await open();
    await e.registerCursor("export", { from: 0 });
    await e.setRetentionPolicy({ id: "ev-tail", prefix: utf8("ev/"), cursor: "export" });
    for (let i = 0; i < 10; i++) await e.write([put(`ev/${i}`, `e${i}`), put(`ev/${i}x`, "y")], `ev-req-${i}`);
    const snap = await e.createSnapshot(60_000); // sees ev/0..9
    for (let i = 10; i < 30; i++) await e.write([put(`ev/${i}`, `e${i}`)], `ev-req-${i}`);
    for (let i = 0; i < 30; i++) await e.write([put(`kv/${i}`, `k${i}`)]);
    await e.flush();
    const plan = e.consumerPlan("export")!;
    // Only advance through the ev/ writes (seq 30): kv/ writes are after, but policy is prefix scoped anyway.
    await e.advanceCursor("export", plan.from, 30, "snap-1");
    await compact(e, mem);
    // Retention compaction rewrites L1 when the cursor allows.
    while (e.planCompaction()) {
      const j = e.activeJob()!;
      await runCompaction(mem, ShardEngine.message(j), { register: async (a, b, c) => e.registerAttempt(a, b, c), install: (a, b, c, d) => e.installCompaction(a, b, c, d) });
    }
    const evLeft = (await e.scan({ start: utf8("ev/"), end: utf8("ev0"), limit: 1000 })).items.map((x) => fromUtf8(x.key));
    // ev/0..9 (+x) were visible to the snapshot: retained. ev/10..29 evicted.
    expect(evLeft.sort()).toEqual([...Array(10).keys()].flatMap((i) => [`ev/${i}`, `ev/${i}x`]).sort());
    expect((await e.scan({ start: utf8("kv/"), end: utf8("kv0"), limit: 1000 })).items.length).toBe(30);
    const r = await e.acquireReadLease();
    expect(r.snapshots.map((s) => s.id)).toContain(snap.id);
    // Dedupe receipts are independent of the data: retries are still recognized.
    expect((await e.write([put("ev/15", "e15")], "ev-req-15")).deduplicated).toBe(true);
    // Once the snapshot is gone, the remaining evictable versions go too.
    await e.releaseSnapshot(snap.id);
    clock.advance(1);
    await e.write([put("kv/late", "x")]);
    await e.flush();
    await e.advanceCursor("export", 31, e.state.flushedSeq, "snap-2");
    let guard = 0;
    while (e.planCompaction(true) && guard++ < 10) {
      const j = e.activeJob()!;
      await runCompaction(mem, ShardEngine.message(j), { register: async (a, b, c) => e.registerAttempt(a, b, c), install: (a, b, c, d) => e.installCompaction(a, b, c, d) });
    }
    expect((await e.scan({ start: utf8("ev/"), end: utf8("ev0"), limit: 1000 })).items.length).toBe(0);
    expect((await e.scan({ start: utf8("kv/"), end: utf8("kv0"), limit: 1000 })).items.length).toBe(31);
  });

  it("change reads include the unflushed tail and respect seq bounds", async () => {
    const { open } = setup();
    const e = await open();
    await fill(e, "t/", 10);
    await e.flush();
    await fill(e, "t/", 5, 10); // seq 11..15 unflushed
    const r = await e.changes({ from: 8, to: 13 });
    expect(r.items.map((x) => x.seq).sort((a, b) => a - b)).toEqual([8, 9, 10, 11, 12, 13]);
    const page = await e.changes({ from: 1, to: 15, limit: 4 });
    expect(page.items.length).toBe(4);
    expect(page.more).toBe(true);
    const rest = await e.changes({ from: 1, to: 15, after: page.items[3]!.key, limit: 100 });
    expect(page.items.length + rest.items.length).toBe(15);
  });
});
