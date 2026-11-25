/**
 * Compaction installation, duplicate/stale jobs, snapshot-aware retention and
 * GC interleavings, on ShardEngine over the real emulated R2 binding.
 */
import { describe, expect, it } from "vitest";
import { utf8 } from "../../src/core/bytes.ts";
import { runCompaction } from "../../src/core/compactor.ts";
import { type ShardEngine, ShardEngine as Engine } from "../../src/core/engine.ts";
import { shardPrefix } from "../../src/core/manifest.ts";
import { SnapshotReader } from "../../src/core/reader.ts";
import { gate, R2Store } from "../../src/core/store.ts";
import { RangeCache } from "../../src/core/tables.ts";
import { SlateError } from "../../src/core/types.ts";
import { del, E, harness, listKeys, put, str } from "./helpers.ts";

const port = (e: ShardEngine) => ({
  register: async (j: string, t: string, a: string) => e.registerAttempt(j, t, a),
  install: async (j: string, t: string, a: string, o: any) => e.installCompaction(j, t, a, o),
});

async function threeL0(e: ShardEngine, tag: string) {
  for (let r = 0; r < 3; r++) {
    await Promise.all(Array.from({ length: 30 }, (_, i) => e.write([put(`k/${String(i).padStart(3, "0")}`, `${tag}${r}-${i}`)])));
    if (r === 2) await e.write([del("k/005"), del("k/006")]);
    await e.flush();
  }
}

describe("compaction", () => {
  it("installs merged L1, preserves snapshot views, never resurrects tombstones", async () => {
    const h = harness({ tableBytes: 512 });
    const e = await h.open();
    await e.write([put("k/005", "ancient"), put("k/006", "ancient")]);
    await e.flush();
    const snap = await e.createSnapshot(60_000);
    await threeL0(e, "v");
    expect(e.state.l0.length).toBe(4);
    const job = e.planCompaction()!;
    const out = await runCompaction(h.r2, Engine.message(job), port(e));
    expect(out.result.status).toBe("installed");
    expect(e.state.l0.length).toBe(0);
    expect(e.state.l1.length).toBeGreaterThan(1); // split by tableBytes
    expect((await e.get(utf8("k/005"))).value).toBeNull(); // deleted stays deleted
    expect(str((await e.get(utf8("k/010"))).value)).toBe("v2-10");
    const reader = new SnapshotReader(h.r2, { maxManifestAgeMs: 0, clock: h.clock.now }, new RangeCache(0));
    expect(str((await reader.getAt(h.shard, snap.id, utf8("k/005"))).result)).toBe("ancient");
    expect((await reader.getAt(h.shard, snap.id, utf8("k/010"))).result).toBeNull();
    // Without the snapshot, a second compaction drops the shadowed versions and tombstones.
    await e.releaseSnapshot(snap.id);
    await e.write([put("k/000", "x"), put("k/999", "y")]); // overlaps every L1 table → full merge
    await e.flush();
    const j2 = e.planCompaction(true)!;
    expect(j2.l1.length).toBe(e.state.l1.length);
    const o2 = await runCompaction(h.r2, Engine.message(j2), port(e));
    expect(o2.result.status).toBe("installed");
    expect(o2.outputRecords).toBe(30 - 2 + 1); // one version per live key; both tombstones dropped
    expect((await e.get(utf8("k/006"))).value).toBeNull();
    const all = await e.scan({ limit: 1000 });
    expect(all.items.length).toBe(29);
  });

  it("duplicate delivery and late/stale results have no effect", async () => {
    const h = harness();
    const e = await h.open();
    await threeL0(e, "d");
    const job = e.planCompaction()!;
    const msg = Engine.message(job);
    const [a, b] = await Promise.all([runCompaction(h.r2, msg, port(e)), runCompaction(h.r2, msg, port(e))]);
    const statuses = [a.result.status, b.result.status].sort();
    expect(statuses).toEqual(["installed", "stale"]);
    const gen = e.state.gen;
    const c = await runCompaction(h.r2, msg, port(e));
    expect(c.result.status).toBe("rejected-before-start");
    expect(e.state.gen).toBe(gen); // no new commit for duplicates
    // Owner restart → new epoch → old job tokens are unknown; outputs of the losing attempt are orphans.
    const e2 = await h.open();
    expect((await e2.installCompaction(job.jobId, job.token, a.attempt, a.outputs)).status).toBe("stale");
    h.clock.advance(h.cfg.orphanGraceMs + h.cfg.gcGraceMs + 60_000);
    const g = await e2.gc();
    expect(g.retiredDeleted).toBeGreaterThan(0); // the 3 compacted L0 inputs + WALs
    const loser = a.result.status === "installed" ? b : a;
    const remaining = await listKeys(shardPrefix(h.shard) + "sst/");
    for (const o of loser.outputs) expect(remaining).not.toContain(o.key);
    for (const t of e2.state.l1) expect(remaining).toContain(t.key);
    expect(str((await e2.get(utf8("k/010"))).value)).toBe("d2-10");
  });

  it("unrelated foreground commits during a job do not starve it; a changed input set does", async () => {
    const h = harness();
    const e = await h.open();
    await threeL0(e, "s");
    const job = e.planCompaction()!;
    const msg = Engine.message(job);
    const g = gate();
    let reg!: () => void;
    const registered = new Promise<void>((r) => (reg = r));
    const slowPort = {
      register: async (j: string, t: string, a: string) => {
        const r = e.registerAttempt(j, t, a);
        reg();
        return r;
      },
      install: async (j: string, t: string, a: string, o: any) => {
        await g.promise;
        return e.installCompaction(j, t, a, o);
      },
    };
    const running = runCompaction(h.r2, msg, slowPort);
    await registered;
    // foreground writes, snapshot create, and a new flush happen meanwhile
    for (let i = 0; i < 20; i++) await e.write([put(`k/${String(i).padStart(3, "0")}`, `new${i}`)]);
    const snap = await e.createSnapshot(60_000);
    await e.flush();
    g.release();
    expect((await running).result.status).toBe("installed");
    expect(e.state.l0.length).toBe(1); // the newer flush stays above L1
    expect(str((await e.get(utf8("k/003"))).value)).toBe("new3");
    expect(str((await e.get(utf8("k/025"))).value)).toBe("s2-25");
    const reader = new SnapshotReader(h.r2, { maxManifestAgeMs: 0, clock: h.clock.now }, new RangeCache(0));
    expect(str((await reader.getAt(h.shard, snap.id, utf8("k/003"))).result)).toBe("new3");
    // Retention assumption violated → owner rejects (defensive check): a live snapshot
    // below the job's max input seq that the job did not preserve.
    await e.write([put("k/003", "after-snapshot")]);
    await e.flush();
    const j2 = e.planCompaction(true)!;
    expect(j2.retention).toContain(snap.seq);
    j2.retention = [];
    const r2 = await runCompaction(h.r2, { ...Engine.message(j2), retention: [] }, port(e));
    expect(r2.result).toMatchObject({ status: "stale", reason: expect.stringMatching(/retention/) });
    expect(str((await reader.getAt(h.shard, snap.id, utf8("k/003"))).result)).toBe("new3");
  });

  it("an expired job lease aborts the job; a late install cannot adopt its outputs", async () => {
    const h = harness();
    const e = await h.open();
    await threeL0(e, "l");
    const job = e.planCompaction()!;
    const g = gate();
    const late = runCompaction(h.r2, Engine.message(job), {
      register: async (j, t, a) => e.registerAttempt(j, t, a),
      install: async (j, t, a, o) => {
        await g.promise;
        return e.installCompaction(j, t, a, o);
      },
    });
    await new Promise((r) => setTimeout(r, 50));
    h.clock.advance(h.cfg.jobLeaseMs + 1);
    e.reconcileJobs(1000);
    expect(job.status).toBe("aborted");
    g.release();
    const r = await late;
    expect(r.result).toMatchObject({ status: "stale" });
    expect(e.state.l0.length).toBe(3);
    h.clock.advance(h.cfg.orphanGraceMs + 60_000);
    await e.gc();
    const left = await listKeys(shardPrefix(h.shard) + "sst/");
    for (const o of r.outputs) expect(left).not.toContain(o.key);
  });
});

describe("GC interleavings", () => {
  it("pins active job inputs and registered attempt outputs; deletes only after grace", async () => {
    const h = harness();
    const e = await h.open();
    await threeL0(e, "p");
    const job = e.planCompaction()!;
    const attempt = "pinned1";
    expect(e.registerAttempt(job.jobId, job.token, attempt).ok).toBe(true);
    // simulate a slow attempt that uploaded one candidate output long ago
    const candidate = `${shardPrefix(h.shard)}sst/c-${job.jobId}-${attempt}-0000.sst`;
    await E.SLATE_BUCKET.put(candidate, "partial");
    h.clock.advance(h.cfg.orphanGraceMs + 60_000);
    await e.gc();
    expect(await listKeys(candidate)).toEqual([candidate]); // protected while the job is active
    for (const t of job.l0) expect(await listKeys(t.key)).toEqual([t.key]);
    // retired WALs from the flushes are past grace and not pinned → deleted
    expect(e.state.retired.filter((r) => r.key.includes("/wal/")).length).toBe(0);
  });

  it("snapshot pins versions through compaction + GC; expired snapshots fail explicitly", async () => {
    const h = harness();
    const e = await h.open();
    await e.write([put("g/a", "1"), put("g/b", "1")]);
    const snap = await e.createSnapshot(10_000);
    await e.write([put("g/a", "2"), del("g/b")]);
    await e.flush();
    await e.write([put("g/c", "3")]);
    await e.flush();
    const j = e.planCompaction(true)!;
    expect((await runCompaction(h.r2, Engine.message(j), port(e))).result.status).toBe("installed");
    // a reader holding an old manifest across GC transparently refreshes when a file vanishes
    const reader = new SnapshotReader(new R2Store(E.SLATE_BUCKET), { maxManifestAgeMs: 3_600_000, clock: h.clock.now }, new RangeCache(0));
    await reader.manifest(h.shard, true);
    await e.write([put("g/d", "4")]);
    await e.flush();
    const j2 = e.planCompaction(true)!;
    expect((await runCompaction(h.r2, Engine.message(j2), port(e))).result.status).toBe("installed");
    h.clock.advance(h.cfg.gcGraceMs + 1);
    expect((await e.gc()).retiredDeleted).toBeGreaterThan(0);
    expect(str((await reader.getAt(h.shard, snap.id, utf8("g/a"))).result)).toBe("1");
    expect(str((await reader.getAt(h.shard, snap.id, utf8("g/b"))).result)).toBe("1");
    expect((await reader.scanAt(h.shard, snap.id, { limit: 10 })).result.items.length).toBe(2);
    // expiry: reads fail explicitly instead of returning a mixed view
    h.clock.advance(10_000);
    await expect(reader.getAt(h.shard, snap.id, utf8("g/a"))).rejects.toMatchObject({ code: "SnapshotExpired" });
    await expect(e.renewSnapshot(snap.id)).rejects.toBeInstanceOf(SlateError);
    // and the next compaction is free to drop the old versions
    await e.write([put("g/a", "3")]);
    await e.flush();
    const j3 = e.planCompaction(true)!;
    expect(j3.retention).toEqual([]);
    expect(j3.l1.length).toBe(1);
    const o3 = await runCompaction(h.r2, Engine.message(j3), port(e));
    expect(o3.outputRecords).toBe(2); // a(newest), c — b's tombstone and old versions of a dropped (d lives in a non-overlapping L1 table)
    expect((await e.get(utf8("g/b"))).value).toBeNull();
    expect(str((await e.get(utf8("g/a"))).value)).toBe("3");
  });
});

describe("backpressure", () => {
  it("bounded buffers: writes are rejected while flushing falls behind, then recover", async () => {
    const h = harness({ maxUnflushedBytes: 4096, flushBytes: 2048, backpressureWaitMs: 100, maxPendingBytes: 2048 });
    const fs = h.faults();
    const e = await h.open(fs);
    const g = gate();
    fs.add({ op: "put", keyIncludes: "/sst/", phase: "before", action: "pause", gate: g.promise });
    const results: string[] = [];
    for (let i = 0; i < 60; i++) {
      try {
        await e.write([put(`bp/${i}`, "x".repeat(100))]);
        results.push("ok");
      } catch (x) {
        results.push((x as SlateError).code);
      }
    }
    expect(results).toContain("Backpressure");
    expect(e.memBytes()).toBeLessThanOrEqual(4096 + 256);
    expect(e.metrics.maxPendingBytesSeen).toBeLessThanOrEqual(2048);
    g.release();
    await e.flush();
    await e.write([put("bp/after", "ok")]);
    expect(e.metrics.backpressureRejects).toBeGreaterThan(0);
    const okCount = results.filter((r) => r === "ok").length;
    const b = await h.open();
    const all = await b.scan({ start: utf8("bp/"), end: utf8("bp0"), limit: 1000 });
    expect(all.items.length).toBe(okCount + 1); // every acknowledged write, nothing else
  });
});
