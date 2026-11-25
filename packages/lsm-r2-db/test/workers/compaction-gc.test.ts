/**
 * Compaction installation, duplicate/stale jobs, snapshot-aware retention and
 * GC interleavings, on ShardEngine over the real emulated R2 binding.
 */
import { describe, expect, it } from "@effect/vitest";
import { Deferred, Effect, Exit, Fiber } from "effect";
import { utf8 } from "../../src/core/bytes.ts";
import { type OwnerPort, runCompaction } from "../../src/core/compactor.ts";
import { type ShardEngine, ShardEngine as Engine } from "../../src/core/engine.ts";
import { isSlateError } from "../../src/core/errors.ts";
import { shardPrefix } from "../../src/core/manifest.ts";
import { SnapshotReader } from "../../src/core/reader.ts";
import { r2Store } from "../../src/core/store.ts";
import { RangeCache } from "../../src/core/tables.ts";
import { code, del, E, harness, listKeysE, put, str } from "./helpers.ts";

const port = (e: ShardEngine): OwnerPort<never> => ({
  register: (j, t, a) => Effect.sync(() => e.registerAttempt(j, t, a)),
  install: (j, t, a, o) => e.installCompaction(j, t, a, o).pipe(Effect.orDie),
});

const threeL0 = (e: ShardEngine, tag: string) =>
  Effect.gen(function* () {
    for (let r = 0; r < 3; r++) {
      yield* Effect.all(Array.from({ length: 30 }, (_, i) => e.write([put(`k/${String(i).padStart(3, "0")}`, `${tag}${r}-${i}`)])), { concurrency: "unbounded" });
      if (r === 2) yield* e.write([del("k/005"), del("k/006")]);
      yield* e.flush();
    }
  });

describe("compaction", () => {
  it.live("installs merged L1, preserves snapshot views, never resurrects tombstones", () =>
    Effect.gen(function* () {
      const h = harness({ tableBytes: 512 });
      const e = yield* h.open();
      yield* e.write([put("k/005", "ancient"), put("k/006", "ancient")]);
      yield* e.flush();
      const snap = yield* e.createSnapshot(60_000);
      yield* threeL0(e, "v");
      expect(e.state.l0.length).toBe(4);
      const job = e.planCompaction()!;
      const out = yield* runCompaction(h.r2, Engine.message(job), port(e));
      expect(out.result.status).toBe("installed");
      expect(e.state.l0.length).toBe(0);
      expect(e.state.runs[0]!.tables.length).toBeGreaterThan(1); // split by tableBytes
      expect((yield* e.get(utf8("k/005"))).value).toBeNull(); // deleted stays deleted
      expect(str((yield* e.get(utf8("k/010"))).value)).toBe("v2-10");
      const reader = new SnapshotReader(h.r2, { maxManifestAgeMs: 0, clock: h.clock.now }, new RangeCache(0));
      expect(str((yield* reader.getAt(h.shard, snap.id, utf8("k/005"))).result)).toBe("ancient");
      expect((yield* reader.getAt(h.shard, snap.id, utf8("k/010"))).result).toBeNull();
      // Without the snapshot, a second compaction drops the shadowed versions and tombstones.
      yield* e.releaseSnapshot(snap.id);
      yield* e.write([put("k/000", "x"), put("k/999", "y")]); // overlaps every L1 table → full merge
      yield* e.flush();
      const j2 = e.planCompaction(true)!;
      expect(j2.l1.length).toBe(e.state.runs[0]!.tables.length);
      const o2 = yield* runCompaction(h.r2, Engine.message(j2), port(e));
      expect(o2.result.status).toBe("installed");
      expect(o2.outputRecords).toBe(30 - 2 + 1); // one version per live key; both tombstones dropped
      expect((yield* e.get(utf8("k/006"))).value).toBeNull();
      const all = yield* e.scan({ limit: 1000 });
      expect(all.items.length).toBe(29);
    }),
  );

  it.live("duplicate delivery and late/stale results have no effect", () =>
    Effect.gen(function* () {
      const h = harness();
      const e = yield* h.open();
      yield* threeL0(e, "d");
      const job = e.planCompaction()!;
      const msg = Engine.message(job);
      const [a, b] = yield* Effect.all([runCompaction(h.r2, msg, port(e)), runCompaction(h.r2, msg, port(e))], { concurrency: "unbounded" });
      const statuses = [a.result.status, b.result.status].sort();
      expect(statuses).toEqual(["installed", "stale"]);
      const gen = e.state.gen;
      const c = yield* runCompaction(h.r2, msg, port(e));
      expect(c.result.status).toBe("rejected-before-start");
      expect(e.state.gen).toBe(gen); // no new commit for duplicates
      // Owner restart → new epoch → old job tokens are unknown; outputs of the losing attempt are orphans.
      const e2 = yield* h.open();
      expect((yield* e2.installCompaction(job.jobId, job.token, a.attempt, a.outputs)).status).toBe("stale");
      h.clock.advance(h.cfg.orphanGraceMs + h.cfg.gcGraceMs + 60_000);
      const g = yield* e2.gc();
      expect(g.retiredDeleted).toBeGreaterThan(0); // the 3 compacted L0 inputs + WALs
      const loser = a.result.status === "installed" ? b : a;
      const remaining = yield* listKeysE(shardPrefix(h.shard) + "sst/");
      for (const o of loser.outputs) expect(remaining).not.toContain(o.key);
      for (const t of e2.state.runs[0]!.tables) expect(remaining).toContain(t.key);
      expect(str((yield* e2.get(utf8("k/010"))).value)).toBe("d2-10");
    }),
  );

  it.live("unrelated foreground commits during a job do not starve it; a changed input set does", () =>
    Effect.gen(function* () {
      const h = harness();
      const e = yield* h.open();
      yield* threeL0(e, "s");
      const job = e.planCompaction()!;
      const msg = Engine.message(job);
      const g = yield* Deferred.make<void>();
      const registered = yield* Deferred.make<void>();
      const slowPort: OwnerPort<never> = {
        register: (j, t, a) => Effect.sync(() => e.registerAttempt(j, t, a)).pipe(Effect.tap(() => Deferred.succeed(registered, undefined))),
        install: (j, t, a, o) => Deferred.await(g).pipe(Effect.andThen(e.installCompaction(j, t, a, o)), Effect.orDie),
      };
      const running = yield* Effect.forkChild(runCompaction(h.r2, msg, slowPort));
      yield* Deferred.await(registered);
      // foreground writes, snapshot create, and a new flush happen meanwhile
      for (let i = 0; i < 20; i++) yield* e.write([put(`k/${String(i).padStart(3, "0")}`, `new${i}`)]);
      const snap = yield* e.createSnapshot(60_000);
      yield* e.flush();
      yield* Deferred.succeed(g, undefined);
      expect((yield* Fiber.join(running)).result.status).toBe("installed");
      expect(e.state.l0.length).toBe(1); // the newer flush stays above L1
      expect(str((yield* e.get(utf8("k/003"))).value)).toBe("new3");
      expect(str((yield* e.get(utf8("k/025"))).value)).toBe("s2-25");
      const reader = new SnapshotReader(h.r2, { maxManifestAgeMs: 0, clock: h.clock.now }, new RangeCache(0));
      expect(str((yield* reader.getAt(h.shard, snap.id, utf8("k/003"))).result)).toBe("new3");
      // Retention assumption violated → owner rejects (defensive check): a live snapshot
      // below the job's max input seq that the job did not preserve.
      yield* e.write([put("k/003", "after-snapshot")]);
      yield* e.flush();
      const j2 = e.planCompaction(true)!;
      expect(j2.retention).toContain(snap.seq);
      j2.retention = [];
      const r2 = yield* runCompaction(h.r2, { ...Engine.message(j2), retention: [] }, port(e));
      expect(r2.result).toMatchObject({ status: "stale", reason: expect.stringMatching(/retention/) });
      expect(str((yield* reader.getAt(h.shard, snap.id, utf8("k/003"))).result)).toBe("new3");
    }),
  );

  it.live("an expired job lease aborts the job; a late install cannot adopt its outputs", () =>
    Effect.gen(function* () {
      const h = harness();
      const e = yield* h.open();
      yield* threeL0(e, "l");
      const job = e.planCompaction()!;
      const g = yield* Deferred.make<void>();
      const late = yield* Effect.forkChild(
        runCompaction(h.r2, Engine.message(job), {
          register: (j, t, a) => Effect.sync(() => e.registerAttempt(j, t, a)),
          install: (j, t, a, o) => Deferred.await(g).pipe(Effect.andThen(e.installCompaction(j, t, a, o)), Effect.orDie),
        }),
      );
      yield* Effect.sleep(50);
      h.clock.advance(h.cfg.jobLeaseMs + 1);
      e.reconcileJobs(1000);
      expect(job.status).toBe("aborted");
      yield* Deferred.succeed(g, undefined);
      const r = yield* Fiber.join(late);
      expect(r.result).toMatchObject({ status: "stale" });
      expect(e.state.l0.length).toBe(3);
      h.clock.advance(h.cfg.orphanGraceMs + 60_000);
      yield* e.gc();
      const left = yield* listKeysE(shardPrefix(h.shard) + "sst/");
      for (const o of r.outputs) expect(left).not.toContain(o.key);
    }),
  );
});

describe("GC interleavings", () => {
  it.live("pins active job inputs and registered attempt outputs; deletes only after grace", () =>
    Effect.gen(function* () {
      const h = harness();
      const e = yield* h.open();
      yield* threeL0(e, "p");
      const job = e.planCompaction()!;
      const attempt = "pinned1";
      expect(e.registerAttempt(job.jobId, job.token, attempt).ok).toBe(true);
      // simulate a slow attempt that uploaded one candidate output long ago
      const candidate = `${shardPrefix(h.shard)}sst/c-${job.jobId}-${attempt}-0000.sst`;
      yield* Effect.promise(() => E.SLATE_BUCKET.put(candidate, "partial"));
      h.clock.advance(h.cfg.orphanGraceMs + 60_000);
      yield* e.gc();
      expect(yield* listKeysE(candidate)).toEqual([candidate]); // protected while the job is active
      for (const t of job.l0) expect(yield* listKeysE(t.key)).toEqual([t.key]);
      // retired WALs from the flushes are past grace and not pinned → deleted
      expect(e.state.retired.filter((r) => r.key.includes("/wal/")).length).toBe(0);
    }),
  );

  it.live("snapshot pins versions through compaction + GC; expired snapshots fail explicitly", () =>
    Effect.gen(function* () {
      const h = harness();
      const e = yield* h.open();
      yield* e.write([put("g/a", "1"), put("g/b", "1")]);
      const snap = yield* e.createSnapshot(10_000);
      yield* e.write([put("g/a", "2"), del("g/b")]);
      yield* e.flush();
      yield* e.write([put("g/c", "3")]);
      yield* e.flush();
      const j = e.planCompaction(true)!;
      expect((yield* runCompaction(h.r2, Engine.message(j), port(e))).result.status).toBe("installed");
      // a reader holding an old manifest across GC transparently refreshes when a file vanishes
      const reader = new SnapshotReader(r2Store(E.SLATE_BUCKET), { maxManifestAgeMs: 3_600_000, clock: h.clock.now }, new RangeCache(0));
      yield* reader.manifest(h.shard, true);
      yield* e.write([put("g/d", "4")]);
      yield* e.flush();
      const j2 = e.planCompaction(true)!;
      expect((yield* runCompaction(h.r2, Engine.message(j2), port(e))).result.status).toBe("installed");
      h.clock.advance(h.cfg.gcGraceMs + 1);
      expect((yield* e.gc()).retiredDeleted).toBeGreaterThan(0);
      expect(str((yield* reader.getAt(h.shard, snap.id, utf8("g/a"))).result)).toBe("1");
      expect(str((yield* reader.getAt(h.shard, snap.id, utf8("g/b"))).result)).toBe("1");
      expect((yield* reader.scanAt(h.shard, snap.id, { limit: 10 })).result.items.length).toBe(2);
      // expiry: reads fail explicitly instead of returning a mixed view
      h.clock.advance(10_000);
      expect(yield* code(reader.getAt(h.shard, snap.id, utf8("g/a")))).toBe("SnapshotExpired");
      expect(isSlateError(yield* Effect.flip(e.renewSnapshot(snap.id)))).toBe(true);
      // and the next compaction is free to drop the old versions
      yield* e.write([put("g/a", "3")]);
      yield* e.flush();
      const j3 = e.planCompaction(true)!;
      expect(j3.retention).toEqual([]);
      expect(j3.l1.length).toBe(1);
      const o3 = yield* runCompaction(h.r2, Engine.message(j3), port(e));
      expect(o3.outputRecords).toBe(2); // a(newest), c — b's tombstone and old versions of a dropped (d lives in a non-overlapping L1 table)
      expect((yield* e.get(utf8("g/b"))).value).toBeNull();
      expect(str((yield* e.get(utf8("g/a"))).value)).toBe("3");
    }),
  );
});

describe("backpressure", () => {
  it.live("bounded buffers: writes are rejected while flushing falls behind, then recover", () =>
    Effect.gen(function* () {
      const h = harness({ maxUnflushedBytes: 4096, flushBytes: 2048, backpressureWaitMs: 100, maxPendingBytes: 2048 });
      const fs = h.faults();
      const e = yield* h.open(fs);
      const g = yield* Deferred.make<void>();
      fs.add({ op: "put", keyIncludes: "/sst/", phase: "before", action: "pause", gate: g });
      const results: string[] = [];
      for (let i = 0; i < 60; i++) results.push(yield* code(e.write([put(`bp/${i}`, "x".repeat(100))])));
      expect(results).toContain("Backpressure");
      expect(e.memBytes()).toBeLessThanOrEqual(4096 + 256);
      expect(e.metrics.maxPendingBytesSeen).toBeLessThanOrEqual(2048);
      Deferred.doneUnsafe(g, Exit.void);
      yield* e.flush();
      yield* e.write([put("bp/after", "ok")]);
      expect(e.metrics.backpressureRejects).toBeGreaterThan(0);
      const okCount = results.filter((r) => r === "ok").length;
      const b = yield* h.open();
      const all = yield* b.scan({ start: utf8("bp/"), end: utf8("bp0"), limit: 1000 });
      expect(all.items.length).toBe(okCount + 1); // every acknowledged write, nothing else
    }),
  );
});
