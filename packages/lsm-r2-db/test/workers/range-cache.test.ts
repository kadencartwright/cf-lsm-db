/**
 * The ShardOwner's persistent range tier on real Durable Object SQLite (workerd),
 * through the API Worker and the emulated R2 bucket: off by default, restart
 * reads served locally with no durable writes on hits, both write schedules,
 * corruption, bounded queue and the experimental size cap.
 */
import { describe, expect, it } from "@effect/vitest";
import { Effect } from "effect";
import { call, until } from "./helpers.ts";

const segmentOn = (shard: number, tag: string) =>
  Effect.gen(function* () {
    for (let i = 0; i < 500; i++) if ((yield* call("GET", `/v1/route?key=${tag}${i}/x`)).body.shard === shard) return `${tag}${i}`;
    return yield* Effect.die(new Error("no segment"));
  });

const S = 3;
const N = 120;
const status = () => call("GET", `/admin/${S}/status`).pipe(Effect.map((r) => r.body));
const tier = (body: Record<string, unknown>) => call("POST", `/test/${S}/range-cache`, body).pipe(Effect.map((r) => r.body));

/** N keys on shard S, flushed into tables; returns the key names. */
const load = (tag: string) =>
  Effect.gen(function* () {
    const seg = yield* segmentOn(S, tag);
    const keys = Array.from({ length: N }, (_, i) => `${seg}/k${String(i).padStart(4, "0")}`);
    for (let i = 0; i < N; i += 40) {
      const r = yield* call("POST", "/v1/batch", { ops: keys.slice(i, i + 40).map((k) => ({ op: "put", key: k, value: `v-${k}` })) });
      expect(r.status).toBe(200);
    }
    expect((yield* call("POST", `/admin/${S}/flush`)).status).toBe(200);
    return keys;
  });
const readAll = (keys: string[]) =>
  Effect.forEach(keys, (k) => call("GET", `/v1/kv/${k}`).pipe(Effect.tap((r) => Effect.sync(() => expect(r.body.value).toBe(`v-${k}`)))), { concurrency: 8, discard: true });

describe("persistent range tier (DO SQLite)", () => {
  it.live("is off by default: no tier, no cache table", () =>
    Effect.gen(function* () {
      yield* status();
      const local = (yield* call("GET", `/test/2/local`)).body;
      expect(local.tables).not.toContain("range_cache");
      expect((yield* call("GET", `/admin/2/status`)).body.rangeCache).toBeNull();
    }),
  );

  for (const schedule of ["background", "alarm"] as const)
    it.live(`${schedule} schedule: a restarted object answers from SQLite with no R2 range reads and no writes on hits`, () =>
      Effect.gen(function* () {
        yield* tier({ config: { enabled: true, schedule, flushDelayMs: 30, syncProbe: "all", admission: { policy: "all" } }, wipe: true });
        const keys = yield* load(`rc-${schedule}`);
        yield* readAll(keys);
        const filled = yield* until(status(), (s) => s.rangeCache.pendingEntries === 0 && s.rangeCache.tableBytes > 0);
        if (schedule === "alarm") expect(filled.do.tierAlarmFlushes).toBeGreaterThan(0);
        else expect(filled.do.tierAlarmFlushes).toBe(0);
        expect(filled.rangeCache.lagMax).toBeGreaterThanOrEqual(0);

        yield* tier({}); // restart: RAM, queue and incarnation gone; the table stays
        yield* status(); // reopen (recovery reads are not what we measure)
        yield* call("POST", `/admin/${S}/reset-counters`);
        yield* readAll(keys);
        const s = yield* status();
        expect(s.r2.rangeGet).toBe(0);
        expect(s.tables.syncLocalHits).toBeGreaterThan(0);
        expect(s.tables.sourceGets).toBe(0);
        expect(s.rangeCache.hits).toBeGreaterThan(0);
        expect(s.rangeCache.rowsWritten).toBe(0); // no durable writes on hits
        expect(s.rangeCache.queued).toBe(0);
        expect(s.rangeCache.flushes).toBe(0);
        expect(s.r2.classA).toBe(0); // caching adds no authoritative (R2) writes
        if (schedule === "background") expect(s.do.alarmsSet).toBe(0);
        // Idle: nothing scheduled once drained.
        expect(s.rangeCache.timerArmed).toBe(false);
      }),
    );

  it.live("corrupt rows are dropped and re-read from R2; reads stay correct", () =>
    Effect.gen(function* () {
      yield* tier({ config: { enabled: true, schedule: "background", flushDelayMs: 20, syncProbe: "all", admission: { policy: "all" } }, wipe: true });
      const keys = yield* load("rc-corrupt");
      yield* readAll(keys);
      yield* until(status(), (s) => s.rangeCache.pendingEntries === 0 && s.rangeCache.tableBytes > 0);
      yield* tier({ corrupt: true });
      yield* tier({});
      yield* readAll(keys);
      const s = yield* status();
      expect(s.tables.localCorrupt).toBeGreaterThan(0);
      expect(s.tables.sourceGets).toBeGreaterThan(0);
      const after = yield* until(status(), (x) => x.rangeCache.pendingEntries === 0);
      expect(after.rangeCache.corruptDeletes).toBeGreaterThan(0);
      expect(after.rangeCache.errors).toBe(0);
      // The repaired rows are good: another restart reads them without corruption or R2.
      yield* tier({});
      yield* status();
      yield* call("POST", `/admin/${S}/reset-counters`);
      yield* readAll(keys);
      const again = yield* status();
      expect(again.tables.localCorrupt).toBe(0);
      expect(again.r2.rangeGet).toBe(0);
    }),
  );

  it.live("the queue is bounded (excess dropped) and the experimental cap evicts oldest first", () =>
    Effect.gen(function* () {
      yield* tier({ config: { enabled: true, schedule: "background", flushDelayMs: 60_000, queueEntries: 5, syncProbe: "none", admission: { policy: "all" } }, wipe: true });
      const keys = yield* load("rc-bound");
      yield* readAll(keys);
      const q = yield* status();
      expect(q.rangeCache.pendingEntries).toBeLessThanOrEqual(5);
      expect(q.rangeCache.dropped).toBeGreaterThan(0);

      yield* tier({ config: { enabled: true, schedule: "background", flushDelayMs: 20, capBytes: 4096, metaBytes: 2048, syncProbe: "none", admission: { policy: "all" } }, wipe: true });
      yield* readAll(keys);
      const c = yield* until(status(), (s) => s.rangeCache.pendingEntries === 0 && s.rangeCache.flushes > 0);
      expect(c.rangeCache.tableBytes).toBeLessThanOrEqual(4096);
      expect(c.rangeCache.evictedObjects).toBeGreaterThan(0);
      yield* tier({ config: null, wipe: true }); // back to the environment's (off) configuration
      expect((yield* status()).rangeCache).toBeNull();
    }),
  );

  it.live("real DO row counters: single-tree vs rowid+index schema (insert, hit, cleanup)", () =>
    Effect.gen(function* () {
      const out: Record<string, { perInsert: number; perHit: number; inserted: number }> = {};
      for (const schema of ["single", "rowid"] as const) {
        yield* tier({ config: { enabled: true, schema, schedule: "background", flushDelayMs: 20, syncProbe: "all", admission: { policy: "all" } }, wipe: true });
        const keys = yield* load(`rc-schema-${schema}`);
        yield* call("POST", `/admin/${S}/reset-counters`);
        yield* readAll(keys);
        const w = yield* until(status(), (s) => s.rangeCache.pendingEntries === 0 && s.rangeCache.inserted > 0);
        yield* tier({});
        yield* status();
        yield* call("POST", `/admin/${S}/reset-counters`);
        yield* readAll(keys);
        const h = yield* status();
        out[schema] = { perInsert: w.rangeCache.rowsWritten / w.rangeCache.inserted, perHit: h.rangeCache.rowsRead / Math.max(1, h.rangeCache.hits), inserted: w.rangeCache.inserted };
        expect(h.rangeCache.rowsWritten).toBe(0);
      }
      console.log("DO row counters", JSON.stringify(out));
      expect(out.single!.perInsert).toBeLessThan(out.rowid!.perInsert);
    }),
  );

  it.live("ranges of tables that GC deleted (after compaction, no lease) are removed from the tier", () =>
    Effect.gen(function* () {
      yield* tier({ config: { enabled: true, schedule: "background", flushDelayMs: 20, syncProbe: "none", admission: { policy: "all" } }, wipe: true });
      const keys = yield* load("rc-gc");
      yield* readAll(keys);
      const before = yield* until(status(), (s) => s.rangeCache.pendingEntries === 0 && s.rangeCache.tableBytes > 0);
      const oldTables = [...before.l0Keys, ...before.l1Keys];
      expect((yield* call("POST", `/admin/${S}/compact`)).status).toBe(200);
      yield* until(status(), (s) => s.l0 === 0 && !s.l1Keys.some((k: string) => oldTables.includes(k)), 30_000);
      yield* Effect.sleep(1_200); // past gcGraceMs (test config)
      // GC runs from the shard's own maintenance (alarm) or this explicit call, whichever comes first.
      expect((yield* call("POST", `/admin/${S}/gc`)).status).toBe(200);
      const after = yield* until(status(), (s) => s.rangeCache.cleanedRanges - before.rangeCache.cleanedRanges >= before.rangeCache.inserted && s.rangeCache.pendingEntries === 0 && !s.rangeCache.timerArmed);
      // Every range cached before compaction belonged to the old tables, and all of them are gone.
      // (The owner reads the new tables' tails when it installs them, so the total need not shrink.)
      expect(after.rangeCache.cleanedRanges - before.rangeCache.cleanedRanges).toBeGreaterThanOrEqual(before.rangeCache.inserted);
      expect(after.rangeCache.classBytes.data).toBe(0);
      yield* readAll(keys); // still correct from the compacted tables
    }),
  );
});
