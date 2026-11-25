/**
 * The Durable Object range tier's own logic (queue, batches, budgets, cleanup,
 * failures, one-shot scheduling) on a node:sqlite stand-in for DO SQL. Real DO
 * row counters and output gates are exercised in test/workers/range-cache.test.ts.
 */
import { describe, expect, it } from "@effect/vitest";
import { Effect } from "effect";
import { DoRangeTier, defaultRangeCacheConfig, type RangeCacheConfig } from "../../src/cloudflare/range-cache.ts";
import { type ImmutableRange, rangeId } from "../../src/core/ranges.ts";
import { nodeSql } from "../support/node-sql.ts";

const range = (obj: string, i: number, kind: "tail" | "block" | "wal" = "block"): ImmutableRange => ({ key: `s/sst/${obj}.sst`, check: "00000001", offset: i * 100, length: 100, kind, intent: "point" });
const bytes = (n: number, fill = 7) => new Uint8Array(n).fill(fill);
const make = (over: Partial<RangeCacheConfig> = {}, db = nodeSql()) => {
  const arms: number[] = [];
  const t = new DoRangeTier(db.sql, db.transactionSync, { ...defaultRangeCacheConfig, enabled: true, flushDelayMs: 10, ...over }, (at) => void arms.push(at));
  return { t, db, arms };
};
const put = (t: DoRangeTier, r: ImmutableRange, n: number) => t.offer(rangeId(r), bytes(n), r);

describe.each(["single", "rowid"] as const)("DO range tier (%s schema)", (schema) => {
  it("queues (deduplicated, bounded), writes in batches, and survives a restart of the object", () => {
    const { t, db } = make({ schema, queueEntries: 3 });
    const rs = [0, 1, 2, 3].map((i) => range("a", i));
    for (const r of rs) put(t, r, 50);
    put(t, rs[0]!, 50);
    expect(t.report()).toMatchObject({ pendingEntries: 3, dropped: 1, deduped: 1 });
    expect(t.getSync(rangeId(rs[0]!))).toBeDefined(); // queued bytes are served
    t.flushAll();
    const r = t.report();
    expect(r).toMatchObject({ pendingEntries: 0, inserted: 3, tableBytes: 150 });
    // A restarted object (new tier, same database) knows its bytes and serves rows.
    const t2 = new DoRangeTier(db.sql, db.transactionSync, t.cfg, () => {});
    expect(t2.report().tableBytes).toBe(150);
    expect(t2.getSync(rangeId(rs[1]!))?.length).toBe(50);
    expect(t2.stats.rowsWritten).toBe(0); // hits never write
    t.discardMemory();
  });

  it("over the cap, the class furthest over its budget evicts its oldest objects; classes borrow while under the cap", () => {
    const { t } = make({ schema, capBytes: 1000, metaBytes: 200, evictPerStep: 1 });
    // data may borrow past its 800 budget while the total stays under the cap
    put(t, range("m1", 0, "tail"), 100);
    t.flushAll();
    for (let i = 0; i < 4; i++) put(t, range(`d${i}`, 0), 200);
    t.flushAll();
    expect(t.report().classBytes).toEqual({ meta: 100, data: 800, wal: 0 });
    put(t, range("m2", 0, "tail"), 100);
    t.flushAll();
    expect(t.report().classBytes).toEqual({ meta: 200, data: 800, wal: 0 }); // exactly at the cap
    // +200 data: total 1200 > cap; data is 200 over its budget, meta 0 over → data's oldest object goes.
    put(t, range("d9", 0), 200);
    t.flushAll();
    const r = t.report();
    expect(r.tableBytes).toBeLessThanOrEqual(1000);
    expect(r.evictedObjects).toBeGreaterThan(0);
    expect(t.getSync(rangeId(range("d0", 0)))).toBeUndefined(); // oldest data object went first
    expect(t.getSync(rangeId(range("d9", 0)))).toBeDefined();
    expect(t.getSync(rangeId(range("m1", 0, "tail")))).toBeDefined(); // meta within budget kept
    t.discardMemory();
  });

  it("forgets objects deleted by GC (bounded), including queued ranges of them", () => {
    const { t } = make({ schema, cleanupPerBatch: 1, cleanupQueue: 2 });
    for (const o of ["a", "b", "c"]) for (let i = 0; i < 3; i++) put(t, range(o, i), 10);
    t.flushAll();
    put(t, range("a", 9), 10); // queued, then forgotten
    t.forget(["s/sst/a.sst", "s/sst/b.sst", "s/sst/c.sst"]);
    expect(t.report().cleanupDropped).toBe(1); // the queue of obsolete objects is bounded
    t.flushAll();
    const r = t.report();
    expect(r.cleanedObjects).toBe(2);
    expect(r.cleanedRanges).toBe(6);
    expect(t.getSync(rangeId(range("a", 0)))).toBeUndefined();
    expect(t.getSync(rangeId(range("a", 9)))).toBeUndefined();
    expect(t.getSync(rangeId(range("c", 0)))).toBeDefined(); // left to FIFO eviction
    expect(r.tableBytes).toBe(30);
    t.discardMemory();
  });

  it.live("GC of objects never cached (e.g. WAL files) creates no work and no timer", () =>
    Effect.gen(function* () {
      const { t } = make({ schema, schedule: "background", flushDelayMs: 10 });
      put(t, range("a", 0), 10);
      t.flushAll();
      yield* Effect.sleep(30);
      const before = t.report().timersStarted;
      t.forget(["s/wal/0001.wal", "s/wal/0002.wal", "s/sst/never.sst"]);
      expect(t.report()).toMatchObject({ timerArmed: false, timersStarted: before, cleanupDropped: 0 });
      expect(t.hasWork).toBe(false);
      t.forget(["s/sst/a.sst"]);
      expect(t.hasWork).toBe(true);
      t.discardMemory();
    }),
  );

  it("a failing write is contained: counted, rolled back, never thrown; later batches work", () => {
    const db = nodeSql();
    const { t } = make({ schema }, db);
    put(t, range("a", 0), 10);
    db.failOn("INSERT OR IGNORE");
    expect(() => t.flushAll()).not.toThrow();
    expect(t.report()).toMatchObject({ errors: 1, tableBytes: 0, inserted: 0 });
    expect(t.getSync(rangeId(range("a", 0)))).toBeUndefined(); // the batch was discarded
    db.failOn(null);
    put(t, range("a", 1), 10);
    t.flushAll();
    expect(t.report()).toMatchObject({ errors: 1, tableBytes: 10, inserted: 1 });
    t.discardMemory();
  });

  it("stops inserting above maxDatabaseBytes (the real database size, not the logical bytes)", () => {
    const { t } = make({ schema, maxDatabaseBytes: 1 });
    put(t, range("a", 0), 10);
    t.flushAll();
    expect(t.report()).toMatchObject({ inserted: 0, sizeSkips: 1 });
    expect(t.report().databaseBytes).toBeGreaterThan(0);
    t.discardMemory();
  });

  it("corrupt rows are deleted and replaced in one batch", () => {
    const { t } = make({ schema });
    const r = range("a", 0);
    put(t, r, 10);
    t.flushAll();
    t.drop(rangeId(r));
    expect(t.getSync(rangeId(r))).toBeUndefined();
    t.offer(rangeId(r), bytes(10, 9), r);
    t.flushAll();
    expect(t.getSync(rangeId(r))?.[0]).toBe(9);
    expect(t.report()).toMatchObject({ corruptDeletes: 1, tableBytes: 10 });
    t.discardMemory();
  });
});

describe("DO range tier scheduling (scale to zero)", () => {
  it.live("background: one one-shot timer while work is queued, none once drained", () =>
    Effect.gen(function* () {
      const { t, arms } = make({ schedule: "background", flushDelayMs: 20, batchEntries: 2 });
      expect(t.report().timerArmed).toBe(false);
      for (let i = 0; i < 5; i++) put(t, range("a", i), 10);
      expect(t.report()).toMatchObject({ timerArmed: true, timersStarted: 1 });
      yield* Effect.sleep(200); // 3 batches of at most 2
      const r = t.report();
      expect(r).toMatchObject({ pendingEntries: 0, timerArmed: false, inserted: 5, flushes: 3, timersStarted: 3 });
      yield* Effect.sleep(100); // idle: nothing runs, nothing is scheduled
      expect(t.report()).toMatchObject({ timersStarted: 3, flushes: 3, timerArmed: false });
      expect(arms).toEqual([]);
      // A restart drops the queue and cancels the timer.
      put(t, range("b", 0), 10);
      expect(t.report().timerArmed).toBe(true);
      t.discardMemory();
      expect(t.report()).toMatchObject({ timerArmed: false, pendingEntries: 0 });
      yield* Effect.sleep(60);
      expect(t.report().flushes).toBe(3);
    }),
  );

  it("alarm: arms only while work is queued; never when idle", () => {
    const { t, arms } = make({ schedule: "alarm" });
    t.flushAll();
    expect(arms).toEqual([]);
    put(t, range("a", 0), 10);
    expect(arms.length).toBe(1);
    t.flushAll();
    expect(t.hasWork).toBe(false);
    expect(t.report().timerArmed).toBe(false);
  });
});
