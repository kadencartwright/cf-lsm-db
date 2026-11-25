/**
 * The ordered-consumer contract (docs/architecture.md, "Consumers"):
 *  - changesInOrder delivers every version in a range in commit order, deletes included;
 *  - a prefix-scoped cursor pins history only for its prefix: its unread changes
 *    (overwrites and deletes) survive compaction, while unrelated keys are compacted
 *    and opt-in retention of unrelated prefixes is not held back.
 */
import { describe, expect, it } from "@effect/vitest";
import { Effect } from "effect";
import { fromUtf8, utf8 } from "../../src/core/bytes.ts";
import { runCompaction } from "../../src/core/compactor.ts";
import { ShardEngine } from "../../src/core/engine.ts";
import { memStore } from "../../src/core/store.ts";
import { RangeCache } from "../../src/core/tables.ts";
import type { Op } from "../../src/core/types.ts";
import { FakeClock, smallConfig } from "../support/model.ts";

const put = (k: string, v: string): Op => ({ kind: "put", key: utf8(k), value: utf8(v) });
const del = (k: string): Op => ({ kind: "del", key: utf8(k) });

const open = () =>
  Effect.gen(function* () {
    const clock = new FakeClock(1_000_000);
    const mem = memStore(clock.now);
    const e = yield* ShardEngine.open({ store: mem, shard: 0, config: smallConfig({ gcGraceMs: 1_000 }), clock: clock.now, cache: new RangeCache(0) });
    const compactAll = Effect.gen(function* () {
      yield* e.flush();
      for (let i = 0; i < 4; i++) {
        const job = e.planCompaction(true);
        if (!job) break;
        const r = yield* runCompaction(mem, ShardEngine.message(job), { register: (j, t, a) => Effect.sync(() => e.registerAttempt(j, t, a)), install: (j, t, a, o) => e.installCompaction(j, t, a, o) });
        expect(r.result.status).toBe("installed");
      }
    });
    return { e, mem, clock, compactAll };
  });
const versions = (e: ShardEngine, from: number, prefix?: string) =>
  e.changesInOrder({ from, to: Number.MAX_SAFE_INTEGER, prefix: prefix ? utf8(prefix) : undefined }).pipe(Effect.map((r) => r.items.map((v) => `${v.seq}:${fromUtf8(v.key)}=${v.value ? fromUtf8(v.value) : "∅"}`)));

describe("ordered consumers", () => {
  it.live("changesInOrder: commit order across keys, every version, deletes included, unflushed included", () =>
    Effect.gen(function* () {
    const { e } = yield* open();
    yield* e.write([put("t/b", "1")]);
    yield* e.write([put("t/a", "1")]);
    yield* e.write([put("t/b", "2"), put("t/a", "2")]); // one batch: same seq, key order within it
    yield* e.write([del("t/b")]);
    yield* e.write([put("u/x", "1")]);
    expect(yield* versions(e, 1, "t/")).toEqual(["1:t/b=1", "2:t/a=1", "3:t/a=2", "3:t/b=2", "4:t/b=∅"]);
    yield* e.flush();
    expect(yield* versions(e, 2, "t/")).toEqual(["2:t/a=1", "3:t/a=2", "3:t/b=2", "4:t/b=∅"]);
    expect((yield* Effect.flip(e.changesInOrder({ from: 1, to: 10, maxVersions: 3 }))).message).toMatch(/smaller range/);
    }),
  );

  it.live("a prefix-scoped cursor keeps its unread overwrites and deletes through compaction; other keys compact", () =>
    Effect.gen(function* () {
    const { e, compactAll } = yield* open();
    yield* e.registerCursor("sync", { from: 0, prefix: utf8("t/") });
    for (let i = 1; i <= 3; i++) yield* e.write([put("t/k", `v${i}`), put("o/k", `v${i}`)]);
    yield* e.write([del("t/k"), del("o/k")]);
    yield* compactAll;
    // Every unread version under t/ survived; o/ collapsed (its tombstone dropped at the bottom level).
    expect(yield* versions(e, 1, "t/")).toEqual(["1:t/k=v1", "2:t/k=v2", "3:t/k=v3", "4:t/k=∅"]);
    expect(yield* versions(e, 1, "o/")).toEqual([]);
    // After the consumer advances, its history may be compacted away.
    yield* e.flush();
    yield* e.advanceCursor("sync", 1, 4, "done");
    yield* e.write([put("t/k", "v5")]); // overlaps the L1 table holding t/k, so compaction rewrites it
    yield* compactAll;
    expect(yield* versions(e, 1, "t/")).toEqual(["5:t/k=v5"]); // the read history (and its tombstone) is gone
    }),
  );

  it.live("a lagging prefix-scoped consumer does not hold back retention of an unrelated prefix", () =>
    Effect.gen(function* () {
    const { e, compactAll } = yield* open();
    yield* e.registerCursor("export", { from: 0, pinsChanges: false });
    yield* e.registerCursor("slow-view", { from: 0, prefix: utf8("pid:") }); // never advances
    yield* e.setRetentionPolicy({ id: "ev-tail", prefix: utf8("ev/"), cursor: "export" });
    for (let i = 0; i < 20; i++) yield* e.write([put(`ev/${String(i).padStart(3, "0")}`, "x"), put(`pid:1/f/${i}`, "y")]);
    yield* e.flush();
    yield* e.advanceCursor("export", 1, 20, "exported");
    yield* compactAll;
    const ev = yield* e.scan({ start: utf8("ev/"), end: utf8("ev0"), limit: 100 });
    expect(ev.items.length).toBe(0); // evicted despite the lagging pid: consumer
    const pid = yield* e.scan({ start: utf8("pid:"), end: utf8("pid;"), limit: 100 });
    expect(pid.items.length).toBe(20);
    }),
  );

  it.live("an unscoped pinning cursor still holds back everything (previous behavior)", () =>
    Effect.gen(function* () {
    const { e, compactAll } = yield* open();
    yield* e.registerCursor("export", { from: 0, pinsChanges: false });
    yield* e.registerCursor("global", { from: 0 }); // pins all keys
    yield* e.setRetentionPolicy({ id: "ev-tail", prefix: utf8("ev/"), cursor: "export" });
    for (let i = 0; i < 5; i++) yield* e.write([put(`ev/${i}`, "x")]);
    yield* e.flush();
    yield* e.advanceCursor("export", 1, 5, "exported");
    yield* compactAll;
    expect((yield* e.scan({ start: utf8("ev/"), end: utf8("ev0"), limit: 100 })).items.length).toBe(5);
    }),
  );

  it.live("the prefix pin survives recovery from the object store", () =>
    Effect.gen(function* () {
    const { e, mem, clock } = yield* open();
    yield* e.registerCursor("sync", { from: 0, prefix: utf8("t/") });
    yield* e.write([put("t/k", "1")]);
    yield* e.flush();
    const e2 = yield* ShardEngine.open({ store: mem, shard: 0, config: smallConfig({ gcGraceMs: 1_000 }), clock: clock.now, cache: new RangeCache(0) });
    expect(e2.state.cursors.sync).toMatchObject({ pinsChanges: true, prefix: "742f" });
    }),
  );
});
