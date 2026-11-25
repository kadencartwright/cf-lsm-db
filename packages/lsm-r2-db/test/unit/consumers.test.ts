/**
 * The ordered-consumer contract (docs/architecture.md, "Consumers"):
 *  - changesInOrder delivers every version in a range in commit order, deletes included;
 *  - a prefix-scoped cursor pins history only for its prefix: its unread changes
 *    (overwrites and deletes) survive compaction, while unrelated keys are compacted
 *    and opt-in retention of unrelated prefixes is not held back.
 */
import { describe, expect, it } from "vitest";
import { fromUtf8, utf8 } from "../../src/core/bytes.ts";
import { runCompaction } from "../../src/core/compactor.ts";
import { ShardEngine } from "../../src/core/engine.ts";
import { MemStore } from "../../src/core/store.ts";
import { RangeCache } from "../../src/core/tables.ts";
import type { Op } from "../../src/core/types.ts";
import { FakeClock, smallConfig } from "../support/model.ts";

const put = (k: string, v: string): Op => ({ kind: "put", key: utf8(k), value: utf8(v) });
const del = (k: string): Op => ({ kind: "del", key: utf8(k) });

async function open() {
  const clock = new FakeClock(1_000_000);
  const mem = new MemStore(clock.now);
  const e = await ShardEngine.open({ store: mem, shard: 0, config: smallConfig({ gcGraceMs: 1_000 }), clock: clock.now, cache: new RangeCache(0) });
  const compactAll = async () => {
    await e.flush();
    for (let i = 0; i < 4; i++) {
      const job = e.planCompaction(true);
      if (!job) break;
      const r = await runCompaction(mem, ShardEngine.message(job), { register: async (j, t, a) => e.registerAttempt(j, t, a), install: (j, t, a, o) => e.installCompaction(j, t, a, o) });
      expect(r.result.status).toBe("installed");
    }
  };
  return { e, mem, clock, compactAll };
}
const versions = async (e: ShardEngine, from: number, prefix?: string) =>
  (await e.changesInOrder({ from, to: Number.MAX_SAFE_INTEGER, prefix: prefix ? utf8(prefix) : undefined })).items.map((v) => `${v.seq}:${fromUtf8(v.key)}=${v.value ? fromUtf8(v.value) : "∅"}`);

describe("ordered consumers", () => {
  it("changesInOrder: commit order across keys, every version, deletes included, unflushed included", async () => {
    const { e } = await open();
    await e.write([put("t/b", "1")]);
    await e.write([put("t/a", "1")]);
    await e.write([put("t/b", "2"), put("t/a", "2")]); // one batch: same seq, key order within it
    await e.write([del("t/b")]);
    await e.write([put("u/x", "1")]);
    expect(await versions(e, 1, "t/")).toEqual(["1:t/b=1", "2:t/a=1", "3:t/a=2", "3:t/b=2", "4:t/b=∅"]);
    await e.flush();
    expect(await versions(e, 2, "t/")).toEqual(["2:t/a=1", "3:t/a=2", "3:t/b=2", "4:t/b=∅"]);
    await expect(e.changesInOrder({ from: 1, to: 10, maxVersions: 3 })).rejects.toThrow(/smaller range/);
  });

  it("a prefix-scoped cursor keeps its unread overwrites and deletes through compaction; other keys compact", async () => {
    const { e, compactAll } = await open();
    await e.registerCursor("sync", { from: 0, prefix: utf8("t/") });
    for (let i = 1; i <= 3; i++) await e.write([put("t/k", `v${i}`), put("o/k", `v${i}`)]);
    await e.write([del("t/k"), del("o/k")]);
    await compactAll();
    // Every unread version under t/ survived; o/ collapsed (its tombstone dropped at the bottom level).
    expect(await versions(e, 1, "t/")).toEqual(["1:t/k=v1", "2:t/k=v2", "3:t/k=v3", "4:t/k=∅"]);
    expect(await versions(e, 1, "o/")).toEqual([]);
    // After the consumer advances, its history may be compacted away.
    await e.flush();
    await e.advanceCursor("sync", 1, 4, "done");
    await e.write([put("t/k", "v5")]); // overlaps the L1 table holding t/k, so compaction rewrites it
    await compactAll();
    expect(await versions(e, 1, "t/")).toEqual(["5:t/k=v5"]); // the read history (and its tombstone) is gone
  });

  it("a lagging prefix-scoped consumer does not hold back retention of an unrelated prefix", async () => {
    const { e, compactAll } = await open();
    await e.registerCursor("export", { from: 0, pinsChanges: false });
    await e.registerCursor("slow-view", { from: 0, prefix: utf8("pid:") }); // never advances
    await e.setRetentionPolicy({ id: "ev-tail", prefix: utf8("ev/"), cursor: "export" });
    for (let i = 0; i < 20; i++) await e.write([put(`ev/${String(i).padStart(3, "0")}`, "x"), put(`pid:1/f/${i}`, "y")]);
    await e.flush();
    await e.advanceCursor("export", 1, 20, "exported");
    await compactAll();
    const ev = await e.scan({ start: utf8("ev/"), end: utf8("ev0"), limit: 100 });
    expect(ev.items.length).toBe(0); // evicted despite the lagging pid: consumer
    const pid = await e.scan({ start: utf8("pid:"), end: utf8("pid;"), limit: 100 });
    expect(pid.items.length).toBe(20);
  });

  it("an unscoped pinning cursor still holds back everything (previous behavior)", async () => {
    const { e, compactAll } = await open();
    await e.registerCursor("export", { from: 0, pinsChanges: false });
    await e.registerCursor("global", { from: 0 }); // pins all keys
    await e.setRetentionPolicy({ id: "ev-tail", prefix: utf8("ev/"), cursor: "export" });
    for (let i = 0; i < 5; i++) await e.write([put(`ev/${i}`, "x")]);
    await e.flush();
    await e.advanceCursor("export", 1, 5, "exported");
    await compactAll();
    expect((await e.scan({ start: utf8("ev/"), end: utf8("ev0"), limit: 100 })).items.length).toBe(5);
  });

  it("the prefix pin survives recovery from the object store", async () => {
    const { e, mem, clock } = await open();
    await e.registerCursor("sync", { from: 0, prefix: utf8("t/") });
    await e.write([put("t/k", "1")]);
    await e.flush();
    const e2 = await ShardEngine.open({ store: mem, shard: 0, config: smallConfig({ gcGraceMs: 1_000 }), clock: clock.now, cache: new RangeCache(0) });
    expect(e2.state.cursors.sync).toMatchObject({ pinsChanges: true, prefix: "742f" });
  });
});
