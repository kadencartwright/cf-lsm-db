/**
 * Tiers below the RAM cache (seam A: a synchronous local tier; seam B: the range
 * source). Reads stay correct whatever the tier does: misses, throws, corrupt
 * bytes. Uses the real engine to write tables and WALs on a memory store.
 */
import { describe, expect, it } from "@effect/vitest";
import { Effect } from "effect";
import { fromUtf8, utf8 } from "../../src/core/bytes.ts";
import { ShardEngine } from "../../src/core/engine.ts";
import { type ImmutableRange, type LocalRangeTier, rangeId, type TableTiers } from "../../src/core/ranges.ts";
import { SnapshotReader } from "../../src/core/reader.ts";
import { countingStore, memStore, type ObjectStoreShape } from "../../src/core/store.ts";
import { MISS, RangeCache, TableReader } from "../../src/core/tables.ts";
import type { Version } from "../../src/core/types.ts";
import { type ReadView, viewGet, viewGetSync, viewScan } from "../../src/core/view.ts";
import { smallConfig } from "../support/model.ts";

interface MemTier extends LocalRangeTier {
  m: Map<string, Uint8Array>;
  offers: ImmutableRange[];
}
function memTier(o: { throwGet?: boolean; throwOffer?: boolean } = {}, from?: MemTier, keep: (r: ImmutableRange) => boolean = () => true): MemTier {
  const m = new Map<string, Uint8Array>();
  if (from) for (const r of from.offers) if (keep(r) && from.m.has(rangeId(r))) m.set(rangeId(r), from.m.get(rangeId(r))!.slice());
  const t: MemTier = {
    m,
    offers: [],
    getSync: (id) => {
      if (o.throwGet) throw new Error("disk error");
      return m.get(id);
    },
    offer: (id, b, r) => {
      if (o.throwOffer) throw new Error("disk full");
      t.offers.push(r);
      m.set(id, b.slice());
    },
    drop: (id) => void m.delete(id),
  };
  return t;
}

const key = (i: number) => utf8(`k/${String(i).padStart(4, "0")}`);
const N = 60;
const value = (v: Version | undefined | typeof MISS) => (v === MISS ? "MISS" : v && v.value ? fromUtf8(v.value) : null);

/** Tables on a memory store, read once through a tier so it holds every tail and block. */
const fixture = Effect.gen(function* () {
  const mem = memStore();
  const warm = memTier();
  const e = yield* ShardEngine.open({ store: mem, shard: 0, config: smallConfig(), cache: new RangeCache(1 << 20), tiers: { local: warm, admission: { policy: "all" } } });
  // Two overlapping L0 tables (evens, then odds): point reads consult both.
  for (const parity of [0, 1]) {
    for (let i = parity; i < N; i += 2) yield* e.write([{ kind: "put", key: key(i), value: utf8(`v${i}`) }]);
    yield* e.flush();
  }
  const view: ReadView = { mem: [], l0: e.state.l0, runs: e.state.runs.map((r) => r.tables), atSeq: e.state.lastSeq };
  for (let i = 0; i < N; i++) expect(value(yield* viewGet(e.reader, view, key(i)))).toBe(`v${i}`);
  expect(view.l0.length + view.runs.flat().length).toBeGreaterThan(1);
  return { mem, warm, view, e };
});

/** A "restarted" reader: empty RAM, a counting store, the given tiers. */
const restarted = (mem: ObjectStoreShape, tiers: TableTiers) => {
  const store = countingStore(mem);
  return { store, reader: new TableReader(store, new RangeCache(1 << 20), tiers) };
};

describe("local range tier", () => {
  it.live("a restarted reader answers from the local tier without touching the store", () =>
    Effect.gen(function* () {
      const { mem, warm, view } = yield* fixture;
      expect(warm.offers.some((r) => r.kind === "tail")).toBe(true);
      expect(warm.offers.some((r) => r.kind === "block" && r.intent === "point")).toBe(true);
      const { store, reader } = restarted(mem, { local: memTier({}, warm) });
      for (let i = 0; i < N; i++) expect(value(yield* viewGet(reader, view, key(i)))).toBe(`v${i}`);
      expect(store.counts.rangeGet).toBe(0);
      expect(reader.stats.sourceGets).toBe(0);
      expect(reader.stats.localHits).toBeGreaterThan(0);
    }),
  );

  it.live("sync probe modes: none = RAM only, tails = bloom checks, all = whole read", () =>
    Effect.gen(function* () {
      const { mem, warm, view } = yield* fixture;
      const present = key(17);
      const absent = Array.from({ length: 30 }, (_, i) => utf8(`k/${String(i).padStart(4, "0")}x`));
      const none = restarted(mem, { local: memTier({}, warm), syncProbe: "none" }).reader;
      expect(viewGetSync(none, view, present)).toBe(MISS);
      expect(none.stats.syncLocalHits + none.stats.syncLocalMisses).toBe(0);

      const tails = restarted(mem, { local: memTier({}, warm), syncProbe: "tails" }).reader;
      expect(viewGetSync(tails, view, present)).toBe(MISS); // blocks are not probed synchronously
      expect(tails.stats.syncLocalHits).toBeGreaterThan(0);
      const resolved = absent.filter((k) => viewGetSync(tails, view, k) !== MISS).length;
      expect(resolved).toBeGreaterThan(absent.length * 0.8); // bloom says absent, answered synchronously

      const all = restarted(mem, { local: memTier({}, warm), syncProbe: "all" });
      expect(value(viewGetSync(all.reader, view, present))).toBe("v17");
      expect(all.store.counts.rangeGet).toBe(0);
    }),
  );

  it.live("duplicate probes: a sync miss is probed again on the async path unless memoized", () =>
    Effect.gen(function* () {
      const { mem, warm, view } = yield* fixture;
      const tailsOnly = (r: ImmutableRange) => r.kind === "tail";
      const noMemo = restarted(mem, { local: memTier({}, warm, tailsOnly), syncProbe: "all", probeMemo: false }).reader;
      expect(viewGetSync(noMemo, view, key(5))).toBe(MISS);
      expect(value(yield* viewGet(noMemo, view, key(5)))).toBe("v5");
      expect(noMemo.stats.duplicateProbes).toBeGreaterThan(0);
      expect(noMemo.stats.memoSkips).toBe(0);

      const memo = restarted(mem, { local: memTier({}, warm, tailsOnly), syncProbe: "all" }).reader;
      expect(viewGetSync(memo, view, key(5))).toBe(MISS);
      expect(value(yield* viewGet(memo, view, key(5)))).toBe("v5");
      expect(memo.stats.duplicateProbes).toBe(0);
      expect(memo.stats.memoSkips).toBeGreaterThan(0);
      expect(memo.stats.sourceGets).toBeGreaterThan(0);
    }),
  );

  it.live("corrupt local bytes are dropped and re-read from the store, on both paths", () =>
    Effect.gen(function* () {
      const { mem, warm, view } = yield* fixture;
      for (const mode of ["none", "all"] as const) {
        const tier = memTier({}, warm);
        for (const b of tier.m.values()) b[Math.floor(b.length / 2)]! ^= 0xff;
        const { reader } = restarted(mem, { local: tier, syncProbe: mode });
        for (let i = 0; i < N; i++) {
          const s = viewGetSync(reader, view, key(i));
          expect(s === MISS || value(s) === `v${i}`).toBe(true);
          expect(value(yield* viewGet(reader, view, key(i)))).toBe(`v${i}`);
        }
        expect(reader.stats.localCorrupt).toBeGreaterThan(0);
        expect(reader.stats.sourceGets).toBeGreaterThan(0);
        // Re-offered good bytes now serve a fresh reader with no store reads.
        const again = restarted(mem, { local: tier });
        for (let i = 0; i < N; i++) expect(value(yield* viewGet(again.reader, view, key(i)))).toBe(`v${i}`);
        expect(again.store.counts.rangeGet).toBe(0);
      }
    }),
  );

  it.live("a tier that throws never fails a read", () =>
    Effect.gen(function* () {
      const { mem, view } = yield* fixture;
      const { reader } = restarted(mem, { local: memTier({ throwGet: true, throwOffer: true }), syncProbe: "all" });
      for (let i = 0; i < N; i++) {
        const s = viewGetSync(reader, view, key(i)); // earlier reads warm RAM: a hit is fine, never an error
        expect(s === MISS || value(s) === `v${i}`).toBe(true);
        expect(value(yield* viewGet(reader, view, key(i)))).toBe(`v${i}`);
      }
      expect(reader.stats.localErrors).toBeGreaterThan(0);
      expect(reader.stats.offers).toBe(0);
    }),
  );

  it.live("scans offer with intent scan; compaction read-ahead spans are never probed or offered", () =>
    Effect.gen(function* () {
      const { mem, view } = yield* fixture;
      const tier = memTier();
      const { reader } = restarted(mem, { local: tier, admission: { policy: "all" }, shortScanBlocks: 1 });
      const r = yield* viewScan(reader, view, { start: key(0), limit: 1000 });
      expect(r.items.length).toBe(N);
      expect(tier.offers.length).toBeGreaterThan(0);
      expect(tier.offers.every((o) => o.intent === "scan")).toBe(true); // bulk blocks are never offered
      expect(reader.stats.bulkReads).toBeGreaterThan(0);
      const before = tier.offers.length;
      const compaction = new TableReader(mem, new RangeCache(0), { local: tier });
      for (const t of [...view.l0, ...view.runs.flat()]) {
        const pull = compaction.iterate(t, undefined, undefined, 1 << 20);
        while (yield* pull);
      }
      expect(tier.offers.length).toBe(before); // nothing read for compaction is offered
      expect(compaction.stats.sourceGets).toBeGreaterThan(0);
    }),
  );

  it.live("WAL objects go through the tiers too, verified by sha256", () =>
    Effect.gen(function* () {
      const mem = memStore();
      const e = yield* ShardEngine.open({ store: mem, shard: 0, config: smallConfig(), cache: new RangeCache(0) });
      // WAL objects are not offered unless asked for (they are short-lived).
      const off = memTier();
      yield* new SnapshotReader(mem, { maxManifestAgeMs: 0 }, new RangeCache(1 << 20), { local: off }).getPublished(0, key(0));
      expect(off.offers.length).toBe(0);
      for (let i = 0; i < 10; i++) yield* e.write([{ kind: "put", key: key(i), value: utf8(`w${i}`) }]); // unflushed: WAL only
      const warm = memTier();
      const r1 = new SnapshotReader(mem, { maxManifestAgeMs: 0 }, new RangeCache(1 << 20), { local: warm, admission: { wal: true } });
      expect(fromUtf8((yield* r1.getPublished(0, key(3))).value!)).toBe("w3");
      expect(warm.offers.filter((o) => o.kind === "wal").length).toBeGreaterThan(0);

      const r2 = new SnapshotReader(mem, { maxManifestAgeMs: 0 }, new RangeCache(1 << 20), { local: memTier({}, warm) });
      expect(fromUtf8((yield* r2.getPublished(0, key(7))).value!)).toBe("w7");
      expect(r2.tables.stats.sourceGets).toBe(0);
      expect(r2.tables.stats.localHits).toBeGreaterThan(0);

      const bad = memTier({}, warm);
      for (const b of bad.m.values()) b[b.length - 1]! ^= 0xff;
      const r3 = new SnapshotReader(mem, { maxManifestAgeMs: 0 }, new RangeCache(1 << 20), { local: bad });
      expect(fromUtf8((yield* r3.getPublished(0, key(7))).value!)).toBe("w7");
      expect(r3.tables.stats.localCorrupt).toBeGreaterThan(0);
    }),
  );
});

describe("admission policies and scans", () => {
  const offered = (t: MemTier, kind: string) => t.offers.filter((o) => o.kind === kind).length;

  it.live("all / second-fetch / meta-second / meta-repeat decide what is offered, and when", () =>
    Effect.gen(function* () {
      const { mem, view } = yield* fixture;
      const k = key(9);
      // Refetch on every read (RAM never holds anything): the second read is a second source fetch.
      const twice = (policy: "all" | "second-fetch" | "meta-second") =>
        Effect.gen(function* () {
          const t = memTier();
          const r = new TableReader(mem, new RangeCache(0), { local: t, admission: { policy } });
          yield* viewGet(r, view, k);
          const first = { tail: offered(t, "tail"), block: offered(t, "block") };
          // A different tier copy so the second read is not served locally.
          const r2 = new TableReader(mem, new RangeCache(0), { local: { ...t, getSync: () => undefined }, admission: { policy } });
          (r2 as unknown as { seen: unknown }).seen = (r as unknown as { seen: unknown }).seen;
          yield* viewGet(r2, view, k);
          return { first, second: { tail: offered(t, "tail") - first.tail, block: offered(t, "block") - first.block } };
        });
      const all = yield* twice("all");
      expect(all.first.tail).toBeGreaterThan(0);
      expect(all.first.block).toBeGreaterThan(0);
      const sf = yield* twice("second-fetch");
      expect(sf.first).toEqual({ tail: 0, block: 0 });
      expect(sf.second.tail).toBeGreaterThan(0);
      expect(sf.second.block).toBeGreaterThan(0);
      const ms = yield* twice("meta-second");
      expect(ms.first.tail).toBeGreaterThan(0);
      expect(ms.first.block).toBe(0);
      expect(ms.second.block).toBeGreaterThan(0);

      // meta-repeat: a block that stays in RAM is offered on its second logical access, from RAM bytes.
      const t = memTier();
      const r = new TableReader(mem, new RangeCache(1 << 20), { local: t, admission: { policy: "meta-repeat" } });
      yield* viewGet(r, view, k);
      expect(offered(t, "tail")).toBeGreaterThan(0);
      expect(offered(t, "block")).toBe(0);
      const gets = r.stats.sourceGets;
      expect(value(viewGetSync(r, view, k))).toBe("v9"); // a RAM hit on the synchronous path
      expect(offered(t, "block")).toBeGreaterThan(0);
      expect(r.stats.lateOffers).toBeGreaterThan(0);
      expect(r.stats.sourceGets).toBe(gets); // no refetch to admit
      // The offered bytes are the real block: a restarted reader answers from them.
      const again = restarted(mem, { local: memTier({}, t), syncProbe: "all" });
      expect(value(viewGetSync(again.reader, view, k))).toBe("v9");
    }),
  );

  it.live("a long scan neither fills RAM past its first blocks nor offers them, and leaves hot entries in RAM", () =>
    Effect.gen(function* () {
      const { mem, view } = yield* fixture;
      const t = memTier();
      const r = new TableReader(mem, new RangeCache(16 << 10), { local: t, admission: { policy: "all" }, shortScanBlocks: 2 });
      const hot = [key(3), key(40)];
      for (const k of hot) yield* viewGet(r, view, k);
      const res = yield* viewScan(r, view, { start: key(0), limit: 1000 });
      expect(res.items.map((x) => fromUtf8(x.key))).toEqual(Array.from({ length: N }, (_, i) => fromUtf8(key(i))));
      expect(r.stats.bulkReads).toBeGreaterThan(0);
      for (const k of hot) expect(viewGetSync(r, view, k)).not.toBe(MISS); // still in RAM
      expect(t.offers.filter((o) => o.intent === "bulk").length).toBe(0);
    }),
  );

  it.live("without a local tier the RAM path does no admission bookkeeping", () =>
    Effect.gen(function* () {
      const { mem, view } = yield* fixture;
      const r = new TableReader(mem, new RangeCache(1 << 20));
      for (let i = 0; i < N; i++) yield* viewGet(r, view, key(i));
      for (let i = 0; i < N; i++) expect(value(viewGetSync(r, view, key(i)))).toBe(`v${i}`);
      expect(r.stats.byKind.block).toEqual({ ram: 0, local: 0, source: 0, offers: 0 });
      expect(r.stats.offers + r.stats.notAdmitted + r.stats.lateOffers).toBe(0);
    }),
  );

  it.live("a short scan reads only the blocks its page needs (merge read-ahead bounded by the limit)", () =>
    Effect.gen(function* () {
      const mem = memStore();
      const e = yield* ShardEngine.open({ store: mem, shard: 0, config: smallConfig(), cache: new RangeCache(0) });
      yield* e.write(Array.from({ length: 400 }, (_, i) => ({ kind: "put" as const, key: key(i), value: utf8(`v${i}`) })));
      yield* e.flush();
      const view: ReadView = { mem: [], l0: e.state.l0, runs: e.state.runs.map((r) => r.tables), atSeq: e.state.lastSeq };
      const r = new TableReader(mem, new RangeCache(0));
      const page = yield* viewScan(r, view, { start: key(20), limit: 3 });
      expect(page.items.map((x) => fromUtf8(x.key))).toEqual([20, 21, 22].map((i) => fromUtf8(key(i))));
      expect(page.more).toBe(true);
      const blocks = (yield* new TableReader(mem, new RangeCache(0)).tail(view.l0[0]!)).index.length;
      expect(blocks).toBeGreaterThan(20);
      expect(r.stats.sourceGets).toBeLessThanOrEqual(1 + 2); // the tail and the block(s) holding keys 20-23
    }),
  );
});
