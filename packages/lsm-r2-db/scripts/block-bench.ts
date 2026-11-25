/**
 * Phase 1 / item 5: SST block size (4 / 16 / 64 KiB) across the engine's
 * workloads, in process (memory store with simulated R2 latency for reads).
 *
 *   pnpm --filter @slate/lsm-r2-db block-bench [-- keys=100000 ops=10000 r2GetMs=12]
 *
 * Per block size: build cost (writes, flushes, compaction: R2 operations and
 * bytes, CPU), table shape (tables, blocks, tail bytes), point reads (uniform
 * and hot) and short / long scans on 4 MiB RAM (R2 GETs, bytes read per
 * operation = range amplification, latency, RAM hit ratio, CPU), and a restart
 * with the persistent tier (meta-repeat and meta-second admission: rows written
 * per cached MiB, R2 GETs saved). Op counts and bytes are protocol properties;
 * latencies and CPU are relative, in-process numbers.
 */
import { join, resolve } from "node:path";
import { Effect, FileSystem } from "effect";
import { DoRangeTier, defaultRangeCacheConfig } from "../src/cloudflare/range-cache.ts";
import { utf8 } from "../src/core/bytes.ts";
import { runCompaction } from "../src/core/compactor.ts";
import { ShardEngine } from "../src/core/engine.ts";
import type { AdmissionPolicy } from "../src/core/ranges.ts";
import { countingStore, memStore, type ObjectStoreShape } from "../src/core/store.ts";
import { RangeCache } from "../src/core/tables.ts";
import { defaultConfig, type EngineConfig } from "../src/core/types.ts";
import { nodeSql } from "../test/support/node-sql.ts";
import { runLocal } from "./local.ts";

const arg = (k: string, d: number) => Number(process.argv.find((a) => a.startsWith(`${k}=`))?.split("=")[1] ?? d);
const KEYS = arg("keys", 100_000);
const OPS = arg("ops", 10_000);
const R2_GET_MS = arg("r2GetMs", 12);
const CONC = 32;
const RAM = 4 << 20;
const key = (i: number) => utf8(`k/${String(i).padStart(8, "0")}`);
const lcg = (seed: number) => {
  let s = seed;
  return () => (s = (s * 16807) % 2147483647) / 2147483647;
};
const pct = (xs: number[], p: number) => {
  if (!xs.length) return 0;
  const s = [...xs].sort((a, b) => a - b);
  return +s[Math.min(s.length - 1, Math.floor((p / 100) * s.length))]!.toFixed(3);
};

function latencyStore(inner: ObjectStoreShape) {
  const on = { v: false };
  const s: ObjectStoreShape = { ...inner, get: (k, r) => (on.v ? Effect.sleep(R2_GET_MS) : Effect.void).pipe(Effect.andThen(inner.get(k, r))) };
  return { store: s, on };
}

const program = Effect.gen(function* () {
  const rows: Record<string, unknown>[] = [];
  for (const blockBytes of [4096, 16384, 65536]) {
    const cfg: EngineConfig = { ...defaultConfig, blockBytes, flushBytes: 256 << 20, maxUnflushedBytes: 512 << 20, idleFlushMs: 3_600_000, l0CompactTrigger: 1 << 30, groupDelayMs: 2 };
    const mem = memStore();
    const lat = latencyStore(mem);
    const store = countingStore(lat.store);
    const row: Record<string, unknown> = { blockBytes };

    // ---- build: writes, flush, compaction, 3 update rounds ----
    const build = yield* Effect.scoped(
      Effect.gen(function* () {
        const e = yield* ShardEngine.open({ store, shard: 0, config: cfg, cache: new RangeCache(0) });
        store.reset();
        const c0 = process.cpuUsage();
        const t0 = performance.now();
        const writes = [];
        for (let i = 0; i < KEYS; i += 500) writes.push(e.write(Array.from({ length: Math.min(500, KEYS - i) }, (_, j) => ({ kind: "put" as const, key: key(i + j), value: utf8(`v0-${i + j}-${"x".repeat(80)}`) }))));
        yield* Effect.all(writes, { concurrency: 16 });
        yield* e.flush();
        const flushCpu = process.cpuUsage(c0);
        const w = { ...store.reset() };
        const c1 = process.cpuUsage();
        for (;;) {
          const job = e.planCompaction(true);
          if (!job) break;
          yield* runCompaction(store, ShardEngine.message(job), { register: (a, b, c) => Effect.sync(() => e.registerAttempt(a, b, c)), install: (a, b, c, d) => e.installCompaction(a, b, c, d) });
        }
        const compCpu = process.cpuUsage(c1);
        const c = { ...store.reset() };
        const r = lcg(99);
        for (let round = 1; round <= 3; round++) {
          const ks = Array.from({ length: KEYS / 20 }, () => Math.floor(r() * KEYS));
          for (let i = 0; i < ks.length; i += 500) yield* e.write(ks.slice(i, i + 500).map((k) => ({ kind: "put" as const, key: key(k), value: utf8(`v${round}-${k}`) })));
          yield* e.flush();
        }
        // Table shape: blocks and tail bytes (tails read through a reader).
        const tables = [...e.state.l0, ...e.state.runs.flatMap((r) => r.tables)];
        let blocks = 0;
        for (const t of tables) blocks += (yield* e.reader.tail(t)).index.length;
        const tailBytes = tables.reduce((a, t) => a + (t.bytes - t.tailOffset), 0);
        const sstBytes = tables.reduce((a, t) => a + t.bytes, 0);
        return {
          writeFlushMs: Math.round(performance.now() - t0),
          writeFlushCpuMs: Math.round((flushCpu.user + flushCpu.system) / 1000),
          flushPuts: w.put + w.putIfAbsent,
          flushBytesWritten: w.bytesWritten,
          compactionCpuMs: Math.round((compCpu.user + compCpu.system) / 1000),
          compactionGets: c.rangeGet + c.get,
          compactionBytesRead: c.bytesRead,
          compactionBytesWritten: c.bytesWritten,
          tables: tables.length,
          blocks,
          sstBytes,
          tailBytes,
          tailBytesPerTable: Math.round(tailBytes / tables.length),
          tailShare: +(tailBytes / sstBytes).toFixed(4),
        };
      }),
    );
    Object.assign(row, build);

    // ---- reads on 4 MiB RAM, cold, no tier ----
    const reads = (name: string, ops: (e: ShardEngine) => Effect.Effect<unknown, unknown>[], extra?: { tier: DoRangeTier; policy: AdmissionPolicy }) =>
      Effect.scoped(
        Effect.gen(function* () {
          lat.on.v = false;
          const cache = new RangeCache(RAM);
          const e = yield* ShardEngine.open({ store, shard: 0, config: cfg, cache, ...(extra ? { tiers: { local: extra.tier, admission: { policy: extra.policy } } } : {}) });
          lat.on.v = true;
          store.reset();
          cache.hits = 0;
          cache.misses = 0;
          const lt: number[] = [];
          const c0 = process.cpuUsage();
          const list = ops(e);
          yield* Effect.forEach(
            list,
            (op) =>
              Effect.gen(function* () {
                const s = performance.now();
                yield* op;
                lt.push(performance.now() - s);
              }),
            { concurrency: CONC, discard: true },
          );
          const cpu = process.cpuUsage(c0);
          lat.on.v = false;
          const n = list.length;
          row[`${name}.r2GetsPerOp`] = +((store.counts.rangeGet + store.counts.get) / n).toFixed(3);
          row[`${name}.bytesPerOp`] = Math.round(store.counts.bytesRead / n);
          row[`${name}.p50`] = pct(lt, 50);
          row[`${name}.p99`] = pct(lt, 99);
          row[`${name}.cpuUsPerOp`] = +((cpu.user + cpu.system) / n).toFixed(1);
          row[`${name}.ramHitRatio`] = +(cache.hits / Math.max(1, cache.hits + cache.misses)).toFixed(3);
          row[`${name}.ramBytes`] = cache.size;
          return store.counts.rangeGet + store.counts.get;
        }),
      );
    const r = lcg(7);
    const uniform = Array.from({ length: OPS }, () => Math.floor(r() * KEYS));
    const hotKeys = Array.from({ length: OPS }, () => (r() < 0.9 ? (Math.floor(r() * (KEYS / 100)) * 97) % KEYS : Math.floor(r() * KEYS)));
    const scans = Array.from({ length: OPS / 10 }, () => Math.floor(r() * KEYS));
    yield* reads("point", (e) => uniform.map((k) => e.get(key(k))));
    yield* reads("hot", (e) => hotKeys.map((k) => e.get(key(k))));
    yield* reads("short-scan", (e) => scans.map((k) => e.scan({ start: key(k), limit: 20 })));
    const t0 = performance.now();
    yield* reads("long-scan", (e) => [
      Effect.gen(function* () {
        let start = utf8("k/");
        for (;;) {
          const p = yield* e.scan({ start, end: utf8("k0"), limit: 1000 });
          if (!p.more) break;
          const last = p.items[p.items.length - 1]!.key;
          start = new Uint8Array(last.length + 1);
          start.set(last);
        }
      }),
    ]);
    row["long-scan.ms"] = Math.round(performance.now() - t0);

    // ---- persistent tier: fill on a first run, then a restart ----
    for (const policy of ["meta-repeat", "meta-second"] as const) {
      const db = nodeSql();
      const tier = new DoRangeTier(db.sql, db.transactionSync, { ...defaultRangeCacheConfig, enabled: true, flushDelayMs: 50 }, () => {});
      const noTier = row["point.r2GetsPerOp"] as number;
      yield* reads(`fill-${policy}`, (e) => uniform.map((k) => e.get(key(k))), { tier, policy });
      tier.flushAll();
      const t = tier.report();
      yield* reads(`restart-${policy}`, (e) => uniform.map((k) => e.get(key(k))), { tier, policy });
      row[`${policy}.inserted`] = t.inserted;
      row[`${policy}.rowsWritten`] = t.rowsWritten;
      row[`${policy}.cachedMiB`] = +(t.tableBytes / (1 << 20)).toFixed(2);
      row[`${policy}.rowsPerCachedMiB`] = Math.round(t.rowsWritten / Math.max(1e-9, t.tableBytes / (1 << 20)));
      row[`${policy}.restartGetsSavedPerOp`] = +(noTier - (row[`restart-${policy}.r2GetsPerOp`] as number)).toFixed(3);
      db.close();
    }
    rows.push(row);
    yield* Effect.logInfo(JSON.stringify(row));
  }
  const fs = yield* FileSystem.FileSystem;
  const file = join(resolve(import.meta.dirname, "../../.."), "results", "block-bench.json");
  yield* fs.writeFileString(file, JSON.stringify({ at: new Date().toISOString(), note: "in-process; simulated R2 GET latency; 4 MiB RAM; op counts and bytes are protocol properties", keys: KEYS, ops: OPS, r2GetMs: R2_GET_MS, rows }, null, 2));
  yield* Effect.logInfo(`wrote ${file}`);
});

runLocal(program);
