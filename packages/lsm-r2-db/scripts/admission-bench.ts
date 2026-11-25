/**
 * Phase 1 / D3: admission policies for the persistent range tier, in process.
 *
 *   pnpm --filter @slate/lsm-r2-db admission-bench [-- keys=100000 ops=20000 r2GetMs=12 r2PutMs=25]
 *
 * The real DoRangeTier on a node:sqlite stand-in for DO SQL (single-tree
 * schema: its table-row counts match DO billing; verified in workerd), the real
 * engine, a memory store with simulated R2 latency. Policies: no tier, A all,
 * B second-fetch, C meta-second, D meta-repeat. Workloads: uniform points,
 * hot points (90% of reads to 1% of keys), short scans (limit 20), hot points
 * mixed with long scans, uniform points with a concurrent writer. RAM: 64 MiB
 * (working set smaller than RAM) and 4 MiB (larger). Each case: a first run on
 * an empty tier, then a restart (empty RAM, the tier as left) with the same
 * distribution and a new sample.
 *
 * Cost model (list prices, Workers Paid, beyond included usage): R2 Class B
 * $0.36/M; DO SQLite rows written $1.00/M, rows read $0.001/M, storage
 * $0.20/GB-month. Relative, in-process numbers: not production latencies.
 */
import { join, resolve } from "node:path";
import { Effect, Fiber, FileSystem, Ref } from "effect";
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
const OPS = arg("ops", 20_000);
const R2_GET_MS = arg("r2GetMs", 12);
const R2_PUT_MS = arg("r2PutMs", 25);
const CONC = 32;
const PRICE = { r2B: 0.36e-6, rowW: 1e-6, rowR: 0.001e-6, gbMonth: 0.2 };

const cfg: EngineConfig = { ...defaultConfig, flushBytes: 256 << 20, maxUnflushedBytes: 512 << 20, idleFlushMs: 3_600_000, l0CompactTrigger: 1 << 30, groupDelayMs: 2 };
const key = (i: number) => utf8(`k/${String(i).padStart(8, "0")}`);

function latencyStore(inner: ObjectStoreShape) {
  const on = { v: false };
  const wait = (ms: number) => (on.v ? Effect.sleep(ms) : Effect.void);
  const s: ObjectStoreShape = {
    get: (k, r) => wait(R2_GET_MS).pipe(Effect.andThen(inner.get(k, r))),
    head: (k) => wait(R2_GET_MS).pipe(Effect.andThen(inner.head(k))),
    put: (k, d) => wait(R2_PUT_MS).pipe(Effect.andThen(inner.put(k, d))),
    putIfAbsent: (k, d) => wait(R2_PUT_MS).pipe(Effect.andThen(inner.putIfAbsent(k, d))),
    list: (p, o) => wait(R2_GET_MS).pipe(Effect.andThen(inner.list(p, o))),
    delete: (ks) => inner.delete(ks),
  };
  return { store: s, on };
}

const pct = (xs: number[], p: number) => {
  if (!xs.length) return 0;
  const s = [...xs].sort((a, b) => a - b);
  return +s[Math.min(s.length - 1, Math.floor((p / 100) * s.length))]!.toFixed(3);
};

type Op = { kind: "get"; k: number } | { kind: "scan"; k: number; limit: number };
type Workload = { name: string; ops: (seed: number) => Op[]; writer?: boolean };
const lcg = (seed: number) => {
  let s = seed;
  return () => (s = (s * 16807) % 2147483647) / 2147483647;
};
const HOT = Math.max(10, Math.floor(KEYS / 100));
const WORKLOADS: Workload[] = [
  { name: "uniform", ops: (seed) => { const r = lcg(seed); return Array.from({ length: OPS }, () => ({ kind: "get" as const, k: Math.floor(r() * KEYS) })); } },
  { name: "hot", ops: (seed) => { const r = lcg(seed); return Array.from({ length: OPS }, () => ({ kind: "get" as const, k: r() < 0.9 ? Math.floor(r() * HOT) * 97 % KEYS : Math.floor(r() * KEYS) })); } },
  { name: "short-scan", ops: (seed) => { const r = lcg(seed); return Array.from({ length: OPS / 10 }, () => ({ kind: "scan" as const, k: Math.floor(r() * KEYS), limit: 20 })); } },
  {
    name: "hot+long-scan",
    ops: (seed) => {
      const r = lcg(seed);
      return Array.from({ length: OPS }, (_, i) => (i % 2000 === 1999 ? { kind: "scan" as const, k: Math.floor(r() * KEYS / 2), limit: 5000 } : { kind: "get" as const, k: Math.floor(r() * HOT) * 97 % KEYS }));
    },
  },
  { name: "uniform+writes", ops: (seed) => { const r = lcg(seed); return Array.from({ length: OPS }, () => ({ kind: "get" as const, k: Math.floor(r() * KEYS) })); }, writer: true },
];
const POLICIES: (AdmissionPolicy | "none")[] = ["none", "all", "second-fetch", "meta-second", "meta-repeat"];
const RAMS = [{ name: "WS<RAM", bytes: 64 << 20 }, { name: "WS>RAM", bytes: 4 << 20 }];

const program = Effect.gen(function* () {
  const mem = memStore();
  const lat = latencyStore(mem);
  const store = countingStore(lat.store);
  yield* Effect.scoped(
    Effect.gen(function* () {
      const e = yield* ShardEngine.open({ store, shard: 0, config: cfg, cache: new RangeCache(0) });
      const writes = [];
      for (let i = 0; i < KEYS; i += 500) writes.push(e.write(Array.from({ length: Math.min(500, KEYS - i) }, (_, j) => ({ kind: "put" as const, key: key(i + j), value: utf8(`v0-${i + j}-${"x".repeat(80)}`) }))));
      yield* Effect.all(writes, { concurrency: 16 });
      yield* e.flush();
      for (;;) {
        const job = e.planCompaction(true);
        if (!job) break;
        yield* runCompaction(store, ShardEngine.message(job), { register: (a, b, c) => Effect.sync(() => e.registerAttempt(a, b, c)), install: (a, b, c, d) => e.installCompaction(a, b, c, d) });
      }
      const r = lcg(99);
      for (let round = 1; round <= 3; round++) {
        const ks = Array.from({ length: KEYS / 20 }, () => Math.floor(r() * KEYS));
        for (let i = 0; i < ks.length; i += 500) yield* e.write(ks.slice(i, i + 500).map((k) => ({ kind: "put" as const, key: key(k), value: utf8(`v${round}-${k}`) })));
        yield* e.flush();
      }
      yield* Effect.logInfo(`data: ${KEYS} keys, L1 ${e.state.runs.reduce((a, r) => a + r.tables.length, 0)}, L0 ${e.state.l0.length}`);
    }),
  );

  const execute = (e: ShardEngine, ops: Op[], writer: boolean) =>
    Effect.gen(function* () {
      const latR: number[] = [];
      const latW: number[] = [];
      const stop = yield* Ref.make(false);
      let wn = 0;
      const w = writer
        ? yield* Effect.forkChild(
            Effect.gen(function* () {
              while (!(yield* Ref.get(stop))) {
                const s = performance.now();
                yield* e.write(Array.from({ length: 5 }, (_, j) => ({ kind: "put" as const, key: utf8(`w/${String(wn * 5 + j).padStart(9, "0")}`), value: utf8("w".repeat(100)) })));
                wn++;
                latW.push(performance.now() - s);
              }
            }),
          )
        : null;
      const cpu0 = process.cpuUsage();
      const t0 = performance.now();
      yield* Effect.forEach(
        ops,
        (op) =>
          Effect.gen(function* () {
            const s = performance.now();
            if (op.kind === "get") yield* e.get(key(op.k));
            else yield* e.scan({ start: key(op.k), limit: op.limit });
            latR.push(performance.now() - s);
            if (writer) yield* Effect.sleep(0); // let timers (writes, tier batches) run between reads
          }),
        { concurrency: CONC, discard: true },
      );
      const wall = performance.now() - t0;
      const cpu = process.cpuUsage(cpu0);
      yield* Ref.set(stop, true);
      if (w) yield* Fiber.join(w);
      return { ops: ops.length, wallMs: Math.round(wall), p50: pct(latR, 50), p99: pct(latR, 99), cpuUsPerOp: +((cpu.user + cpu.system) / ops.length).toFixed(1), writes: latW.length, writeP50: pct(latW, 50), writeP99: pct(latW, 99) };
    });

  const rows: Record<string, unknown>[] = [];
  for (const ram of RAMS)
    for (const wl of WORKLOADS)
      for (const policy of POLICIES) {
        const db = nodeSql();
        const tier = policy === "none" ? null : new DoRangeTier(db.sql, db.transactionSync, { ...defaultRangeCacheConfig, enabled: true, flushDelayMs: 50 }, () => {});
        for (const phase of ["run", "restart"] as const) {
          const r = yield* Effect.scoped(
            Effect.gen(function* () {
              lat.on.v = false;
              const e = yield* ShardEngine.open({ store, shard: 0, config: cfg, cache: new RangeCache(ram.bytes), ...(tier ? { tiers: { local: tier, admission: { policy: policy as AdmissionPolicy } } } : {}) });
              lat.on.v = true;
              store.reset();
              tier?.resetStats();
              const out = yield* execute(e, wl.ops(phase === "run" ? 11 : 23), !!wl.writer);
              lat.on.v = false;
              tier?.flushAll(); // persistence lag is measured in workerd; here we account for every write
              const s = e.reader.stats;
              const t = tier?.report();
              const gets = store.counts.rangeGet;
              const cost = gets * PRICE.r2B + (t?.rowsWritten ?? 0) * PRICE.rowW + (t?.rowsRead ?? 0) * PRICE.rowR;
              return {
                ram: ram.name,
                workload: wl.name,
                policy,
                phase,
                ...out,
                r2Gets: gets,
                localTailHits: s.byKind.tail.local,
                localBlockHits: s.byKind.block.local,
                ramBlockHits: s.byKind.block.ram,
                offersTail: s.byKind.tail.offers,
                offersBlock: s.byKind.block.offers,
                lateOffers: s.lateOffers,
                bulkReads: s.bulkReads,
                inserted: t?.inserted ?? 0,
                rowsWritten: t?.rowsWritten ?? 0,
                rowsRead: t?.rowsRead ?? 0,
                cachedBytes: t?.tableBytes ?? 0,
                dbBytes: t?.databaseBytes ?? 0,
                costPerMOps: +((cost / out.ops) * 1e6).toFixed(3),
              };
            }),
          );
          rows.push(r);
          yield* Effect.logInfo(`${ram.name} ${wl.name.padEnd(15)} ${policy.padEnd(13)} ${phase.padEnd(8)} r2 ${String(r.r2Gets).padStart(6)} ins ${String(r.inserted).padStart(5)} rowsW ${String(r.rowsWritten).padStart(5)} p50 ${r.p50} p99 ${r.p99} cpu ${r.cpuUsPerOp}${wl.writer ? ` wp99 ${r.writeP99}` : ""} $/Mops ${r.costPerMOps}`);
        }
        db.close();
      }
  const fs = yield* FileSystem.FileSystem;
  const file = join(resolve(import.meta.dirname, "../../.."), "results", "admission-bench.json");
  yield* fs.writeFileString(file, JSON.stringify({ at: new Date().toISOString(), note: "in-process; node:sqlite stand-in for DO SQL; simulated R2 latency; relative numbers", keys: KEYS, ops: OPS, r2GetMs: R2_GET_MS, r2PutMs: R2_PUT_MS, prices: PRICE, rows }, null, 2));
  yield* Effect.logInfo(`wrote ${file}`);
});

runLocal(program);
