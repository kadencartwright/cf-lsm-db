/**
 * Phase 1 benchmark: owner point reads with a persistent local range tier, for
 * the three sync-probe variants of `getCached`, against no tier at all.
 *
 *   pnpm --filter @slate/lsm-r2-db cache-bench [-- reads=20000 coldReads=3000 r2GetMs=12 r2PutMs=25 runs=3]
 *
 * In-process (Node), one shard. The object store is a memory store with simulated
 * R2 latency. The local tier is a bench fixture on node:sqlite (synchronous, file
 * backed, WAL journal), standing in for Durable Object SQLite: the same engine
 * and API shape, not the same storage layer. Batched background writes, admission
 * of everything offered. It measures relative costs between variants, not
 * production numbers.
 *
 * Scenarios per variant (fresh engine incarnation, empty RAM each time):
 *   restart        tier holds every tail and block (a restarted owner)
 *   steady+writes  1 MiB RAM (working set far larger), warm tier: reads arrive at a
 *                  fixed rate (open loop, `rate`/s) for 3 s while a writer commits
 *                  10-put batches; read and write latency at the same offered load.
 *                  (A closed read loop that never waits on I/O starves the event
 *                  loop, and with it every timer-driven write: not what a DO sees.)
 *   warm           a second pass right after "restart" (mostly RAM)
 *   cold           empty tier: every miss goes to the store, probes are overhead
 */
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { monitorEventLoopDelay } from "node:perf_hooks";
import { DatabaseSync } from "node:sqlite";
import { Effect, Fiber, FileSystem, Ref } from "effect";
import { runCompaction } from "../src/core/compactor.ts";
import { ShardEngine } from "../src/core/engine.ts";
import { emptyTierStats, type LocalRangeTier, type TableTiers } from "../src/core/ranges.ts";
import { countingStore, memStore, type ObjectStoreShape } from "../src/core/store.ts";
import { RangeCache } from "../src/core/tables.ts";
import { defaultConfig, type EngineConfig } from "../src/core/types.ts";
import { utf8 } from "../src/core/bytes.ts";
import { runLocal } from "./local.ts";

const arg = (k: string, d: number) => Number(process.argv.find((a) => a.startsWith(`${k}=`))?.split("=")[1] ?? d);
const KEYS = arg("keys", 100_000);
const READS = arg("reads", 20_000);
const COLD_READS = arg("coldReads", 3_000);
const R2_GET_MS = arg("r2GetMs", 12);
const R2_PUT_MS = arg("r2PutMs", 25);
const RUNS = arg("runs", 3);
const CONCURRENCY = 32;
/** Offered read rate in the steady+writes scenario (open loop, reads/s). */
const RATE = arg("rate", 5_000);

const cfg: EngineConfig = { ...defaultConfig, flushBytes: 256 << 20, maxUnflushedBytes: 512 << 20, idleFlushMs: 3_600_000, l0CompactTrigger: 1 << 30, groupDelayMs: 2 };
const key = (i: number) => utf8(`k/${String(i).padStart(8, "0")}`);

/** Memory store with simulated R2 latency (switchable, so setup runs at memory speed). */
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

/** Bench fixture: a synchronous SQLite range tier with batched background writes. */
function sqliteTier(path: string) {
  const db = new DatabaseSync(path);
  db.exec("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; CREATE TABLE IF NOT EXISTS r (id TEXT PRIMARY KEY, b BLOB NOT NULL) WITHOUT ROWID");
  const sel = db.prepare("SELECT b FROM r WHERE id = ?");
  const ins = db.prepare("INSERT OR REPLACE INTO r (id, b) VALUES (?, ?)");
  const del = db.prepare("DELETE FROM r WHERE id = ?");
  let pending: [string, Uint8Array][] = [];
  const stats = { gets: 0, getMs: 0, written: 0, flushes: 0, flushMs: 0, maxFlushMs: 0 };
  const flush = () => {
    if (!pending.length) return;
    const batch = pending;
    pending = [];
    const t0 = performance.now();
    db.exec("BEGIN");
    for (const [id, b] of batch) ins.run(id, b);
    db.exec("COMMIT");
    const ms = performance.now() - t0;
    stats.flushMs += ms;
    stats.maxFlushMs = Math.max(stats.maxFlushMs, ms);
    stats.written += batch.length;
    stats.flushes++;
  };
  const tier: LocalRangeTier = {
    getSync(id) {
      const t0 = performance.now();
      const row = sel.get(id) as { b: Uint8Array } | undefined;
      stats.gets++;
      stats.getMs += performance.now() - t0;
      return row?.b;
    },
    offer(id, b) {
      pending.push([id, b]);
    },
    drop(id) {
      del.run(id);
    },
  };
  /** Writes offered bytes every 50 ms, off the read path (a background fiber). */
  const flusher = Effect.forever(Effect.sleep(50).pipe(Effect.andThen(Effect.sync(flush))));
  const reset = () => Object.assign(stats, { gets: 0, getMs: 0, written: 0, flushes: 0, flushMs: 0, maxFlushMs: 0 });
  return { tier, stats, flush, flusher, reset, close: () => db.close() };
}

const pct = (xs: number[], p: number) => {
  if (!xs.length) return 0;
  const s = [...xs].sort((a, b) => a - b);
  return s[Math.min(s.length - 1, Math.floor((p / 100) * s.length))]!;
};
const r3 = (x: number) => Math.round(x * 1000) / 1000;

/** Deterministic random key indices. */
function sample(n: number, seed: number) {
  let s = seed;
  return Array.from({ length: n }, () => {
    s = (s * 16807) % 2147483647;
    return s % KEYS;
  });
}

type Variant = { name: string; tiers: (t: LocalRangeTier) => TableTiers | undefined };
const VARIANTS: Variant[] = [
  { name: "no tier", tiers: () => undefined },
  { name: "(i) RAM only", tiers: (t) => ({ local: t, syncProbe: "none" }) },
  { name: "(ii) tails", tiers: (t) => ({ local: t, syncProbe: "tails" }) },
  { name: "(iii) all", tiers: (t) => ({ local: t, syncProbe: "all" }) },
  { name: "(iii) all, no memo", tiers: (t) => ({ local: t, syncProbe: "all", probeMemo: false }) },
];

const program = Effect.gen(function* () {
  const dir = mkdtempSync(join(tmpdir(), "slate-cache-bench-"));
  yield* Effect.addFinalizer(() => Effect.sync(() => rmSync(dir, { recursive: true, force: true })));
  const mem = memStore();
  const lat = latencyStore(mem);
  const store = countingStore(lat.store);

  // ---- data: KEYS keys compacted into L1, then 3 overlapping L0 tables of updates ----
  yield* Effect.scoped(
    Effect.gen(function* () {
      const e = yield* ShardEngine.open({ store, shard: 0, config: cfg, cache: new RangeCache(0) });
      const batch = 500;
      const writes = [];
      for (let i = 0; i < KEYS; i += batch) writes.push(e.write(Array.from({ length: Math.min(batch, KEYS - i) }, (_, j) => ({ kind: "put" as const, key: key(i + j), value: utf8(`v0-${i + j}-${"x".repeat(80)}`) }))));
      yield* Effect.all(writes, { concurrency: 16 });
      yield* e.flush();
      for (;;) {
        const job = e.planCompaction(true);
        if (!job) break;
        yield* runCompaction(store, ShardEngine.message(job), { register: (a, b, c) => Effect.sync(() => e.registerAttempt(a, b, c)), install: (a, b, c, d) => e.installCompaction(a, b, c, d) });
      }
      for (let r = 1; r <= 3; r++) {
        const idx = sample(KEYS / 20, 1000 + r);
        for (let i = 0; i < idx.length; i += batch) yield* e.write(idx.slice(i, i + batch).map((k) => ({ kind: "put" as const, key: key(k), value: utf8(`v${r}-${k}`) })));
        yield* e.flush();
      }
      yield* Effect.logInfo(`data: ${KEYS} keys, L1 ${e.state.runs.reduce((a, r) => a + r.tables.length, 0)} tables, L0 ${e.state.l0.length} tables`);
    }),
  );

  // ---- a warm tier: every tail and block offered once ----
  const warm = sqliteTier(join(dir, "warm.sqlite"));
  yield* Effect.scoped(
    Effect.gen(function* () {
      const e = yield* ShardEngine.open({ store, shard: 0, config: cfg, cache: new RangeCache(0), tiers: { local: warm.tier } });
      yield* Effect.forEach(Array.from({ length: KEYS }, (_, i) => i), (i) => e.get(key(i)), { concurrency: 64, discard: true });
      yield* e.scan({ start: utf8("k/"), end: utf8("k0"), limit: 10 });
      warm.flush();
      yield* Effect.logInfo(`warm tier: ${warm.stats.written} ranges`);
    }),
  );

  const results: Record<string, unknown>[] = [];
  interface ReadResult { reads: number; wallMs: number; perSec: number; p50: number; p99: number; cpuUsPerRead: number; loopDelayP99Ms: number }
  const readPass = (e: ShardEngine, idx: number[], forMs = 0): Effect.Effect<ReadResult & { dropped?: number }, unknown> =>
    Effect.gen(function* () {
      const lat: number[] = [];
      const until = forMs ? performance.now() + forMs : 0;
      const h = monitorEventLoopDelay({ resolution: 1 });
      h.enable();
      const cpu0 = process.cpuUsage();
      const t0 = performance.now();
      let n = 0;
      do {
        yield* Effect.forEach(
          idx,
          (i) =>
            Effect.gen(function* () {
              const s = performance.now();
              yield* e.get(key(i));
              lat.push(performance.now() - s);
            }),
          { concurrency: CONCURRENCY, discard: true },
        );
        n += idx.length;
      } while (until && performance.now() < until);
      const wall = performance.now() - t0;
      const cpu = process.cpuUsage(cpu0);
      h.disable();
      return { reads: n, wallMs: wall, perSec: Math.round(n / (wall / 1000)), p50: r3(pct(lat, 50)), p99: r3(pct(lat, 99)), cpuUsPerRead: r3((cpu.user + cpu.system) / n), loopDelayP99Ms: r3(h.percentile(99) / 1e6) };
    });

  /** Open loop: launch reads at `rate`/s for `forMs`, each timed from its launch. */
  const pacedPass = (e: ShardEngine, idx: number[], rate: number, forMs: number): Effect.Effect<ReadResult & { dropped: number }, unknown> =>
    Effect.gen(function* () {
      const lat: number[] = [];
      const fibers: Fiber.Fiber<unknown, unknown>[] = [];
      let launched = 0;
      let outstanding = 0;
      let dropped = 0;
      const h = monitorEventLoopDelay({ resolution: 1 });
      h.enable();
      const cpu0 = process.cpuUsage();
      const t0 = performance.now();
      for (;;) {
        const el = performance.now() - t0;
        if (el >= forMs) break;
        const due = Math.floor((el * rate) / 1000) - launched - dropped;
        for (let j = 0; j < due; j++) {
          if (outstanding >= 1024) {
            dropped++;
            continue;
          }
          const i = idx[(launched + dropped) % idx.length]!;
          launched++;
          outstanding++;
          const s = performance.now();
          fibers.push(
            yield* Effect.forkChild(
              e.get(key(i)).pipe(
                Effect.ensuring(
                  Effect.sync(() => {
                    lat.push(performance.now() - s);
                    outstanding--;
                  }),
                ),
              ),
            ),
          );
        }
        yield* Effect.sleep(1);
      }
      yield* Fiber.awaitAll(fibers);
      const wall = performance.now() - t0;
      const cpu = process.cpuUsage(cpu0);
      h.disable();
      return { reads: lat.length, wallMs: wall, perSec: Math.round(lat.length / (wall / 1000)), p50: r3(pct(lat, 50)), p99: r3(pct(lat, 99)), cpuUsPerRead: r3((cpu.user + cpu.system) / Math.max(1, lat.length)), loopDelayP99Ms: r3(h.percentile(99) / 1e6), dropped };
    });

  const writer = (e: ShardEngine, stop: Ref.Ref<boolean>, lats: number[]) =>
    Effect.gen(function* () {
      let n = 0;
      while (!(yield* Ref.get(stop))) {
        const s = performance.now();
        yield* e.write(Array.from({ length: 10 }, (_, j) => ({ kind: "put" as const, key: utf8(`w/${String(n * 10 + j).padStart(8, "0")}`), value: utf8("w".repeat(100)) })));
        lats.push(performance.now() - s);
        n++;
      }
    });

  type Scenario = "restart" | "steady+writes" | "warm" | "cold";
  const one = (v: Variant, scenario: Scenario, run: number) =>
    Effect.scoped(
      Effect.gen(function* () {
        const cold = scenario === "cold" ? sqliteTier(join(dir, `cold-${run}-${v.name.replace(/\W+/g, "")}.sqlite`)) : null;
        const t = cold ?? warm;
        yield* Effect.addFinalizer(() => Effect.sync(() => cold?.close()));
        yield* Effect.forkScoped(t.flusher);
        lat.on.v = false;
        const e = yield* ShardEngine.open({ store, shard: 0, config: cfg, cache: new RangeCache(scenario === "steady+writes" ? 1 << 20 : cfg.cacheBytes), tiers: v.tiers(t.tier) });
        lat.on.v = true;
        const idx = sample(scenario === "cold" ? COLD_READS : READS, 7 + run);
        if (scenario === "warm") yield* readPass(e, idx);
        store.reset();
        t.reset();
        e.reader.stats = emptyTierStats();
        let writes: Record<string, number> | null = null;
        let r: ReadResult & { dropped?: number };
        if (scenario === "steady+writes") {
          const stop = yield* Ref.make(false);
          const wl: number[] = [];
          const w = yield* Effect.forkScoped(writer(e, stop, wl));
          r = yield* pacedPass(e, idx, RATE, 3000);
          yield* Ref.set(stop, true);
          yield* Fiber.join(w);
          writes = { writes: wl.length, writesPerSec: Math.round(wl.length / (r.wallMs / 1000)), writeP50: r3(pct(wl, 50)), writeP99: r3(pct(wl, 99)) };
        } else r = yield* readPass(e, idx);
        lat.on.v = false;
        const s = e.reader.stats;
        return {
          variant: v.name,
          scenario,
          run,
          ...r,
          ...(writes ?? {}),
          r2Gets: store.counts.rangeGet + store.counts.get,
          localProbes: s.localHits + s.localMisses + s.syncLocalHits + s.syncLocalMisses,
          syncHits: s.syncLocalHits,
          duplicateProbes: s.duplicateProbes,
          memoSkips: s.memoSkips,
          sqliteGetUs: t.stats.gets ? r3((t.stats.getMs * 1000) / t.stats.gets) : 0,
          sqliteWritten: t.stats.written,
          maxFlushMs: r3(t.stats.maxFlushMs),
        };
      }),
    );

  // Writes alone (no reads): the reference for "impact on concurrent writes".
  const writesAlone: Record<string, number> = yield* Effect.scoped(
    Effect.gen(function* () {
      const e = yield* ShardEngine.open({ store, shard: 0, config: cfg, cache: new RangeCache(cfg.cacheBytes) });
      lat.on.v = true;
      const stop = yield* Ref.make(false);
      const wl: number[] = [];
      const w = yield* Effect.forkScoped(writer(e, stop, wl));
      yield* Effect.sleep(3000);
      yield* Ref.set(stop, true);
      yield* Fiber.join(w);
      lat.on.v = false;
      return { writes: wl.length, writesPerSec: Math.round(wl.length / 3), writeP50: r3(pct(wl, 50)), writeP99: r3(pct(wl, 99)) };
    }),
  );
  yield* Effect.logInfo(`writes alone: ${JSON.stringify(writesAlone)}`);

  // Warm-up (discarded): JIT and SQLite page cache for every variant.
  for (const v of VARIANTS) yield* one(v, "restart", 99);

  for (const scenario of ["restart", "steady+writes", "warm", "cold"] as const)
    for (const v of VARIANTS)
      for (let run = 0; run < RUNS; run++) {
        const r = yield* one(v, scenario, run);
        results.push(r);
        yield* Effect.logInfo(`${scenario.padEnd(15)} ${v.name.padEnd(20)} run ${run}: ${r.perSec}/s p50 ${r.p50} p99 ${r.p99} ms cpu ${r.cpuUsPerRead} µs/read r2 ${r.r2Gets} probes ${r.localProbes} dup ${r.duplicateProbes}${"writeP99" in r ? ` write p99 ${r.writeP99}` : ""}`);
      }
  warm.close();

  // Median per (scenario, variant).
  const med = (xs: number[]) => [...xs].sort((a, b) => a - b)[Math.floor(xs.length / 2)]!;
  const summary: Record<string, unknown>[] = [];
  for (const scenario of ["restart", "steady+writes", "warm", "cold"])
    for (const v of VARIANTS) {
      const rs = results.filter((r) => r.scenario === scenario && r.variant === v.name) as Record<string, number>[];
      const row: Record<string, unknown> = { scenario, variant: v.name };
      for (const k of ["perSec", "p50", "p99", "cpuUsPerRead", "loopDelayP99Ms", "dropped", "r2Gets", "localProbes", "syncHits", "duplicateProbes", "memoSkips", "sqliteGetUs", "sqliteWritten", "maxFlushMs", "writesPerSec", "writeP50", "writeP99"]) if (rs[0] && k in rs[0]) row[k] = med(rs.map((r) => r[k]!));
      summary.push(row);
    }
  console.table(summary);
  const fs = yield* FileSystem.FileSystem;
  const file = resolve(import.meta.dirname, "../../../results/cache-bench.json");
  yield* fs.writeFileString(file, JSON.stringify({ at: new Date().toISOString(), node: process.version, keys: KEYS, reads: READS, coldReads: COLD_READS, rate: RATE, r2GetMs: R2_GET_MS, r2PutMs: R2_PUT_MS, runs: RUNS, concurrency: CONCURRENCY, writesAlone, summary, results }, null, 2));
  yield* Effect.logInfo(`wrote ${file}`);
});

runLocal(program);
