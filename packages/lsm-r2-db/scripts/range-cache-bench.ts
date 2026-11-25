/**
 * Phase 1 / D2 benchmark in workerd: the ShardOwner's DO SQLite range tier under
 * `alchemy dev` (local emulators only), through the API Worker over HTTP.
 *
 *   pnpm --filter @slate/lsm-r2-db range-cache-bench [-- keys=30000 reads=4000 rate=400 steadyS=20 writers=4 runs=2 r2GetMs=12]
 *
 * One shard. Variants: no tier; admission A (all), C (meta-second), D
 * (meta-repeat) with background batches and the single-tree schema; D with the
 * rowid schema; D with alarm batches. syncProbe none (the configured default).
 * R2 GET latency for SST ranges is simulated with a fault-injection delay (local
 * R2 is a file); the RAM cache is 2 MiB so the working set exceeds it.
 *
 * Phases per variant (same data, same key samples):
 *   cold    restart with an empty tier (RAM, queue, incarnation and table gone)
 *   warm    restart with the tier left from "cold" (fully flushed)
 *   steady  no restart: open-loop reads at `rate`/s plus `writers` closed-loop
 *           writers (5-put batches) for `steadyS` seconds
 *   idle    5 s with no traffic: alarms, maintenance, R2 and SQLite activity
 *
 * What workerd can show: relative read/write latency (client-side, including
 * local HTTP), workerd process CPU, R2 operation counts, SQLite rows read and
 * written, persistence lag, alarm and maintenance activity. What it cannot show:
 * production output-gate latency (replicated confirmation) and real R2 latency.
 */
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { Effect, Fiber, FileSystem, Ref } from "effect";
import { HttpClient, HttpClientRequest } from "effect/http";
import { fixture, root, runLocal } from "./local.ts";

const arg = (k: string, d: number) => Number(process.argv.find((a) => a.startsWith(`${k}=`))?.split("=")[1] ?? d);
const KEYS = arg("keys", 30_000);
const READS = arg("reads", 4_000);
const RATE = arg("rate", 400);
const STEADY_S = arg("steadyS", 20);
const WRITERS = arg("writers", 4);
const RUNS = arg("runs", 2);
const R2_GET_MS = arg("r2GetMs", 12);
const CONC = 16;
const SHARD = 0;

const pct = (xs: number[], p: number) => {
  if (!xs.length) return 0;
  const s = [...xs].sort((a, b) => a - b);
  return +s[Math.min(s.length - 1, Math.floor((p / 100) * s.length))]!.toFixed(2);
};
const dist = (xs: number[]) => ({ n: xs.length, p50: pct(xs, 50), p95: pct(xs, 95), p99: pct(xs, 99), max: pct(xs, 100) });

/** utime+stime (ms) of every workerd process under `pid`. */
function workerdCpuMs(pid: number): number {
  const procs = readdirSync("/proc").filter((d) => /^\d+$/.test(d));
  const info = new Map<number, { ppid: number; comm: string; ticks: number }>();
  for (const p of procs) {
    try {
      const st = readFileSync(`/proc/${p}/stat`, "utf8");
      const r = st.slice(st.lastIndexOf(")") + 2).split(" ");
      info.set(Number(p), { ppid: Number(r[1]), comm: st.slice(st.indexOf("(") + 1, st.lastIndexOf(")")), ticks: Number(r[11]) + Number(r[12]) });
    } catch {
      // process exited
    }
  }
  const under = (x: number): boolean => {
    for (let q = x, i = 0; q > 1 && i < 64; i++) {
      if (q === pid) return true;
      q = info.get(q)?.ppid ?? 0;
    }
    return false;
  };
  let t = 0;
  for (const [p, v] of info) if (v.comm.includes("workerd") && under(p)) t += v.ticks;
  return t * 10; // CLK_TCK = 100
}

type Variant = { name: string; config: Record<string, unknown> };
const base = { enabled: true, schedule: "background", syncProbe: "none", schema: "single", flushDelayMs: 1000 };
const VARIANTS: Variant[] = [
  { name: "no tier", config: { enabled: false } },
  { name: "A all", config: { ...base, admission: { policy: "all" } } },
  { name: "C meta-second", config: { ...base, admission: { policy: "meta-second" } } },
  { name: "D meta-repeat", config: { ...base, admission: { policy: "meta-repeat" } } },
  { name: "D rowid schema", config: { ...base, schema: "rowid", admission: { policy: "meta-repeat" } } },
  { name: "D alarm", config: { ...base, schedule: "alarm", admission: { policy: "meta-repeat" } } },
];

const program = Effect.gen(function* () {
  const f = yield* fixture({ instance: `rcbench-${Date.now().toString(36)}`, testHooks: true, config: { cacheBytes: 2 << 20, flushBytes: 64 << 20, maxUnflushedBytes: 256 << 20, idleFlushMs: 3_600_000, l0CompactTrigger: 1 << 30, groupDelayMs: 2 } });
  const http = yield* HttpClient.HttpClient;
  const auth = { authorization: `Bearer ${f.token}` };
  const call = (method: "GET" | "POST" | "PUT", path: string, body?: unknown) =>
    Effect.gen(function* () {
      const req = HttpClientRequest.make(method)(`${f.url}${path}`, { headers: body === undefined ? auth : { ...auth, "content-type": "application/json" } });
      const r = yield* http.execute(body === undefined ? req : HttpClientRequest.bodyText(req, JSON.stringify(body), "application/json"));
      const j = (yield* r.json) as Record<string, any>;
      return { status: r.status, body: j };
    });
  const ok = (method: "GET" | "POST" | "PUT", path: string, body?: unknown) =>
    call(method, path, body).pipe(Effect.flatMap((r) => (r.status >= 200 && r.status < 300 ? Effect.succeed(r.body) : Effect.die(new Error(`${method} ${path}: ${r.status} ${JSON.stringify(r.body).slice(0, 300)}`)))));
  const status = ok("GET", `/admin/${SHARD}/status`);

  // A key prefix that routes to SHARD.
  let seg = "";
  for (let i = 0; !seg; i++) if ((yield* ok("GET", `/v1/route?key=b${i}/x`)).shard === SHARD) seg = `b${i}`;
  const key = (i: number) => `${seg}/k${String(i).padStart(8, "0")}`;

  // ---- data: KEYS keys compacted to L1, then 3 rounds of updates as L0 tables ----
  const put = (ks: number[], tag: string) => ok("POST", "/v1/batch", { ops: ks.map((k) => ({ op: "put", key: key(k), value: `${tag}-${k}-`.padEnd(128, "x") })) });
  const all = Array.from({ length: KEYS }, (_, i) => i);
  yield* Effect.forEach(Array.from({ length: Math.ceil(KEYS / 500) }, (_, i) => all.slice(i * 500, i * 500 + 500)), (ks) => put(ks, "v0"), { concurrency: 4, discard: true });
  yield* ok("POST", `/admin/${SHARD}/flush`);
  yield* ok("POST", `/admin/${SHARD}/compact`);
  for (let i = 0; ; i++) {
    const s = yield* status;
    if (s.l1 > 0 && s.l0 === 0) break;
    if (i > 600) return yield* Effect.die(new Error("compaction did not finish"));
    yield* Effect.sleep(200);
  }
  let seed = 42;
  const rnd = () => (seed = (seed * 16807) % 2147483647) % KEYS;
  for (let r = 1; r <= 3; r++) {
    const ks = Array.from({ length: KEYS / 20 }, rnd);
    for (let i = 0; i < ks.length; i += 500) yield* put(ks.slice(i, i + 500), `v${r}`);
    yield* ok("POST", `/admin/${SHARD}/flush`);
  }
  const shape = yield* status;
  yield* Effect.logInfo(`data: ${KEYS} keys, L1 ${shape.l1} tables, L0 ${shape.l0} tables`);
  // Simulated R2 latency for SST range reads (the owner's store only).
  yield* ok("POST", `/test/${SHARD}/faults`, { rules: [{ op: "get", keyIncludes: "/sst/", phase: "before", action: "delay", delayMs: R2_GET_MS, times: 1e9 }] });

  const restartSample = Array.from({ length: READS }, rnd);
  const steadySample = Array.from({ length: RATE * STEADY_S }, rnd);

  const closedLoop = (idx: number[]) =>
    Effect.gen(function* () {
      const lat: number[] = [];
      let next = 0;
      const t0 = performance.now();
      const worker = Effect.gen(function* () {
        for (;;) {
          const i = next++;
          if (i >= idx.length) return;
          const s = performance.now();
          const r = yield* call("GET", `/v1/kv/${key(idx[i]!)}`);
          if (r.status !== 200) return yield* Effect.die(new Error(`read ${r.status}`));
          lat.push(performance.now() - s);
        }
      });
      yield* Effect.all(Array.from({ length: CONC }, () => worker), { concurrency: "unbounded", discard: true });
      return { reads: dist(lat), readsPerSec: Math.round(idx.length / ((performance.now() - t0) / 1000)) };
    });

  const steady = Effect.gen(function* () {
    const rl: number[] = [];
    const wl: number[] = [];
    const stop = yield* Ref.make(false);
    let wn = 0;
    const writer = (w: number) =>
      Effect.gen(function* () {
        while (!(yield* Ref.get(stop))) {
          const s = performance.now();
          const n = wn++;
          yield* ok("POST", "/v1/batch", { ops: Array.from({ length: 5 }, (_, j) => ({ op: "put", key: `${seg}/w/${w}/${String(n * 5 + j).padStart(9, "0")}`, value: "w".repeat(128) })) });
          wl.push(performance.now() - s);
        }
      });
    const ws = yield* Effect.forkChild(Effect.all(Array.from({ length: WRITERS }, (_, w) => writer(w)), { concurrency: "unbounded", discard: true }));
    const fibers: Fiber.Fiber<unknown, unknown>[] = [];
    const t0 = performance.now();
    let launched = 0;
    while (performance.now() - t0 < STEADY_S * 1000) {
      const due = Math.floor(((performance.now() - t0) * RATE) / 1000) - launched;
      for (let j = 0; j < due && launched < steadySample.length; j++) {
        const k = key(steadySample[launched++]!);
        const s = performance.now();
        fibers.push(yield* Effect.forkChild(call("GET", `/v1/kv/${k}`).pipe(Effect.tap(() => Effect.sync(() => rl.push(performance.now() - s))))));
      }
      yield* Effect.sleep(5);
    }
    yield* Fiber.awaitAll(fibers);
    yield* Ref.set(stop, true);
    yield* Fiber.join(ws);
    const wall = (performance.now() - t0) / 1000;
    return { reads: dist(rl), readsPerSec: Math.round(rl.length / wall), writes: dist(wl), writesPerSec: Math.round(wl.length / wall) };
  });

  /** Server-side view of a phase (counters were reset at its start). */
  const server = (s: Record<string, any>, cpuMs: number, ops: number) => ({
    cpuMsPerOp: +(cpuMs / Math.max(1, ops)).toFixed(3),
    workerdCpuMs: cpuMs,
    r2RangeGets: s.r2.rangeGet,
    r2ClassB: s.r2.classB,
    r2ClassA: s.r2.classA,
    alarmsSet: s.do.alarmsSet,
    alarmsRun: s.do.alarmsRun,
    tierAlarmFlushes: s.do.tierAlarmFlushes,
    engineFlushes: s.metrics?.flushes ?? null,
    syncHits: s.tables.syncLocalHits,
    asyncHits: s.tables.localHits,
    sourceGets: s.tables.sourceGets,
    duplicateProbes: s.tables.duplicateProbes,
    memoSkips: s.tables.memoSkips,
    sqliteRowsRead: s.rangeCache?.rowsRead ?? 0,
    sqliteRowsWritten: s.rangeCache?.rowsWritten ?? 0,
    inserted: s.rangeCache?.inserted ?? 0,
    rowsPerInsert: s.rangeCache?.inserted ? +(s.rangeCache.rowsWritten / s.rangeCache.inserted).toFixed(3) : null,
    rowsReadPerHit: s.rangeCache?.hits ? +(s.rangeCache.rowsRead / s.rangeCache.hits).toFixed(3) : null,
    cachedBytes: s.rangeCache?.tableBytes ?? 0,
    databaseBytes: s.rangeCache?.databaseBytes ?? 0,
    timersStarted: s.rangeCache?.timersStarted ?? 0,
    timerArmed: s.rangeCache?.timerArmed ?? false,
    localBlockHits: s.tables.byKind?.block.local ?? 0,
    localTailHits: s.tables.byKind?.tail.local ?? 0,
    lateOffers: s.tables.lateOffers ?? 0,
    tierFlushes: s.rangeCache?.flushes ?? 0,
    queued: s.rangeCache?.queued ?? 0,
    dropped: s.rangeCache?.dropped ?? 0,
    deduped: s.rangeCache?.deduped ?? 0,
    lagP50: s.rangeCache?.lagP50 ?? null,
    lagP99: s.rangeCache?.lagP99 ?? null,
    lagMax: s.rangeCache?.lagMax ?? null,
    tableEntries: s.rangeCache?.tableEntries ?? 0,
  });

  const phase = <A extends { reads: { n: number }; writes?: { n: number } }>(v: Variant, run: number, name: string, body: Effect.Effect<A, unknown>, settle = false) =>
    Effect.gen(function* () {
      yield* status; // the incarnation is open before counting
      yield* ok("POST", `/admin/${SHARD}/reset-counters`);
      const c0 = workerdCpuMs(f.pid);
      const r = yield* body;
      const c1 = workerdCpuMs(f.pid);
      // Let the queue drain so persistence lag covers every queued range.
      let s = yield* status;
      for (let i = 0; settle && i < 100 && s.rangeCache && s.rangeCache.pendingEntries > 0; i++) {
        yield* Effect.sleep(200);
        s = yield* status;
      }
      const row = { variant: v.name, run, phase: name, ...r, ...server(s, c1 - c0, r.reads.n + (r.writes?.n ?? 0)) };
      yield* Effect.logInfo(`${name.padEnd(6)} ${v.name.padEnd(18)} run ${run}: reads p50 ${r.reads.n ? (r as any).reads.p50 : "-"} p99 ${(r as any).reads.p99} ms${r.writes ? `, writes p50 ${(r as any).writes.p50} p99 ${(r as any).writes.p99} (${r.writes.n})` : ""}; cpu ${row.cpuMsPerOp} ms/op; r2 ${row.r2RangeGets}; sqlite r/w ${row.sqliteRowsRead}/${row.sqliteRowsWritten}; lag p99 ${row.lagP99}`);
      return row;
    });

  const rows: Record<string, unknown>[] = [];
  for (let run = 0; run < RUNS; run++) {
    const order = run % 2 === 0 ? VARIANTS : [...VARIANTS].reverse();
    for (const v of order) {
      yield* ok("POST", `/test/${SHARD}/range-cache`, { config: v.config, wipe: true });
      rows.push(yield* phase(v, run, "cold", closedLoop(restartSample), true));
      yield* ok("POST", `/test/${SHARD}/range-cache`, {});
      rows.push(yield* phase(v, run, "warm", closedLoop(restartSample), true));
      rows.push(yield* phase(v, run, "steady", steady, true));
      rows.push(
        yield* phase(
          v,
          run,
          "idle",
          Effect.sleep(5000).pipe(Effect.as({ reads: dist([]) })),
        ),
      );
    }
  }
  yield* ok("POST", `/test/${SHARD}/range-cache`, { config: null, wipe: true });

  // Medians per (phase, variant) over runs.
  const med = (xs: number[]) => [...xs].sort((a, b) => a - b)[Math.floor(xs.length / 2)]!;
  const summary: Record<string, unknown>[] = [];
  for (const ph of ["cold", "warm", "steady", "idle"])
    for (const v of VARIANTS) {
      const rs = rows.filter((r) => r.phase === ph && r.variant === v.name) as any[];
      if (!rs.length) continue;
      summary.push({
        phase: ph,
        variant: v.name,
        readP50: med(rs.map((r) => r.reads.p50)),
        readP99: med(rs.map((r) => r.reads.p99)),
        readsPerSec: med(rs.map((r) => r.readsPerSec ?? 0)),
        writeP50: rs[0].writes ? med(rs.map((r) => r.writes.p50)) : null,
        writeP99: rs[0].writes ? med(rs.map((r) => r.writes.p99)) : null,
        writes: rs[0].writes ? med(rs.map((r) => r.writes.n)) : null,
        cpuMsPerOp: med(rs.map((r) => r.cpuMsPerOp)),
        workerdCpuMs: med(rs.map((r) => r.workerdCpuMs)),
        r2RangeGets: med(rs.map((r) => r.r2RangeGets)),
        r2ClassA: med(rs.map((r) => r.r2ClassA)),
        sqliteRowsRead: med(rs.map((r) => r.sqliteRowsRead)),
        sqliteRowsWritten: med(rs.map((r) => r.sqliteRowsWritten)),
        inserted: med(rs.map((r) => r.inserted)),
        rowsPerInsert: med(rs.map((r) => r.rowsPerInsert ?? 0)),
        rowsReadPerHit: med(rs.map((r) => r.rowsReadPerHit ?? 0)),
        cachedBytes: med(rs.map((r) => r.cachedBytes)),
        databaseBytes: med(rs.map((r) => r.databaseBytes)),
        timersStarted: med(rs.map((r) => r.timersStarted)),
        timerArmedAtEnd: rs.some((r) => r.timerArmed),
        localBlockHits: med(rs.map((r) => r.localBlockHits)),
        syncHits: med(rs.map((r) => r.syncHits)),
        asyncHits: med(rs.map((r) => r.asyncHits)),
        memoSkips: med(rs.map((r) => r.memoSkips)),
        alarmsSet: med(rs.map((r) => r.alarmsSet)),
        alarmsRun: med(rs.map((r) => r.alarmsRun)),
        tierFlushes: med(rs.map((r) => r.tierFlushes)),
        lagP50: med(rs.map((r) => r.lagP50 ?? 0)),
        lagP99: med(rs.map((r) => r.lagP99 ?? 0)),
        dropped: med(rs.map((r) => r.dropped)),
      });
    }
  console.table(summary.map(({ phase, variant, readP50, readP99, writeP50, writeP99, cpuMsPerOp, r2RangeGets, sqliteRowsRead, sqliteRowsWritten, alarmsSet, alarmsRun, lagP99 }) => ({ phase, variant, readP50, readP99, writeP50, writeP99, cpuMsPerOp, r2RangeGets, sqliteRowsRead, sqliteRowsWritten, alarmsSet, alarmsRun, lagP99 })));
  const fs = yield* FileSystem.FileSystem;
  const file = join(root, "../../results/range-cache-bench.json");
  yield* fs.writeFileString(file, JSON.stringify({ at: new Date().toISOString(), note: "alchemy dev (workerd + local emulators); client-side HTTP latency; simulated R2 GET latency for SST ranges; NOT production numbers", keys: KEYS, reads: READS, rate: RATE, steadyS: STEADY_S, writers: WRITERS, runs: RUNS, r2GetMs: R2_GET_MS, data: { l0: shape.l0, l1: shape.l1 }, summary, rows }, null, 2));
  yield* Effect.logInfo(`wrote ${file}`);
});

runLocal(program);
