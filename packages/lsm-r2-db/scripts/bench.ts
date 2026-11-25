/**
 * Representative local load / operation-count experiment under `alchemy dev`.
 * Every number here is measured on THIS machine against local emulators
 * (workerd + Alchemy's local R2/Queue simulators). Latencies include local
 * HTTP + emulator overheads and are NOT production predictions. Operation
 * counts (R2 class A/B, DO requests, SQLite writes) are properties of the
 * protocol and are the meaningful output.
 *
 *   pnpm bench            # all configurations
 *   pnpm bench -- quick   # smaller N
 */
import { cpus, totalmem } from "node:os";
import { join } from "node:path";
import { Console, Effect, FileSystem } from "effect";
import { SlateClient } from "../src/client.ts";
import { fixture, root, runLocal } from "./local.ts";

const quick = process.argv.includes("quick");
const N = quick ? 120 : 400;

interface Cfg {
  name: string;
  desc: string;
  config: Record<string, number>;
}
const configs: Cfg[] = [
  { name: "group-2ms", desc: "default: 2 ms group window, pipeline depth 2, 4 KiB blocks, 2 MiB flush", config: { groupDelayMs: 2, pipelineDepth: 2, blockBytes: 4096, flushBytes: 2 << 20 } },
  { name: "no-group", desc: "no batching window (groupDelayMs 0), pipeline depth 1", config: { groupDelayMs: 0, pipelineDepth: 1, blockBytes: 4096, flushBytes: 2 << 20 } },
  { name: "group-10ms", desc: "10 ms group window, pipeline depth 2", config: { groupDelayMs: 10, pipelineDepth: 2, blockBytes: 4096, flushBytes: 2 << 20 } },
  { name: "small-blocks", desc: "2 ms window, 1 KiB blocks, 64 KiB flush threshold (more L0 tables, finer ranged reads)", config: { groupDelayMs: 2, pipelineDepth: 2, blockBytes: 1024, flushBytes: 64 << 10, l0CompactTrigger: 4 } },
];

const pct = (xs: number[], p: number) => {
  if (!xs.length) return 0;
  const s = [...xs].sort((a, b) => a - b);
  return +s[Math.min(s.length - 1, Math.floor((p / 100) * s.length))]!.toFixed(2);
};

/** `n` operations by `conc` closed-loop workers; per-op latency and wall time. */
const timed = <E>(n: number, conc: number, f: (i: number) => Effect.Effect<unknown, E>) =>
  Effect.gen(function* () {
    const lat: number[] = [];
    let next = 0;
    const t0 = performance.now();
    const worker = Effect.gen(function* () {
      for (;;) {
        const i = next++;
        if (i >= n) return;
        const s = performance.now();
        yield* f(i);
        lat.push(performance.now() - s);
      }
    });
    yield* Effect.all(Array.from({ length: conc }, () => worker), { concurrency: "unbounded", discard: true });
    const wall = performance.now() - t0;
    return { n, conc, wallMs: +wall.toFixed(1), opsPerSec: +((n / wall) * 1000).toFixed(1), p50: pct(lat, 50), p95: pct(lat, 95), p99: pct(lat, 99), max: pct(lat, 100) } as Record<string, unknown>;
  });

const value = (i: number) => `v${i}-`.padEnd(128, "x");

const runConfig = (cfg: Cfg) =>
  Effect.scoped(
    Effect.gen(function* () {
      const f = yield* fixture({ instance: `bench-${cfg.name}-${Date.now().toString(36)}`, config: cfg.config });
      const c = yield* SlateClient.make({ baseUrl: f.url, retries: 3, token: f.token });
      const shard = yield* c.route("bench/x");
      const rows: Record<string, unknown>[] = [];
      const phase = <E>(name: string, run: Effect.Effect<Record<string, unknown>, E>) =>
        Effect.gen(function* () {
          yield* c.admin(shard, "status"); // make sure the owner is open before counting
          yield* c.admin(shard, "reset-counters");
          yield* c.resetReader();
          const t = yield* run;
          const st = yield* c.admin(shard, "status");
          const rd = yield* c.readerMetrics();
          const m = st.metrics;
          rows.push({
            config: cfg.name,
            phase: name,
            ...t,
            ownerR2: { classA: st.r2.classA, classB: st.r2.classB, putIfAbsent: st.r2.putIfAbsent, put: st.r2.put, get: st.r2.get, rangeGet: st.r2.rangeGet, head: st.r2.head, list: st.r2.list, delete: st.r2.delete, bytesRead: st.r2.bytesRead, bytesWritten: st.r2.bytesWritten },
            readerR2: rd.r2 ? { classA: rd.r2.classA, classB: rd.r2.classB, get: rd.r2.get, rangeGet: rd.r2.rangeGet, list: rd.r2.list, bytesRead: rd.r2.bytesRead } : null,
            compactionWorkerR2: rd.compaction?.r2 ? { classA: rd.compaction.r2.classA, classB: rd.compaction.r2.classB, put: rd.compaction.r2.put, rangeGet: rd.compaction.r2.rangeGet, bytesRead: rd.compaction.r2.bytesRead, bytesWritten: rd.compaction.r2.bytesWritten } : null,
            doRequests: st.do.doRequests,
            sqliteWrites: st.do.sqliteWrites,
            alarmsSet: st.do.alarmsSet,
            groups: m.groups,
            avgGroupSize: +m.avgGroupSize.toFixed(2),
            commits: m.commits,
            flushes: m.flushes,
            compactions: m.compactionsInstalled,
            maxPendingBytes: m.maxPendingBytesSeen,
            maxMemBytes: m.maxMemBytesSeen,
            state: { gen: st.gen, lastSeq: st.lastSeq, wals: st.wals, l0: st.l0, l1: st.l1 },
          });
        });

      yield* phase("point-write c=1", timed(N / 2, 1, (i) => c.put(`bench/s${i}`, value(i))));
      yield* phase("point-write c=32", timed(N, 32, (i) => c.put(`bench/k${String(i).padStart(5, "0")}`, value(i), `pw-${i}`)));
      yield* phase("batch-write 10 ops c=8",
        timed(N / 4, 8, (i) => c.batch(Array.from({ length: 10 }, (_, j) => ({ op: "put" as const, key: `bench/b${String(i * 10 + j).padStart(5, "0")}`, value: value(i * 10 + j) })), `bw-${i}`)),
      );
      yield* phase(
        "flush + compaction",
        Effect.gen(function* () {
          const t0 = performance.now();
          yield* c.admin(shard, "flush");
          yield* c.admin(shard, "compact");
          for (let i = 0; i < 300; i++) {
            const st = yield* c.admin(shard, "status");
            if (st.l0 === 0 && st.l1 > 0) break;
            yield* Effect.sleep(50);
          }
          return { wallMs: +(performance.now() - t0).toFixed(1) };
        }),
      );
      yield* phase("owner point-read c=16 (cold DO cache)", timed(N, 16, (i) => c.get(`bench/k${String((i * 7919) % N).padStart(5, "0")}`)));
      yield* phase("owner point-read c=16 (warm)", timed(N, 16, (i) => c.get(`bench/k${String((i * 7919) % N).padStart(5, "0")}`)));
      const snap = yield* c.snapshot(shard, 600_000);
      yield* phase("snapshot point-read c=16 (reader, cold)", timed(N, 16, (i) => c.snapshotGet(shard, snap.id, `bench/k${String((i * 7919) % N).padStart(5, "0")}`)));
      yield* phase("owner scan limit=100 c=4", timed(40, 4, (i) => c.scan(`bench/k${String(i % 4)}`, { limit: 100 })));
      yield* phase("snapshot scan limit=100 c=4 (reader)", timed(40, 4, (i) => c.snapshotScan(shard, snap.id, `bench/k${String(i % 4)}`, 100)));
      yield* phase("idempotent retry c=16 (dedup hits)", timed(N / 2, 16, (i) => c.put(`bench/k${String(i).padStart(5, "0")}`, value(i), `pw-${i}`)));
      return rows;
    }),
  );

runLocal(
  Effect.gen(function* () {
const all: Record<string, unknown>[] = [];
for (const cfg of configs) {
  yield* Console.error(`== ${cfg.name}: ${cfg.desc}`);
  all.push(...(yield* runConfig(cfg)));
}
const env = { node: process.version, cpus: cpus()[0]?.model, logicalCpus: cpus().length, memGiB: Math.round(totalmem() / 2 ** 30), date: new Date().toISOString(), N, valueBytes: 128 };
const fs = yield* FileSystem.FileSystem;
yield* fs.makeDirectory(join(root, "results"), { recursive: true });
yield* fs.writeFileString(join(root, "results", "bench.json"), JSON.stringify({ env, configs, rows: all }, null, 2));

// Markdown table
const lines = [
  `# Local benchmark (measured, emulated)`,
  ``,
  `Machine: ${env.cpus} (${env.logicalCpus} logical CPUs, ${env.memGiB} GiB), Node ${env.node}, ${env.date}. N=${N}, values ${env.valueBytes} B. Local \`alchemy dev\` (workerd + local simulators); latencies are local HTTP round-trips, not production estimates.`,
  ``,
  ...configs.map((c) => `- **${c.name}**: ${c.desc} — \`${JSON.stringify(c.config)}\``),
  ``,
  `| config | phase | n | conc | ops/s | p50 ms | p95 ms | p99 ms | owner R2 A | owner R2 B | reader R2 B | compactor R2 A/B | commits | avg group | DO req | SQLite writes | alarms | max pending B | max mem B |`,
  `|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|`,
  ...all.map((r: any) => `| ${r.config} | ${r.phase} | ${r.n ?? ""} | ${r.conc ?? ""} | ${r.opsPerSec ?? ""} | ${r.p50 ?? ""} | ${r.p95 ?? ""} | ${r.p99 ?? ""} | ${r.ownerR2.classA} | ${r.ownerR2.classB} | ${r.readerR2?.classB ?? 0} | ${r.compactionWorkerR2 ? `${r.compactionWorkerR2.classA}/${r.compactionWorkerR2.classB}` : "0/0"} | ${r.commits} | ${r.avgGroupSize} | ${r.doRequests} | ${r.sqliteWrites} | ${r.alarmsSet} | ${r.maxPendingBytes} | ${r.maxMemBytes} |`),
];
yield* fs.writeFileString(join(root, "results", "bench.md"), lines.join("\n") + "\n");
yield* Console.log(lines.join("\n"));
  }),
);
