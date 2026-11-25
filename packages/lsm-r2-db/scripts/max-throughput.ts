/**
 * Saturation sweep: find the maximum sustained throughput on THIS machine under
 * `alchemy dev` (local emulators). Closed-loop clients run for a fixed duration
 * per cell; concurrency rises until throughput plateaus. Also samples whole-
 * machine CPU busy % (/proc/stat) to show whether the box itself is the limit.
 *
 *   pnpm max-throughput            # full sweep
 *   pnpm max-throughput -- quick   # shorter cells
 */
import { cpus } from "node:os";
import { join } from "node:path";
import { Console, Effect, FileSystem } from "effect";
import { SlateClient, type SlateClientError } from "../src/client.ts";
import { fixture, root, runLocal } from "./local.ts";

const quick = process.argv.includes("quick");
const DUR = quick ? 2000 : 4000;
const WARM = 500;
const value = "v".padEnd(128, "x");

const cpuSample = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const l = (yield* fs.readFileString("/proc/stat")).split("\n")[0]!.trim().split(/\s+/).slice(1).map(Number);
  const idle = l[3]! + (l[4] ?? 0);
  return { idle, total: l.reduce((a, b) => a + b, 0) };
});
const pct = (xs: number[], p: number) => (xs.length ? +[...xs].sort((a, b) => a - b)[Math.min(xs.length - 1, Math.floor((p / 100) * xs.length))]!.toFixed(1) : 0);

/** Closed loop: `conc` clients issue ops back-to-back for WARM+DUR ms; only the DUR window is measured. */
const closedLoop = (conc: number, op: (worker: number, i: number) => Effect.Effect<unknown, SlateClientError>) =>
  Effect.gen(function* () {
    const lat: number[] = [];
    let ok = 0;
    let errors = 0;
    const errKinds: Record<string, number> = {};
    const t0 = performance.now();
    const measureFrom = t0 + WARM;
    const stopAt = measureFrom + DUR;
    let c0 = yield* cpuSample;
    let cpuStarted = false;
    const worker = (w: number) =>
      Effect.gen(function* () {
        for (let i = 0; ; i++) {
          const s = performance.now();
          if (s >= stopAt) return;
          if (!cpuStarted && s >= measureFrom) {
            cpuStarted = true;
            c0 = yield* cpuSample;
          }
          const r = yield* Effect.result(op(w, i));
          if (r._tag === "Success") {
            const e = performance.now();
            if (s >= measureFrom && e <= stopAt) {
              ok++;
              lat.push(e - s);
            }
          } else {
            errors++;
            const x = r.failure;
            const k = x._tag === "SlateHttpError" ? `${x.status} ${x.code}` : x.message.slice(0, 60);
            errKinds[k] = (errKinds[k] ?? 0) + 1;
          }
        }
      });
    yield* Effect.all(Array.from({ length: conc }, (_, w) => worker(w)), { concurrency: "unbounded", discard: true });
    const c1 = yield* cpuSample;
    const busy = 1 - (c1.idle - c0.idle) / Math.max(1, c1.total - c0.total);
    return { conc, opsPerSec: +((ok / DUR) * 1000).toFixed(0), p50: pct(lat, 50), p99: pct(lat, 99), errors, errKinds, cpuBusyPct: +(busy * 100).toFixed(0) };
  });

const segmentsFor = (c: SlateClient, shards: number) =>
  Effect.gen(function* () {
    const seg: string[] = [];
    for (let s = 0; s < shards; s++)
      for (let i = 0; ; i++) {
        if ((yield* c.route(`mx${i}/k`)) === s) {
          seg.push(`mx${i}`);
          break;
        }
      }
    return seg;
  });

type Row = Effect.Success<ReturnType<typeof closedLoop>> & { workload: string; config: string; shards: number };

const sweep = (name: string, config: Record<string, number>) =>
  Effect.scoped(
    Effect.gen(function* () {
      const f = yield* fixture({ instance: `max-${name}-${Date.now().toString(36)}`, config });
      const c = yield* SlateClient.make({ baseUrl: f.url, retries: 0, token: f.token });
      const rows: Row[] = [];
      const run = (workload: string, shards: number, concs: number[], op: (seg: string[]) => (w: number, i: number) => Effect.Effect<unknown, SlateClientError>) =>
        Effect.gen(function* () {
          const segs = yield* segmentsFor(c, shards);
          let best = 0;
          let flat = 0;
          for (const conc of concs) {
            const r = yield* closedLoop(conc, op(segs));
            const row = { workload, config: name, shards, ...r };
            rows.push(row);
            yield* Console.error(`${name.padEnd(10)} ${workload.padEnd(12)} shards=${shards} c=${String(conc).padStart(4)} → ${String(r.opsPerSec).padStart(6)}/s p50=${r.p50} p99=${r.p99} cpu=${r.cpuBusyPct}% err=${r.errors}`);
            // stop once two successive steps add < 5%
            if (r.opsPerSec < best * 1.05) flat++;
            else flat = 0;
            best = Math.max(best, r.opsPerSec);
            if (flat >= 2) break;
          }
        });
      const writeOp = (segs: string[]) => (w: number, i: number) => c.put(`${segs[w % segs.length]}/w${w}-${i}`, value);
      for (const shards of [1, 2, 4]) yield* run("point-write", shards, [16, 32, 64, 128, 256, 512, 1024], writeOp);
      const batchOp = (segs: string[]) => (w: number, i: number) =>
        c.batch(Array.from({ length: 10 }, (_, j) => ({ op: "put" as const, key: `${segs[w % segs.length]}/b${w}-${i}-${j}`, value })));
      yield* run("batch-10", 4, [16, 32, 64, 128, 256, 512], batchOp);
      // reads over the keys written above (owner, warm cache after the first cell)
      const readOp = (segs: string[]) => (w: number, i: number) => c.get(`${segs[w % segs.length]}/w${w % 16}-${i % 50}`);
      yield* run("point-read", 4, [16, 32, 64, 128, 256, 512], readOp);
      return rows;
    }),
  );

runLocal(
  Effect.gen(function* () {
const all: Row[] = [];
for (const [name, config] of [
  ["group-2ms", { groupDelayMs: 2, pipelineDepth: 2 }],
  ["group-10ms", { groupDelayMs: 10, pipelineDepth: 2 }],
] as const)
  all.push(...(yield* sweep(name, config)));

const peak = (w: string) => all.filter((r) => r.workload === w).reduce((a, b) => (b.opsPerSec > a.opsPerSec ? b : a));
const summary = ["point-write", "batch-10", "point-read"].map((w) => peak(w));
const env = { cpu: cpus()[0]?.model, logicalCpus: cpus().length, node: process.version, date: new Date().toISOString(), cellMs: DUR };
const fs = yield* FileSystem.FileSystem;
yield* fs.makeDirectory(join(root, "results"), { recursive: true });
yield* fs.writeFileString(join(root, "results", "max-throughput.json"), JSON.stringify({ env, summary, rows: all }, null, 2));
yield* Console.log(JSON.stringify({ env, summary }, null, 2));
  }),
);
