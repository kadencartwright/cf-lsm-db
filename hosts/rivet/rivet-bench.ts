/**
 * Saturation sweep for the Rivet + RustFS variant on THIS machine.
 * For each node-pool size: redeploy (pnpm rivet:up), then run closed-loop cells
 * from the in-network load generator, raising concurrency until throughput
 * plateaus. Samples per-service CPU with `docker stats` during each cell.
 *
 *   pnpm rivet:bench [-- nodes=1,2,4,8 quick]
 */
import { cpus } from "node:os";
import { join } from "node:path";
import { exec, runLocal } from "@slate/lsm-r2-db/dev-tools";
import { Console, Effect, Fiber, FileSystem, Schedule } from "effect";
import { repo as root } from "./paths.ts";
const here = import.meta.dirname;

const quick = process.argv.includes("quick");
const DUR = quick ? 2500 : 4000;
const nodeSizes = (process.argv.find((a) => a.startsWith("nodes="))?.split("=")[1] ?? "1,2,4,8").split(",").map(Number);
const API_REPLICAS = 8;
const storage = process.argv.find((a) => a.startsWith("storage="))?.split("=")[1] ?? "disk";
const docker = (...a: string[]) => exec("docker", a);

/** Succeeds once every swarm service runs all its replicas. */
export const converged = docker("service", "ls", "--format", "{{.Replicas}}").pipe(
  Effect.flatMap((out) => (out.split("\n").every((r) => r.split("/")[0] === r.split("/")[1]) ? Effect.void : Effect.fail("not converged"))),
);

/** One closed-loop load cell from the in-network load generator (loadgen.mjs, dependency-free JS). */
export const loadgenCell = (lg: string, api: string, workload: string, shards: number, conc: number, durMs: number, ns: number) =>
  docker("exec", lg, "node", "/loadgen.mjs", api, workload, String(shards), String(conc), String(durMs), String(ns)).pipe(Effect.map((s) => JSON.parse(s)));

const deploy = (nodes: number) =>
  Effect.gen(function* () {
    yield* exec(process.execPath, ["--import", "tsx", join(here, "rivet.ts"), "up", `nodes=${nodes}`, `api=${API_REPLICAS}`, `storage=${storage}`], { cwd: root });
    // wait until every service is converged (RustFS restarts if its mount changed)
    yield* converged.pipe(Effect.retry({ times: 120, schedule: Schedule.spaced(1000) }), Effect.mapError(() => "services did not converge"));
  });

const service = (part: string) => docker("service", "ls", "--format", "{{.Name}}").pipe(Effect.map((o) => o.split("\n").find((n) => n.includes(part))!));

const dockerStats = docker("stats", "--no-stream", "--format", "{{.Name}}\t{{.CPUPerc}}").pipe(
  Effect.map((out) => {
    const agg: Record<string, number> = {};
    for (const line of out.trim().split("\n")) {
      const [name, c] = line.split("\t");
      const kind = /rustfs/.test(name!) ? "rustfs" : /nodes/.test(name!) ? "rivetNodes" : /api/.test(name!) ? "api" : /engine/.test(name!) ? "rivetEngine" : /loadgen/.test(name!) ? "loadgen" : "other";
      agg[kind] = +((agg[kind] ?? 0) + parseFloat(c!)).toFixed(0);
    }
    return agg; // percent of ONE core, summed per role (100 = one full core)
  }),
);

const cell = (lg: string, api: string, workload: string, shards: number, conc: number, ns: number) =>
  Effect.gen(function* () {
    const run = yield* Effect.forkChild(loadgenCell(lg, api, workload, shards, conc, DUR, ns));
    yield* Effect.sleep(1500 + DUR / 3); // sample mid-window
    const cpuCores = yield* dockerStats;
    return { ...(yield* Fiber.join(run)), cpuPctOfOneCore: cpuCores };
  });

const main = Effect.gen(function* () {
  const rows: Record<string, unknown>[] = [];
  const placements: Record<string, unknown> = {};
  let ns = Math.floor(Date.now() / 1000) % 100_000;
  for (const nodes of nodeSizes) {
    yield* Console.error(`== deploying ${nodes} Rivet node(s), ${API_REPLICAS} API replicas`);
    yield* deploy(nodes);
    const lg = (yield* docker("ps", "--filter", "name=slate-loadgen", "--format", "{{.ID}}")).split("\n")[0]!;
    const raw = (mode: string, c: number) => docker("exec", lg, "node", "/s3raw.mjs", "http://slate-rustfs:9000", mode, String(c), String(DUR)).pipe(Effect.map((s) => JSON.parse(s)));
    yield* docker("cp", join(here, "loadgen.mjs"), `${lg}:/loadgen.mjs`);
    yield* docker("cp", join(here, "s3raw.mjs"), `${lg}:/s3raw.mjs`);
    if (nodes === nodeSizes[0]) {
      // raw storage ceiling: conditional PUTs straight to RustFS, no engine
      for (const c of [16, 64, 256]) {
        const r = yield* raw("cond", c);
        rows.push({ storage, nodes: 0, workload: "raw-s3-cond-put", shards: 0, conc: c, opsPerSec: r.putsPerSec, p50: r.p50, p99: r.p99 });
        yield* Console.error(`raw RustFS conditional PUT c=${c} → ${r.putsPerSec}/s p50=${r.p50} p99=${r.p99}`);
      }
    }
    const api = `http://${yield* service("slaterivetapi")}:3000`;
    const sweep = (workload: string, shards: number, concs: number[]) =>
      Effect.gen(function* () {
        ns++;
        let best = 0;
        let flat = 0;
        for (const conc of concs) {
          const r = yield* cell(lg, api, workload, shards, conc, ns);
          rows.push({ storage, nodes, ...r });
          yield* Console.error(`nodes=${nodes} ${workload.padEnd(5)} shards=${String(shards).padStart(2)} c=${String(conc).padStart(4)} → ${String(r.opsPerSec).padStart(6)}/s p50=${r.p50} p99=${r.p99} err=${r.errors} hostCPU=${r.hostCpuBusyPct}% ${JSON.stringify(r.cpuPctOfOneCore)}`);
          if (r.opsPerSec < best * 1.05) flat++;
          else flat = 0;
          best = Math.max(best, r.opsPerSec);
          if (flat >= 2) break;
        }
        return ns;
      });
    const concs = [32, 64, 128, 256, 512, 1024, 2048];
    for (const shards of [1, 4, 16]) yield* sweep("write", shards, concs);
    yield* sweep("batch", 16, concs);
    const readNs = yield* sweep("write", 16, [256]); // populate keys for reads
    ns = readNs - 1;
    yield* sweep("read", 16, concs);
    // where did the 16 shard actors of the last write sweep land?
    const p = JSON.parse(yield* docker("exec", lg, "node", "-e", `(async()=>{const o={};for(let s=0;s<16;s++){const r=await (await fetch('${api}/admin/'+(${readNs * 1000}+s)+'/status')).json();o[r.node]=(o[r.node]??0)+1}console.log(JSON.stringify(o))})()`));
    placements[String(nodes)] = p;
    yield* Console.error(`nodes=${nodes} actor placement (16 shards): ${JSON.stringify(p)}`);
  }
  const best = (pred: (r: any) => boolean) => rows.filter(pred).reduce((a: any, b: any) => (b.opsPerSec > (a?.opsPerSec ?? 0) ? b : a), null);
  const summary = nodeSizes.map((n) => ({
    nodes: n,
    write: best((r) => r.nodes === n && r.workload === "write"),
    batch: best((r) => r.nodes === n && r.workload === "batch"),
    read: best((r) => r.nodes === n && r.workload === "read"),
    placement: placements[String(n)],
  }));
  const env = { cpu: cpus()[0]?.model, logicalCpus: cpus().length, date: new Date().toISOString(), cellMs: DUR, apiReplicas: API_REPLICAS, rustfs: `rustfs/rustfs:1.0.6 (1 container, ${storage === "tmpfs" ? "data on host tmpfs (NOT durable)" : "container disk layer on ext4/LVM"})`, storage, rivetEngine: "rivetdev/engine:3.0.0", valueBytes: 128 };
  const fs = yield* FileSystem.FileSystem;
  yield* fs.makeDirectory(join(root, "results"), { recursive: true });
  yield* fs.writeFileString(join(root, "results", `rivet-throughput-${storage}.json`), JSON.stringify({ env, summary, rows }, null, 2));
  yield* Console.log(JSON.stringify({ env, summary }, null, 2));
});

if (import.meta.filename === process.argv[1]) runLocal(main);
