/**
 * Ceiling check for the Rivet variant with the load spread over several
 * load-generator processes (one Node process saturates at ~1 core).
 *   pnpm rivet:max -- nodes=8 storage=tmpfs procs=4
 * Assumes nothing about the current deployment: redeploys with the given settings.
 * Latency: p50 = median of per-process p50s, p99 = max of per-process p99s (approximate).
 */
import { join } from "node:path";
import { exec, runLocal } from "@slate/lsm-r2-db/dev-tools";
import { Console, Effect, FileSystem, Schedule } from "effect";
import { repo as root } from "./paths.ts";
import { converged, loadgenCell } from "./rivet-bench.ts";

const here = import.meta.dirname;
const arg = (k: string, d: string) => process.argv.find((a) => a.startsWith(`${k}=`))?.split("=")[1] ?? d;
const nodes = Number(arg("nodes", "8"));
const storage = arg("storage", "tmpfs");
const procs = Number(arg("procs", "4"));
const DUR = 4000;
const docker = (...a: string[]) => exec("docker", a);

runLocal(
  Effect.gen(function* () {
    yield* exec(process.execPath, ["--import", "tsx", join(here, "rivet.ts"), "up", `nodes=${nodes}`, "api=8", `storage=${storage}`], { cwd: root });
    yield* converged.pipe(Effect.retry({ times: 120, schedule: Schedule.spaced(1000) }), Effect.ignore);
    const lg = (yield* docker("ps", "--filter", "name=slate-loadgen", "--format", "{{.ID}}")).split("\n")[0]!;
    yield* docker("cp", join(here, "loadgen.mjs"), `${lg}:/loadgen.mjs`);
    const api = `http://${(yield* docker("service", "ls", "--format", "{{.Name}}")).split("\n").find((n) => n.includes("slaterivetapi"))}:3000`;
    const cell = (workload: string, shards: number, totalConc: number, ns: number) =>
      Effect.all(Array.from({ length: procs }, () => loadgenCell(lg, api, workload, shards, Math.ceil(totalConc / procs), DUR, ns)), { concurrency: "unbounded" }).pipe(
        Effect.map((rs: any[]) => {
          const p50s = rs.map((r) => r.p50).sort((a, b) => a - b);
          return { workload, shards, conc: totalConc, procs, opsPerSec: rs.reduce((a, r) => a + r.opsPerSec, 0), p50: p50s[p50s.length >> 1], p99: Math.max(...rs.map((r) => r.p99)), errors: rs.reduce((a, r) => a + r.errors, 0), hostCpuBusyPct: Math.max(...rs.map((r) => r.hostCpuBusyPct)) };
        }),
      );
    let ns = 50_000 + (Math.floor(Date.now() / 1000) % 40_000);
    const rows: any[] = [];
    for (const [workload, shards] of [["write", 16], ["batch", 16], ["write", 4], ["read", 16]] as const) {
      ns++;
      if (workload === "read") yield* cell("write", 16, 512, ns); // fill the keys the read cells fetch
      let best = 0;
      let flat = 0;
      for (const c of [256, 512, 1024, 2048, 4096]) {
        const r = yield* cell(workload, shards, c, ns);
        rows.push({ nodes, storage, ...r });
        yield* Console.error(`nodes=${nodes} ${storage} procs=${procs} ${workload} shards=${shards} c=${c} → ${r.opsPerSec}/s p50≈${r.p50} p99≤${r.p99} err=${r.errors} hostCPU=${r.hostCpuBusyPct}%`);
        if (r.opsPerSec < best * 1.05) flat++;
        else flat = 0;
        best = Math.max(best, r.opsPerSec);
        if (flat >= 2) break;
      }
    }
    const fs = yield* FileSystem.FileSystem;
    yield* fs.makeDirectory(join(root, "results"), { recursive: true });
    yield* fs.writeFileString(join(root, "results", `rivet-max-${storage}-n${nodes}-p${procs}.json`), JSON.stringify(rows, null, 2));
    yield* Console.log(JSON.stringify(rows.reduce((m: any, r) => ((m[r.workload + r.shards] = Math.max(m[r.workload + r.shards] ?? 0, r.opsPerSec)), m), {})));
  }),
);
