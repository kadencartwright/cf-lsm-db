/**
 * Deploy / destroy the Rivet variant onto THIS machine's Docker swarm.
 *   pnpm rivet:up [-- nodes=4 api=4]    pnpm rivet:down
 * Scrubbed environment and isolated HOME as for alchemy dev; only the local
 * Docker engine is used (the stack configures no cloud provider).
 */
import { spawnSync } from "node:child_process";
import { chmodSync, mkdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { repo as root } from "./paths.ts";
const here = import.meta.dirname;

const cmd = process.argv[2] === "down" ? "destroy" : "deploy";
const arg = (k: string, d: string) => process.argv.find((a) => a.startsWith(`${k}=`))?.split("=")[1] ?? d;
const local = join(root, ".local");
if (arg("storage", "disk") === "tmpfs") {
  mkdirSync("/dev/shm/slate-rustfs", { recursive: true, mode: 0o777 });
  chmodSync("/dev/shm/slate-rustfs", 0o777); // RustFS runs as uid 10001
}
mkdirSync(join(local, "home"), { recursive: true });
writeFileSync(join(local, "empty.env"), "");
const r = spawnSync(process.execPath, [join(here, "node_modules/alchemy/bin/cli.js"), cmd, "alchemy.run.ts", "--stage", "local-rivet", "--no-input", "--env-file", join(local, "empty.env"), "--yes"], {
  cwd: here,
  stdio: "inherit",
  env: {
    PATH: process.env.PATH ?? "/usr/bin:/bin",
    HOME: join(local, "home"),
    CI: "true",
    DO_NOT_TRACK: "1",
    ALCHEMY_TELEMETRY_DISABLED: "1",
    SLATE_LOCAL_ONLY: "1",
    SLATE_RIVET_NODES: arg("nodes", "4"),
    SLATE_RIVET_API_REPLICAS: arg("api", "4"),
    SLATE_RIVET_PORT: arg("port", "3700"),
    ...(arg("storage", "disk") === "tmpfs" ? { SLATE_RUSTFS_DATA: "/dev/shm/slate-rustfs" } : {}),
  },
});
process.exit(r.status ?? 1);
