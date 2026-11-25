/**
 * Local analytics stack (everything on this machine's Docker) + PyIceberg INTEROP checks.
 * The data path itself (ingest, export, commit, queries) is TypeScript: see scripts/lake.ts.
 *
 *   pnpm analytics up                    RustFS + the TypeScript Iceberg REST catalog (+ a Python
 *                                        container used ONLY for interop checks)
 *   pnpm analytics auth-check <table>    stock PyIceberg + DuckDB(py) against our catalog: roles, bad secret, vending
 *   pnpm analytics catalog-crash         SIGKILL the catalog under concurrent PyIceberg exactly-once appends
 *   pnpm analytics compute-up            (re)start the Rust lake-compute container (gRPC :15051) next to RustFS;
 *                                        COMPUTE_CPUS / COMPUTE_MEMORY_MB emulate a Container instance type
 *                                        (default 2 vCPU / 8192 MiB ≈ Cloudflare standard-3)
 *   pnpm analytics down                  remove containers, network and volume
 */
import { execFileSync, spawn } from "node:child_process";
import { mkdirSync, readFileSync, writeFileSync, existsSync } from "node:fs";
import { createInterface } from "node:readline";
import { join } from "node:path";
import { S3Store } from "@slate/lsm-r2-db/adapters/s3";
import { appDir, repo as root } from "./paths.ts";

const NET = "slate-analytics";
const RUSTFS = "slate-an-rustfs";
const CATALOG = "slate-an-catalog";
const PY = "slate-an-py";
const COMPUTE = "slate-an-compute";
const COMPUTE_IMAGE = "slate-lake-compute:local";
const PY_IMAGE = "slate-analytics-py:local";
const S3_PORT = 19010;
const SHARDS = 4;
const docker = (...a: string[]) => execFileSync("docker", a, { encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] }).trim();
const tryDocker = (...a: string[]) => {
  try {
    return docker(...a);
  } catch {
    return null;
  }
};
const s3 = (bucket: string) => new S3Store({ endpoint: `http://127.0.0.1:${S3_PORT}`, bucket, accessKeyId: "slatelocal", secretAccessKey: "slatelocalsecret" });
const resultsFile = join(root, "results", "analytics-iceberg.json");
const results: Record<string, any> = existsSync(resultsFile) ? JSON.parse(readFileSync(resultsFile, "utf8")) : {};
const save = () => {
  mkdirSync(join(root, "results"), { recursive: true });
  writeFileSync(resultsFile, JSON.stringify(results, null, 2));
};

async function up() {
  if (!tryDocker("network", "inspect", NET)) docker("network", "create", NET);
  if (!tryDocker("volume", "inspect", "slate-an-rustfs-data")) {
    docker("volume", "create", "slate-an-rustfs-data");
    docker("run", "--rm", "-u", "0", "-v", "slate-an-rustfs-data:/data", "--entrypoint", "chown", "rustfs/rustfs:1.0.6", "10001:10001", "/data");
  }
  if (!tryDocker("inspect", RUSTFS))
    docker("run", "-d", "--name", RUSTFS, "--network", NET, "--ulimit", "nofile=1048576:1048576", "-p", `127.0.0.1:${S3_PORT}:9000`, "-v", "slate-an-rustfs-data:/data", "--tmpfs", "/logs:uid=10001,gid=10001", "-e", "RUSTFS_ACCESS_KEY=slatelocal", "-e", "RUSTFS_SECRET_KEY=slatelocalsecret", "rustfs/rustfs:1.0.6");
  for (let i = 0; ; i++) {
    try {
      await s3("warehouse").ensureBucket();
      await s3("slate").ensureBucket();
      break;
    } catch (x) {
      if (i > 80) throw x;
      await new Promise((r) => setTimeout(r, 250));
    }
  }
  // The Iceberg REST catalog is our own (src/catalog/*), served by Node from this repo (mounted read-only).
  // CATALOG_IMPL=fixture keeps the Apache REST fixture for comparison.
  if (tryDocker("inspect", CATALOG) && process.env.CATALOG_RECREATE === "1") docker("rm", "-f", CATALOG);
  if (!tryDocker("inspect", CATALOG)) {
    if (process.env.CATALOG_IMPL === "fixture")
      docker("run", "-d", "--name", CATALOG, "--network", NET,
        "-e", "CATALOG_WAREHOUSE=s3://warehouse/", "-e", "CATALOG_IO__IMPL=org.apache.iceberg.aws.s3.S3FileIO",
        "-e", `CATALOG_S3_ENDPOINT=http://${RUSTFS}:9000`, "-e", "CATALOG_S3_PATH__STYLE__ACCESS=true",
        "-e", "AWS_ACCESS_KEY_ID=slatelocal", "-e", "AWS_SECRET_ACCESS_KEY=slatelocalsecret", "-e", "AWS_REGION=us-east-1",
        "apache/iceberg-rest-fixture:1.10.1");
    else
      docker("run", "-d", "--name", CATALOG, "--network", NET, "-p", "127.0.0.1:18181:8181", "-v", `${root}:/app:ro`, "-w", "/app/packages/lake-iceberg",
        "-e", `S3_ENDPOINT=http://${RUSTFS}:9000`, "-e", "CATALOG_PORT=8181",
        // OAuth2 client-credentials auth + EXPLICIT dev-only static vending (throwaway local secrets).
        "-e", "CATALOG_AUTH_SECRET=local-hmac-key", "-e", "CATALOG_CLIENTS=exporter:exporter-secret:write,analyst:analyst-secret:read,admin:admin-secret:admin",
        "-e", "CATALOG_VEND_MODE=dev-static", "-e", "CATALOG_DEV_ONLY=1", "-e", `CATALOG_VEND_S3_ENDPOINT=http://${RUSTFS}:9000`, "-e", "CATALOG_VEND_ACCESS_KEY_ID=slatelocal", "-e", "CATALOG_VEND_SECRET_ACCESS_KEY=slatelocalsecret",
        "node:24.19.0-bookworm-slim", "node", "--import", "tsx", "src/catalog/server.ts");
  }
  execFileSync("docker", ["build", "-q", "-t", PY_IMAGE, join(appDir, "py")], { stdio: ["ignore", "ignore", "inherit"] });
  if (tryDocker("inspect", PY)) docker("rm", "-f", PY);
  docker("run", "-d", "--name", PY, "--network", NET, "-e", `CATALOG_URI=http://${CATALOG}:8181`, "-e", `S3_ENDPOINT=http://${RUSTFS}:9000`, "-e", `S3_HOSTPORT=${RUSTFS}:9000`, PY_IMAGE);
  for (let i = 0; i < 120; i++) {
    if (tryDocker("exec", PY, "python", "-c", `import urllib.request,urllib.error
try: urllib.request.urlopen('http://${CATALOG}:8181/v1/config')
except urllib.error.HTTPError: pass`) !== null) return console.error("analytics stack up");
    await new Promise((r) => setTimeout(r, 500));
  }
  throw new Error("catalog did not come up");
}

/** Run a python script in the worker, optionally feeding stdin; resolves with stdout. */
function py(args: string[], input?: string): Promise<string> {
  return new Promise((res, rej) => {
    const p = spawn("docker", ["exec", "-i", PY, "python", ...args]);
    let out = "";
    let err = "";
    p.stdout.on("data", (b) => (out += b));
    p.stderr.on("data", (b) => (err += b));
    p.on("exit", (c) => (c === 0 || c === 2 ? res(out) : rej(new Error(`python ${args[0]} exit ${c}: ${err.slice(-2000)}`))));
    if (input !== undefined) p.stdin.end(input);
    else p.stdin.end();
  });
}

/** SIGKILL the catalog process during concurrent exactly-once appends; restart; verify. */
async function catalogCrash(workers = 6, ranges = 40, kills = 3) {
  for (const f of ["crashload.py", "crashverify.py"]) docker("cp", join(appDir, "py", f), `${PY}:/app/${f}`);
  const table = `crash_${Date.now().toString(36)}`;
  await py(["-c", `from common import table; table("${table}")`]);
  const outcomes: any[] = [];
  const runs = Array.from({ length: workers }, (_, w) =>
    new Promise<void>((res, rej) => {
      const p = spawn("docker", ["exec", PY, "python", "crashload.py", table, String(w), String(ranges)]);
      createInterface({ input: p.stdout }).on("line", (l) => outcomes.push(JSON.parse(l)));
      p.on("exit", (c) => (c === 0 ? res() : rej(new Error(`crashload ${w} exit ${c}`))));
    }),
  );
  const killLog: any[] = [];
  for (let k = 0; k < kills; k++) {
    await new Promise((r) => setTimeout(r, 2500));
    const before = outcomes.length;
    docker("kill", "-s", "KILL", CATALOG);
    await new Promise((r) => setTimeout(r, 1500));
    docker("start", CATALOG);
    killLog.push({ kill: k + 1, rangesDoneBeforeKill: before });
  }
  await Promise.all(runs);
  const v = JSON.parse(await py(["crashverify.py", table, String(workers), String(ranges)]));
  results.catalogCrash = { table, workers, ranges, kills: killLog, committed: outcomes.filter((o) => o.status === "committed").length, alreadyCommitted: outcomes.filter((o) => o.status === "already-committed").length, rangesWithErrors: outcomes.filter((o) => o.errors > 0).length, retriesTotal: outcomes.reduce((a, o) => a + o.errors, 0), verify: v };
  save();
  console.error("catalog crash", JSON.stringify(results.catalogCrash));
}

async function authCheck(table: string) {
  docker("cp", join(appDir, "py/authcheck.py"), `${PY}:/app/authcheck.py`);
  results.authCheck = { table, ...JSON.parse(await py(["authcheck.py", table])) };
  save();
  console.error("auth check", JSON.stringify(results.authCheck));
}

/** The Rust lake-compute service (packages/lake-iceberg/compute) as a local container. */
function computeUp() {
  if (!tryDocker("image", "inspect", COMPUTE_IMAGE)) execFileSync("docker", ["build", "-t", COMPUTE_IMAGE, join(root, "packages/lake-iceberg/compute")], { stdio: "inherit" });
  tryDocker("rm", "-f", COMPUTE);
  const cpus = process.env.COMPUTE_CPUS ?? "2";
  const memMb = Number(process.env.COMPUTE_MEMORY_MB ?? 8192);
  docker("run", "-d", "--name", COMPUTE, "--network", NET, "-p", "127.0.0.1:15051:50051", "--cpus", cpus, "--memory", `${memMb}m`,
    "-e", `S3_ENDPOINT=http://${RUSTFS}:9000`, "-e", "S3_ACCESS_KEY_ID=slatelocal", "-e", "S3_SECRET_ACCESS_KEY=slatelocalsecret",
    "-e", `MEMORY_LIMIT_MB=${Math.floor(memMb * 0.75)}`, "-e", "COMPUTE_TOKEN=local-compute-token",
    ...(process.env.TARGET_PARTITIONS ? ["-e", `TARGET_PARTITIONS=${process.env.TARGET_PARTITIONS}`] : []), COMPUTE_IMAGE);
  console.error(`lake-compute up on 127.0.0.1:15051 (${cpus} vCPU, ${memMb} MiB)`);
}

function down() {
  for (const c of [COMPUTE, PY, CATALOG, RUSTFS]) tryDocker("rm", "-f", c);
  tryDocker("network", "rm", NET);
  tryDocker("volume", "rm", "slate-an-rustfs-data");
}

const [cmd, a1, a2] = process.argv.slice(2);
const num = (s: string | undefined, d: number) => Number((s ?? "").replace(/^n=/, "") || d);
if (cmd === "up") await up();
else if (cmd === "catalog-crash") await catalogCrash();
else if (cmd === "auth-check") await authCheck(a1!);
else if (cmd === "compute-up") computeUp();
else if (cmd === "down") down();
else throw new Error("usage: up | e2e [n] | bulk <table> <n> | query <table> | down");
