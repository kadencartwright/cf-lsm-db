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
import { mkdirSync, readFileSync, writeFileSync, existsSync } from "node:fs";
import { join } from "node:path";
import { s3Store } from "@slate/lsm-r2-db/adapters/s3";
import { exec, execLines, type LocalServices, runLocal } from "@slate/lsm-r2-db/dev-tools";
import { Console, Effect, Fiber, Schedule, Stream } from "effect";
import { appDir, repo as root } from "./paths.ts";

const NET = "slate-analytics";
const RUSTFS = "slate-an-rustfs";
const CATALOG = "slate-an-catalog";
const PY = "slate-an-py";
const COMPUTE = "slate-an-compute";
const COMPUTE_IMAGE = "slate-lake-compute:local";
const PY_IMAGE = "slate-analytics-py:local";
const S3_PORT = 19010;
const docker = (...a: string[]) => exec("docker", a);
/** docker …, or null when it fails (e.g. inspect of something missing). */
const tryDocker = (...a: string[]) => docker(...a).pipe(Effect.orElseSucceed(() => null));
const s3 = (bucket: string) => s3Store({ endpoint: `http://127.0.0.1:${S3_PORT}`, bucket, accessKeyId: "slatelocal", secretAccessKey: "slatelocalsecret" });
const resultsFile = join(root, "results", "analytics-iceberg.json");
const results: Record<string, any> = existsSync(resultsFile) ? JSON.parse(readFileSync(resultsFile, "utf8")) : {};
const save = Effect.sync(() => {
  mkdirSync(join(root, "results"), { recursive: true });
  writeFileSync(resultsFile, JSON.stringify(results, null, 2));
});

const up = Effect.gen(function* () {
  if (!(yield* tryDocker("network", "inspect", NET))) yield* docker("network", "create", NET);
  if (!(yield* tryDocker("volume", "inspect", "slate-an-rustfs-data"))) {
    yield* docker("volume", "create", "slate-an-rustfs-data");
    yield* docker("run", "--rm", "-u", "0", "-v", "slate-an-rustfs-data:/data", "--entrypoint", "chown", "rustfs/rustfs:1.0.6", "10001:10001", "/data");
  }
  if (!(yield* tryDocker("inspect", RUSTFS)))
    yield* docker("run", "-d", "--name", RUSTFS, "--network", NET, "--ulimit", "nofile=1048576:1048576", "-p", `127.0.0.1:${S3_PORT}:9000`, "-v", "slate-an-rustfs-data:/data", "--tmpfs", "/logs:uid=10001,gid=10001", "-e", "RUSTFS_ACCESS_KEY=slatelocal", "-e", "RUSTFS_SECRET_KEY=slatelocalsecret", "rustfs/rustfs:1.0.6");
  const buckets = Effect.gen(function* () {
    yield* (yield* s3("warehouse")).ensureBucket();
    yield* (yield* s3("slate")).ensureBucket();
  });
  yield* buckets.pipe(Effect.retry({ times: 80, schedule: Schedule.spaced(250) }));
  // The Iceberg REST catalog is our own (src/catalog/*), served by Node from this repo (mounted read-only).
  // CATALOG_IMPL=fixture keeps the Apache REST fixture for comparison.
  if ((yield* tryDocker("inspect", CATALOG)) && process.env.CATALOG_RECREATE === "1") yield* docker("rm", "-f", CATALOG);
  if (!(yield* tryDocker("inspect", CATALOG))) {
    if (process.env.CATALOG_IMPL === "fixture")
      yield* docker("run", "-d", "--name", CATALOG, "--network", NET,
        "-e", "CATALOG_WAREHOUSE=s3://warehouse/", "-e", "CATALOG_IO__IMPL=org.apache.iceberg.aws.s3.S3FileIO",
        "-e", `CATALOG_S3_ENDPOINT=http://${RUSTFS}:9000`, "-e", "CATALOG_S3_PATH__STYLE__ACCESS=true",
        "-e", "AWS_ACCESS_KEY_ID=slatelocal", "-e", "AWS_SECRET_ACCESS_KEY=slatelocalsecret", "-e", "AWS_REGION=us-east-1",
        "apache/iceberg-rest-fixture:1.10.1");
    else
      yield* docker("run", "-d", "--name", CATALOG, "--network", NET, "-p", "127.0.0.1:18181:8181", "-v", `${root}:/app:ro`, "-w", "/app/packages/lake-iceberg",
        "-e", `S3_ENDPOINT=http://${RUSTFS}:9000`, "-e", "CATALOG_PORT=8181",
        // OAuth2 client-credentials auth + EXPLICIT dev-only static vending (throwaway local secrets).
        "-e", "CATALOG_AUTH_SECRET=local-hmac-key", "-e", "CATALOG_CLIENTS=exporter:exporter-secret:write,analyst:analyst-secret:read,admin:admin-secret:admin",
        "-e", "CATALOG_VEND_MODE=dev-static", "-e", "CATALOG_DEV_ONLY=1", "-e", `CATALOG_VEND_S3_ENDPOINT=http://${RUSTFS}:9000`, "-e", "CATALOG_VEND_ACCESS_KEY_ID=slatelocal", "-e", "CATALOG_VEND_SECRET_ACCESS_KEY=slatelocalsecret",
        "node:24.19.0-bookworm-slim", "node", "--import", "tsx", "src/catalog/server.ts");
  }
  yield* exec("docker", ["build", "-q", "-t", PY_IMAGE, join(appDir, "py")]);
  if (yield* tryDocker("inspect", PY)) yield* docker("rm", "-f", PY);
  yield* docker("run", "-d", "--name", PY, "--network", NET, "-e", `CATALOG_URI=http://${CATALOG}:8181`, "-e", `S3_ENDPOINT=http://${RUSTFS}:9000`, "-e", `S3_HOSTPORT=${RUSTFS}:9000`, PY_IMAGE);
  const ready = docker("exec", PY, "python", "-c", `import urllib.request,urllib.error
try: urllib.request.urlopen('http://${CATALOG}:8181/v1/config')
except urllib.error.HTTPError: pass`);
  yield* ready.pipe(Effect.retry({ times: 120, schedule: Schedule.spaced(500) }), Effect.mapError(() => "catalog did not come up"));
  yield* Console.error("analytics stack up");
});

/** Run a python script in the worker, optionally feeding stdin; its stdout (exit 2 = reported failures). */
const py = (args: string[], input?: string) => exec("docker", ["exec", "-i", PY, "python", ...args], { ...(input === undefined ? {} : { stdin: input }), okCodes: [0, 2] });

/** SIGKILL the catalog process during concurrent exactly-once appends; restart; verify. */
const catalogCrash = (workers = 6, ranges = 40, kills = 3) =>
  Effect.gen(function* () {
    for (const f of ["crashload.py", "crashverify.py"]) yield* docker("cp", join(appDir, "py", f), `${PY}:/app/${f}`);
    const table = `crash_${Date.now().toString(36)}`;
    yield* py(["-c", `from common import table; table("${table}")`]);
    const outcomes: any[] = [];
    const runs = yield* Effect.forEach(
      Array.from({ length: workers }, (_, w) => w),
      (w) => execLines("docker", ["exec", PY, "python", "crashload.py", table, String(w), String(ranges)]).pipe(Stream.runForEach((l) => Effect.sync(() => void (l && outcomes.push(JSON.parse(l)))))),
      { concurrency: "unbounded", discard: true },
    ).pipe(Effect.forkChild);
    const killLog: any[] = [];
    for (let k = 0; k < kills; k++) {
      yield* Effect.sleep(2500);
      const before = outcomes.length;
      yield* docker("kill", "-s", "KILL", CATALOG);
      yield* Effect.sleep(1500);
      yield* docker("start", CATALOG);
      killLog.push({ kill: k + 1, rangesDoneBeforeKill: before });
    }
    yield* Fiber.join(runs);
    const v = JSON.parse(yield* py(["crashverify.py", table, String(workers), String(ranges)]));
    results.catalogCrash = { table, workers, ranges, kills: killLog, committed: outcomes.filter((o) => o.status === "committed").length, alreadyCommitted: outcomes.filter((o) => o.status === "already-committed").length, rangesWithErrors: outcomes.filter((o) => o.errors > 0).length, retriesTotal: outcomes.reduce((a, o) => a + o.errors, 0), verify: v };
    yield* save;
    yield* Console.error("catalog crash", JSON.stringify(results.catalogCrash));
  });

const authCheck = (table: string) =>
  Effect.gen(function* () {
    yield* docker("cp", join(appDir, "py/authcheck.py"), `${PY}:/app/authcheck.py`);
    results.authCheck = { table, ...JSON.parse(yield* py(["authcheck.py", table])) };
    yield* save;
    yield* Console.error("auth check", JSON.stringify(results.authCheck));
  });

/** The Rust lake-compute service (packages/lake-iceberg/compute) as a local container. */
const computeUp = Effect.gen(function* () {
  if (!(yield* tryDocker("image", "inspect", COMPUTE_IMAGE))) yield* exec("docker", ["build", "-t", COMPUTE_IMAGE, join(root, "packages/lake-iceberg/compute")], { inherit: true });
  yield* tryDocker("rm", "-f", COMPUTE);
  const cpus = process.env.COMPUTE_CPUS ?? "2";
  const memMb = Number(process.env.COMPUTE_MEMORY_MB ?? 8192);
  yield* docker("run", "-d", "--name", COMPUTE, "--network", NET, "-p", "127.0.0.1:15051:50051", "--cpus", cpus, "--memory", `${memMb}m`,
    "-e", `S3_ENDPOINT=http://${RUSTFS}:9000`, "-e", "S3_ACCESS_KEY_ID=slatelocal", "-e", "S3_SECRET_ACCESS_KEY=slatelocalsecret",
    "-e", `MEMORY_LIMIT_MB=${Math.floor(memMb * 0.75)}`, "-e", "COMPUTE_TOKEN=local-compute-token",
    ...(process.env.TARGET_PARTITIONS ? ["-e", `TARGET_PARTITIONS=${process.env.TARGET_PARTITIONS}`] : []), COMPUTE_IMAGE);
  yield* Console.error(`lake-compute up on 127.0.0.1:15051 (${cpus} vCPU, ${memMb} MiB)`);
});

const down = Effect.gen(function* () {
  for (const c of [COMPUTE, PY, CATALOG, RUSTFS]) yield* tryDocker("rm", "-f", c);
  yield* tryDocker("network", "rm", NET);
  yield* tryDocker("volume", "rm", "slate-an-rustfs-data");
});

const [cmd, a1] = process.argv.slice(2);
const program: Effect.Effect<void, unknown, LocalServices> =
  cmd === "up" ? up
  : cmd === "catalog-crash" ? catalogCrash()
  : cmd === "auth-check" ? authCheck(a1!)
  : cmd === "compute-up" ? computeUp
  : cmd === "down" ? down
  : Effect.fail("usage: up | catalog-crash | auth-check <table> | compute-up | down");
runLocal(program);
