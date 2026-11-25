/**
 * Local Iceberg analytics prototype (everything on this machine's Docker).
 *
 *   pnpm analytics up                 RustFS + Iceberg REST catalog + Python/DuckDB worker
 *   pnpm analytics e2e [n=1000000]    ingest n events through ShardEngine → flush → exactly-once export → verify → query
 *   pnpm analytics bulk <table> <n>   bulk-generate n events directly into an Iceberg table
 *   pnpm analytics query <table>      DuckDB queries with S3 byte counting
 *   pnpm analytics down               remove containers, network and volume
 */
import { execFileSync, spawn } from "node:child_process";
import { mkdirSync, readFileSync, writeFileSync, existsSync } from "node:fs";
import { createInterface } from "node:readline";
import { join } from "node:path";
import { fromUtf8, utf8 } from "../src/core/bytes.ts";
import { ShardEngine } from "../src/core/engine.ts";
import { S3Store } from "../src/core/s3store.ts";
import { CountingStore } from "../src/core/store.ts";
import { RangeCache, TableReader } from "../src/core/tables.ts";
import { defaultConfig, type Op } from "../src/core/types.ts";
import { shardFor } from "../src/routing.ts";
import { root } from "./local.ts";

const NET = "slate-analytics";
const RUSTFS = "slate-an-rustfs";
const CATALOG = "slate-an-catalog";
const PY = "slate-an-py";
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
    docker("run", "-d", "--name", RUSTFS, "--network", NET, "-p", `127.0.0.1:${S3_PORT}:9000`, "-v", "slate-an-rustfs-data:/data", "--tmpfs", "/logs:uid=10001,gid=10001", "-e", "RUSTFS_ACCESS_KEY=slatelocal", "-e", "RUSTFS_SECRET_KEY=slatelocalsecret", "rustfs/rustfs:1.0.6");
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
      docker("run", "-d", "--name", CATALOG, "--network", NET, "-v", `${root}:/app:ro`, "-w", "/app",
        "-e", `S3_ENDPOINT=http://${RUSTFS}:9000`, "-e", "CATALOG_PORT=8181",
        // OAuth2 client-credentials auth + local credential vending (throwaway local secrets).
        "-e", "CATALOG_AUTH_SECRET=local-hmac-key", "-e", "CATALOG_CLIENTS=exporter:exporter-secret:write,analyst:analyst-secret:read,admin:admin-secret:admin", "-e", "CATALOG_VEND=1",
        "node:24.19.0-bookworm-slim", "node", "--import", "tsx", "src/catalog/server.ts");
  }
  execFileSync("docker", ["build", "-q", "-t", PY_IMAGE, join(root, "analytics/py")], { stdio: ["ignore", "ignore", "inherit"] });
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

const eventKey = (e: { team_id: number; timestamp: number; uuid: string }) => utf8(`t${e.team_id}/${String(e.timestamp).padStart(13, "0")}/${e.uuid}`);

async function openEngines(store: CountingStore) {
  const cfg = { ...defaultConfig, groupDelayMs: 5, flushBytes: 8 << 20, maxUnflushedBytes: 64 << 20, maxPendingBytes: 32 << 20, tableBytes: 32 << 20 };
  return Promise.all(Array.from({ length: SHARDS }, (_, s) => ShardEngine.open({ store, shard: s, config: cfg })));
}

/** Rows (JSON strings + _shard/_seq) for one export plan, read from SSTs with 1 MiB read-ahead. */
async function exportRows(store: CountingStore, plan: NonNullable<ReturnType<ShardEngine["planExport"]>>) {
  const reader = new TableReader(store, new RangeCache(0));
  const lines: string[] = [];
  for (const t of plan.tables)
    for await (const v of reader.iterate(t, undefined, undefined, 1 << 20)) {
      if (v.seq < plan.from || v.seq > plan.upTo || v.value === null) continue;
      const e = JSON.parse(fromUtf8(v.value));
      e._shard = plan.shard;
      e._seq = v.seq;
      lines.push(JSON.stringify(e));
    }
  return lines;
}

async function e2e(n: number) {
  // A fresh engine bucket per run: shard prefixes must not see a previous run's data.
  const bucket = `slate-${Date.now().toString(36)}`;
  await s3(bucket).ensureBucket();
  const store = new CountingStore(s3(bucket));
  const engines = await openEngines(store);
  const prefix = `run${Date.now().toString(36)}`;
  // ---- ingest: SDK-style 50-event requests, single-shard each ----
  const gen = spawn("docker", ["exec", PY, "python", "ndjson.py", String(n), "7"]);
  const rl = createInterface({ input: gen.stdout });
  const buf: Map<number, { ops: Op[]; count: number }> = new Map();
  const inflight = new Set<Promise<unknown>>();
  let requests = 0;
  let events = 0;
  const perShard = new Array(SHARDS).fill(0);
  const t0 = performance.now();
  const send = async (shard: number, ops: Op[]) => {
    const p = engines[shard]!.write(ops, `${prefix}-${requests++}`).then(() => undefined);
    inflight.add(p);
    p.finally(() => inflight.delete(p));
    if (inflight.size >= 256) await Promise.race(inflight);
  };
  for await (const line of rl) {
    const e = JSON.parse(line);
    const key = eventKey(e);
    const shard = shardFor(key, SHARDS);
    let b = buf.get(shard);
    if (!b) buf.set(shard, (b = { ops: [], count: 0 }));
    b.ops.push({ kind: "put", key, value: utf8(line) });
    events++;
    perShard[shard]++;
    if (b.ops.length === 50) {
      await send(shard, b.ops);
      b.ops = [];
    }
  }
  for (const [shard, b] of buf) if (b.ops.length) await send(shard, b.ops);
  await Promise.all(inflight);
  const ingestMs = performance.now() - t0;
  const ingestOps = { ...store.counts };
  for (const e of engines) await e.flush();
  await Promise.all(engines.map((e) => e.checkpointNow()));
  results.ingest = { events, requests, eventsPerSec: Math.round(events / (ingestMs / 1000)), ms: Math.round(ingestMs), perShard, r2: ingestOps, commits: engines.reduce((a, e) => a + e.metrics.commits, 0), avgGroup: engines.map((e) => +e.status().metrics.avgGroupSize.toFixed(1)) };
  console.error("ingest", JSON.stringify(results.ingest));
  store.reset();

  // ---- export (exactly-once) ----
  const table = `events_e2e${n === 1_000_000 ? "" : `_${n}`}_${bucket.slice(6)}`;
  await py(["-c", `from common import table; table("${table}")`]); // create once (catalog DDL is not race-safe)
  const exports: any[] = [];
  for (const e of engines) {
    const plan = e.planExport()!;
    const lines = await exportRows(store, plan);
    const input = lines.join("\n") + "\n";
    const args = ["append.py", table, String(plan.shard), String(plan.from), String(plan.upTo)];
    let outcome: any;
    if (plan.shard === 0) {
      // duplicate exporters racing on the same range: exactly one commit
      const [a, b] = await Promise.all([py(args, input), py(args, input)]);
      // same race on a second table with PyIceberg's auto-rebase ON: only the catalog guard stops the duplicate
      await py(["-c", `from common import table; table("${table}_rebase", rebase=True)`]);
      const rargs = ["append.py", `${table}_rebase`, String(plan.shard), String(plan.from), String(plan.upTo), "--rebase"];
      const [c, d] = await Promise.all([py(rargs, input), py(rargs, input)]);
      const rv = JSON.parse(await py(["-c", `import json; from common import table; t=table("${table}_rebase"); print(json.dumps({"rows": t.scan(selected_fields=("uuid",)).to_arrow().num_rows, "snapshots": len(t.snapshots())}))`]));
      outcome = { raceA: JSON.parse(a), raceB: JSON.parse(b), rebaseRaceA: JSON.parse(c), rebaseRaceB: JSON.parse(d) };
      results.rebaseRace = { ...rv, expectedRows: lines.length, exactlyOnce: rv.rows === lines.length && rv.snapshots === 1 };
      console.error("rebase race", JSON.stringify(results.rebaseRace));
    } else if (plan.shard === 1) {
      // commit landed but the owner never recorded it (crash): the rerun must be a no-op
      const first = JSON.parse(await py(args, input));
      const rerun = JSON.parse(await py(args, input));
      outcome = { first, rerunAfterLostRecord: rerun };
    } else outcome = { single: JSON.parse(await py(args, input)) };
    const snap = Object.values(outcome).find((o: any) => o.snapshotId && o.snapshotId !== "None") as any;
    await e.recordExport(plan.from, plan.upTo, String(snap?.snapshotId));
    exports.push({ shard: plan.shard, from: plan.from, upTo: plan.upTo, rows: lines.length, tables: plan.tables.length, outcome, exportedSeq: e.state.exportedSeq });
  }
  results.export = { exports, r2Reads: store.counts };
  console.error("export", JSON.stringify(exports.map((x) => ({ shard: x.shard, rows: x.rows, ...Object.fromEntries(Object.entries(x.outcome).map(([k, v]: any) => [k, v.status])) }))));
  // ---- verify: every event exactly once ----
  const v = JSON.parse(await py(["-c", `import json; from common import table; import pyarrow.compute as pc
t = table("${table}").scan(selected_fields=("uuid","_shard")).to_arrow()
print(json.dumps({"rows": t.num_rows, "distinct": len(pc.unique(t["uuid"])), "perShard": [int(pc.sum(pc.equal(t["_shard"], s)).as_py() or 0) for s in range(${SHARDS})], "snapshots": len(table("${table}").snapshots())}))`]));
  results.verify = { ...v, expected: events, expectedPerShard: perShard, exactlyOnce: v.rows === events && v.distinct === events && v.perShard.every((c: number, i: number) => c === perShard[i]) };
  console.error("verify", JSON.stringify(results.verify));

  // ---- baseline: the trends query as a KV-engine range scan over the busiest team ----
  store.reset();
  const big = 1; // team 1 is the largest by construction
  const shard = shardFor(utf8(`t${big}/x`), SHARDS);
  const tq = performance.now();
  const days = new Map<string, number>();
  let after: Uint8Array | undefined;
  let scanned = 0;
  const end = utf8(`t${big}0`); // '0' sorts after '/'
  for (;;) {
    const page = await engines[shard]!.scan({ start: after ?? utf8(`t${big}/`), end, limit: 1000 });
    for (const it of page.items) {
      scanned++;
      const e = JSON.parse(fromUtf8(it.value));
      if (e.event === "$pageview") {
        const d = new Date(e.timestamp).toISOString().slice(0, 10);
        days.set(d, (days.get(d) ?? 0) + 1);
      }
    }
    if (!page.more) break;
    const last = page.items[page.items.length - 1]!.key;
    after = new Uint8Array(last.length + 1);
    after.set(last);
  }
  results.kvBaseline = { query: "trends_pageviews_daily_30d (KV scan, team 1)", ms: Math.round(performance.now() - tq), rowsScanned: scanned, days: days.size, r2: { ...store.counts } };
  console.error("kv baseline", JSON.stringify(results.kvBaseline));
  save();
  await query(table);
}

async function bulk(table: string, n: number) {
  const t0 = Date.now();
  await new Promise<void>((res, rej) => {
    const p = spawn("docker", ["exec", PY, "python", "bulkgen.py", table, String(n), String(n >= 50_000_000 ? 5_000_000 : 2_000_000)], { stdio: ["ignore", "inherit", "inherit"] });
    p.on("exit", (c) => (c === 0 ? res() : rej(new Error(`bulkgen exit ${c}`))));
  });
  results[`bulk_${table}`] = { events: n, seconds: Math.round((Date.now() - t0) / 1000) };
  save();
}

async function tableSize(table: string) {
  const st = s3("warehouse");
  const out = { dataFiles: 0, dataBytes: 0, metadataFiles: 0, metadataBytes: 0 };
  let cursor: string | undefined;
  do {
    const p = await st.list(`analytics/${table}/`, { cursor });
    for (const o of p.objects) {
      if (o.key.includes("/data/")) (out.dataFiles++, (out.dataBytes += o.size));
      else (out.metadataFiles++, (out.metadataBytes += o.size));
    }
    cursor = p.cursor;
  } while (cursor);
  return out;
}

async function query(table: string) {
  const out = (await py(["query.py", table, "3"])).trim().split("\n").map((l) => JSON.parse(l));
  const size = await tableSize(table);
  results[`query_${table}`] = { summary: out[0], size, queries: out.slice(1) };
  save();
  console.error(`== ${table}: ${out[0].rows} rows, ${size.dataFiles} data files, ${(size.dataBytes / 2 ** 20).toFixed(1)} MiB data`);
  for (const q of out.slice(1)) console.error(`${q.team.padEnd(6)} ${q.query.padEnd(30)} team=${q.teamEvents} cold=${q.runs[0].ms}ms/${(q.runs[0].s3Bytes / 2 ** 20).toFixed(2)}MiB/${q.runs[0].s3Requests}req warm=${Math.min(...q.runs.slice(1).map((r: any) => r.ms))}ms/${(q.runs.at(-1).s3Bytes / 2 ** 20).toFixed(2)}MiB`);
}

/** SIGKILL the catalog process during concurrent exactly-once appends; restart; verify. */
async function catalogCrash(workers = 6, ranges = 40, kills = 3) {
  for (const f of ["crashload.py", "crashverify.py"]) docker("cp", join(root, "analytics/py", f), `${PY}:/app/${f}`);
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
  docker("cp", join(root, "analytics/py/authcheck.py"), `${PY}:/app/authcheck.py`);
  results.authCheck = { table, ...JSON.parse(await py(["authcheck.py", table])) };
  save();
  console.error("auth check", JSON.stringify(results.authCheck));
}

function down() {
  for (const c of [PY, CATALOG, RUSTFS]) tryDocker("rm", "-f", c);
  tryDocker("network", "rm", NET);
  tryDocker("volume", "rm", "slate-an-rustfs-data");
}

const [cmd, a1, a2] = process.argv.slice(2);
const num = (s: string | undefined, d: number) => Number((s ?? "").replace(/^n=/, "") || d);
if (cmd === "up") await up();
else if (cmd === "e2e") await e2e(num(a1, 1_000_000));
else if (cmd === "bulk") await bulk(a1!, num(a2, 10_000_000));
else if (cmd === "query") await query(a1!);
else if (cmd === "catalog-crash") await catalogCrash();
else if (cmd === "auth-check") await authCheck(a1!);
else if (cmd === "down") down();
else throw new Error("usage: up | e2e [n] | bulk <table> <n> | query <table> | down");
