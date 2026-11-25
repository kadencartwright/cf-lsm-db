/**
 * The analytics data path with zero Python: TypeScript ingest (ShardEngine →
 * RustFS), TypeScript export (Parquet + Iceberg manifests + commit through the
 * slate catalog), queries with DuckDB's Node bindings. Requires the local stack
 * from `pnpm analytics up` (RustFS on 127.0.0.1:19010, catalog on 127.0.0.1:18181).
 *
 *   pnpm lake e2e [n=1000000]     ingest → flush → racing exactly-once exports → verify → KV baseline → queries
 *   pnpm lake bulk <table> <n>    bulk-generate n events into a new table with the TS appender
 *   pnpm lake query <table>       DuckDB queries, counting S3 bytes/requests through a proxy
 */
import { createServer, request as httpRequest, Agent } from "node:http";
import { mkdirSync, readFileSync, writeFileSync, existsSync } from "node:fs";
import { join } from "node:path";
import { DuckDBInstance, type DuckDBConnection } from "@duckdb/node-api";
import { IcebergAppender, type ParquetWriterFn, RestCatalogClient } from "@slate/lake-iceberg";
import { WasmParquet, wasmWriter } from "@slate/lake-iceberg/parquet-wasm";
import { CountingStore, defaultConfig, fromUtf8, type Op, ShardEngine, shardFor, utf8 } from "@slate/lsm-r2-db";
import { S3Store } from "@slate/lsm-r2-db/adapters/s3";
import { events, toColumns } from "../src/events.ts";
import { engineCursorPort, exportEvents } from "../src/exporter.ts";
import { EVENTS_PROPERTIES, EVENTS_SCHEMA, EVENTS_SORT, EVENTS_SPEC, eventKey, teamEventPrefix } from "../src/schema.ts";
import { repo as root } from "./paths.ts";

const S3_PORT = 19010;
// Parquet writer: Rust→wasm + zstd by default (see docs/benchmark-parquet); --writer=ts for the TypeScript writer.
const WRITER: ParquetWriterFn | undefined = process.argv.includes("--writer=ts") ? undefined : wasmWriter(await WasmParquet.load(readFileSync(join(root, "packages/lake-iceberg/src/parquet.wasm"))), "zstd3");
const CATALOG = "http://127.0.0.1:18181";
const SHARDS = 4;
const s3 = (bucket: string) => new S3Store({ endpoint: `http://127.0.0.1:${S3_PORT}`, bucket, accessKeyId: "slatelocal", secretAccessKey: "slatelocalsecret" });
const exporterCatalog = () => new RestCatalogClient(CATALOG, { clientId: "exporter", clientSecret: "exporter-secret" });
const keyFor = (u: string) => u.replace(/^s3:\/\/warehouse\//, "");
const resultsFile = join(root, "results", "lake.json");
const results: Record<string, any> = existsSync(resultsFile) ? JSON.parse(readFileSync(resultsFile, "utf8")) : {};
const save = () => {
  mkdirSync(join(root, "results"), { recursive: true });
  writeFileSync(resultsFile, JSON.stringify(results, (_, v) => (typeof v === "bigint" ? Number(v) : v), 2));
};

async function createEventsTable(name: string) {
  const cat = exporterCatalog();
  await cat.ensureNamespace("analytics");
  await cat.createTable("analytics", { name, schema: EVENTS_SCHEMA, "partition-spec": EVENTS_SPEC, properties: EVENTS_PROPERTIES });
  return cat;
}

// ---------------- DuckDB (Node) with an S3 byte-counting proxy ----------------
async function duck(): Promise<{ c: DuckDBConnection; stats: { requests: number; bytes: number }; close: () => void }> {
  const stats = { requests: 0, bytes: 0 };
  const agent = new Agent({ keepAlive: true, maxSockets: 64 });
  const srv = createServer((req, res) => {
    const up = httpRequest({ host: "127.0.0.1", port: S3_PORT, method: req.method, path: req.url, headers: req.headers, agent }, (r) => {
      res.writeHead(r.statusCode ?? 500, r.headers);
      r.on("data", (d: Buffer) => (stats.bytes += d.length));
      r.pipe(res);
    });
    stats.requests++;
    req.pipe(up);
  });
  await new Promise<void>((r) => srv.listen(0, "127.0.0.1", () => r()));
  const port = (srv.address() as { port: number }).port;
  const db = await DuckDBInstance.create(":memory:", { threads: "8" });
  const c = await db.connect();
  await c.run("LOAD httpfs; LOAD iceberg; LOAD avro;");
  for (const opt of ["SET enable_external_file_cache = false", "SET parquet_metadata_cache = false", "SET enable_http_metadata_cache = false"]) await c.run(opt).catch(() => undefined);
  await c.run(`CREATE SECRET s3 (TYPE S3, KEY_ID 'slatelocal', SECRET 'slatelocalsecret', ENDPOINT '127.0.0.1:${port}', URL_STYLE 'path', USE_SSL false, REGION 'us-east-1')`);
  await c.run(`CREATE SECRET cat (TYPE ICEBERG, CLIENT_ID 'analyst', CLIENT_SECRET 'analyst-secret', OAUTH2_SERVER_URI '${CATALOG}/v1/oauth/tokens')`);
  await c.run(`ATTACH 'warehouse' AS lake (TYPE ICEBERG, ENDPOINT '${CATALOG}', SECRET cat, ACCESS_DELEGATION_MODE 'none')`);
  return { c, stats, close: () => srv.close() };
}
const rowsOf = async (c: DuckDBConnection, sql: string) => (await c.runAndReadAll(sql)).getRows();

async function query(table: string, label = `query_${table}`) {
  const { c, stats, close } = await duck();
  const T = `lake.analytics.${table}`;
  const [[total, , end]] = (await rowsOf(c, `SELECT count(*), min(timestamp), max(timestamp)::VARCHAR FROM ${T}`)) as any[];
  const teams = (await rowsOf(c, `SELECT team_id, count(*) c FROM ${T} GROUP BY 1 ORDER BY c DESC`)) as [number, bigint][];
  const pick = { big: teams[0]!, median: teams[Math.floor(teams.length / 2)]! };
  const Q: Record<string, string> = {
    trends_pageviews_daily_30d: `SELECT date_trunc('day', timestamp) d, count(*) FROM ${T} WHERE team_id = $team AND event = '$pageview' AND timestamp >= TIMESTAMPTZ '${end}' - INTERVAL 30 DAY GROUP BY 1 ORDER BY 1`,
    trends_pageviews_daily_7d: `SELECT date_trunc('day', timestamp) d, count(*) FROM ${T} WHERE team_id = $team AND event = '$pageview' AND timestamp >= TIMESTAMPTZ '${end}' - INTERVAL 7 DAY GROUP BY 1 ORDER BY 1`,
    unique_users_by_browser_30d: `SELECT browser, count(DISTINCT distinct_id) FROM ${T} WHERE team_id = $team AND timestamp >= TIMESTAMPTZ '${end}' - INTERVAL 30 DAY GROUP BY 1 ORDER BY 2 DESC`,
    funnel_3step_1h_30d: `WITH e AS (SELECT distinct_id, event, timestamp ts FROM ${T} WHERE team_id = $team AND timestamp >= TIMESTAMPTZ '${end}' - INTERVAL 30 DAY AND event IN ('$pageview','signup_started','signup_completed')),
      s1 AS (SELECT distinct_id, min(ts) t1 FROM e WHERE event = '$pageview' GROUP BY 1),
      s2 AS (SELECT s1.distinct_id, t1, min(e.ts) t2 FROM s1 JOIN e USING (distinct_id) WHERE e.event = 'signup_started' AND e.ts > t1 AND e.ts <= t1 + INTERVAL 1 HOUR GROUP BY 1, 2),
      s3 AS (SELECT s2.distinct_id FROM s2 JOIN e USING (distinct_id) WHERE e.event = 'signup_completed' AND e.ts > t2 AND e.ts <= t1 + INTERVAL 1 HOUR GROUP BY 1)
      SELECT (SELECT count(*) FROM s1), (SELECT count(*) FROM s2), (SELECT count(*) FROM s3)`,
  };
  const out: any[] = [];
  for (const [label, [team, tev]] of Object.entries(pick))
    for (const [qn, sql] of Object.entries(Q)) {
      const runs = [];
      let res: unknown[] = [];
      for (let i = 0; i < 3; i++) {
        const b0 = stats.bytes;
        const r0 = stats.requests;
        const t0 = performance.now();
        res = await rowsOf(c, sql.replaceAll("$team", String(team)));
        runs.push({ ms: +(performance.now() - t0).toFixed(1), s3Bytes: stats.bytes - b0, s3Requests: stats.requests - r0 });
      }
      out.push({ team: label, teamEvents: Number(tev), query: qn, runs, resultRows: res.length });
      console.error(`${label.padEnd(6)} ${qn.padEnd(30)} team=${tev} cold=${runs[0]!.ms}ms/${(runs[0]!.s3Bytes / 2 ** 20).toFixed(2)}MiB/${runs[0]!.s3Requests}req warm=${Math.min(...runs.slice(1).map((r) => r.ms))}ms`);
    }
  close();
  const size = { dataFiles: 0, dataBytes: 0, metadataFiles: 0, metadataBytes: 0 };
  let cursor: string | undefined;
  do {
    const p = await s3("warehouse").list(`analytics/${table}/`, { cursor });
    for (const o of p.objects) o.key.includes("/data/") ? (size.dataFiles++, (size.dataBytes += o.size)) : (size.metadataFiles++, (size.metadataBytes += o.size));
    cursor = p.cursor;
  } while (cursor);
  results[label] = { rows: Number(total), size, queries: out, engine: "DuckDB 1.5.6 via @duckdb/node-api (no Python)" };
  save();
  return results[label];
  console.error(`== ${table}: ${total} rows, ${size.dataFiles} data files, ${(size.dataBytes / 2 ** 20).toFixed(1)} MiB data`);
}

async function e2e(n: number) {
  const bucket = `slate-${Date.now().toString(36)}`;
  await s3(bucket).ensureBucket();
  const store = new CountingStore(s3(bucket));
  const cfg = { ...defaultConfig, groupDelayMs: 5, flushBytes: 8 << 20, maxUnflushedBytes: 64 << 20, maxPendingBytes: 32 << 20, tableBytes: 32 << 20 };
  const engines = await Promise.all(Array.from({ length: SHARDS }, (_, s) => ShardEngine.open({ store, shard: s, config: cfg })));
  // ---- ingest: TS generator, SDK-style 50-event single-shard requests ----
  const buf = new Map<number, Op[]>();
  const inflight = new Set<Promise<unknown>>();
  const perShard = new Array(SHARDS).fill(0);
  let requests = 0;
  const t0 = performance.now();
  const send = async (shard: number, ops: Op[]) => {
    const p = engines[shard]!.write(ops, `${bucket}-${requests++}`).then(() => undefined);
    inflight.add(p);
    p.finally(() => inflight.delete(p));
    if (inflight.size >= 256) await Promise.race(inflight);
  };
  for (const e of events(n, 7)) {
    const key = utf8(eventKey(e.team_id, e.timestamp, e.uuid));
    const shard = shardFor(key, SHARDS);
    perShard[shard]++;
    let b = buf.get(shard);
    if (!b) buf.set(shard, (b = []));
    b.push({ kind: "put", key, value: utf8(JSON.stringify(e)) });
    if (b.length === 50) {
      await send(shard, b);
      buf.set(shard, []);
    }
  }
  for (const [shard, b] of buf) if (b.length) await send(shard, b);
  await Promise.all(inflight);
  const ingestMs = performance.now() - t0;
  results.ingest = { events: n, requests, eventsPerSec: Math.round(n / (ingestMs / 1000)), ms: Math.round(ingestMs), perShard, r2: { ...store.counts }, commits: engines.reduce((a, e) => a + e.metrics.commits, 0) };
  console.error("ingest", JSON.stringify(results.ingest));
  for (const e of engines) await e.flush();
  store.reset();

  // ---- exactly-once export, all TypeScript ----
  const table = `lake_e2e_${bucket.slice(6)}`;
  const cat = await createEventsTable(table);
  const appender = () => new IcebergAppender(s3("warehouse"), keyFor, exporterCatalog(), "analytics", table);
  const exports: any[] = [];
  const te0 = performance.now();
  for (const e of engines) {
    let outcome: any;
    const port = engineCursorPort(e);
    if (e.shard === 0) {
      // two independent exporters race on the same range (separate catalog clients/appenders)
      const [a, b] = await Promise.all([exportEvents(port, store, appender(), { writer: WRITER, tuning: { maxSeqs: 1e9 } }), exportEvents(port, store, appender(), { writer: WRITER, tuning: { maxSeqs: 1e9 } })]);
      outcome = { raceA: a?.append?.status, raceB: b?.append?.status };
    } else if (e.shard === 1) {
      // commit lands, cursor advance lost (crash) → rerun reconciles, never re-appends
      const first = await exportEvents(port, store, appender(), { writer: WRITER, tuning: { maxSeqs: 1e9 }, skipAdvance: true });
      const rerun = await exportEvents(port, store, appender(), { writer: WRITER, tuning: { maxSeqs: 1e9 } });
      outcome = { first: first?.append?.status, rerunAfterLostAdvance: rerun?.append?.status ?? "reconciled-only", reconciledFrom: rerun?.reconciledFrom };
    } else outcome = { single: (await exportEvents(port, store, appender(), { writer: WRITER, tuning: { maxSeqs: 1e9 } }))?.append?.status };
    exports.push({ shard: e.shard, outcome, cursor: e.state.cursors["iceberg-events"]?.seq });
  }
  results.export = { exports, ms: Math.round(performance.now() - te0), sstReads: { ...store.counts } };
  console.error("export", JSON.stringify(exports));

  // ---- verify with DuckDB (Node): every event exactly once ----
  const { c, close } = await duck();
  const [[rows, distinct]] = (await rowsOf(c, `SELECT count(*), count(DISTINCT uuid) FROM lake.analytics.${table}`)) as any[];
  const ps = (await rowsOf(c, `SELECT _shard, count(*) FROM lake.analytics.${table} GROUP BY 1 ORDER BY 1`)) as any[];
  close();
  const loaded = await cat.loadTable("analytics", table);
  results.verify = { rows: Number(rows), distinct: Number(distinct), perShard: ps.map((r: any) => Number(r[1])), expectedPerShard: perShard, snapshots: loaded!.metadata.snapshots.length };
  results.verify.exactlyOnce = results.verify.rows === n && results.verify.distinct === n && results.verify.perShard.every((x: number, i: number) => x === perShard[i]) && results.verify.snapshots === SHARDS;
  console.error("verify", JSON.stringify(results.verify));

  // ---- baseline: the same trends query as a KV-engine range scan ----
  store.reset();
  const team = 1;
  const eng = engines[shardFor(utf8(teamEventPrefix(team)), SHARDS)]!;
  const tq = performance.now();
  const days = new Map<string, number>();
  let start: Uint8Array = utf8(teamEventPrefix(team));
  let scanned = 0;
  for (;;) {
    const page = await eng.scan({ start, end: utf8(`${teamEventPrefix(team).slice(0, -1)}0`), limit: 1000 });
    for (const it of page.items) {
      scanned++;
      const ev = JSON.parse(fromUtf8(it.value));
      if (ev.event === "$pageview") days.set(new Date(ev.timestamp).toISOString().slice(0, 10), (days.get(new Date(ev.timestamp).toISOString().slice(0, 10)) ?? 0) + 1);
    }
    if (!page.more) break;
    const last = page.items.at(-1)!.key;
    start = new Uint8Array(last.length + 1);
    start.set(last);
  }
  results.kvBaseline = { ms: Math.round(performance.now() - tq), rowsScanned: scanned, days: days.size, r2: { ...store.counts } };
  console.error("kv baseline", JSON.stringify(results.kvBaseline));
  results.e2eTable = table;
  save();
  await query(table);
}

async function bulk(table: string, n: number) {
  await createEventsTable(table);
  const app = new IcebergAppender(s3("warehouse"), keyFor, exporterCatalog(), "analytics", table);
  const chunk = n >= 50_000_000 ? 5_000_000 : 2_000_000;
  const t0 = performance.now();
  let done = 0;
  let files = 0;
  const gen = events(n, 42);
  while (done < n) {
    const m = Math.min(chunk, n - done);
    const rows = [];
    for (let i = 0; i < m; i++) rows.push({ ...gen.next().value!, _shard: 0, _seq: done + i + 1 });
    const r = await app.append(toColumns(rows), { sortBy: EVENTS_SORT, maxRowsPerFile: 2_000_000, writer: WRITER });
    done += m;
    files += r.files;
    console.error(JSON.stringify({ written: done, files, s: +((performance.now() - t0) / 1000).toFixed(1) }));
  }
  results[`bulk_${table}`] = { events: n, seconds: Math.round((performance.now() - t0) / 1000), files, writer: WRITER ? "Rust→wasm parquet + zstd3" : "TypeScript (gzip)" };
  save();
}

// ---------------- layout: continuous-export small files → clustered compaction → maintenance ----------------
const adminCatalog = () => new RestCatalogClient(CATALOG, { clientId: "admin", clientSecret: "admin-secret" });
async function catalogS3Counts() {
  return ((await (await fetch(`${CATALOG}/__stats`)).json()) as { s3: { classA: number; classB: number; get: number; put: number; list: number; delete: number } }).s3;
}
async function tableSize(table: string) {
  const size = { dataFiles: 0, dataBytes: 0, metadataFiles: 0, metadataBytes: 0 };
  let cursor: string | undefined;
  do {
    const p = await s3("warehouse").list(`analytics/${table}/`, { cursor });
    for (const o of p.objects) o.key.includes("/data/") ? (size.dataFiles++, (size.dataBytes += o.size)) : (size.metadataFiles++, (size.metadataBytes += o.size));
    cursor = p.cursor;
  } while (cursor);
  return size;
}
async function layout(n: number, batch: number) {
  const table = `layout_${Date.now().toString(36)}`;
  await createEventsTable(table);
  const writes = new CountingStore(s3("warehouse"));
  const app = new IcebergAppender(writes, keyFor, exporterCatalog(), "analytics", table);
  // BEFORE: what continuous export produces — one append per export batch, each split by day.
  const t0 = performance.now();
  const gen = events(n, 42);
  let done = 0;
  let appends = 0;
  while (done < n) {
    const m = Math.min(batch, n - done);
    const rows = [];
    for (let i = 0; i < m; i++) rows.push({ ...gen.next().value!, _shard: 0, _seq: done + i + 1 });
    await app.append(toColumns(rows), { sortBy: EVENTS_SORT, writer: WRITER, rowGroupRows: 16_384, snapshotProperties: { "slate.shard": "0", "slate.seq_from": String(done + 1), "slate.seq_to": String(done + m) } });
    done += m;
    appends++;
    if (appends % 10 === 0) console.error(JSON.stringify({ written: done, s: +((performance.now() - t0) / 1000).toFixed(1) }));
  }
  const before = { appends, seconds: +((performance.now() - t0) / 1000).toFixed(1), size: await tableSize(table), writeRequests: { ...writes.counts } };
  console.error("before", JSON.stringify(before));
  const qBefore = await query(table, `layout_before_${table}`);
  // COMPACT: per day partition, DuckDB reads the day's files, our writer emits team-clustered
  // files (sorted by team_id, timestamp; ≤ 100k rows/file; 16k-row row groups); one replace commit per day.
  writes.reset();
  const t1 = performance.now();
  const md = (await exporterCatalog().loadTable("analytics", table))!.metadata;
  const live = await app.liveFiles(md);
  const byDay = new Map<string, string[]>();
  for (const f of live) {
    const k = JSON.stringify(f.partition);
    byDay.set(k, [...(byDay.get(k) ?? []), f.path]);
  }
  const db = await DuckDBInstance.create(":memory:", { threads: "8" });
  const c = await db.connect();
  await c.run("LOAD httpfs;");
  await c.run(`CREATE SECRET s3 (TYPE S3, KEY_ID 'slatelocal', SECRET 'slatelocalsecret', ENDPOINT '127.0.0.1:${S3_PORT}', URL_STYLE 'path', USE_SSL false, REGION 'us-east-1')`);
  let compactRead = 0;
  let commits = 0;
  for (const [, paths] of byDay) {
    const rows = (await c.runAndReadAll(`SELECT uuid, team_id, event, distinct_id, epoch_us(timestamp), session_id, browser, os, country, current_url, properties, _shard, _seq FROM read_parquet([${paths.map((p) => `'${p}'`).join(",")}]) ORDER BY team_id, timestamp`)).getRows();
    compactRead += rows.length;
    const names = ["uuid", "team_id", "event", "distinct_id", "timestamp", "session_id", "browser", "os", "country", "current_url", "properties", "_shard", "_seq"];
    const cols: Record<string, (string | number | null)[]> = {};
    names.forEach((nm, j) => (cols[nm] = rows.map((r) => (typeof r[j] === "bigint" ? Number(r[j]) : (r[j] as string | number | null)))));
    await app.rewrite(paths, cols, { sortBy: EVENTS_SORT, writer: WRITER, rowGroupRows: 16_384, maxRowsPerFile: 100_000 });
    commits++;
  }
  const compaction = { days: byDay.size, rowsRewritten: compactRead, commits, seconds: +((performance.now() - t1) / 1000).toFixed(1), writeRequests: { ...writes.counts }, sizeBeforeCleanup: await tableSize(table) };
  console.error("compaction", JSON.stringify(compaction));
  const qAfter = await query(table, `layout_after_${table}`);
  // MAINTENANCE: expire the pre-compaction snapshots, then delete unreachable files + orphan metadata.
  const s0 = await catalogS3Counts();
  const t2 = performance.now();
  const admin = adminCatalog();
  const exp = await admin.request("POST", "/slate/maintenance", { op: "expire-snapshots", namespace: "analytics", table, maxSnapshotAgeMs: 0, minSnapshotsToKeep: 1 });
  const rm = await admin.request("POST", "/slate/maintenance", { op: "remove-files", namespace: "analytics", table, graceMs: 0 });
  const om = await admin.request("POST", "/slate/maintenance", { op: "orphan-metadata", namespace: "analytics", table, graceMs: 0 });
  const rp = await admin.request("POST", "/slate/maintenance", { op: "reclaim-pointers", namespace: "analytics", table });
  const s1 = await catalogS3Counts();
  const maintenance = { expire: exp.json, removeFiles: rm.json, orphanMetadata: om.json, reclaimPointers: rp.json, seconds: +((performance.now() - t2) / 1000).toFixed(1), catalogS3: { classA: s1.classA - s0.classA, classB: s1.classB - s0.classB, deletes: s1.delete - s0.delete }, sizeAfter: await tableSize(table) };
  console.error("maintenance", JSON.stringify(maintenance));
  const qFinal = await query(table, `layout_final_${table}`);
  const verify = (q: any) => q.queries.map((x: any) => x.resultRows);
  results[`layout_${n}`] = { table, n, exportBatchRows: batch, before, compaction, maintenance, sameResults: JSON.stringify(verify(qBefore)) === JSON.stringify(verify(qAfter)) && JSON.stringify(verify(qAfter)) === JSON.stringify(verify(qFinal)), queriesBefore: qBefore.queries, queriesAfter: qAfter.queries, queriesFinal: qFinal.queries };
  save();
}

const [cmd, a1, a2] = process.argv.slice(2).filter((a) => !a.startsWith("--"));
const num = (s: string | undefined, d: number) => Number((s ?? "").replace(/^n=/, "") || d);
if (cmd === "e2e") await e2e(num(a1, 1_000_000));
else if (cmd === "bulk") await bulk(a1!, num(a2, 10_000_000));
else if (cmd === "query") await query(a1!);
else if (cmd === "layout") await layout(num(a1, 10_000_000), num(a2, 250_000));
else throw new Error("usage: e2e [n] | bulk <table> <n> | query <table> | layout [n] [exportBatchRows]");
