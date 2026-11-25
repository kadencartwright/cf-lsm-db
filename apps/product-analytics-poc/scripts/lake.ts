/**
 * The analytics data path with zero Python: TypeScript ingest (ShardEngine →
 * RustFS), TypeScript export (Parquet + Iceberg manifests + commit through the
 * slate catalog), queries with DuckDB's Node bindings. Requires the local stack
 * from `pnpm analytics up` (RustFS on 127.0.0.1:19010, catalog on 127.0.0.1:18181).
 *
 *   pnpm lake e2e [n=1000000]     ingest → flush → racing exactly-once exports → verify → KV baseline → queries
 *   pnpm lake bulk <table> <n>    bulk-generate n events into a new table with the TS appender
 *   pnpm lake query <table>       DuckDB queries, counting S3 bytes/requests through a proxy
 *   pnpm lake compute-layout [n]  Node vs Rust (lake-compute container, gRPC) compaction and DuckDB vs DataFusion
 *                                 queries on identical export-shaped tables (needs `pnpm stack compute-up`)
 */
import { createServer, request as httpRequest, Agent } from "node:http";
import { mkdirSync, readFileSync, writeFileSync, existsSync } from "node:fs";
import { join } from "node:path";
import { DuckDBInstance } from "@duckdb/node-api";
import { IcebergAppender, type ParquetWriterFn, RestCatalogClient } from "@slate/lake-iceberg";
import { LakeComputeClient } from "@slate/lake-iceberg/compute";
import { WasmParquet, wasmWriter } from "@slate/lake-iceberg/parquet-wasm";
import { type CountingStore, countingStore, defaultConfig, fromUtf8, type Op, ShardEngine, shardFor, utf8 } from "@slate/lsm-r2-db";
import { s3Store } from "@slate/lsm-r2-db/adapters/s3";
import { runLocal } from "@slate/lsm-r2-db/dev-tools";
import { Effect, Semaphore, Stream } from "effect";
import { HttpClient } from "effect/http";
import { events, toColumns } from "../src/events.ts";
import { engineCursorPort, exportEvents } from "../src/exporter.ts";
import { EVENTS_PROPERTIES, EVENTS_SCHEMA, EVENTS_SORT, EVENTS_SPEC, eventKey, teamEventPrefix } from "../src/schema.ts";
import { repo as root } from "./paths.ts";

const S3_PORT = 19010;
// Parquet writer: Rust→wasm + zstd by default (see docs/benchmark-parquet); --writer=ts for the TypeScript writer.
let WRITER: ParquetWriterFn | undefined;
const loadWriter = Effect.gen(function* () {
  if (!process.argv.includes("--writer=ts")) WRITER = wasmWriter(yield* WasmParquet.load(readFileSync(join(root, "packages/lake-iceberg/src/parquet.wasm"))), "zstd3");
});
const CATALOG = "http://127.0.0.1:18181";
const SHARDS = 4;
const s3 = (bucket: string) => s3Store({ endpoint: `http://127.0.0.1:${S3_PORT}`, bucket, accessKeyId: "slatelocal", secretAccessKey: "slatelocalsecret" });
const exporterCatalog = () => RestCatalogClient.make(CATALOG, { clientId: "exporter", clientSecret: "exporter-secret" });
const keyFor = (u: string) => u.replace(/^s3:\/\/warehouse\//, "");
const resultsFile = join(root, "results", "lake.json");
const results: Record<string, any> = existsSync(resultsFile) ? JSON.parse(readFileSync(resultsFile, "utf8")) : {};
const save = () => {
  mkdirSync(join(root, "results"), { recursive: true });
  writeFileSync(resultsFile, JSON.stringify(results, (_, v) => (typeof v === "bigint" ? Number(v) : v), 2));
};

function createEventsTable(name: string) {
  return Effect.gen(function* () {
    const cat = yield* exporterCatalog();
    yield* cat.ensureNamespace("analytics");
    yield* cat.createTable("analytics", { name, schema: EVENTS_SCHEMA, "partition-spec": EVENTS_SPEC, properties: EVENTS_PROPERTIES });
    return cat;
  });
}

// ---------------- DuckDB (Node) with an S3 byte-counting proxy ----------------
/** A DuckDB connection as Effects. */
const duckConn = (c: Awaited<ReturnType<Awaited<ReturnType<typeof DuckDBInstance.create>>["connect"]>>) => ({
  run: (sql: string) => Effect.promise(() => c.run(sql)),
  tryRun: (sql: string) => Effect.promise(() => c.run(sql).catch(() => undefined)),
  rows: (sql: string) => Effect.promise(async () => (await c.runAndReadAll(sql)).getRows()),
});
type Duck = ReturnType<typeof duckConn>;
/** DuckDB (Node) attached to the catalog, reading S3 through a byte-counting proxy. */
const duck = () => Effect.promise(() => duckRaw()).pipe(Effect.map((d) => ({ c: duckConn(d.c), stats: d.stats, close: d.close })));
async function duckRaw() {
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
  const db = await DuckDBInstance.create(":memory:", { threads: process.env.DUCK_THREADS ?? "8" });
  const c = await db.connect();
  await c.run("LOAD httpfs; LOAD iceberg; LOAD avro;");
  for (const opt of ["SET enable_external_file_cache = false", "SET parquet_metadata_cache = false", "SET enable_http_metadata_cache = false"]) await c.run(opt).catch(() => undefined);
  await c.run(`CREATE SECRET s3 (TYPE S3, KEY_ID 'slatelocal', SECRET 'slatelocalsecret', ENDPOINT '127.0.0.1:${port}', URL_STYLE 'path', USE_SSL false, REGION 'us-east-1')`);
  await c.run(`CREATE SECRET cat (TYPE ICEBERG, CLIENT_ID 'analyst', CLIENT_SECRET 'analyst-secret', OAUTH2_SERVER_URI '${CATALOG}/v1/oauth/tokens')`);
  await c.run(`ATTACH 'warehouse' AS lake (TYPE ICEBERG, ENDPOINT '${CATALOG}', SECRET cat, ACCESS_DELEGATION_MODE 'none')`);
  return { c, stats, close: () => srv.close() };
}
const rowsOf = (c: Duck, sql: string) => c.rows(sql);
/** Engine-neutral result form: numbers as numbers, timestamps as their UTC day, rows sorted (ties in ORDER BY may differ). */
function normalizeRows(rows: unknown[][]): string {
  const cell = (v: unknown) => (typeof v === "bigint" || typeof v === "number" ? Number(v) : v === null || v === undefined ? null : /^\d{4}-\d{2}-\d{2}[ T]/.test(String(v)) ? String(v).slice(0, 10) : String(v));
  return JSON.stringify(rows.map((r) => r.map(cell)).map((r) => JSON.stringify(r)).sort());
}

function query(table: string, label = `query_${table}`) {
  return Effect.gen(function* () {
    const { c, stats, close } = yield* duck();
    const T = `lake.analytics.${table}`;
    const [[total, , end]] = (yield* rowsOf(c, `SELECT count(*), min(timestamp), max(timestamp)::VARCHAR FROM ${T}`)) as any[];
    const teams = (yield* rowsOf(c, `SELECT team_id, count(*) c FROM ${T} GROUP BY 1 ORDER BY c DESC`)) as [number, bigint][];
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
          res = yield* rowsOf(c, sql.replaceAll("$team", String(team)));
          runs.push({ ms: +(performance.now() - t0).toFixed(1), s3Bytes: stats.bytes - b0, s3Requests: stats.requests - r0 });
        }
        out.push({ team: label, teamId: Number(team), teamEvents: Number(tev), query: qn, runs, resultRows: res.length, result: normalizeRows(res as unknown[][]) });
        console.error(`${label.padEnd(6)} ${qn.padEnd(30)} team=${tev} cold=${runs[0]!.ms}ms/${(runs[0]!.s3Bytes / 2 ** 20).toFixed(2)}MiB/${runs[0]!.s3Requests}req warm=${Math.min(...runs.slice(1).map((r) => r.ms))}ms`);
      }
    close();
    const size = { dataFiles: 0, dataBytes: 0, metadataFiles: 0, metadataBytes: 0 };
    let cursor: string | undefined;
    do {
      const p = yield* (yield* s3("warehouse")).list(`analytics/${table}/`, cursor ? { cursor } : {});
      for (const o of p.objects) o.key.includes("/data/") ? (size.dataFiles++, (size.dataBytes += o.size)) : (size.metadataFiles++, (size.metadataBytes += o.size));
      cursor = p.cursor;
    } while (cursor);
    results[label] = { rows: Number(total), size, queries: out, engine: "DuckDB 1.5.6 via @duckdb/node-api (no Python)" };
    save();
    return results[label];
    console.error(`== ${table}: ${total} rows, ${size.dataFiles} data files, ${(size.dataBytes / 2 ** 20).toFixed(1)} MiB data`);
  });
}

function e2e(n: number) {
  return Effect.gen(function* () {
    const bucket = `slate-${Date.now().toString(36)}`;
    const bucketStore = yield* s3(bucket);
    yield* bucketStore.ensureBucket();
    const store = countingStore(bucketStore);
    const cfg = { ...defaultConfig, groupDelayMs: 5, flushBytes: 8 << 20, maxUnflushedBytes: 64 << 20, maxPendingBytes: 32 << 20, tableBytes: 32 << 20 };
    const engines = yield* Effect.all(Array.from({ length: SHARDS }, (_, s) => ShardEngine.open({ store, shard: s, config: cfg })), { concurrency: "unbounded" });
    // ---- ingest: TS generator, SDK-style 50-event single-shard requests, ≤ 256 in flight ----
    const perShard = new Array(SHARDS).fill(0);
    let requests = 0;
    const t0 = performance.now();
    function* batches() {
      const buf = new Map<number, Op[]>();
      for (const e of events(n, 7)) {
        const key = utf8(eventKey(e.team_id, e.timestamp, e.uuid));
        const shard = shardFor(key, SHARDS);
        perShard[shard]++;
        let b = buf.get(shard);
        if (!b) buf.set(shard, (b = []));
        b.push({ kind: "put", key, value: utf8(JSON.stringify(e)) });
        if (b.length === 50) {
          yield { shard, ops: b };
          buf.set(shard, []);
        }
      }
      for (const [shard, ops] of buf) if (ops.length) yield { shard, ops };
    }
    yield* Stream.fromIterable(batches()).pipe(
      Stream.mapEffect((b) => engines[b.shard]!.write(b.ops, `${bucket}-${requests++}`), { concurrency: 256 }),
      Stream.runDrain,
    );
    const ingestMs = performance.now() - t0;
    results.ingest = { events: n, requests, eventsPerSec: Math.round(n / (ingestMs / 1000)), ms: Math.round(ingestMs), perShard, r2: { ...store.counts }, commits: engines.reduce((a, e) => a + e.metrics.commits, 0) };
    console.error("ingest", JSON.stringify(results.ingest));
    for (const e of engines) yield* e.flush();
    store.reset();

    // ---- exactly-once export, all TypeScript ----
    const table = `lake_e2e_${bucket.slice(6)}`;
    const cat = yield* createEventsTable(table);
    const warehouse = yield* s3("warehouse");
    const appender = () => exporterCatalog().pipe(Effect.map((c) => new IcebergAppender(warehouse, keyFor, c, "analytics", table)));
    const exports: any[] = [];
    const te0 = performance.now();
    for (const e of engines) {
      let outcome: any;
      const port = engineCursorPort(e);
      if (e.shard === 0) {
        // two independent exporters race on the same range (separate catalog clients/appenders)
        const [a, b] = yield* Effect.all([exportEvents(port, store, yield* appender(), { writer: WRITER, tuning: { maxSeqs: 1e9 } }), exportEvents(port, store, yield* appender(), { writer: WRITER, tuning: { maxSeqs: 1e9 } })], { concurrency: 2 });
        outcome = { raceA: a?.append?.status, raceB: b?.append?.status };
      } else if (e.shard === 1) {
        // commit lands, cursor advance lost (crash) → rerun reconciles, never re-appends
        const first = yield* exportEvents(port, store, yield* appender(), { writer: WRITER, tuning: { maxSeqs: 1e9 }, skipAdvance: true });
        const rerun = yield* exportEvents(port, store, yield* appender(), { writer: WRITER, tuning: { maxSeqs: 1e9 } });
        outcome = { first: first?.append?.status, rerunAfterLostAdvance: rerun?.append?.status ?? "reconciled-only", reconciledFrom: rerun?.reconciledFrom };
      } else outcome = { single: (yield* exportEvents(port, store, yield* appender(), { writer: WRITER, tuning: { maxSeqs: 1e9 } }))?.append?.status };
      exports.push({ shard: e.shard, outcome, cursor: e.state.cursors["iceberg-events"]?.seq });
    }
    results.export = { exports, ms: Math.round(performance.now() - te0), sstReads: { ...store.counts } };
    console.error("export", JSON.stringify(exports));

    // ---- verify with DuckDB (Node): every event exactly once ----
    const { c, close } = yield* duck();
    const [[rows, distinct]] = (yield* rowsOf(c, `SELECT count(*), count(DISTINCT uuid) FROM lake.analytics.${table}`)) as any[];
    const ps = (yield* rowsOf(c, `SELECT _shard, count(*) FROM lake.analytics.${table} GROUP BY 1 ORDER BY 1`)) as any[];
    close();
    const loaded = yield* cat.loadTable("analytics", table);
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
      const page = yield* eng.scan({ start, end: utf8(`${teamEventPrefix(team).slice(0, -1)}0`), limit: 1000 });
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
    yield* query(table);
  });
}

function bulk(table: string, n: number) {
  return Effect.gen(function* () {
    yield* createEventsTable(table);
    const app = new IcebergAppender(yield* s3("warehouse"), keyFor, yield* exporterCatalog(), "analytics", table);
    const chunk = n >= 50_000_000 ? 5_000_000 : 2_000_000;
    const t0 = performance.now();
    let done = 0;
    let files = 0;
    const gen = events(n, 42);
    while (done < n) {
      const m = Math.min(chunk, n - done);
      const rows = [];
      for (let i = 0; i < m; i++) rows.push({ ...gen.next().value!, _shard: 0, _seq: done + i + 1 });
      const r = yield* app.append(toColumns(rows), { sortBy: EVENTS_SORT, maxRowsPerFile: 2_000_000, writer: WRITER });
      done += m;
      files += r.files;
      console.error(JSON.stringify({ written: done, files, s: +((performance.now() - t0) / 1000).toFixed(1) }));
    }
    results[`bulk_${table}`] = { events: n, seconds: Math.round((performance.now() - t0) / 1000), files, writer: WRITER ? "Rust→wasm parquet + zstd3" : "TypeScript (gzip)" };
    save();
  });
}

// ---------------- layout: continuous-export small files → clustered compaction → maintenance ----------------
const adminCatalog = () => RestCatalogClient.make(CATALOG, { clientId: "admin", clientSecret: "admin-secret" });
const catalogS3Counts = () =>
  HttpClient.get(`${CATALOG}/__stats`).pipe(
    Effect.flatMap((r) => r.json),
    Effect.map((j) => (j as { s3: { classA: number; classB: number; get: number; put: number; list: number; delete: number } }).s3),
    Effect.orDie,
  );
function tableSize(table: string) {
  return Effect.gen(function* () {
    const size = { dataFiles: 0, dataBytes: 0, metadataFiles: 0, metadataBytes: 0 };
    let cursor: string | undefined;
    do {
      const p = yield* (yield* s3("warehouse")).list(`analytics/${table}/`, cursor ? { cursor } : {});
      for (const o of p.objects) o.key.includes("/data/") ? (size.dataFiles++, (size.dataBytes += o.size)) : (size.metadataFiles++, (size.metadataBytes += o.size));
      cursor = p.cursor;
    } while (cursor);
    return size;
  });
}
/** BEFORE state: what continuous export produces — one append per export batch, each split by day. */
function exportShaped(n: number, batch: number, prefix = "layout") {
  return Effect.gen(function* () {
    const table = `${prefix}_${Date.now().toString(36)}`;
    yield* createEventsTable(table);
    const writes = countingStore(yield* s3("warehouse"));
    const app = new IcebergAppender(writes, keyFor, yield* exporterCatalog(), "analytics", table);
    const t0 = performance.now();
    const gen = events(n, 42);
    let done = 0;
    let appends = 0;
    while (done < n) {
      const m = Math.min(batch, n - done);
      const rows = [];
      for (let i = 0; i < m; i++) rows.push({ ...gen.next().value!, _shard: 0, _seq: done + i + 1 });
      yield* app.append(toColumns(rows), { sortBy: EVENTS_SORT, writer: WRITER, rowGroupRows: 16_384, snapshotProperties: { "slate.shard": "0", "slate.seq_from": String(done + 1), "slate.seq_to": String(done + m) } });
      done += m;
      appends++;
      if (appends % 10 === 0) console.error(JSON.stringify({ table, written: done, s: +((performance.now() - t0) / 1000).toFixed(1) }));
    }
    const before = { appends, seconds: +((performance.now() - t0) / 1000).toFixed(1), size: yield* tableSize(table), writeRequests: { ...writes.counts } };
    console.error("before", table, JSON.stringify(before));
    writes.reset();
    return { table, app, writes, before };
  });
}

/** Live data files grouped by partition (one rewrite per day). */
function filesByDay(app: IcebergAppender, table: string) {
  return Effect.gen(function* () {
    const md = (yield* (yield* exporterCatalog()).loadTable("analytics", table))!.metadata;
    const byDay = new Map<string, { partition: Record<string, unknown>; paths: string[]; sizes: number[] }>();
    for (const f of yield* app.liveFiles(md)) {
      const k = JSON.stringify(f.partition);
      const g = byDay.get(k) ?? { partition: f.partition, paths: [], sizes: [] };
      g.paths.push(f.path);
      g.sizes.push(f.bytes);
      byDay.set(k, g);
    }
    return { md, byDay };
  });
}

/**
 * BASELINE ONLY (compute-layout): the former Node compaction — DuckDB reads + sorts the
 * day's files, the wasm writer emits team-clustered files, TS commits. Production
 * compaction is the LayoutCompactor DO + lake-compute (Rust); `layout` uses compactRust.
 */
function compactNode(table: string, app: IcebergAppender, writes: CountingStore) {
  return Effect.gen(function* () {
    const t1 = performance.now();
    const { byDay } = yield* filesByDay(app, table);
    const c = duckConn(yield* Effect.promise(async () => (await DuckDBInstance.create(":memory:", { threads: "8" })).connect()));
    yield* c.run("LOAD httpfs;");
    yield* c.run(`CREATE SECRET s3 (TYPE S3, KEY_ID 'slatelocal', SECRET 'slatelocalsecret', ENDPOINT '127.0.0.1:${S3_PORT}', URL_STYLE 'path', USE_SSL false, REGION 'us-east-1')`);
    let compactRead = 0;
    let commits = 0;
    for (const [, { paths }] of byDay) {
      const rows = (yield* c.rows(`SELECT uuid, team_id, event, distinct_id, epoch_us(timestamp), session_id, browser, os, country, current_url, properties, _shard, _seq FROM read_parquet([${paths.map((p) => `'${p}'`).join(",")}]) ORDER BY team_id, timestamp`));
      compactRead += rows.length;
      const names = ["uuid", "team_id", "event", "distinct_id", "timestamp", "session_id", "browser", "os", "country", "current_url", "properties", "_shard", "_seq"];
      const cols: Record<string, (string | number | null)[]> = {};
      names.forEach((nm, j) => (cols[nm] = rows.map((r) => (typeof r[j] === "bigint" ? Number(r[j]) : (r[j] as string | number | null)))));
      yield* app.rewrite(paths, cols, { sortBy: EVENTS_SORT, writer: WRITER, rowGroupRows: 16_384, maxRowsPerFile: 100_000 });
      commits++;
    }
    const compaction = { engine: "Node: DuckDB read+sort, Rust→wasm writer, TS commit", days: byDay.size, rowsRewritten: compactRead, commits, seconds: +((performance.now() - t1) / 1000).toFixed(1), writeRequests: { ...writes.counts }, sizeBeforeCleanup: yield* tableSize(table) };
    console.error("compaction (node)", JSON.stringify(compaction));
    return compaction;
  });
}

/**
 * COMPACT (Rust): the lake-compute container reads, sorts and writes each day's
 * files (gRPC); the TS appender only writes the manifest and commits (replace).
 * Rewrites run `concurrency` days at a time; commits are serialized here (a
 * concurrent commit would just rebuild the manifest list and retry).
 */
function compactRust(table: string, app: IcebergAppender, writes: CountingStore, concurrency = 2) {
  return Effect.gen(function* () {
    const t1 = performance.now();
    const { md, byDay } = yield* filesByDay(app, table);
    const schema = md.schemas.find((x: any) => x["schema-id"] === md["current-schema-id"]);
    const c = yield* compute();
    const io = { getRequests: 0, getBytes: 0, putRequests: 0, putBytes: 0, listRequests: 0, headRequests: 0 };
    let rows = 0;
    let files = 0;
    let serviceMs = 0;
    let commitMs = 0;
    let commits = 0;
    // Rewrites run `concurrency` days at a time; commits are serialized.
    const commitLock = Semaphore.makeUnsafe(1);
    yield* Effect.forEach(
      [...byDay.values()],
      (d) =>
        Effect.gen(function* () {
          const day = new Date(Number(d.partition.day) * 86_400_000).toISOString().slice(0, 10);
          const r = yield* c.rewrite({ inputPaths: d.paths, inputSizes: d.sizes, outputDir: `${md.location}/data/day=${day}`, schema, sortBy: EVENTS_SORT, rowGroupRows: 16_384, maxRowsPerFile: 100_000, zstdLevel: 3 });
          if (r.rowsOut !== r.rowsIn) return yield* Effect.die(new Error(`rewrite changed row count ${r.rowsIn} → ${r.rowsOut}`));
          for (const k of Object.keys(io) as (keyof typeof io)[]) io[k] += r.io[k];
          rows += r.rowsOut;
          files += r.files.length;
          serviceMs += r.ms;
          yield* commitLock.withPermits(1)(
            Effect.gen(function* () {
              const tc = performance.now();
              yield* app.rewrite(d.paths, { prebuilt: r.files, partition: d.partition });
              commitMs += performance.now() - tc;
              commits++;
            }),
          );
        }),
      { concurrency, discard: true },
    );
    const compaction = {
      engine: `Rust container (DataFusion sort + arrow-rs Parquet writer, gRPC), TS manifest+commit; ${concurrency} days in flight`,
      days: byDay.size, rowsRewritten: rows, filesWritten: files, commits, seconds: +((performance.now() - t1) / 1000).toFixed(1),
      serviceSecondsSum: +(serviceMs / 1000).toFixed(1), commitSecondsSum: +(commitMs / 1000).toFixed(1), serviceIo: io, driverWriteRequests: { ...writes.counts }, sizeBeforeCleanup: yield* tableSize(table),
    };
    console.error("compaction (rust)", JSON.stringify(compaction));
    return compaction;
  });
}

function maintain(table: string) {
  return Effect.gen(function* () {
    const s0 = yield* catalogS3Counts();
    const t2 = performance.now();
    const admin = yield* adminCatalog();
    const exp = yield* admin.request("POST", "/slate/maintenance", { op: "expire-snapshots", namespace: "analytics", table, maxSnapshotAgeMs: 0, minSnapshotsToKeep: 1 });
    const rm = yield* admin.request("POST", "/slate/maintenance", { op: "remove-files", namespace: "analytics", table, graceMs: 0 });
    const om = yield* admin.request("POST", "/slate/maintenance", { op: "orphan-metadata", namespace: "analytics", table, graceMs: 0 });
    const rp = yield* admin.request("POST", "/slate/maintenance", { op: "reclaim-pointers", namespace: "analytics", table });
    const s1 = yield* catalogS3Counts();
    const maintenance = { expire: exp.json, removeFiles: rm.json, orphanMetadata: om.json, reclaimPointers: rp.json, seconds: +((performance.now() - t2) / 1000).toFixed(1), catalogS3: { classA: s1.classA - s0.classA, classB: s1.classB - s0.classB, deletes: s1.delete - s0.delete }, sizeAfter: yield* tableSize(table) };
    console.error("maintenance", JSON.stringify(maintenance));
    return maintenance;
  });
}

const sameAll = (...qs: { queries: { result: string }[] }[]) => qs.every((q) => JSON.stringify(q.queries.map((x) => x.result)) === JSON.stringify(qs[0]!.queries.map((x) => x.result)));

function layout(n: number, batch: number) {
  return Effect.gen(function* () {
    const { table, app, writes, before } = yield* exportShaped(n, batch);
    const qBefore = yield* query(table, `layout_before_${table}`);
    const compaction = yield* compactRust(table, app, writes, num(process.env.COMPACT_CONCURRENCY, 2));
    const qAfter = yield* query(table, `layout_after_${table}`);
    const maintenance = yield* maintain(table);
    const qFinal = yield* query(table, `layout_final_${table}`);
    results[`layout_${n}`] = { table, n, exportBatchRows: batch, before, compaction, maintenance, sameResults: sameAll(qBefore, qAfter, qFinal), queriesBefore: qBefore.queries, queriesAfter: qAfter.queries, queriesFinal: qFinal.queries };
    save();
  });
}

// ---------------- Rust lake-compute (gRPC container): compaction + DataFusion queries ----------------
const compute = () => LakeComputeClient.make(process.env.COMPUTE_URL ?? "http://127.0.0.1:15051", { token: process.env.COMPUTE_TOKEN ?? "local-compute-token" });
const DAY_US = 86_400_000_000;
const tsLit = (us: number) => `arrow_cast(${us}, 'Timestamp(Microsecond, Some("UTC"))')`;
const RUST_Q: Record<string, { days: number; sql: (since: string) => string; setup?: (since: string) => string[] }> = {
  trends_pageviews_daily_30d: { days: 30, sql: (since) => `SELECT date_trunc('day', timestamp) d, count(*) c FROM events WHERE team_id = $team AND event = '$pageview' AND timestamp >= ${since} GROUP BY 1 ORDER BY 1` },
  trends_pageviews_daily_7d: { days: 7, sql: (since) => `SELECT date_trunc('day', timestamp) d, count(*) c FROM events WHERE team_id = $team AND event = '$pageview' AND timestamp >= ${since} GROUP BY 1 ORDER BY 1` },
  unique_users_by_browser_30d: { days: 30, sql: (since) => `SELECT browser, count(DISTINCT distinct_id) u FROM events WHERE team_id = $team AND timestamp >= ${since} GROUP BY 1 ORDER BY 2 DESC` },
  funnel_3step_1h_30d: {
    days: 30,
    sql: (since) => `WITH e AS (SELECT distinct_id, event, timestamp ts FROM events WHERE team_id = $team AND timestamp >= ${since} AND event IN ('$pageview','signup_started','signup_completed')),
      s1 AS (SELECT distinct_id, min(ts) t1 FROM e WHERE event = '$pageview' GROUP BY 1),
      s2 AS (SELECT s1.distinct_id, t1, min(e.ts) t2 FROM s1 JOIN e USING (distinct_id) WHERE e.event = 'signup_started' AND e.ts > t1 AND e.ts <= t1 + INTERVAL '1 hour' GROUP BY 1, 2),
      s3 AS (SELECT s2.distinct_id FROM s2 JOIN e USING (distinct_id) WHERE e.event = 'signup_completed' AND e.ts > t2 AND e.ts <= t1 + INTERVAL '1 hour' GROUP BY 1)
      SELECT (SELECT count(*) FROM s1) a, (SELECT count(*) FROM s2) b, (SELECT count(*) FROM s3) c`,
  },
  // Same funnel, but the shared `e` is scanned once into a session table (DataFusion does not materialize CTEs).
  funnel_3step_1h_30d_materialized: {
    days: 30,
    setup: (since) => [`CREATE TABLE e AS SELECT distinct_id, event, timestamp ts FROM events WHERE team_id = $team AND timestamp >= ${since} AND event IN ('$pageview','signup_started','signup_completed')`],
    sql: () => `WITH s1 AS (SELECT distinct_id, min(ts) t1 FROM e WHERE event = '$pageview' GROUP BY 1),
      s2 AS (SELECT s1.distinct_id, t1, min(e.ts) t2 FROM s1 JOIN e USING (distinct_id) WHERE e.event = 'signup_started' AND e.ts > t1 AND e.ts <= t1 + INTERVAL '1 hour' GROUP BY 1, 2),
      s3 AS (SELECT s2.distinct_id FROM s2 JOIN e USING (distinct_id) WHERE e.event = 'signup_completed' AND e.ts > t2 AND e.ts <= t1 + INTERVAL '1 hour' GROUP BY 1)
      SELECT (SELECT count(*) FROM s1) a, (SELECT count(*) FROM s2) b, (SELECT count(*) FROM s3) c`,
  },
};

/**
 * The same queries on DataFusion in the container. The caller plans like a
 * Worker/DO would: it reads the manifests once (counted separately) and sends
 * only files whose day partition and team_id bounds can match; DataFusion then
 * prunes row groups with footer statistics.
 */
function queryRust(table: string, teams: { label: string; teamId: number; teamEvents: number }[], label: string) {
  return Effect.gen(function* () {
    const cat = yield* exporterCatalog();
    const meta = countingStore(yield* s3("warehouse"));
    const app = new IcebergAppender(meta, keyFor, cat, "analytics", table);
    const tm = performance.now();
    const md = (yield* cat.loadTable("analytics", table))!.metadata;
    const files = yield* app.liveFiles(md);
    const planning = { ms: +(performance.now() - tm).toFixed(1), metadataReads: { ...meta.counts }, files: files.length };
    const schema = md.schemas.find((x: any) => x["schema-id"] === md["current-schema-id"]);
    const i64 = (b: Uint8Array | undefined) => (b ? Number(new DataView(b.buffer, b.byteOffset, 8).getBigInt64(0, true)) : null);
    const i32 = (b: Uint8Array | undefined) => (b ? new DataView(b.buffer, b.byteOffset, 4).getInt32(0, true) : null);
    const endUs = Math.max(...files.map((f) => i64(f.upper.get(5)) ?? 0));
    const c = yield* compute();
    const out: any[] = [];
    for (const t of teams)
      for (const [qn, q] of Object.entries(RUST_Q)) {
        const sinceUs = endUs - q.days * DAY_US;
        const sinceDay = Math.floor(sinceUs / DAY_US);
        const paths = files
          .filter((f) => Number(f.partition.day) >= sinceDay)
          .filter((f) => {
            const lo = i32(f.lower.get(2));
            const hi = i32(f.upper.get(2));
            return lo === null || hi === null || (lo <= t.teamId && t.teamId <= hi);
          })
          ;
        const sql = q.sql(tsLit(sinceUs)).replaceAll("$team", String(t.teamId));
        const setup = (q.setup?.(tsLit(sinceUs)) ?? []).map((x) => x.replaceAll("$team", String(t.teamId)));
        const runs = [];
        let res: Effect.Success<ReturnType<LakeComputeClient["query"]>> | undefined;
        for (let i = 0; i < 3; i++) {
          const t0 = performance.now();
          res = yield* c.query(sql, [{ name: "events", schema, parquetPaths: paths.map((f) => f.path), parquetSizes: paths.map((f) => f.bytes) }], setup);
          runs.push({ ms: +(performance.now() - t0).toFixed(1), serviceMs: +res.stats.ms.toFixed(1), s3Bytes: res.stats.io.getBytes, s3Requests: res.stats.io.getRequests + res.stats.io.headRequests, rowGroupsPruned: res.stats.rowGroupsPruned, rowGroupsMatched: res.stats.rowGroupsMatched });
        }
        const rows = res!.rows.map((r) => res!.columns.map((k) => r[k]));
        out.push({ team: t.label, teamId: t.teamId, teamEvents: t.teamEvents, query: qn, filesSent: paths.length, runs, resultRows: rows.length, result: normalizeRows(rows) });
        console.error(`rust ${t.label.padEnd(6)} ${qn.padEnd(30)} files=${paths.length} ${runs[0]!.ms}ms/${(runs[0]!.s3Bytes / 2 ** 20).toFixed(2)}MiB/${runs[0]!.s3Requests}req rg pruned=${runs[0]!.rowGroupsPruned} best=${Math.min(...runs.map((r) => r.ms))}ms`);
      }
    results[label] = { engine: "DataFusion 56 in the Rust lake-compute container (gRPC-web from Node)", planning, queries: out };
    save();
    return results[label];
  });
}

/** Same before-state twice: Node vs Rust compaction, DuckDB vs DataFusion queries, all results compared. */
function computeLayout(n: number, batch: number) {
  return Effect.gen(function* () {
    const health = yield* (yield* compute()).health();
    const cpus = process.env.COMPUTE_CPUS ?? "2";
    // Node baseline on its own copy of the same (seeded) data.
    const nodeT = yield* exportShaped(n, batch, "cmpnode");
    const nodeCompaction = yield* compactNode(nodeT.table, nodeT.app, nodeT.writes);
    // Rust path.
    const { table, app, writes, before } = yield* exportShaped(n, batch, "cmprust");
    const dBefore = yield* query(table, `computelayout_duck_before_${table}`);
    const teams = dBefore.queries.filter((q: any) => q.query === "trends_pageviews_daily_30d").map((q: any) => ({ label: q.team, teamId: q.teamId, teamEvents: q.teamEvents }));
    const rBefore = yield* queryRust(table, teams, `computelayout_rust_before_${table}`);
    const rustCompaction = yield* compactRust(table, app, writes, num(process.env.COMPACT_CONCURRENCY, 2));
    const dAfter = yield* query(table, `computelayout_duck_after_${table}`);
    const rAfter = yield* queryRust(table, teams, `computelayout_rust_after_${table}`);
    const maintenance = yield* maintain(table);
    const dFinal = yield* query(table, `computelayout_duck_final_${table}`);
    const rFinal = yield* queryRust(table, teams, `computelayout_rust_final_${table}`);
    results[`compute_layout_${n}`] = {
      n, exportBatchRows: batch, compute: { ...health, container: `${cpus} vCPU, ${process.env.COMPUTE_MEMORY_MB ?? 8192} MiB (docker limits)` },
      tables: { node: nodeT.table, rust: table }, before, nodeCompaction, rustCompaction, maintenance,
      sameResults: { duckdbBeforeAfterFinal: sameAll(dBefore, dAfter, dFinal), datafusionMatchesDuckdb: sameAll(dBefore, rBefore, rAfter, rFinal) },
      perQuery: dBefore.queries.map((q: any, i: number) => ({
        team: q.team, query: q.query,
        duckdb: { before: brief(dBefore.queries[i]), after: brief(dAfter.queries[i]), final: brief(dFinal.queries[i]) },
        datafusion: { before: brief(rBefore.queries[i]), after: brief(rAfter.queries[i]), final: brief(rFinal.queries[i]) },
      })),
      rustPlanning: { before: rBefore.planning, after: rAfter.planning, final: rFinal.planning },
    };
    save();
    console.error(JSON.stringify(results[`compute_layout_${n}`].sameResults));
  });
}
/**
 * Controlled engine comparison on existing tables (one before-compaction, one after):
 * DuckDB threads (DUCK_THREADS) and the container's CPUs / TARGET_PARTITIONS are set by
 * the caller; results land in results.engine_compare[label].
 */
function engineCompare(before: string, after: string, label: string, engines: string[]) {
  return Effect.gen(function* () {
    const out: Record<string, unknown> = { at: new Date().toISOString(), duckThreads: process.env.DUCK_THREADS ?? "8", computeCpus: process.env.COMPUTE_CPUS ?? null, targetPartitions: process.env.TARGET_PARTITIONS ?? null };
    const tables = { before, after };
    const ref = results[`engine_ref_${after}`] ?? (results[`engine_ref_${after}`] = yield* query(after, `engine_ref_${after}`));
    const teams = ref.queries.filter((q: any) => q.query === "trends_pageviews_daily_30d").map((q: any) => ({ label: q.team, teamId: q.teamId, teamEvents: q.teamEvents }));
    const expected = Object.fromEntries(ref.queries.map((q: any) => [`${q.team}/${q.query}`, q.result]));
    for (const [stage, table] of Object.entries(tables)) {
      if (engines.includes("duckdb")) {
        const d = yield* query(table, `engine_tmp_duck`);
        out[`duckdb_${stage}`] = d.queries.map((q: any) => ({ team: q.team, query: q.query, ...brief(q), same: q.result === expected[`${q.team}/${q.query}`] }));
      }
      if (engines.includes("datafusion")) {
        const r = yield* queryRust(table, teams, `engine_tmp_df`);
        out[`datafusion_${stage}`] = r.queries.map((q: any) => ({ team: q.team, query: q.query, ...brief(q), same: q.result === expected[`${q.team}/${q.query.replace("_materialized", "")}`] }));
      }
    }
    delete results.engine_tmp_duck;
    delete results.engine_tmp_df;
    results.engine_compare ??= {};
    results.engine_compare[label] = out;
    save();
  });
}
const brief = (q: any) => ({ coldMs: q.runs[0].ms, bestMs: Math.min(...q.runs.map((r: any) => r.ms)), s3MiB: +(q.runs[0].s3Bytes / 2 ** 20).toFixed(2), s3Requests: q.runs[0].s3Requests, ...(q.filesSent !== undefined ? { filesSent: q.filesSent, rowGroupsPruned: q.runs[0].rowGroupsPruned } : {}) });

const [cmd, a1, a2] = process.argv.slice(2).filter((a) => !a.startsWith("--"));
const num = (s: string | undefined, d: number) => Number((s ?? "").replace(/^n=/, "") || d);
const main = Effect.gen(function* () {
  yield* loadWriter;
  if (cmd === "e2e") return yield* e2e(num(a1, 1_000_000));
  if (cmd === "bulk") return yield* bulk(a1!, num(a2, 10_000_000));
  if (cmd === "query") return yield* Effect.asVoid(query(a1!));
  if (cmd === "layout") return yield* layout(num(a1, 10_000_000), num(a2, 250_000));
  if (cmd === "engine-compare") return yield* engineCompare(a1!, a2!, process.argv.find((a) => a.startsWith("--label="))?.slice(8) ?? "default", (process.argv.find((a) => a.startsWith("--engines="))?.slice(10) ?? "duckdb,datafusion").split(","));
  if (cmd === "compute-layout") return yield* computeLayout(num(a1, 10_000_000), num(a2, 250_000));
  return yield* Effect.fail("usage: e2e [n] | bulk <table> <n> | query <table> | layout [n] [exportBatchRows] | compute-layout [n] [exportBatchRows]");
});
runLocal(main);
