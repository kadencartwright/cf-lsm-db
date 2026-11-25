/**
 * Fake SaaS → DB → Iceberg, in process: ShardEngine on an in-memory store, the
 * TypeScript Iceberg catalog, the fake API as the HttpClient's fetch. DuckDB
 * reads the projected Parquet files and the result is compared with the
 * source's own snapshot, row for row.
 */
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DuckDBInstance } from "@duckdb/node-api";
import { describe, expect, it } from "@effect/vitest";
import { IcebergAppender, RestCatalogClient } from "@slate/lake-iceberg";
import { handleCatalogRequest, IcebergCatalog } from "@slate/lake-iceberg/catalog";
import { defaultConfig, fromUtf8, memStore, prefixEnd, ShardEngine, utf8 } from "@slate/lsm-r2-db";
import { Effect } from "effect";
import { FetchHttpClient } from "effect/http";
import { saasSource } from "../../src/connector.ts";
import { projectBatch } from "../../src/project.ts";
import { readCheckpoint, syncAll, syncStep } from "../../src/sync.ts";
import { BUCKETS, domain, icebergTable, NAMESPACE, SAAS_TABLES, tablesByDomain } from "../../src/tables.ts";
import { FakeSaas } from "../support/fake-saas.ts";

const keyFor = (u: string) => u.replace("s3://wh/", "");
const fetchVia = (f: typeof fetch) => <A, E, R>(e: Effect.Effect<A, E, R>) => e.pipe(Effect.provide(FetchHttpClient.layer), Effect.provideService(FetchHttpClient.Fetch, f));

const world = Effect.gen(function* () {
  const store = memStore();
  const e = yield* ShardEngine.open({ store, shard: 0, config: { ...defaultConfig, groupDelayMs: 0, flushBytes: 64 * 1024, l0CompactTrigger: 2 } });
  const cat = new IcebergCatalog(store, { warehouse: "s3://wh", keyFor });
  const catalog = yield* RestCatalogClient.make("http://cat").pipe(fetchVia(((url: string, init?: RequestInit) => Effect.runPromise(handleCatalogRequest(cat, new Request(url, init)))) as typeof fetch));
  const saas = new FakeSaas("sk_test_local", 11);
  const source = yield* saasSource({ baseUrl: "http://saas", apiKey: "sk_test_local", pageSize: 37 }).pipe(fetchVia(saas.fetch as typeof fetch));
  const db = { get: (k: Uint8Array) => e.get(k), write: (ops: Parameters<typeof e.write>[0]) => e.write(ops) };
  const read = {
    scan: (prefix: Uint8Array) =>
      Effect.gen(function* () {
        const out: { key: Uint8Array; value: Uint8Array }[] = [];
        let start = prefix;
        for (;;) {
          const p = yield* e.scan({ start, end: prefixEnd(prefix), limit: 1000 });
          out.push(...p.items);
          if (!p.more || !p.items.length) return out;
          start = Uint8Array.from([...p.items[p.items.length - 1]!.key, 0]);
        }
      }),
  };
  const lake = { catalog, store, keyFor };
  const tables = tablesByDomain(SAAS_TABLES);
  // The ViewRunner's job, in process: deliver DB changes in commit order, in bounded batches.
  let projected = 0;
  const project = (maxSeqs = 50) =>
    Effect.gen(function* () {
      const results = [];
      for (;;) {
        const last = e.status().lastSeq;
        if (projected >= last) return results;
        const to = Math.min(last, projected + maxSeqs);
        const batch = yield* e.changesInOrder({ from: projected + 1, to, prefix: utf8("wh:") });
        results.push(...(yield* projectBatch(batch.items, tables, read, lake)));
        projected = to;
      }
    });
  const rewind = (seq: number) => Effect.sync(() => void (projected = seq));
  return { store, e, saas, source, db, read, lake, project, rewind, catalog };
});
type World = Effect.Success<typeof world>;

const syncEverything = (w: World) => Effect.forEach(SAAS_TABLES, (t) => syncAll(t, w.source, w.db), { discard: true });

/** The DB's rows for a table, by primary key. */
const dbRows = (w: World, t: (typeof SAAS_TABLES)[number]) =>
  w.read.scan(utf8(`${domain(t)}/b`)).pipe(Effect.map((rows) => new Map(rows.map((r) => [fromUtf8(r.key).split("/").pop()!, JSON.parse(fromUtf8(r.value))] as const))));

/** The Iceberg table's current rows, read by DuckDB from the live Parquet files. */
const icebergRows = (w: World, t: (typeof SAAS_TABLES)[number]) =>
  Effect.gen(function* () {
    const app = new IcebergAppender(w.store, keyFor, w.catalog, NAMESPACE, icebergTable(t));
    const md = (yield* app.catalogTable())!.metadata;
    const files = yield* app.liveFiles(md);
    const dir = mkdtempSync(join(tmpdir(), "wh-"));
    const paths: string[] = [];
    for (const [i, f] of files.entries()) {
      const p = join(dir, `${i}.parquet`);
      writeFileSync(p, (yield* w.store.get(keyFor(f.path)))!);
      paths.push(`'${p}'`);
    }
    const cols = t.columns.map((c) => (c.type === "timestamptz" ? `epoch_ms(${c.name}) AS ${c.name}` : c.name)).join(", ");
    const rows = !paths.length
      ? []
      : yield* Effect.promise(async () => {
          const c = await (await DuckDBInstance.create(":memory:")).connect();
          const r = await c.runAndReadAll(`SELECT ${cols}, _bucket FROM read_parquet([${paths.join(",")}]) ORDER BY ${t.pk}`);
          return r.getRowObjectsJson() as Record<string, unknown>[];
        });
    return { rows, files: files.length, snapshots: md.snapshots.length, buckets: new Set(files.map((f) => Number(f.partition._bucket))) };
  });

/** Source snapshot, DB and Iceberg agree exactly for every table. */
const verify = (w: World) =>
  Effect.gen(function* () {
    const snap = w.saas.snapshot();
    for (const t of SAAS_TABLES) {
      const src = snap[t.resource as "customers" | "invoices"];
      const db = yield* dbRows(w, t);
      expect([...db.keys()].sort()).toEqual(src.map((o) => o.id).sort());
      for (const o of src) expect(db.get(o.id)).toEqual(o);
      const ice = yield* icebergRows(w, t);
      expect(ice.rows.map((r) => r.id)).toEqual(src.map((o) => o.id)); // ordered by pk on both sides
      const norm = (v: unknown, type: string) => (v === null || v === undefined ? null : type === "string" ? (typeof v === "string" ? v : JSON.stringify(v)) : Number(v));
      for (const [i, o] of src.entries())
        for (const c of t.columns) expect(norm(ice.rows[i]![c.name], c.type), `${t.table}.${o.id}.${c.name}`).toEqual(norm(o[c.name], c.type));
    }
  });

describe("fake SaaS → DB (system of record) → Iceberg (projection)", () => {
  it.live("initial + incremental syncs with rate limits, 5xx, ties, updates and deletes stay exact", () =>
    Effect.gen(function* () {
      const w = yield* world;
      w.saas.faults = { rateLimitEvery: 7, errorEvery: 11 };
      w.saas.mutate(400);
      yield* syncEverything(w);
      yield* w.project();
      yield* verify(w);
      expect(w.saas.stats.rateLimited + w.saas.stats.errors).toBeGreaterThan(0);
      for (let round = 0; round < 4; round++) {
        w.saas.mutate(150); // creates, updates (shared timestamps), deletes
        yield* syncEverything(w);
        yield* w.project(17);
        yield* verify(w);
      }
      expect(w.saas.deleted.length).toBeGreaterThan(0);
      const cust = yield* icebergRows(w, SAAS_TABLES[0]!);
      expect(cust.files).toBeLessThanOrEqual(BUCKETS); // one file per bucket: rebuilt, not accumulated
    }),
  );

  it.live("a lost write is repeated, a lost cursor replays the projection: both are no-ops", () =>
    Effect.gen(function* () {
      const w = yield* world;
      w.saas.mutate(200);
      const t = SAAS_TABLES[0]!;
      // Pull a page but "crash" before writing: the checkpoint did not move, the page is pulled again.
      const ck0 = yield* readCheckpoint(t, w.db);
      yield* w.source.nextPage(t.resource, ck0);
      expect(yield* readCheckpoint(t, w.db)).toEqual(ck0);
      yield* syncEverything(w);
      yield* w.project();
      const before = yield* icebergRows(w, t);
      // Replay the whole change history into the projection (cursor lost): same rows, nothing duplicated.
      yield* w.rewind(0);
      yield* w.project(1000);
      const after = yield* icebergRows(w, t);
      expect(after.rows).toEqual(before.rows);
      yield* verify(w);
      // A sync with nothing new writes nothing.
      const seq = w.e.status().lastSeq;
      const idle = yield* syncStep(t, w.source, w.db);
      expect(idle.seq).toBeNull();
      expect(w.e.status().lastSeq).toBe(seq);
    }),
  );
});
