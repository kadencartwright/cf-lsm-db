/**
 * Fresh queries (Iceberg ∪ DB tail) stay exact while export races, crashes
 * between catalog commit and cursor advance, compaction-driven tail eviction,
 * snapshot expiry and file cleanup all happen underneath. In-process engine on
 * MemStore + in-process catalog; the lake-compute Query contract is emulated by
 * DuckDB (test/support/duck-compute.ts).
 */
import { duckCompute } from "../support/duck-compute.ts";
import { IcebergAppender, RestCatalogClient } from "@slate/lake-iceberg";
import { handleCatalogRequest, IcebergCatalog } from "@slate/lake-iceberg/catalog";
import { defaultConfig, MemStore, runCompaction, ShardEngine, utf8 } from "@slate/lsm-r2-db";
import { describe, expect, it } from "vitest";
import { events } from "../../src/events.ts";
import { engineCursorPort, ensureEventsTable, exportEvents } from "../../src/exporter.ts";
import { engineTailPort, FreshQuery } from "../../src/fresh-query.ts";
import { EVENT_PREFIX, EXPORT_CURSOR, eventKey, NAMESPACE, TABLE } from "../../src/schema.ts";

const keyFor = (u: string) => u.replace("s3://wh/", "");

async function world(evict: boolean) {
  const store = new MemStore();
  const e = await ShardEngine.open({ store, shard: 0, config: { ...defaultConfig, groupDelayMs: 0, flushBytes: 1 << 30, l0CompactTrigger: 2, blockBytes: 1024, tableBytes: 64 * 1024 } });
  const cat = new IcebergCatalog(store, { warehouse: "s3://wh", keyFor });
  const client = new RestCatalogClient("http://cat", undefined, ((url: string, init?: RequestInit) => handleCatalogRequest(cat, new Request(url, init))) as typeof fetch);
  await ensureEventsTable(client);
  await e.registerCursor(EXPORT_CURSOR, { from: 0 });
  if (evict) await e.setRetentionPolicy({ id: "events-tail", prefix: utf8(EVENT_PREFIX), cursor: EXPORT_CURSOR });
  const appender = new IcebergAppender(store, keyFor, client, NAMESPACE, TABLE);
  const fq = new FreshQuery({ tail: engineTailPort([e]), catalog: client, appender, store, keyFor, compute: duckCompute(store, keyFor), shardOf: () => 0 });
  const compact = async () => {
    while (e.planCompaction(true)) {
      const j = e.activeJob()!;
      await runCompaction(store, ShardEngine.message(j), { register: async (a, b, c) => e.registerAttempt(a, b, c), install: (a, b, c, d) => e.installCompaction(a, b, c, d) });
    }
  };
  return { store, e, cat, client, appender, fq, compact, port: engineCursorPort(e) };
}

describe("fresh query: Iceberg snapshot ∪ DB tail at a pinned per-shard cut", () => {
  it("is exact across a moving watermark, racing/crashed exports, eviction, expiry and cleanup", async () => {
    const w = await world(true);
    const TEAM = 7;
    const expected = new Map<string, number>(); // uuid → value for TEAM
    let seed = 1;
    let lastReceipt = { shard: 0, seq: 0 };
    const ingest = async (n: number) => {
      const rows = [...events(n, seed++)].map((x, i) => ({ ...x, team_id: i % 3 === 0 ? TEAM : 8 }));
      for (let i = 0; i < rows.length; i += 25) {
        const ops = rows.slice(i, i + 25).map((r) => ({ kind: "put" as const, key: utf8(eventKey(r.team_id, r.timestamp, r.uuid)), value: utf8(JSON.stringify(r)) }));
        const rc = await w.e.write(ops, `b-${seed}-${i}`);
        lastReceipt = { shard: 0, seq: rc.seq };
      }
      for (const r of rows) if (r.team_id === TEAM) expected.set(r.uuid, r.timestamp);
    };
    const check = async (label: string) => {
      const r = await w.fq.team(TEAM, "SELECT uuid, count(*) OVER () n FROM events ORDER BY uuid", [lastReceipt]);
      const got = r.rows.map((x) => x.uuid as string);
      expect(new Set(got).size, `${label}: duplicates`).toBe(got.length);
      expect(got.sort(), `${label}: rows`).toEqual([...expected.keys()].sort());
      return r;
    };
    const stats: unknown[] = [];
    for (let round = 0; round < 6; round++) {
      await ingest(150);
      stats.push((await check(`r${round} unflushed`)).cuts[0]);
      await w.e.flush();
      // Export racing a query.
      const [x] = await Promise.all([exportEvents(w.port, w.store, w.appender, { tuning: { maxSeqs: 2 } }), check(`r${round} racing export`)]);
      expect(x?.append?.status).toBe("committed");
      // A crash between catalog commit and cursor advance, then a query, then reconciliation.
      await exportEvents(w.port, w.store, w.appender, { tuning: { maxSeqs: 1 }, skipAdvance: true });
      stats.push((await check(`r${round} after crash`)).cuts[0]);
      const rec = await exportEvents(w.port, w.store, w.appender, { tuning: { maxSeqs: 2 } });
      expect(rec?.reconciledFrom).toBeDefined();
      // Eviction: compaction drops exported tail versions (cursor-bounded).
      await w.compact();
      stats.push((await check(`r${round} after eviction`)).cuts[0]);
      // Iceberg maintenance under the next query.
      await w.cat.expireSnapshots(NAMESPACE, TABLE, { maxSnapshotAgeMs: 0, minSnapshotsToKeep: 1 });
      await w.cat.removeUnreachableFiles(NAMESPACE, TABLE, 0);
      await check(`r${round} after expiry+cleanup`);
    }
    // Drain the export completely: everything cold, the tail has been evicted.
    while (await exportEvents(w.port, w.store, w.appender, { tuning: { maxSeqs: 1000 } }));
    await w.compact();
    const final = await check("final");
    expect(final.cuts[0]!.tailRows).toBe(0);
    const evScan = await w.e.scan({ start: utf8(EVENT_PREFIX), end: utf8("ev;"), limit: 10 });
    expect(evScan.items.length).toBe(0); // the DB tail really was evicted
    console.log(JSON.stringify({ measurement: "fresh-query-cuts", cuts: stats.slice(0, 6) }));
  });

  it("person_id applies identity overrides: unique persons < unique distinct_ids after merges", async () => {
    const w = await world(false);
    const rows = [...events(200, 7)].map((x, i) => ({ ...x, team_id: 9, distinct_id: `d${i % 10}` }));
    for (const r of rows) await w.e.write([{ kind: "put", key: utf8(eventKey(9, r.timestamp, r.uuid)), value: utf8(JSON.stringify(r)) }]);
    await w.e.flush();
    while (await exportEvents(w.port, w.store, w.appender, { tuning: { maxSeqs: 50 } }));
    // d1..d4 → person:d0, d6 → person:d5 (as the identity materializer would have derived)
    const overrides = [["d0", "d0"], ["d1", "d0"], ["d2", "d0"], ["d3", "d0"], ["d4", "d0"], ["d5", "d5"], ["d6", "d5"]].map(([d, g]) => ({ distinct_id: d!, person_id: `person:${g}` }));
    const fq = new FreshQuery({ tail: engineTailPort([w.e]), catalog: w.client, appender: w.appender, store: w.store, keyFor, compute: duckCompute(w.store, keyFor), shardOf: () => 0, identity: { overrides: async () => ({ rows: overrides, watermark: 42 }) } });
    const r = await fq.team(9, "SELECT count(DISTINCT distinct_id) ids, count(DISTINCT person_id) persons, count(*) n FROM events");
    expect(r.rows[0]).toMatchObject({ ids: 10, persons: 5, n: 200 }); // {d0..d4}, {d5,d6}, d7, d8, d9
    expect(r.identity).toEqual({ overrides: 7, watermark: 42 });
  });

  it("a query holding its cut keeps tail rows that export + eviction would otherwise drop", async () => {
    const w = await world(true);
    const rows = [...events(60, 99)].map((x) => ({ ...x, team_id: 5 }));
    for (const r of rows) await w.e.write([{ kind: "put", key: utf8(eventKey(5, r.timestamp, r.uuid)), value: utf8(JSON.stringify(r)) }]);
    await w.e.flush();
    // The query pins its cut and reads the watermark (W = 0), then export + eviction run before it reads the tail.
    const tail = engineTailPort([w.e]);
    let raced = false;
    const racing = {
      ...tail,
      changes: async (s: number, o: Parameters<typeof tail.changes>[1]) => {
        if (!raced) {
          raced = true;
          while (await exportEvents(w.port, w.store, w.appender, { tuning: { maxSeqs: 1000 } }));
          await w.compact();
        }
        return tail.changes(s, o);
      },
    };
    const fq = new FreshQuery({ tail: racing, catalog: w.client, appender: w.appender, store: w.store, keyFor, compute: duckCompute(w.store, keyFor), shardOf: () => 0 });
    const r = await fq.team(5, "SELECT count(*) n FROM events");
    expect(Number(r.rows[0]!.n)).toBe(60);
    expect(r.cuts[0]!.watermark).toBe(0);
    expect(r.cuts[0]!.tailRows).toBe(60); // served from the DB: the pinned snapshot blocked eviction
  });
});
