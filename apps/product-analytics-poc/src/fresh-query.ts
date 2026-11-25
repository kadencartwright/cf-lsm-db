/**
 * Fresh analytics queries: Iceberg (cold, exported) ∪ the DB's retained tail.
 *
 * Contract (per shard i, no global atomic snapshot):
 *  1. Pin an Iceberg snapshot S with a catalog query lease (expiry cannot remove
 *     S or its files while the query runs). From S's metadata read the export
 *     watermark W_i (catalog-guarded: S contains exactly the shard's events with
 *     seq ≤ W_i, each once).
 *  2. Pin a per-shard cut: a durable DB snapshot at cut_i ≥ every write receipt
 *     the caller passes for shard i (read-your-writes). The DB snapshot also stops
 *     opt-in tail eviction from dropping any version a reader at cut_i can see.
 *  3. Result rows = S's rows with _shard = i AND _seq ≤ min(W_i, cut_i)
 *                 ∪ DB changes on shard i with seq in (W_i, cut_i] (event keys only).
 *     Every acknowledged event with seq ≤ cut_i appears exactly once: exports are
 *     contiguous and exactly-once, eviction never passes the export cursor
 *     (≤ W_i) and never removes what the pinned cut can see.
 *  4. Release the DB snapshot and the query lease.
 * Different shards are cut independently; a query spanning shards sees each
 * shard at its own cut.
 */
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { DuckDBConnection } from "@duckdb/node-api";
import { type IcebergAppender, type RestCatalogClient, shardWatermark } from "@slate/lake-iceberg";
import { fromUtf8, type ObjectStore, utf8 } from "@slate/lsm-r2-db";
import { NAMESPACE, TABLE, teamEventPrefix } from "./schema.ts";

/** How the query reaches the DB (in-process engines, or the engine HTTP API). */
export interface TailPort {
  pin(shard: number, minSeq?: number): Promise<{ id: string; seq: number }>;
  release(shard: number, id: string): Promise<unknown>;
  changes(shard: number, o: { from: number; to: number; prefix: Uint8Array; after?: Uint8Array; limit: number }): Promise<{ items: { key: Uint8Array; value: Uint8Array | null; seq: number }[]; more: boolean }>;
}

export interface FreshResult<T> {
  rows: T[];
  cuts: { shard: number; watermark: number; cut: number; tailRows: number }[];
  snapshotId: number | null;
  coldFiles: number;
  coldFilesPruned: number;
  coldBytes: number;
}

const TEAM_FIELD_ID = 2;
const int4 = (b: Uint8Array | undefined) => (b ? new DataView(b.buffer, b.byteOffset, 4).getInt32(0, true) : null);

export class FreshQuery {
  constructor(
    private readonly o: {
      tail: TailPort;
      catalog: RestCatalogClient;
      appender: IcebergAppender;
      store: ObjectStore;
      keyFor: (uri: string) => string;
      duck: DuckDBConnection;
      shardOf: (team: number) => number;
      table?: string;
    },
  ) {}

  /**
   * Run `sql` against a view named `events` holding the team's fresh rows.
   * `receipts` are write receipts ({shard, seq}) the result must include.
   */
  async team<T = unknown[]>(team: number, sql: string, receipts: { shard: number; seq: number }[] = []): Promise<FreshResult<T>> {
    const table = this.o.table ?? TABLE;
    const shard = this.o.shardOf(team);
    const lease = await this.o.catalog.request("POST", "/slate/leases", { namespace: NAMESPACE, table, ttlMs: 10 * 60_000 });
    if (lease.status !== 200) throw new Error(`query lease: ${lease.status} ${JSON.stringify(lease.json)}`);
    const minSeq = Math.max(0, ...receipts.filter((r) => r.shard === shard).map((r) => r.seq));
    const pin = await this.o.tail.pin(shard, minSeq || undefined);
    const dir = mkdtempSync(join(tmpdir(), "fresh-"));
    try {
      const mdBytes = await this.o.store.get(this.o.keyFor(lease.json.metadataLocation));
      if (!mdBytes) throw new Error("pinned metadata missing");
      const md = JSON.parse(fromUtf8(mdBytes));
      const W = shardWatermark(md, shard);
      const upTo = Math.min(W, pin.seq);
      // ---- cold: the pinned snapshot's files, pruned by team bounds ----
      const files = lease.json.snapshotId === null ? [] : await this.o.appender.liveFiles({ ...md, "current-snapshot-id": lease.json.snapshotId });
      const relevant = files.filter((f) => {
        const lo = int4(f.lower.get(TEAM_FIELD_ID));
        const hi = int4(f.upper.get(TEAM_FIELD_ID));
        return lo === null || hi === null || (lo <= team && team <= hi);
      });
      const paths: string[] = [];
      let coldBytes = 0;
      for (const [i, f] of relevant.entries()) {
        const b = await this.o.store.get(this.o.keyFor(f.path));
        if (!b) throw new Error(`pinned data file missing: ${f.path}`);
        coldBytes += b.length;
        const p = join(dir, `c${i}.parquet`);
        writeFileSync(p, b);
        paths.push(p);
      }
      // ---- tail: (W, cut] from the DB, this team's event keys only ----
      const tail: unknown[] = [];
      let after: Uint8Array | undefined;
      for (;;) {
        if (pin.seq <= W) break;
        const page = await this.o.tail.changes(shard, { from: W + 1, to: pin.seq, prefix: utf8(teamEventPrefix(team)), after, limit: 5000 });
        for (const it of page.items) if (it.value) tail.push({ ...JSON.parse(fromUtf8(it.value)), _shard: shard, _seq: it.seq });
        if (!page.more || !page.items.length) break;
        after = page.items[page.items.length - 1]!.key;
      }
      const tailPath = join(dir, "tail.ndjson");
      writeFileSync(tailPath, tail.map((r) => JSON.stringify(r)).join("\n"));
      const c = this.o.duck;
      const cols = "uuid, team_id, event, distinct_id, timestamp, session_id, browser, os, country, current_url, properties, _shard, _seq";
      const cold = paths.length ? `SELECT ${cols} FROM read_parquet([${paths.map((p) => `'${p}'`).join(",")}]) WHERE team_id = ${team} AND _shard = ${shard} AND _seq <= ${upTo}` : null;
      const tailSql = tail.length
        ? `SELECT uuid, team_id::INTEGER team_id, event, distinct_id, to_timestamp(timestamp / 1000.0) AS timestamp, session_id, browser, os, country, current_url, properties, _shard::INTEGER _shard, _seq::BIGINT _seq FROM read_json('${tailPath}', columns = {uuid: 'VARCHAR', team_id: 'BIGINT', event: 'VARCHAR', distinct_id: 'VARCHAR', timestamp: 'BIGINT', session_id: 'VARCHAR', browser: 'VARCHAR', os: 'VARCHAR', country: 'VARCHAR', current_url: 'VARCHAR', properties: 'VARCHAR', _shard: 'BIGINT', _seq: 'BIGINT'}) WHERE _seq > ${W} AND _seq <= ${pin.seq}`
        : null;
      const empty = `SELECT NULL::VARCHAR uuid, NULL::INTEGER team_id, NULL::VARCHAR event, NULL::VARCHAR distinct_id, NULL::TIMESTAMPTZ timestamp, NULL::VARCHAR session_id, NULL::VARCHAR browser, NULL::VARCHAR os, NULL::VARCHAR country, NULL::VARCHAR current_url, NULL::VARCHAR properties, NULL::INTEGER _shard, NULL::BIGINT _seq WHERE false`;
      await c.run(`CREATE OR REPLACE TEMP VIEW events AS ${[cold, tailSql].filter(Boolean).join(" UNION ALL ") || empty}`);
      const rows = (await c.runAndReadAll(sql)).getRows() as T[];
      return { rows, cuts: [{ shard, watermark: W, cut: pin.seq, tailRows: tail.length }], snapshotId: lease.json.snapshotId, coldFiles: relevant.length, coldFilesPruned: files.length - relevant.length, coldBytes };
    } finally {
      rmSync(dir, { recursive: true, force: true });
      await this.o.tail.release(shard, pin.id).catch(() => undefined);
      await this.o.catalog.request("POST", "/slate/leases/release", { namespace: NAMESPACE, table, id: lease.json.id }).catch(() => undefined);
    }
  }
}

/** TailPort over in-process engines (tests, Node tools). */
export function engineTailPort(engines: { createSnapshot(ttl?: number, minSeq?: number): Promise<{ id: string; seq: number }>; releaseSnapshot(id: string): Promise<unknown>; changes(o: { from: number; to: number; prefix?: Uint8Array; after?: Uint8Array; limit?: number }): Promise<{ items: { key: Uint8Array; value: Uint8Array | null; seq: number }[]; more: boolean }> }[]): TailPort {
  return {
    pin: (shard, minSeq) => engines[shard]!.createSnapshot(5 * 60_000, minSeq),
    release: (shard, id) => engines[shard]!.releaseSnapshot(id),
    changes: (shard, o) => engines[shard]!.changes(o),
  };
}
