/**
 * Fresh analytics queries: Iceberg (cold, exported) ∪ the DB's retained tail.
 * Orchestration runs in the Worker (no Node APIs); the SQL runs in lake-compute
 * (Rust/DataFusion) via `LakeCompute`. No data file passes through this code:
 * lake-compute reads the pruned Parquet files itself, and only the (small,
 * unexported) tail rows are sent with the query.
 *
 * Contract (per shard i, no global atomic snapshot):
 *  1. Pin an Iceberg snapshot S with a catalog query lease (expiry cannot remove
 *     S or its files while the query runs). From S's metadata read the export
 *     watermark W_i (catalog-guarded: S contains exactly the shard's events with
 *     seq ≤ W_i, each once).
 *  2. Pin a per-shard cut: a durable DB snapshot at cut_i ≥ every write receipt
 *     the caller passes for shard i (read-your-writes). The DB snapshot also stops
 *     opt-in tail eviction from dropping any version a reader at cut_i can see.
 *  3. events = S's rows with team, _shard = i AND _seq ≤ min(W_i, cut_i)
 *            ∪ DB changes on shard i with seq in (W_i, cut_i] (this team's event keys).
 *     Every acknowledged event with seq ≤ cut_i appears exactly once: exports are
 *     contiguous and exactly-once, eviction never passes the export cursor
 *     (≤ W_i) and never removes what the pinned cut can see.
 *  4. Release the DB snapshot and the query lease.
 * Different shards are cut independently; a query spanning shards sees each
 * shard at its own cut.
 *
 * Identity: `events.person_id` = the person of the row's distinct_id, from the
 * team's derived overrides (docs/identity-design.md, option B) as of the
 * identity materializer's watermark (reported in the result); ids never linked
 * are their own person (`person:<distinct_id>`).
 *
 * SQL dialect: DataFusion (lake-compute). `setup` statements run first in the
 * same session, after the `events` view exists — e.g. CREATE TABLE … AS SELECT
 * to scan a CTE that the main query uses several times only once.
 */
import { type IcebergAppender, type LakeCompute, type LakeIoError, type RestCatalogClient, shardWatermark } from "@slate/lake-iceberg";
import { fromUtf8, type ObjectStoreShape, type SlateError, utf8 } from "@slate/lsm-r2-db";
import { Effect, Schema } from "effect";
import { EVENTS_SCHEMA, NAMESPACE, TABLE, teamEventPrefix } from "./schema.ts";

/** The query was refused or its pinned state is unusable. */
export class QueryError extends Schema.TaggedError<QueryError>()("QueryError", { message: Schema.String }) {}
export type FreshQueryError = QueryError | LakeIoError | SlateError;

/** How the query reaches the DB (in-process engines, or shard-owner RPCs in the Worker). */
export interface TailPort {
  pin(shard: number, minSeq?: number): Effect.Effect<{ id: string; seq: number }, SlateError>;
  release(shard: number, id: string): Effect.Effect<unknown, SlateError>;
  changes(shard: number, o: { from: number; to: number; prefix: Uint8Array; after?: Uint8Array; limit: number }): Effect.Effect<{ items: { key: Uint8Array; value: Uint8Array | null; seq: number }[]; more: boolean }, SlateError>;
}

export interface FreshResult {
  columns: string[];
  rows: Record<string, unknown>[];
  cuts: { shard: number; watermark: number; cut: number; tailRows: number }[];
  snapshotId: number | null;
  coldFiles: number;
  coldFilesPruned: number;
  coldBytes: number;
  compute: { ms: number; s3Requests: number; s3Bytes: number };
  identity: { overrides: number; watermark: number | null };
}

/** Person overrides for a team: distinct_id → person id, only for linked ids. */
export interface IdentityPort {
  overrides(team: number): Effect.Effect<{ rows: { distinct_id: string; person_id: string }[]; watermark: number | null }, SlateError>;
}
const OVERRIDES_SCHEMA = { type: "struct", "schema-id": 0, fields: [{ id: 1, name: "distinct_id", required: true, type: "string" }, { id: 2, name: "person_id", required: true, type: "string" }] };

const TEAM_FIELD_ID = 2;
const int4 = (b: Uint8Array | undefined) => (b ? new DataView(b.buffer, b.byteOffset, 4).getInt32(0, true) : null);
/** The events table schema with the export bookkeeping columns, as lake-compute sources. */
const SOURCE_SCHEMA = EVENTS_SCHEMA;

export class FreshQuery {
  constructor(
    private readonly o: {
      tail: TailPort;
      catalog: RestCatalogClient;
      appender: IcebergAppender;
      store: ObjectStoreShape;
      keyFor: (uri: string) => string;
      compute: LakeCompute;
      shardOf: (team: number) => number;
      identity?: IdentityPort;
      table?: string;
    },
  ) {}

  /**
   * Run `sql` against a view named `events` holding the team's fresh rows.
   * `receipts` are write receipts ({shard, seq}) the result must include.
   * The query lease and the DB snapshot are scoped: released however the query ends.
   */
  team(team: number, sql: string, receipts: { shard: number; seq: number }[] = [], setup: string[] = []): Effect.Effect<FreshResult, FreshQueryError> {
    const o = this.o;
    return Effect.scoped(
      Effect.gen(function* () {
        if (!Number.isSafeInteger(team)) return yield* new QueryError({ message: "team must be an integer" });
        const table = o.table ?? TABLE;
        const shard = o.shardOf(team);
        const lease = yield* Effect.acquireRelease(
          o.catalog.request("POST", "/slate/leases", { namespace: NAMESPACE, table, ttlMs: 10 * 60_000 }).pipe(
            Effect.flatMap((l) => (l.status === 200 ? Effect.succeed(l.json as { id: string; snapshotId: number | null; metadataLocation: string }) : Effect.fail(new QueryError({ message: `query lease: ${l.status} ${JSON.stringify(l.json)}` })))),
          ),
          (l) => Effect.ignore(o.catalog.request("POST", "/slate/leases/release", { namespace: NAMESPACE, table, id: l.id })),
        );
        const minSeq = Math.max(0, ...receipts.filter((r) => r.shard === shard).map((r) => r.seq));
        const pin = yield* Effect.acquireRelease(o.tail.pin(shard, minSeq || undefined), (p) => Effect.ignore(o.tail.release(shard, p.id)));
        const mdBytes = yield* o.store.get(o.keyFor(lease.metadataLocation));
        if (!mdBytes) return yield* new QueryError({ message: "pinned metadata missing" });
        const md = JSON.parse(fromUtf8(mdBytes));
        const W = shardWatermark(md, shard);
        const upTo = Math.min(W, pin.seq);
        // ---- cold: the pinned snapshot's files, pruned by team bounds (lake-compute reads them) ----
        const files = lease.snapshotId === null ? [] : yield* o.appender.liveFiles({ ...md, "current-snapshot-id": lease.snapshotId });
        const relevant = files.filter((f) => {
          const lo = int4(f.lower.get(TEAM_FIELD_ID));
          const hi = int4(f.upper.get(TEAM_FIELD_ID));
          return lo === null || hi === null || (lo <= team && team <= hi);
        });
        // ---- tail: (W, cut] from the DB, this team's event keys only ----
        const tail: Record<string, unknown>[] = [];
        let after: Uint8Array | undefined;
        while (pin.seq > W) {
          const page = yield* o.tail.changes(shard, { from: W + 1, to: pin.seq, prefix: utf8(teamEventPrefix(team)), ...(after ? { after } : {}), limit: 5000 });
          for (const it of page.items) {
            if (!it.value) continue;
            const r = JSON.parse(fromUtf8(it.value));
            tail.push({ ...r, timestamp: Number(r.timestamp) * 1000, _shard: shard, _seq: it.seq }); // Iceberg units: µs
          }
          if (!page.more || !page.items.length) break;
          after = page.items[page.items.length - 1]!.key;
        }
        const ident = o.identity ? yield* o.identity.overrides(team) : { rows: [], watermark: null };
        const view = `CREATE VIEW events AS
        SELECT e.*, COALESCE(o.person_id, 'person:' || e.distinct_id) AS person_id FROM (
          SELECT * FROM cold_events WHERE team_id = ${team} AND _shard = ${shard} AND _seq <= ${upTo}
          UNION ALL SELECT * FROM tail_events WHERE _seq > ${W} AND _seq <= ${pin.seq}
        ) e LEFT JOIN person_overrides o ON e.distinct_id = o.distinct_id`;
        const r = yield* o.compute.query(
          sql,
          [
            { name: "cold_events", schema: SOURCE_SCHEMA, parquetPaths: relevant.map((f) => f.path), parquetSizes: relevant.map((f) => f.bytes) },
            { name: "tail_events", schema: SOURCE_SCHEMA, rows: tail },
            { name: "person_overrides", schema: OVERRIDES_SCHEMA, rows: ident.rows },
          ],
          [view, ...setup],
        );
        return {
          columns: r.columns,
          rows: r.rows,
          cuts: [{ shard, watermark: W, cut: pin.seq, tailRows: tail.length }],
          snapshotId: lease.snapshotId,
          coldFiles: relevant.length,
          coldFilesPruned: files.length - relevant.length,
          coldBytes: relevant.reduce((a, f) => a + f.bytes, 0),
          compute: { ms: Math.round(r.stats.ms), s3Requests: r.stats.io.getRequests + r.stats.io.headRequests, s3Bytes: r.stats.io.getBytes },
          identity: { overrides: ident.rows.length, watermark: ident.watermark },
        };
      }),
    );
  }
}

/** The engine surface engineTailPort needs (a ShardEngine). */
interface TailEngine {
  createSnapshot(ttl?: number, minSeq?: number): Effect.Effect<{ id: string; seq: number }, SlateError>;
  releaseSnapshot(id: string): Effect.Effect<unknown, SlateError>;
  changes(o: { from: number; to: number; prefix?: Uint8Array; after?: Uint8Array; limit?: number }): Effect.Effect<{ items: { key: Uint8Array; value: Uint8Array | null; seq: number }[]; more: boolean }, SlateError>;
}
/** TailPort over in-process engines (tests, Node tools). */
export function engineTailPort(engines: TailEngine[]): TailPort {
  return {
    pin: (shard, minSeq) => engines[shard]!.createSnapshot(5 * 60_000, minSeq),
    release: (shard, id) => engines[shard]!.releaseSnapshot(id),
    changes: (shard, o) => engines[shard]!.changes(o),
  };
}
