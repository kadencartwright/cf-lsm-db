/**
 * DB → Iceberg. The Iceberg table is a projection of the DB rows, partitioned
 * by `_bucket` (identity). For each batch of DB changes (delivered in commit
 * order by the ViewRunner), every touched bucket is rebuilt from the CURRENT DB
 * rows and swapped in with one Iceberg `overwrite` commit per table:
 *
 *  - idempotent: a replay (crash, lost cursor) rebuilds the same buckets from the
 *    same or newer rows; the result only depends on the DB state;
 *  - consistent: each commit replaces whole buckets, so a reader of any snapshot
 *    sees every bucket as of some DB state, never a half-applied change;
 *  - deletes need no delete files: a deleted row is simply absent from its rebuilt bucket.
 *
 * Cost: a change rewrites its whole bucket (rows / BUCKETS rows). Fine for SaaS
 * dimension tables; large fact tables would use append + equality deletes instead.
 */
import { IcebergAppender, type LakeIoError, type RestCatalogClient } from "@slate/lake-iceberg";
import { fromUtf8, type ObjectStoreShape, type SlateError, utf8, type Version } from "@slate/lsm-r2-db";
import { Effect } from "effect";
import { bucketPrefix, domain, icebergSchema, icebergSpec, icebergTable, NAMESPACE, parseRowKey, type TableDef, toColumns } from "./tables.ts";

/** Read access to the latest DB rows (a ViewReader in the Worker). */
export interface RowReader {
  scan(prefix: Uint8Array): Effect.Effect<{ key: Uint8Array; value: Uint8Array }[], SlateError>;
}

export interface Lake {
  catalog: RestCatalogClient;
  store: ObjectStoreShape;
  keyFor: (uri: string) => string;
}

export interface Projected {
  table: string;
  buckets: number[];
  rows: number;
  filesRemoved: number;
  filesAdded: number;
  snapshotId: string | null;
}

/** Create the namespace and the table's Iceberg table if missing. */
export const ensureIcebergTable = (cat: RestCatalogClient, t: TableDef) =>
  Effect.gen(function* () {
    yield* cat.ensureNamespace(NAMESPACE);
    if (!(yield* cat.loadTable(NAMESPACE, icebergTable(t)))) yield* cat.createTable(NAMESPACE, { name: icebergTable(t), schema: icebergSchema(t), "partition-spec": icebergSpec(t) });
  });

/** Rebuild `buckets` of table `t` from the DB rows, as one overwrite commit. */
export const projectBuckets = (t: TableDef, buckets: number[], asOfSeq: number, read: RowReader, lake: Lake): Effect.Effect<Projected, LakeIoError | SlateError> =>
  Effect.gen(function* () {
    yield* ensureIcebergTable(lake.catalog, t);
    const appender = new IcebergAppender(lake.store, lake.keyFor, lake.catalog, NAMESPACE, icebergTable(t));
    const md = (yield* appender.catalogTable())!.metadata;
    const touched = new Set(buckets);
    const live = (yield* appender.liveFiles(md)).filter((f) => touched.has(Number(f.partition._bucket)));
    const rows: { row: Record<string, unknown>; seq: number; bucket: number }[] = [];
    for (const b of [...touched].sort((x, y) => x - y)) {
      for (const it of yield* read.scan(utf8(bucketPrefix(t, b)))) rows.push({ row: JSON.parse(fromUtf8(it.value)), seq: asOfSeq, bucket: b });
    }
    const r = yield* appender.overwrite(
      live.map((f) => f.path),
      toColumns(t, rows),
      { sortBy: [t.pk], snapshotProperties: { "wh.domain": domain(t), "wh.as_of_seq": String(asOfSeq), "wh.buckets": [...touched].join(",") } },
    );
    return { table: icebergTable(t), buckets: [...touched], rows: rows.length, filesRemoved: live.length, filesAdded: r.files, snapshotId: r.snapshotId };
  });

/** The tables a batch of DB changes touches: domain → buckets (checkpoints and view markers ignored). */
export function touchedBuckets(batch: readonly Pick<Version, "key">[]) {
  const out = new Map<string, Set<number>>();
  for (const v of batch) {
    const k = parseRowKey(fromUtf8(v.key));
    if (!k) continue;
    let s = out.get(k.domain);
    if (!s) out.set(k.domain, (s = new Set()));
    s.add(k.bucket);
  }
  return out;
}

/** Project one ViewRunner batch: every touched table, one commit each. */
export const projectBatch = (batch: readonly Version[], tables: ReadonlyMap<string, TableDef>, read: RowReader, lake: Lake) =>
  Effect.gen(function* () {
    const asOf = batch.reduce((m, v) => Math.max(m, v.seq), 0);
    const out: Projected[] = [];
    for (const [d, buckets] of touchedBuckets(batch)) {
      const t = tables.get(d);
      if (t) out.push(yield* projectBuckets(t, [...buckets], asOf, read, lake));
    }
    return out;
  });
