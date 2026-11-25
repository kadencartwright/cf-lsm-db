/**
 * Analytics export = the generic lake exporter + this POC's row mapping, table
 * layout and policies. Platform-neutral (used by the ExportCoordinator Durable
 * Object and by the Node loop in scripts/).
 */
import { type CursorPort, exportOnce, type IcebergAppender, type ParquetWriterFn, type RestCatalogClient } from "@slate/lake-iceberg";
import type { ObjectStoreShape, ShardEngine, SlateError } from "@slate/lsm-r2-db";
import { Effect } from "effect";
import { toColumns, versionsToRows } from "./events.ts";
import { EVENTS_PROPERTIES, EVENTS_SCHEMA, EVENTS_SORT, EVENTS_SPEC, EXPORT_CURSOR, NAMESPACE, TABLE } from "./schema.ts";

export interface ExportTuning {
  /** Max seqs per export job: bounds memory (rows held in JS + wasm) and commit size. */
  maxSeqs: number;
  maxRowsPerFile: number;
  rowGroupRows: number;
}
export const defaultTuning: ExportTuning = { maxSeqs: 20_000, maxRowsPerFile: 250_000, rowGroupRows: 16_384 };

export const ensureEventsTable = (cat: RestCatalogClient, table = TABLE) =>
  Effect.gen(function* () {
    yield* cat.ensureNamespace(NAMESPACE);
    if (!(yield* cat.loadTable(NAMESPACE, table))) yield* cat.createTable(NAMESPACE, { name: table, schema: EVENTS_SCHEMA, "partition-spec": EVENTS_SPEC, properties: EVENTS_PROPERTIES });
  });

/** One bounded export step for one shard (reconcile → plan → read → append → advance). */
export function exportEvents<E>(port: CursorPort<E>, store: ObjectStoreShape, appender: IcebergAppender, o: { writer?: ParquetWriterFn; tuning?: Partial<ExportTuning>; skipAdvance?: boolean } = {}) {
  const t = { ...defaultTuning, ...o.tuning };
  return exportOnce(port, store, appender, {
    maxSeqs: t.maxSeqs,
    toColumns: (versions, plan) => toColumns(versionsToRows(versions, plan.shard)),
    append: { sortBy: EVENTS_SORT, writer: o.writer, maxRowsPerFile: t.maxRowsPerFile, rowGroupRows: t.rowGroupRows },
    skipAdvance: o.skipAdvance,
  });
}

/** Cursor port over an in-process engine (Node loop, tests). */
export function engineCursorPort(e: ShardEngine, name = EXPORT_CURSOR): CursorPort<SlateError> {
  const registered = Effect.suspend(() => (e.state.cursors[name] ? Effect.void : Effect.asVoid(e.registerCursor(name, { from: 0 }))));
  return {
    shard: e.shard,
    name,
    plan: (maxSeqs) => registered.pipe(Effect.andThen(Effect.suspend(() => e.consumerPlan(name, maxSeqs)))),
    advance: (from, upTo, ref) => e.advanceCursor(name, from, upTo, ref),
    cursor: () => registered.pipe(Effect.map(() => e.state.cursors[name]!.seq)),
  };
}
