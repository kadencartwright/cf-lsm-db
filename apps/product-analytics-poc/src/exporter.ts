/**
 * Analytics export = the generic lake exporter + this POC's row mapping, table
 * layout and policies. Platform-neutral (used by the ExportCoordinator Durable
 * Object and by the Node loop in scripts/).
 */
import { type CursorPort, exportOnce, type IcebergAppender, type ParquetWriterFn, type RestCatalogClient } from "@slate/lake-iceberg";
import type { ObjectStore, ShardEngine } from "@slate/lsm-r2-db";
import { toColumns, versionsToRows } from "./events.ts";
import { EVENTS_PROPERTIES, EVENTS_SCHEMA, EVENTS_SORT, EVENTS_SPEC, EXPORT_CURSOR, NAMESPACE, TABLE } from "./schema.ts";

export interface ExportTuning {
  /** Max seqs per export job: bounds memory (rows held in JS + wasm) and commit size. */
  maxSeqs: number;
  maxRowsPerFile: number;
  rowGroupRows: number;
}
export const defaultTuning: ExportTuning = { maxSeqs: 20_000, maxRowsPerFile: 250_000, rowGroupRows: 16_384 };

export async function ensureEventsTable(cat: RestCatalogClient, table = TABLE) {
  await cat.ensureNamespace(NAMESPACE);
  if (!(await cat.loadTable(NAMESPACE, table))) await cat.createTable(NAMESPACE, { name: table, schema: EVENTS_SCHEMA, "partition-spec": EVENTS_SPEC, properties: EVENTS_PROPERTIES });
}

/** One bounded export step for one shard (reconcile → plan → read → append → advance). */
export function exportEvents(port: CursorPort, store: ObjectStore, appender: IcebergAppender, o: { writer?: ParquetWriterFn; tuning?: Partial<ExportTuning>; skipAdvance?: boolean } = {}) {
  const t = { ...defaultTuning, ...o.tuning };
  return exportOnce(port, store, appender, {
    maxSeqs: t.maxSeqs,
    toColumns: (versions, plan) => toColumns(versionsToRows(versions, plan.shard)),
    append: { sortBy: EVENTS_SORT, writer: o.writer, maxRowsPerFile: t.maxRowsPerFile, rowGroupRows: t.rowGroupRows },
    skipAdvance: o.skipAdvance,
  });
}

/** Cursor port over an in-process engine (Node loop, tests). */
export function engineCursorPort(e: ShardEngine, name = EXPORT_CURSOR): CursorPort {
  return {
    shard: e.shard,
    name,
    plan: async (maxSeqs) => {
      if (!e.state.cursors[name]) await e.registerCursor(name, { from: 0 });
      return e.consumerPlan(name, maxSeqs);
    },
    advance: (from, upTo, ref) => e.advanceCursor(name, from, upTo, ref),
    cursor: async () => {
      if (!e.state.cursors[name]) await e.registerCursor(name, { from: 0 });
      return e.state.cursors[name]!.seq;
    },
  };
}
