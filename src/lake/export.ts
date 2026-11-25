/**
 * Export a shard's flushed, not-yet-exported seq range to an Iceberg table —
 * pure TypeScript, runs in Node, a Durable Object, or a Queue consumer.
 *
 * 1. plan = engine.planExport()          (contiguous range after the chain's exported watermark)
 * 2. read versions in the range from the plan's SSTs (1 MiB ranged read-ahead)
 * 3. IcebergAppender.append(...)          (exactly-once via seq-range properties + catalog guard)
 * 4. engine.recordExport(from, upTo, snapshotId)  (watermark into the R2 commit chain)
 *
 * A crash between 3 and 4 is safe: the rerun sees the range already committed
 * in the catalog and only records it.
 */
import { fromUtf8 } from "../core/bytes.ts";
import type { ShardEngine } from "../core/engine.ts";
import type { ObjectStore } from "../core/store.ts";
import { RangeCache, TableReader } from "../core/tables.ts";
import type { EventRow } from "./events.ts";
import { toColumns } from "./events.ts";
import type { AppendResult, IcebergAppender } from "./iceberg.ts";
import type { ParquetWriterFn } from "./parquet.ts";

export interface ExportResult {
  shard: number;
  from: number;
  upTo: number;
  rows: number;
  tables: number;
  append: AppendResult | null;
  exportedSeq: number;
}

export async function readExportRows(store: ObjectStore, plan: NonNullable<ReturnType<ShardEngine["planExport"]>>) {
  const reader = new TableReader(store, new RangeCache(0));
  const rows: (EventRow & { _shard: number; _seq: number })[] = [];
  for (const t of plan.tables)
    for await (const v of reader.iterate(t, undefined, undefined, 1 << 20)) {
      if (v.seq < plan.from || v.seq > plan.upTo || v.value === null) continue;
      rows.push({ ...(JSON.parse(fromUtf8(v.value)) as EventRow), _shard: plan.shard, _seq: v.seq });
    }
  return rows;
}

export async function exportShard(engine: ShardEngine, store: ObjectStore, appender: IcebergAppender, opts: { maxSeqs?: number; skipRecord?: boolean; writer?: ParquetWriterFn } = {}): Promise<ExportResult | null> {
  const plan = engine.planExport(opts.maxSeqs);
  if (!plan) return null;
  const rows = await readExportRows(store, plan);
  const append = await appender.append(toColumns(rows), {
    snapshotProperties: { "slate.shard": String(plan.shard), "slate.seq_from": String(plan.from), "slate.seq_to": String(plan.upTo) },
    sortBy: ["team_id", "timestamp"],
    writer: opts.writer,
  });
  if (!opts.skipRecord) await engine.recordExport(plan.from, plan.upTo, append.snapshotId ?? "already-committed");
  return { shard: plan.shard, from: plan.from, upTo: plan.upTo, rows: rows.length, tables: plan.tables.length, append, exportedSeq: engine.state.exportedSeq ?? 0 };
}
