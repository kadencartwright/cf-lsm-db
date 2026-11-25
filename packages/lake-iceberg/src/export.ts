/**
 * Generic change-cursor → Iceberg exporter. Knows nothing about the rows: the
 * caller maps DB versions to columns. Runs in Node, a Durable Object, or a Queue
 * consumer — anywhere with object-store access and a cursor port.
 *
 *  0. reconcile: if the table's committed watermark for this shard is ahead of
 *     the DB cursor (a crash after the catalog commit), advance the cursor to it
 *  1. plan = next contiguous flushed seq range after the DB cursor (bounded: maxSeqs)
 *  2. read the range's versions straight from the DB's immutable tables
 *  3. IcebergAppender.append(...) with slate.shard / seq_from / seq_to: the
 *     catalog guard accepts each range exactly once, whatever retries race
 *  4. advance the DB cursor (durable, in the DB's commit chain)
 *
 * The DB never deletes data because a cursor advanced; eviction is a separate,
 * opt-in retention policy the application installs.
 */
import { type ConsumerPlan, type ObjectStore, readChanges, type Version } from "@slate/lsm-r2-db";
import type { AppendOptions, AppendResult, IcebergAppender } from "./iceberg.ts";
import type { CellValue } from "./parquet.ts";

/** How the exporter talks to one shard's cursor (direct engine calls or owner RPC). */
export interface CursorPort {
  shard: number;
  name: string;
  plan(maxSeqs: number): Promise<ConsumerPlan | null>;
  advance(from: number, upTo: number, ref: string): Promise<{ seq: number }>;
  /** Current cursor seq (for reconciliation). */
  cursor(): Promise<number>;
}

export interface ExportOptions {
  maxSeqs?: number;
  /** Map versions (tombstones included; skip them if irrelevant) to columns. */
  toColumns: (versions: Version[], plan: ConsumerPlan) => Record<string, CellValue[]>;
  append?: Omit<AppendOptions, "snapshotProperties">;
  /** Test hook: commit to the catalog but "crash" before advancing the cursor. */
  skipAdvance?: boolean;
}

export interface ExportResult {
  shard: number;
  from: number;
  upTo: number;
  versions: number;
  tables: number;
  append: AppendResult | null;
  cursor: number;
  reconciledFrom?: number;
}

/** Committed watermark for a shard from table metadata (set atomically by the catalog guard). */
export function shardWatermark(md: { properties?: Record<string, string> } | null | undefined, shard: number): number {
  return Number(md?.properties?.[`slate.export.shard.${shard}`] ?? 0);
}

export async function exportOnce(port: CursorPort, store: ObjectStore, appender: IcebergAppender, o: ExportOptions): Promise<ExportResult | null> {
  // 0. reconcile a lost cursor advance
  let reconciledFrom: number | undefined;
  const md = (await appender.catalogTable())?.metadata;
  const w = shardWatermark(md, port.shard);
  const cur = await port.cursor();
  if (w > cur) {
    await port.advance(cur + 1, w, `reconciled:${md?.["current-snapshot-id"] ?? ""}`);
    reconciledFrom = cur;
  }
  // 1-2
  const plan = await port.plan(o.maxSeqs ?? 50_000);
  if (!plan) return reconciledFrom === undefined ? null : { shard: port.shard, from: reconciledFrom + 1, upTo: w, versions: 0, tables: 0, append: null, cursor: w, reconciledFrom };
  const versions: Version[] = [];
  for await (const v of readChanges(store, plan)) versions.push(v);
  // 3
  const append = await appender.append(o.toColumns(versions, plan), {
    ...o.append,
    snapshotProperties: { "slate.shard": String(plan.shard), "slate.seq_from": String(plan.from), "slate.seq_to": String(plan.upTo) },
  });
  // 4
  const cursor = o.skipAdvance ? plan.from - 1 : (await port.advance(plan.from, plan.upTo, append.snapshotId ?? "already-committed")).seq;
  return { shard: plan.shard, from: plan.from, upTo: plan.upTo, versions: versions.length, tables: plan.tables.length, append, cursor, reconciledFrom };
}
