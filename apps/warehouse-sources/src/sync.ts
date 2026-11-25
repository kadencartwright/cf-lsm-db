/**
 * Source → DB. One step pulls one page after the table's checkpoint and writes
 * the page's rows AND the new checkpoint in one atomic batch on the table's
 * ordering domain. So the DB is always a consistent prefix of the source:
 *
 *  - crash before the write: the next step re-reads the old checkpoint and pulls
 *    the same page again (upserts and deletes are idempotent);
 *  - crash after the write (or a lost acknowledgement): the next step reads the
 *    new checkpoint and continues;
 *  - one SyncRunner per table is the single writer of its domain.
 */
import { fromUtf8, type Op, type SlateError, utf8, type WriteReceipt } from "@slate/lsm-r2-db";
import { Effect } from "effect";
import { type Checkpoint, initialCheckpoint, type Source, type SourceError } from "./connector.ts";
import { checkpointKey, domain, rowKey, type TableDef } from "./tables.ts";

/** The DB operations a sync needs (a shard client in the Worker, an engine in tests). */
export interface SyncPort {
  get(key: Uint8Array): Effect.Effect<{ value: Uint8Array | null }, SlateError>;
  write(ops: Op[]): Effect.Effect<WriteReceipt, SlateError>;
}

export interface SyncStep {
  table: string;
  upserts: number;
  deletes: number;
  /** null when nothing changed (no write). */
  seq: number | null;
  checkpoint: Checkpoint;
  more: boolean;
  requests: number;
  retries: number;
}

export const readCheckpoint = (t: TableDef, db: SyncPort) =>
  db.get(utf8(checkpointKey(t))).pipe(Effect.map((r) => (r.value ? (JSON.parse(fromUtf8(r.value)) as Checkpoint) : initialCheckpoint)));

/** One bounded step for one table. */
export const syncStep = (t: TableDef, source: Source, db: SyncPort): Effect.Effect<SyncStep, SourceError | SlateError> =>
  Effect.gen(function* () {
    const ck = yield* readCheckpoint(t, db);
    const page = yield* source.nextPage(t.resource, ck);
    const unchanged = !page.upserts.length && !page.deletes.length && JSON.stringify(page.next) === JSON.stringify(ck);
    const base = { table: domain(t), upserts: page.upserts.length, deletes: page.deletes.length, checkpoint: page.next, more: page.more, requests: page.requests, retries: page.retries };
    if (unchanged) return { ...base, seq: null };
    const ops: Op[] = [
      ...page.upserts.map((o): Op => ({ kind: "put", key: utf8(rowKey(t, String(o[t.pk]))), value: utf8(JSON.stringify(o)) })),
      ...page.deletes.map((pk): Op => ({ kind: "del", key: utf8(rowKey(t, pk)) })),
      { kind: "put", key: utf8(checkpointKey(t)), value: utf8(JSON.stringify(page.next)) },
    ];
    const receipt = yield* db.write(ops);
    return { ...base, seq: receipt.seq };
  });

/** Steps until caught up (bounded). */
export const syncAll = (t: TableDef, source: Source, db: SyncPort, maxSteps = 1000) =>
  Effect.gen(function* () {
    const steps: SyncStep[] = [];
    for (let i = 0; i < maxSteps; i++) {
      const s = yield* syncStep(t, source, db);
      steps.push(s);
      if (!s.more) break;
    }
    return steps;
  });
