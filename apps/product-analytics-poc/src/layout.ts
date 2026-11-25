/**
 * LayoutCompactor Durable Object (one per table): keeps the events table's
 * layout healthy without any manual step.
 *
 *  - Alarm every COMPACT_INTERVAL_MS (default 10 min) while lake-compute is configured.
 *  - compactTable: partitions with ≥ COMPACT_MIN_FILES small files are rewritten by
 *    lake-compute (Rust: read, sort by (team_id, timestamp), write) and committed
 *    here as Iceberg `replace` snapshots (same fencing as every commit).
 *  - Then catalog maintenance: expire snapshots past the table's retention, remove
 *    unreachable files past the orphan grace. Both honor query leases.
 *  - Only bookkeeping (last run, last error) is stored locally.
 */
import { DurableObject } from "cloudflare:workers";
import { compactTable, type CompactionRun } from "@slate/lake-iceberg";
import { describeCause, doStorage, singleFlight } from "@slate/lsm-r2-db/cloudflare";
import { Effect } from "effect";
import { computeConfigured, computeFor, lakeHandles } from "./lake-env.ts";
import { EVENTS_SORT, NAMESPACE, TABLE } from "./schema.ts";
import type { AnalyticsEnv } from "./worker.ts";

interface Book {
  runs: number;
  lastRun: (CompactionRun & { at: number; maintenance?: unknown }) | null;
  lastError: string | null;
}
type RunResult = { ok: true; run: NonNullable<Book["lastRun"]> } | { ok: false; error: string };
const emptyBook = (): Book => ({ runs: 0, lastRun: null, lastError: null });

export class LayoutCompactor extends DurableObject<AnalyticsEnv> {
  private readonly storage = doStorage(this.ctx);
  private readonly flight = singleFlight<RunResult>();

  private interval() {
    return Number(this.env.COMPACT_INTERVAL_MS ?? 600_000);
  }

  /** Make sure the periodic alarm is armed (idempotent). */
  ensureScheduled() {
    return Effect.runPromise(
      Effect.gen({ self: this }, function* () {
        if (!computeConfigured(this.env)) return false;
        if ((yield* this.storage.getAlarm) === null) yield* this.storage.setAlarm(Date.now() + this.interval());
        return true;
      }),
    );
  }

  override alarm() {
    return Effect.runPromise(
      Effect.gen({ self: this }, function* () {
        yield* this.runOnce({});
        if (computeConfigured(this.env)) yield* this.storage.setAlarm(Date.now() + this.interval());
      }),
    );
  }

  /** One compaction + maintenance pass (also callable by admins). */
  run(o: { maintenance?: boolean } = {}) {
    return Effect.runPromise(this.runOnce(o));
  }

  private runOnce(o: { maintenance?: boolean }) {
    return this.flight(
      Effect.gen({ self: this }, function* () {
        const book = (yield* this.storage.get<Book>("book")) ?? emptyBook();
        const r = yield* Effect.result(this.pass(o));
        if (r._tag === "Success") {
          book.runs++;
          book.lastRun = r.success;
          book.lastError = r.success.partitions.find((p) => p.error)?.error ?? null;
        } else book.lastError = describeCause(r.failure);
        yield* this.storage.put("book", book);
        return r._tag === "Success" ? ({ ok: true, run: r.success } as const) : ({ ok: false, error: book.lastError! } as const);
      }),
    );
  }

  private pass(o: { maintenance?: boolean }) {
    return Effect.gen({ self: this }, function* () {
      const env = this.env;
      const { appender, catalog } = yield* lakeHandles(env, env.COMPACTOR_CLIENT_ID ? { clientId: env.COMPACTOR_CLIENT_ID, clientSecret: env.COMPACTOR_CLIENT_SECRET ?? "" } : undefined);
      const compute = yield* computeFor(env);
      // Passes of ≤ 8 partitions until nothing qualifies (bounded: 16 passes per run; the alarm continues later).
      const run: CompactionRun = { planned: 0, partitions: [], ms: 0 };
      const t0 = Date.now();
      for (let pass = 0; pass < 16; pass++) {
        const r = yield* compactTable(appender, compute, {
          sortBy: EVENTS_SORT,
          minFiles: Number(env.COMPACT_MIN_FILES ?? 8),
          maxRowsPerFile: Number(env.COMPACT_MAX_ROWS_PER_FILE ?? 100_000),
          maxPartitions: 8,
        });
        run.planned += r.planned;
        run.partitions.push(...r.partitions);
        if (r.planned < 8 || r.partitions.some((p) => p.commit !== "committed")) break;
      }
      run.ms = Date.now() - t0;
      let maintenance: unknown;
      if (o.maintenance !== false && run.partitions.some((p) => p.commit === "committed")) {
        const m = (op: string, extra: Record<string, unknown> = {}) => catalog.request("POST", "/slate/maintenance", { op, namespace: NAMESPACE, table: TABLE, ...extra }).pipe(Effect.map((r) => r.json));
        const graceMs = env.COMPACT_FILE_GRACE_MS ? Number(env.COMPACT_FILE_GRACE_MS) : undefined;
        const ageMs = env.COMPACT_SNAPSHOT_AGE_MS ? Number(env.COMPACT_SNAPSHOT_AGE_MS) : undefined;
        maintenance = { expire: yield* m("expire-snapshots", ageMs === undefined ? {} : { maxSnapshotAgeMs: ageMs, minSnapshotsToKeep: 1 }), removeFiles: yield* m("remove-files", graceMs === undefined ? {} : { graceMs }) };
      }
      return { ...run, at: Date.now(), maintenance };
    });
  }

  status() {
    return Effect.runPromise(
      Effect.gen({ self: this }, function* () {
        return { ...((yield* this.storage.get<Book>("book")) ?? emptyBook()), alarmAt: yield* this.storage.getAlarm, computeConfigured: computeConfigured(this.env) };
      }),
    );
  }
}
