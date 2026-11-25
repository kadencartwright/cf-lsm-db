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
import { computeConfigured, computeFor, lakeHandles } from "./lake-env.ts";
import { EVENTS_SORT, NAMESPACE, TABLE } from "./schema.ts";
import type { AnalyticsEnv } from "./worker.ts";

interface Book {
  runs: number;
  lastRun: (CompactionRun & { at: number; maintenance?: unknown }) | null;
  lastError: string | null;
}

export class LayoutCompactor extends DurableObject<AnalyticsEnv> {
  private running: Promise<unknown> | null = null;

  private interval() {
    return Number(this.env.COMPACT_INTERVAL_MS ?? 600_000);
  }

  /** Make sure the periodic alarm is armed (idempotent). */
  async ensureScheduled() {
    if (!computeConfigured(this.env)) return false;
    if ((await this.ctx.storage.getAlarm()) === null) await this.ctx.storage.setAlarm(Date.now() + this.interval());
    return true;
  }

  override async alarm() {
    await this.run().catch(() => undefined);
    if (computeConfigured(this.env)) await this.ctx.storage.setAlarm(Date.now() + this.interval());
  }

  /** One compaction + maintenance pass (also callable by admins). */
  run(o: { maintenance?: boolean } = {}) {
    this.running ??= this.doRun(o).finally(() => (this.running = null));
    return this.running as ReturnType<LayoutCompactor["doRun"]>;
  }

  private async doRun(o: { maintenance?: boolean }) {
    const book = (await this.ctx.storage.get<Book>("book")) ?? { runs: 0, lastRun: null, lastError: null };
    try {
      const { appender, catalog } = lakeHandles(this.env, this.env.COMPACTOR_CLIENT_ID ? { clientId: this.env.COMPACTOR_CLIENT_ID, clientSecret: this.env.COMPACTOR_CLIENT_SECRET ?? "" } : undefined);
      // Passes of ≤ 8 partitions until nothing qualifies (bounded: 16 passes per run; the alarm continues later).
      const run: CompactionRun = { planned: 0, partitions: [], ms: 0 };
      const t0 = Date.now();
      for (let pass = 0; pass < 16; pass++) {
        const r = await compactTable(appender, computeFor(this.env), {
          sortBy: EVENTS_SORT,
          minFiles: Number(this.env.COMPACT_MIN_FILES ?? 8),
          maxRowsPerFile: Number(this.env.COMPACT_MAX_ROWS_PER_FILE ?? 100_000),
          maxPartitions: 8,
        });
        run.planned += r.planned;
        run.partitions.push(...r.partitions);
        if (r.planned < 8 || r.partitions.some((p) => p.commit !== "committed")) break;
      }
      run.ms = Date.now() - t0;
      let maintenance: unknown;
      if (o.maintenance !== false && run.partitions.some((p) => p.commit === "committed")) {
        const m = (op: string, extra: Record<string, unknown> = {}) => catalog.request("POST", "/slate/maintenance", { op, namespace: NAMESPACE, table: TABLE, ...extra }).then((r) => r.json);
        const graceMs = this.env.COMPACT_FILE_GRACE_MS ? Number(this.env.COMPACT_FILE_GRACE_MS) : undefined;
        const ageMs = this.env.COMPACT_SNAPSHOT_AGE_MS ? Number(this.env.COMPACT_SNAPSHOT_AGE_MS) : undefined;
        maintenance = { expire: await m("expire-snapshots", ageMs === undefined ? {} : { maxSnapshotAgeMs: ageMs, minSnapshotsToKeep: 1 }), removeFiles: await m("remove-files", graceMs === undefined ? {} : { graceMs }) };
      }
      book.runs++;
      book.lastRun = { ...run, at: Date.now(), maintenance };
      book.lastError = run.partitions.find((p) => p.error)?.error ?? null;
      await this.ctx.storage.put("book", book);
      return book.lastRun;
    } catch (x) {
      book.lastError = String((x as Error)?.stack ?? x).slice(0, 2000);
      await this.ctx.storage.put("book", book);
      throw x;
    }
  }

  async status() {
    return { ...((await this.ctx.storage.get<Book>("book")) ?? { runs: 0, lastRun: null, lastError: null }), alarmAt: await this.ctx.storage.getAlarm(), computeConfigured: computeConfigured(this.env) };
  }
}
