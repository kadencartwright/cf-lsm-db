/**
 * The ShardOwner's persistent range tier (seam A) on its own Durable Object
 * SQLite: a rebuildable cache table beside the control-state `meta` table. R2
 * stays the only authority; the table can be wiped at any time.
 *
 * Reads (`getSync`) are synchronous SELECTs and never write. Offered bytes go into
 * a bounded, deduplicated in-memory queue (lost on restart; excess is dropped,
 * never backpressuring the engine) and are written in bounded batches by one of
 * two schedules:
 *   - "background": a fiber `flushDelayMs` after the first queued entry;
 *   - "alarm": the object's (shared) maintenance alarm is armed for
 *     `flushDelayMs`, and the alarm handler writes a batch before maintenance.
 * Either way the writes are ordinary SQL writes: `sql.exec` has no unconfirmed
 * option, so they are subject to the object's output gate like any other write.
 *
 * EXPERIMENTAL (benchmarking only, pending D3/D4): admission (`admit`: which
 * read intents are kept) and eviction (FIFO by insertion when over `capBytes`).
 * Off unless configured (`SLATE_RANGE_CACHE`, or the test hook).
 */
import { Effect, Fiber } from "effect";
import type { ImmutableRange, LocalRangeTier, ReadIntent, SyncProbe } from "../core/ranges.ts";

export interface RangeCacheConfig {
  enabled: boolean;
  schedule: "alarm" | "background";
  syncProbe: SyncProbe;
  /** EXPERIMENTAL admission: intents whose ranges are kept. */
  admit: ReadIntent[];
  /** EXPERIMENTAL eviction: oldest-inserted first once the table exceeds this. */
  capBytes: number;
  /** In-memory queue bounds (entries beyond them are dropped). */
  queueBytes: number;
  queueEntries: number;
  /** One write batch (one transaction). Time cannot bound it: the clock does not advance inside synchronous code in workerd. */
  batchEntries: number;
  batchBytes: number;
  flushDelayMs: number;
  /** Ranges larger than this are never kept (SQLite rows are limited to 8 MB). */
  maxEntryBytes: number;
}

export const defaultRangeCacheConfig: RangeCacheConfig = {
  enabled: false,
  schedule: "alarm",
  syncProbe: "none",
  admit: ["point"],
  capBytes: 256 << 20,
  queueBytes: 4 << 20,
  queueEntries: 4096,
  batchEntries: 256,
  batchBytes: 1 << 20,
  flushDelayMs: 1000,
  maxEntryBytes: 1 << 20,
};

export const rangeCacheConfigFromEnv = (raw: string | undefined, over: Partial<RangeCacheConfig> = {}): RangeCacheConfig => ({ ...defaultRangeCacheConfig, ...(raw ? (JSON.parse(raw) as Partial<RangeCacheConfig>) : {}), ...over });

export interface RangeCacheStats {
  hits: number;
  misses: number;
  /** Offers: queued, already queued, not admitted, too large, dropped (queue full). */
  queued: number;
  deduped: number;
  notAdmitted: number;
  tooLarge: number;
  dropped: number;
  flushes: number;
  rowsWritten: number;
  rowsRead: number;
  bytesWritten: number;
  evicted: number;
  deletes: number;
  errors: number;
  lastError: string | null;
  /** Offer → committed, ms (recent samples). */
  lagP50: number;
  lagP99: number;
  lagMax: number;
  pendingEntries: number;
  pendingBytes: number;
  tableBytes: number;
  tableEntries: number;
  armRequests: number;
}

const SCHEMA = [
  // rowid order = insertion order (FIFO eviction without a second index).
  "CREATE TABLE IF NOT EXISTS range_cache (id TEXT NOT NULL UNIQUE, n INTEGER NOT NULL, b BLOB NOT NULL)",
  "CREATE TABLE IF NOT EXISTS range_cache_meta (k TEXT PRIMARY KEY, v INTEGER NOT NULL)",
];

interface Pending {
  b: Uint8Array;
  at: number;
}

export class DoRangeTier implements LocalRangeTier {
  private pending = new Map<string, Pending>();
  private pendingBytes = 0;
  private deletes = new Set<string>();
  private lags: number[] = [];
  private timer: Fiber.Fiber<void> | null = null;
  private tableBytes: number;
  private tableEntries: number;
  stats: Omit<RangeCacheStats, "lagP50" | "lagP99" | "lagMax" | "pendingEntries" | "pendingBytes" | "tableBytes" | "tableEntries"> = DoRangeTier.fresh();

  static fresh() {
    return { hits: 0, misses: 0, queued: 0, deduped: 0, notAdmitted: 0, tooLarge: 0, dropped: 0, flushes: 0, rowsWritten: 0, rowsRead: 0, bytesWritten: 0, evicted: 0, deletes: 0, errors: 0, lastError: null as string | null, armRequests: 0 };
  }

  constructor(
    private readonly sql: SqlStorage,
    private readonly transactionSync: <T>(f: () => T) => T,
    readonly cfg: RangeCacheConfig,
    /** Alarm schedule: arm the object's alarm (engine-clock ms). */
    private readonly arm: (at: number) => void,
    private readonly now: () => number = Date.now,
  ) {
    for (const s of SCHEMA) sql.exec(s);
    const m = sql.exec<{ k: string; v: number }>("SELECT k, v FROM range_cache_meta").toArray();
    this.tableBytes = m.find((r) => r.k === "bytes")?.v ?? 0;
    this.tableEntries = m.find((r) => r.k === "entries")?.v ?? 0;
  }

  // ---- LocalRangeTier ----

  getSync(id: string): Uint8Array | undefined {
    const p = this.pending.get(id);
    if (p) return p.b; // queued (verified), not yet written
    if (this.deletes.has(id)) return undefined; // known bad, not yet deleted
    const c = this.sql.exec<{ b: ArrayBuffer }>("SELECT b FROM range_cache WHERE id = ?", id);
    const row = c.next();
    this.stats.rowsRead += c.rowsRead;
    if (row.done) {
      this.stats.misses++;
      return undefined;
    }
    this.stats.hits++;
    return new Uint8Array(row.value.b);
  }

  offer(id: string, bytes: Uint8Array, r: ImmutableRange): void {
    if (!this.cfg.admit.includes(r.intent)) return void this.stats.notAdmitted++;
    if (bytes.length > this.cfg.maxEntryBytes) return void this.stats.tooLarge++;
    if (this.pending.has(id)) return void this.stats.deduped++;
    if (this.pending.size >= this.cfg.queueEntries || this.pendingBytes + bytes.length > this.cfg.queueBytes) return void this.stats.dropped++;
    // A pending delete stays: the batch deletes the bad row before inserting the new bytes.
    this.pending.set(id, { b: bytes, at: this.now() });
    this.pendingBytes += bytes.length;
    this.stats.queued++;
    this.schedule();
  }

  drop(id: string): void {
    const p = this.pending.get(id);
    if (p) {
      this.pending.delete(id);
      this.pendingBytes -= p.b.length;
    }
    this.deletes.add(id);
    this.schedule();
  }

  // ---- writing ----

  get hasWork() {
    return this.pending.size > 0 || this.deletes.size > 0;
  }

  private schedule() {
    if (this.cfg.schedule === "alarm") {
      this.stats.armRequests++;
      this.arm(this.now() + this.cfg.flushDelayMs);
      return;
    }
    if (this.timer) return;
    this.timer = Effect.runFork(
      Effect.sleep(this.cfg.flushDelayMs).pipe(
        Effect.andThen(
          Effect.sync(() => {
            this.timer = null;
            this.flushBatch();
            if (this.hasWork) this.schedule();
          }),
        ),
      ),
    );
  }

  /** Write one bounded batch (one transaction). Best-effort: failures are counted, the batch is discarded. */
  flushBatch(): number {
    if (!this.hasWork) return 0;
    const batch: [string, Pending][] = [];
    let bytes = 0;
    for (const e of this.pending) {
      if (batch.length >= this.cfg.batchEntries || (batch.length > 0 && bytes + e[1].b.length > this.cfg.batchBytes)) break;
      batch.push(e);
      bytes += e[1].b.length;
    }
    for (const [id, p] of batch) {
      this.pending.delete(id);
      this.pendingBytes -= p.b.length;
    }
    const deletes = [...this.deletes];
    this.deletes.clear();
    try {
      const w = this.transactionSync(() => {
        let rows = 0;
        let addBytes = 0;
        let addEntries = 0;
        for (const id of deletes) {
          const c = this.sql.exec<{ n: number }>("DELETE FROM range_cache WHERE id = ? RETURNING n", id);
          for (const r of c) {
            addBytes -= r.n;
            addEntries--;
          }
          rows += c.rowsWritten;
        }
        for (const [id, p] of batch) {
          const c = this.sql.exec("INSERT OR IGNORE INTO range_cache (id, n, b) VALUES (?, ?, ?)", id, p.b.length, p.b);
          if (c.rowsWritten > 0) {
            addBytes += p.b.length;
            addEntries++;
          }
          rows += c.rowsWritten;
        }
        let total = this.tableBytes + addBytes;
        let evicted = 0;
        while (total > this.cfg.capBytes) {
          const c = this.sql.exec<{ n: number }>("DELETE FROM range_cache WHERE rowid IN (SELECT rowid FROM range_cache ORDER BY rowid LIMIT 64) RETURNING n");
          let freed = 0;
          for (const r of c) {
            freed += r.n;
            evicted++;
          }
          rows += c.rowsWritten;
          if (freed === 0) break;
          total -= freed;
        }
        const c = this.sql.exec("INSERT INTO range_cache_meta (k, v) VALUES ('bytes', ?), ('entries', ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v", total, this.tableEntries + addEntries - evicted);
        rows += c.rowsWritten;
        return { rows, total, entries: this.tableEntries + addEntries - evicted, evicted, bytes: addBytes };
      });
      this.tableBytes = w.total;
      this.tableEntries = w.entries;
      this.stats.flushes++;
      this.stats.rowsWritten += w.rows;
      this.stats.bytesWritten += Math.max(0, w.bytes);
      this.stats.evicted += w.evicted;
      this.stats.deletes += deletes.length;
      const now = this.now();
      for (const [, p] of batch) this.lags.push(now - p.at);
      if (this.lags.length > 20_000) this.lags = this.lags.slice(-10_000);
    } catch (e) {
      this.stats.errors++;
      this.stats.lastError = String((e as Error)?.message ?? e).slice(0, 500);
    }
    return batch.length;
  }

  /** Everything queued, in bounded batches (tests and the alarm handler's catch-up). */
  flushAll(maxBatches = Number.MAX_SAFE_INTEGER) {
    let n = 0;
    for (let i = 0; i < maxBatches && this.hasWork; i++) n += this.flushBatch();
    return n;
  }

  /** Forget the queue and timer (as a restart would). The table is kept. */
  discardMemory() {
    if (this.timer) Effect.runFork(Fiber.interrupt(this.timer));
    this.timer = null;
    this.pending.clear();
    this.pendingBytes = 0;
    this.deletes.clear();
  }

  /** Delete every cached range (the table is rebuildable). */
  wipe() {
    this.discardMemory();
    this.sql.exec("DELETE FROM range_cache");
    this.sql.exec("DELETE FROM range_cache_meta");
    this.tableBytes = 0;
    this.tableEntries = 0;
  }

  report(): RangeCacheStats {
    const s = [...this.lags].sort((a, b) => a - b);
    const q = (p: number) => (s.length ? s[Math.min(s.length - 1, Math.floor(p * s.length))]! : 0);
    return { ...this.stats, lagP50: q(0.5), lagP99: q(0.99), lagMax: s.length ? s[s.length - 1]! : 0, pendingEntries: this.pending.size, pendingBytes: this.pendingBytes, tableBytes: this.tableBytes, tableEntries: this.tableEntries };
  }

  resetStats() {
    this.stats = DoRangeTier.fresh();
    this.lags = [];
  }
}
