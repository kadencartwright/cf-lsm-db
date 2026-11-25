/**
 * The ShardOwner's persistent range tier (seam A) on its own Durable Object
 * SQLite: rebuildable cache tables beside the control-state `meta` table. R2
 * stays the only authority; the tables can be wiped at any time. Off unless
 * configured (`SLATE_RANGE_CACHE`, or the test hook). Which ranges are offered is
 * decided by the core's admission policy (core/ranges.ts); this tier stores,
 * bounds and evicts.
 *
 * Reads: `getSync` is one indexed SELECT and never writes.
 * Writes: offered bytes go into a bounded, deduplicated in-memory queue (excess
 * dropped, lost on restart: never backpressure on the engine). A one-shot
 * schedule writes bounded batches (one `transactionSync` each) only while the
 * queue holds work, and nothing is scheduled once it is drained (strict
 * scale-to-zero: no timers, alarms or polling when idle).
 *   - "background" (default): a one-shot fiber `flushDelayMs` after work arrives;
 *   - "alarm" (comparison / explicit option): arms the shared maintenance alarm.
 * These are ordinary SQL writes. `sql.exec` has no unconfirmed option, so they are
 * output-gated like every other write of the object: in production, replies sent
 * while a batch is being confirmed wait for that confirmation (replicated; not
 * measurable locally). A write that fails to confirm resets the whole object
 * (platform behaviour): that cannot be contained here.
 *
 * Bounds: a total cap with soft class budgets (meta = SST tails, data = blocks,
 * wal); a class may borrow while the total is under the cap; over the cap the
 * class furthest over its budget evicts first, oldest object first (FIFO by the
 * object's first admission; no per-hit writes). Ranges of tables deleted by GC
 * (only after no lease, snapshot or view needs them) are removed in bounded steps.
 * `maxDatabaseBytes` guards the object's real SQLite size (all tables, overhead
 * and free pages), separate from the logical cached bytes.
 *
 * Schema "single" stores ranges in one WITHOUT ROWID tree keyed by range id
 * (one billed row per insert). "rowid" (comparison) is a rowid table plus a
 * UNIQUE id index (two). Range ids start with the object key, so one object's
 * ranges are a key range in either schema.
 */
import { Effect, Fiber } from "effect";
import type { AdmissionConfig, ImmutableRange, LocalRangeTier, SyncProbe } from "../core/ranges.ts";

export type CacheClass = "meta" | "data" | "wal";
export interface RangeCacheConfig {
  enabled: boolean;
  schedule: "background" | "alarm";
  syncProbe: SyncProbe;
  /** Core admission policy (see core/ranges.ts). */
  admission: Partial<AdmissionConfig>;
  schema: "single" | "rowid";
  /** Total logical bytes cached (all classes). */
  capBytes: number;
  /** Soft class budgets within the cap (borrowing allowed while under the cap). */
  metaBytes: number;
  walBytes: number;
  /** Stop inserting while the object's SQLite database is larger than this. */
  maxDatabaseBytes: number;
  queueBytes: number;
  queueEntries: number;
  /** One write batch. (Time cannot bound it: workerd's clock does not advance inside synchronous code.) */
  batchEntries: number;
  batchBytes: number;
  flushDelayMs: number;
  /** Ranges larger than this are never kept (SQLite rows are limited to 8 MB). */
  maxEntryBytes: number;
  /** Obsolete objects cleaned per batch, and at most this many remembered. */
  cleanupPerBatch: number;
  cleanupQueue: number;
  /** Objects evicted per step while over budget (each step one DELETE per object). */
  evictPerStep: number;
}

export const defaultRangeCacheConfig: RangeCacheConfig = {
  enabled: false,
  schedule: "background",
  syncProbe: "none",
  admission: {},
  schema: "single",
  capBytes: 512 << 20,
  metaBytes: 64 << 20,
  walBytes: 0,
  maxDatabaseBytes: 1024 << 20,
  queueBytes: 4 << 20,
  queueEntries: 4096,
  batchEntries: 256,
  batchBytes: 1 << 20,
  flushDelayMs: 1000,
  maxEntryBytes: 1 << 20,
  cleanupPerBatch: 16,
  cleanupQueue: 1024,
  evictPerStep: 4,
};

export const rangeCacheConfigFromEnv = (raw: string | undefined, over: Partial<RangeCacheConfig> = {}): RangeCacheConfig => ({ ...defaultRangeCacheConfig, ...(raw ? (JSON.parse(raw) as Partial<RangeCacheConfig>) : {}), ...over });

const classOf = (r: ImmutableRange): CacheClass => (r.kind === "tail" ? "meta" : r.kind === "wal" ? "wal" : "data");
/** The id range [lo, hi) of one object's ranges ("#" follows the key in every id). */
const objectBounds = (key: string) => [`${key}#`, `${key}$`] as const;
const objectOf = (id: string) => id.slice(0, id.indexOf("#"));

interface Pending {
  b: Uint8Array;
  cls: CacheClass;
  at: number;
}
type ClassBytes = Record<CacheClass, number>;

/** The minimal SQL surface used (DO `ctx.storage.sql`; tests and benches may supply another). */
export interface SqlLike {
  exec<T extends Record<string, SqlStorageValue>>(query: string, ...bindings: unknown[]): { next(): IteratorResult<T, undefined>; toArray(): T[]; readonly rowsRead: number; readonly rowsWritten: number; [Symbol.iterator](): IterableIterator<T> };
  readonly databaseSize: number;
}

const freshStats = () => ({
  hits: 0,
  misses: 0,
  queued: 0,
  deduped: 0,
  tooLarge: 0,
  dropped: 0,
  flushes: 0,
  inserted: 0,
  rowsWritten: 0,
  rowsRead: 0,
  bytesWritten: 0,
  evictedObjects: 0,
  evictedRanges: 0,
  cleanedObjects: 0,
  cleanedRanges: 0,
  cleanupDropped: 0,
  corruptDeletes: 0,
  sizeSkips: 0,
  errors: 0,
  lastError: null as string | null,
  timersStarted: 0,
  armRequests: 0,
});
export type RangeCacheStats = ReturnType<typeof freshStats> & {
  lagP50: number;
  lagP99: number;
  lagMax: number;
  pendingEntries: number;
  pendingBytes: number;
  timerArmed: boolean;
  classBytes: ClassBytes;
  tableBytes: number;
  databaseBytes: number;
};

export class DoRangeTier implements LocalRangeTier {
  private pending = new Map<string, Pending>();
  private pendingBytes = 0;
  private deletes = new Set<string>();
  private obsolete = new Set<string>();
  private lags: number[] = [];
  private timer: Fiber.Fiber<void> | null = null;
  private bytes: ClassBytes = { meta: 0, data: 0, wal: 0 };
  private seq = 0;
  private readonly T: { ranges: string; objects: string };
  stats = freshStats();

  constructor(
    private readonly sql: SqlLike,
    private readonly transactionSync: <T>(f: () => T) => T,
    readonly cfg: RangeCacheConfig,
    /** Alarm schedule only: arm the object's alarm (engine-clock ms). */
    private readonly arm: (at: number) => void,
    private readonly now: () => number = Date.now,
  ) {
    this.T = cfg.schema === "rowid" ? { ranges: "range_cache_r", objects: "range_objects_r" } : { ranges: "range_cache_s", objects: "range_objects_s" };
    if (cfg.schema === "rowid") sql.exec(`CREATE TABLE IF NOT EXISTS ${this.T.ranges} (id TEXT NOT NULL UNIQUE, cls TEXT NOT NULL, n INTEGER NOT NULL, b BLOB NOT NULL)`);
    else sql.exec(`CREATE TABLE IF NOT EXISTS ${this.T.ranges} (id TEXT PRIMARY KEY, cls TEXT NOT NULL, n INTEGER NOT NULL, b BLOB NOT NULL) WITHOUT ROWID`);
    // One row per (class, object): FIFO order and logical bytes (small: one row per cached table).
    sql.exec(`CREATE TABLE IF NOT EXISTS ${this.T.objects} (cls TEXT NOT NULL, k TEXT NOT NULL, seq INTEGER NOT NULL, n INTEGER NOT NULL, PRIMARY KEY (cls, k)) WITHOUT ROWID`);
    for (const r of sql.exec<{ cls: string; n: number; s: number }>(`SELECT cls, sum(n) AS n, max(seq) AS s FROM ${this.T.objects} GROUP BY cls`)) {
      this.bytes[r.cls as CacheClass] = r.n;
      this.seq = Math.max(this.seq, r.s);
    }
  }

  // ---- LocalRangeTier ----

  getSync(id: string): Uint8Array | undefined {
    const p = this.pending.get(id);
    if (p) return p.b; // queued (verified), not yet written
    if (this.deletes.has(id)) return undefined; // known bad, not yet deleted
    const c = this.sql.exec<{ b: ArrayBuffer }>(`SELECT b FROM ${this.T.ranges} WHERE id = ?`, id);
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
    if (bytes.length > this.cfg.maxEntryBytes) return void this.stats.tooLarge++;
    if (this.pending.has(id)) return void this.stats.deduped++;
    if (this.pending.size >= this.cfg.queueEntries || this.pendingBytes + bytes.length > this.cfg.queueBytes) return void this.stats.dropped++;
    // A pending delete stays: the batch deletes the bad row before inserting the new bytes.
    this.pending.set(id, { b: bytes, cls: classOf(r), at: this.now() });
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

  /**
   * Objects deleted from R2 by GC (no lease, snapshot or view needs them): remove
   * their ranges. Keys never cached (most are WAL objects) are ignored, so GC
   * creates no work, and no timer, for this tier unless something is to delete.
   */
  forget(keys: readonly string[]) {
    let added = false;
    for (const k of keys) {
      const queued = [...this.pending.keys()].some((id) => objectOf(id) === k);
      const c = this.sql.exec(`SELECT 1 AS x FROM ${this.T.objects} WHERE k = ? LIMIT 1`, k);
      const cached = !c.next().done;
      this.stats.rowsRead += c.rowsRead;
      if (!cached && !queued) continue;
      if (this.obsolete.size >= this.cfg.cleanupQueue) {
        this.stats.cleanupDropped++; // left to FIFO eviction
        continue;
      }
      this.obsolete.add(k);
      added = true;
      for (const id of this.pending.keys())
        if (objectOf(id) === k) {
          this.pendingBytes -= this.pending.get(id)!.b.length;
          this.pending.delete(id);
        }
    }
    if (added) this.schedule();
  }

  // ---- writing ----

  get hasWork() {
    return this.pending.size > 0 || this.deletes.size > 0 || this.obsolete.size > 0;
  }

  /** One-shot: only while there is work, never repeating once drained. */
  private schedule() {
    if (!this.hasWork) return;
    if (this.cfg.schedule === "alarm") {
      this.stats.armRequests++;
      this.arm(this.now() + this.cfg.flushDelayMs);
      return;
    }
    if (this.timer) return;
    this.stats.timersStarted++;
    this.timer = Effect.runFork(
      Effect.sleep(this.cfg.flushDelayMs).pipe(
        Effect.andThen(
          Effect.sync(() => {
            this.timer = null;
            this.flushBatch();
            this.schedule(); // again only if work remains
          }),
        ),
      ),
    );
  }

  private budget(cls: CacheClass) {
    return cls === "meta" ? this.cfg.metaBytes : cls === "wal" ? this.cfg.walBytes : Math.max(0, this.cfg.capBytes - this.cfg.metaBytes - this.cfg.walBytes);
  }
  private total() {
    return this.bytes.meta + this.bytes.data + this.bytes.wal;
  }

  /** Delete one object's ranges of `cls` (or all classes) and its object rows; returns [ranges, bytes, rowsWritten]. */
  private deleteObject(k: string, cls?: CacheClass): [number, number, number] {
    const [lo, hi] = objectBounds(k);
    const c = cls ? this.sql.exec<{ n: number; cls: string }>(`DELETE FROM ${this.T.ranges} WHERE id >= ? AND id < ? AND cls = ? RETURNING n, cls`, lo, hi, cls) : this.sql.exec<{ n: number; cls: string }>(`DELETE FROM ${this.T.ranges} WHERE id >= ? AND id < ? RETURNING n, cls`, lo, hi);
    let ranges = 0;
    let bytes = 0;
    for (const r of c) {
      ranges++;
      bytes += r.n;
      this.bytes[r.cls as CacheClass] -= r.n;
    }
    let rows = c.rowsWritten;
    const o = cls ? this.sql.exec(`DELETE FROM ${this.T.objects} WHERE cls = ? AND k = ?`, cls, k) : this.sql.exec(`DELETE FROM ${this.T.objects} WHERE k = ?`, k);
    rows += o.rowsWritten;
    return [ranges, bytes, rows];
  }

  /** Write one bounded batch (one transaction). Best-effort: failures are counted, the batch is discarded. */
  flushBatch(): number {
    if (!this.hasWork) return 0;
    const batch: [string, Pending][] = [];
    let size = 0;
    for (const e of this.pending) {
      if (batch.length >= this.cfg.batchEntries || (batch.length > 0 && size + e[1].b.length > this.cfg.batchBytes)) break;
      batch.push(e);
      size += e[1].b.length;
    }
    for (const [id, p] of batch) {
      this.pending.delete(id);
      this.pendingBytes -= p.b.length;
    }
    const deletes = [...this.deletes];
    this.deletes.clear();
    const cleanup = [...this.obsolete].slice(0, this.cfg.cleanupPerBatch);
    for (const k of cleanup) this.obsolete.delete(k);
    const before = { ...this.bytes };
    try {
      const w = this.transactionSync(() => {
        let rows = 0;
        let inserted = 0;
        let written = 0;
        let cleaned = 0;
        let evictedObjects = 0;
        let evictedRanges = 0;
        for (const k of cleanup) {
          const [n, , r] = this.deleteObject(k);
          cleaned += n;
          rows += r;
        }
        for (const id of deletes) {
          const c = this.sql.exec<{ n: number; cls: string }>(`DELETE FROM ${this.T.ranges} WHERE id = ? RETURNING n, cls`, id);
          for (const r of c) {
            this.bytes[r.cls as CacheClass] -= r.n;
            const o = this.sql.exec(`UPDATE ${this.T.objects} SET n = n - ? WHERE cls = ? AND k = ?`, r.n, r.cls, objectOf(id));
            rows += o.rowsWritten;
          }
          rows += c.rowsWritten;
        }
        const full = this.sql.databaseSize > this.cfg.maxDatabaseBytes;
        if (full) this.stats.sizeSkips += batch.length;
        else {
          const perObject = new Map<string, { cls: CacheClass; k: string; n: number }>();
          for (const [id, p] of batch) {
            const c = this.sql.exec(`INSERT OR IGNORE INTO ${this.T.ranges} (id, cls, n, b) VALUES (?, ?, ?, ?)`, id, p.cls, p.b.length, p.b);
            rows += c.rowsWritten;
            if (c.rowsWritten === 0) continue;
            inserted++;
            written += p.b.length;
            this.bytes[p.cls] += p.b.length;
            const k = objectOf(id);
            const o = perObject.get(`${p.cls}|${k}`) ?? { cls: p.cls, k, n: 0 };
            o.n += p.b.length;
            perObject.set(`${p.cls}|${k}`, o);
          }
          for (const o of perObject.values()) {
            const c = this.sql.exec(`INSERT INTO ${this.T.objects} (cls, k, seq, n) VALUES (?, ?, ?, ?) ON CONFLICT(cls, k) DO UPDATE SET n = n + excluded.n`, o.cls, o.k, ++this.seq, o.n);
            rows += c.rowsWritten;
          }
        }
        // Over the cap: the class furthest over its budget evicts its oldest objects first.
        while (this.total() > this.cfg.capBytes) {
          const cls = (["data", "meta", "wal"] as const).reduce((a, b) => (this.bytes[b] - this.budget(b) > this.bytes[a] - this.budget(a) ? b : a));
          const victims = this.sql.exec<{ k: string }>(`SELECT k FROM ${this.T.objects} WHERE cls = ? ORDER BY seq LIMIT ?`, cls, this.cfg.evictPerStep).toArray();
          if (!victims.length) break;
          for (const v of victims) {
            const [n, , r] = this.deleteObject(v.k, cls);
            evictedRanges += n;
            evictedObjects++;
            rows += r;
          }
        }
        return { rows, inserted, written, cleaned, evictedObjects, evictedRanges };
      });
      this.stats.flushes++;
      this.stats.rowsWritten += w.rows;
      this.stats.inserted += w.inserted;
      this.stats.bytesWritten += w.written;
      this.stats.cleanedObjects += cleanup.length;
      this.stats.cleanedRanges += w.cleaned;
      this.stats.evictedObjects += w.evictedObjects;
      this.stats.evictedRanges += w.evictedRanges;
      this.stats.corruptDeletes += deletes.length;
      const now = this.now();
      for (const [, p] of batch) this.lags.push(now - p.at);
      if (this.lags.length > 20_000) this.lags = this.lags.slice(-10_000);
    } catch (e) {
      this.bytes = before; // the transaction rolled back
      this.stats.errors++;
      this.stats.lastError = String((e as Error)?.message ?? e).slice(0, 500);
    }
    return batch.length;
  }

  /** Everything queued, in bounded batches (tests and benches). */
  flushAll(maxBatches = Number.MAX_SAFE_INTEGER) {
    let n = 0;
    for (let i = 0; i < maxBatches && this.hasWork; i++) n += this.flushBatch();
    return n;
  }

  /** Forget the queue and cancel the timer (as a restart would). The tables are kept. */
  discardMemory() {
    if (this.timer) Effect.runFork(Fiber.interrupt(this.timer));
    this.timer = null;
    this.pending.clear();
    this.pendingBytes = 0;
    this.deletes.clear();
    this.obsolete.clear();
  }

  /** Test hook: overwrite every cached range with random bytes (corruption drills). */
  corruptAll() {
    this.sql.exec(`UPDATE ${this.T.ranges} SET b = randomblob(length(b))`);
  }

  /** Delete every cached range (the tables are rebuildable). */
  wipe() {
    this.discardMemory();
    this.sql.exec(`DELETE FROM ${this.T.ranges}`);
    this.sql.exec(`DELETE FROM ${this.T.objects}`);
    this.bytes = { meta: 0, data: 0, wal: 0 };
  }

  report(): RangeCacheStats {
    const s = [...this.lags].sort((a, b) => a - b);
    const q = (p: number) => (s.length ? s[Math.min(s.length - 1, Math.floor(p * s.length))]! : 0);
    return { ...this.stats, lagP50: q(0.5), lagP99: q(0.99), lagMax: s.length ? s[s.length - 1]! : 0, pendingEntries: this.pending.size, pendingBytes: this.pendingBytes, timerArmed: this.timer !== null, classBytes: { ...this.bytes }, tableBytes: this.total(), databaseBytes: this.sql.databaseSize };
  }

  resetStats() {
    this.stats = freshStats();
    this.lags = [];
  }
}
