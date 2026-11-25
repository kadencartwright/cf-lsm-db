/**
 * ExportCoordinator Durable Object (one per shard): continuous, automatic,
 * incremental export of the shard's events to Iceberg.
 *
 *  - Driven by its own alarm. Ingestion pokes it (throttled); while it is behind
 *    it re-arms immediately, otherwise it polls every idle interval for a while
 *    and then sleeps until poked again.
 *  - Each step is bounded (maxSeqs): memory stays bounded however far behind it is.
 *  - Authoritative state is NOT here: the DB cursor (R2 commit chain) and the
 *    catalog watermark (Iceberg table property) are. Local storage holds only
 *    retry/backoff bookkeeping, so losing it is harmless.
 *  - Exactly-once: the catalog guard accepts each (shard, seq range) once; a crash
 *    between catalog commit and cursor advance is reconciled on the next step.
 *  - Failures back off exponentially with jitter; status reports the last error.
 */
import { DurableObject } from "cloudflare:workers";
import { IcebergAppender, RestCatalogClient } from "@slate/lake-iceberg";
import { routeCatalog } from "@slate/lake-iceberg/catalog/worker";
import { WasmParquet, wasmWriter } from "@slate/lake-iceberg/parquet-wasm";
// Workers cannot compile wasm from bytes at runtime: the bundler imports it as a compiled module.
import parquetWasm from "@slate/lake-iceberg/parquet.wasm";
import { R2Store, utf8 } from "@slate/lsm-r2-db";
import { shardStub, unwrapRpc } from "@slate/lsm-r2-db/cloudflare";
import { defaultTuning, ensureEventsTable, exportEvents, type ExportTuning } from "./exporter.ts";
import { EVENT_PREFIX, EXPORT_CURSOR, NAMESPACE, TABLE } from "./schema.ts";
import type { AnalyticsEnv } from "./worker.ts";

let wasm: Promise<WasmParquet> | null = null;
export interface ShardStatus {
  lastSeq: number;
  flushedSeq: number;
  cursors: Record<string, { seq: number }>;
  policies: unknown[];
}

interface Book {
  shard: number;
  attempts: number;
  lastError: string | null;
  lastOk: { at: number; from: number; upTo: number; rows: number; status: string } | null;
  pokedAt: number;
  steps: number;
  exportedRows: number;
}

export class ExportCoordinator extends DurableObject<AnalyticsEnv> {
  private book: Book | null = null;
  private running: Promise<unknown> | null = null;

  private async load(shard?: number): Promise<Book> {
    this.book ??= (await this.ctx.storage.get<Book>("book")) ?? { shard: shard ?? -1, attempts: 0, lastError: null, lastOk: null, pokedAt: 0, steps: 0, exportedRows: 0 };
    if (shard !== undefined) this.book.shard = shard;
    return this.book;
  }
  private save() {
    return this.ctx.storage.put("book", this.book);
  }
  private tuning(): ExportTuning {
    return { ...defaultTuning, ...(this.env.EXPORT_TUNING ? JSON.parse(this.env.EXPORT_TUNING) : {}) };
  }
  private idleMs() {
    return Number(this.env.EXPORT_IDLE_MS ?? 5000);
  }

  /** Ingestion signal: make sure an alarm is pending. */
  async poke(shard: number) {
    const b = await this.load(shard);
    b.pokedAt = Date.now();
    await this.save();
    if ((await this.ctx.storage.getAlarm()) === null) await this.ctx.storage.setAlarm(Date.now() + 50);
    return true;
  }

  override async alarm() {
    const b = await this.load();
    if (b.shard < 0) return;
    const more = await this.step();
    if (more === "error") {
      const backoff = Math.min(60_000, 250 * 2 ** Math.min(b.attempts, 8)) * (0.75 + Math.random() / 2);
      await this.ctx.storage.setAlarm(Date.now() + backoff);
    } else if (more) await this.ctx.storage.setAlarm(Date.now() + 10);
    else if (Date.now() - b.pokedAt < 10 * 60_000) await this.ctx.storage.setAlarm(Date.now() + this.idleMs());
  }

  /** One bounded export step. Returns true if more work is immediately available. */
  async step(): Promise<boolean | "error"> {
    if (this.running) return (await this.running.catch(() => "error")) as boolean | "error";
    const p = this.doStep();
    this.running = p;
    try {
      return await p;
    } finally {
      this.running = null;
    }
  }

  private async doStep(): Promise<boolean | "error"> {
    const b = await this.load();
    const env = this.env;
    const shard = b.shard;
    const owner = shardStub(env, shard);
    try {
      const wh = (env.CATALOG_WAREHOUSE ?? "s3://warehouse").replace(/\/$/, "");
      const store = new R2Store(env.SLATE_BUCKET);
      const cat = new RestCatalogClient("http://catalog/iceberg", env.EXPORTER_CLIENT_ID ? { clientId: env.EXPORTER_CLIENT_ID, clientSecret: env.EXPORTER_CLIENT_SECRET ?? "" } : undefined, ((url: string, init?: RequestInit) => routeCatalog(new Request(url, init), env)) as typeof fetch);
      await ensureEventsTable(cat);
      await unwrapRpc(owner.registerCursor(shard, EXPORT_CURSOR, { from: 0 }));
      if (env.ANALYTICS_TAIL_EVICTION === "1") await unwrapRpc(owner.setRetentionPolicy(shard, { id: "events-tail", prefix: utf8(EVENT_PREFIX), cursor: EXPORT_CURSOR }));
      if (wasm && (await wasm.catch(() => null))?.poisoned !== null) wasm = null; // never reuse a trapped instance
      wasm ??= WasmParquet.load(parquetWasm as WebAssembly.Module);
      const appender = new IcebergAppender(store, (u) => u.slice(wh.length + 1), cat, NAMESPACE, TABLE);
      const port = {
        shard,
        name: EXPORT_CURSOR,
        plan: (maxSeqs: number) => unwrapRpc(owner.consumerPlan(shard, EXPORT_CURSOR, maxSeqs)),
        advance: (from: number, upTo: number, ref: string) => unwrapRpc(owner.advanceCursor(shard, EXPORT_CURSOR, from, upTo, ref)),
        cursor: async () => ((await unwrapRpc(owner.status(shard))) as ShardStatus).cursors[EXPORT_CURSOR]?.seq ?? 0,
      };
      if ((await this.ctx.storage.get("fault")) === "before-advance") {
        // Fires on the next step that actually commits (a step with nothing to export keeps it armed).
        const f = await exportEvents(port, store, appender, { writer: wasmWriter(await wasm, "zstd3"), tuning: this.tuning(), skipAdvance: true });
        if (f?.append?.status === "committed") {
          await this.ctx.storage.delete("fault");
          throw new Error("injected crash after catalog commit, before cursor advance");
        }
        if (f) throw new Error("fault step reconciled instead of committing; retrying");
        await this.save();
        return false;
      }
      const r = await exportEvents(port, store, appender, { writer: wasmWriter(await wasm, "zstd3"), tuning: this.tuning() });
      b.attempts = 0;
      b.lastError = null;
      b.steps++;
      if (r) {
        b.lastOk = { at: Date.now(), from: r.from, upTo: r.upTo, rows: r.append?.rows ?? 0, status: r.append?.status ?? "reconciled" };
        b.exportedRows += r.append?.status === "committed" ? r.append.rows : 0;
      }
      await this.save();
      return r !== null;
    } catch (x) {
      b.attempts++;
      b.lastError = String((x as Error)?.stack ?? x).slice(0, 2000);
      await this.save();
      return "error";
    }
  }

  /** Local tests only (TEST_HOOKS=1): crash the next committing step right after its catalog commit. */
  async testFault(shard: number) {
    if (this.env.TEST_HOOKS !== "1") throw new Error("test hooks disabled");
    await this.load(shard);
    await this.ctx.storage.put("fault", "before-advance");
    return true;
  }

  async status() {
    const b = await this.load();
    return { ...b, alarmAt: await this.ctx.storage.getAlarm() };
  }

  /** Run steps now until caught up (bounded) — admin/test use. */
  async drain(shard: number, maxSteps = 50) {
    await this.load(shard);
    let steps = 0;
    for (; steps < maxSteps; steps++) {
      const r = await this.step();
      if (r === "error") return { steps, error: this.book!.lastError };
      if (!r) break;
    }
    return { steps, error: null };
  }
}
