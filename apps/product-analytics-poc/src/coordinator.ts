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
import { WasmParquet, wasmWriter } from "@slate/lake-iceberg/parquet-wasm";
// Workers cannot compile wasm from bytes at runtime: the bundler imports it as a compiled module.
import parquetWasm from "@slate/lake-iceberg/parquet.wasm";
import { utf8 } from "@slate/lsm-r2-db";
import { shardClient } from "@slate/lsm-r2-db/cloudflare";
import { Effect, Schema } from "effect";
import { backoffMs, describeCause, doStorage, singleFlight } from "./durable.ts";
import { defaultTuning, ensureEventsTable, exportEvents, type ExportTuning } from "./exporter.ts";
import { lakeHandles } from "./lake-env.ts";
import { EVENT_PREFIX, EXPORT_CURSOR } from "./schema.ts";
import type { AnalyticsEnv } from "./worker.ts";

/** A test-injected failure (TEST_HOOKS=1 only). */
class InjectedCrash extends Schema.TaggedError<InjectedCrash>()("InjectedCrash", { message: Schema.String }) {}

/** One wasm Parquet instance per isolate; a trapped instance is replaced, never reused. */
let wasm: WasmParquet | null = null;
const parquetWriter = Effect.gen(function* () {
  if (wasm?.poisoned) wasm = null;
  wasm ??= yield* WasmParquet.load(parquetWasm as WebAssembly.Module);
  return wasmWriter(wasm, "zstd3");
});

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
  private readonly storage = doStorage(this.ctx);
  private readonly flight = singleFlight<boolean | "error">();

  private load(shard?: number) {
    return Effect.gen({ self: this }, function* () {
      this.book ??= (yield* this.storage.get<Book>("book")) ?? { shard: shard ?? -1, attempts: 0, lastError: null, lastOk: null, pokedAt: 0, steps: 0, exportedRows: 0 };
      if (shard !== undefined) this.book.shard = shard;
      return this.book;
    });
  }
  private save() {
    return Effect.suspend(() => this.storage.put("book", this.book));
  }
  private tuning(): ExportTuning {
    return { ...defaultTuning, ...(this.env.EXPORT_TUNING ? JSON.parse(this.env.EXPORT_TUNING) : {}) };
  }
  private idleMs() {
    return Number(this.env.EXPORT_IDLE_MS ?? 5000);
  }

  /** Ingestion signal: make sure an alarm is pending. */
  poke(shard: number) {
    return Effect.runPromise(
      Effect.gen({ self: this }, function* () {
        const b = yield* this.load(shard);
        b.pokedAt = Date.now();
        yield* this.save();
        if ((yield* this.storage.getAlarm) === null) yield* this.storage.setAlarm(Date.now() + 50);
        return true;
      }),
    );
  }

  override alarm() {
    return Effect.runPromise(
      Effect.gen({ self: this }, function* () {
        const b = yield* this.load();
        if (b.shard < 0) return;
        const more = yield* this.step();
        if (more === "error") yield* this.storage.setAlarm(Date.now() + backoffMs(b.attempts));
        else if (more) yield* this.storage.setAlarm(Date.now() + 10);
        else if (Date.now() - b.pokedAt < 10 * 60_000) yield* this.storage.setAlarm(Date.now() + this.idleMs());
      }),
    );
  }

  /** One bounded export step (single flight). True if more work is immediately available. */
  private step() {
    return this.flight(
      Effect.gen({ self: this }, function* () {
        const b = yield* this.load();
        const r = yield* Effect.result(this.exportStep(b));
        if (r._tag === "Failure") {
          b.attempts++;
          b.lastError = describeCause(r.failure);
        }
        yield* this.save();
        return r._tag === "Success" ? r.success : "error";
      }),
    );
  }

  private exportStep(b: Book) {
    return Effect.gen({ self: this }, function* () {
      const env = this.env;
      const shard = b.shard;
      const owner = shardClient(env, shard);
      const { store, catalog, appender } = yield* lakeHandles(env);
      yield* ensureEventsTable(catalog);
      yield* owner.registerCursor(EXPORT_CURSOR, { from: 0 });
      if (env.ANALYTICS_TAIL_EVICTION === "1") yield* owner.setRetentionPolicy({ id: "events-tail", prefix: utf8(EVENT_PREFIX), cursor: EXPORT_CURSOR });
      const writer = yield* parquetWriter;
      const port = {
        shard,
        name: EXPORT_CURSOR,
        plan: (maxSeqs: number) => owner.consumerPlan(EXPORT_CURSOR, maxSeqs),
        advance: (from: number, upTo: number, ref: string) => owner.advanceCursor(EXPORT_CURSOR, from, upTo, ref),
        cursor: () => owner.status().pipe(Effect.map((st) => st.cursors[EXPORT_CURSOR]?.seq ?? 0)),
      };
      if ((yield* this.storage.get("fault")) === "before-advance") {
        // Fires on the next step that actually commits (a step with nothing to export keeps it armed).
        const f = yield* exportEvents(port, store, appender, { writer, tuning: this.tuning(), skipAdvance: true });
        if (f?.append?.status === "committed") {
          yield* this.storage.delete("fault");
          return yield* new InjectedCrash({ message: "injected crash after catalog commit, before cursor advance" });
        }
        if (f) return yield* new InjectedCrash({ message: "fault step reconciled instead of committing; retrying" });
        return false;
      }
      const r = yield* exportEvents(port, store, appender, { writer, tuning: this.tuning() });
      b.attempts = 0;
      b.lastError = null;
      b.steps++;
      if (r) {
        b.lastOk = { at: Date.now(), from: r.from, upTo: r.upTo, rows: r.append?.rows ?? 0, status: r.append?.status ?? "reconciled" };
        b.exportedRows += r.append?.status === "committed" ? r.append.rows : 0;
      }
      return r !== null;
    });
  }

  /** Local tests only (TEST_HOOKS=1): crash the next committing step right after its catalog commit. */
  testFault(shard: number) {
    return Effect.runPromise(
      Effect.gen({ self: this }, function* () {
        if (this.env.TEST_HOOKS !== "1") return false;
        yield* this.load(shard);
        yield* this.storage.put("fault", "before-advance");
        return true;
      }),
    );
  }

  status() {
    return Effect.runPromise(
      Effect.gen({ self: this }, function* () {
        const b = yield* this.load();
        return { ...b, alarmAt: yield* this.storage.getAlarm };
      }),
    );
  }

  /** Run steps now until caught up (bounded) — admin/test use. */
  drain(shard: number, maxSteps = 50) {
    return Effect.runPromise(
      Effect.gen({ self: this }, function* () {
        const b = yield* this.load(shard);
        let steps = 0;
        for (; steps < maxSteps; steps++) {
          const r = yield* this.step();
          if (r === "error") return { steps, error: b.lastError };
          if (!r) break;
        }
        return { steps, error: null };
      }),
    );
  }
}
