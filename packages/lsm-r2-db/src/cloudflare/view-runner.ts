/**
 * ViewRunner: the generic way to consume a shard's changes (docs/architecture.md,
 * "Consumers"). An application supplies a definition (a cursor name, the key
 * prefix it reads, and an `apply` function); the runner owns everything that
 * depends on engine behavior:
 *
 *  - a prefix-scoped, pinning cursor: every version under the prefix (overwrites
 *    and deletes included) stays readable until the view has consumed it, and a
 *    slow view never holds back compaction or retention of other keys;
 *  - delivery in commit order (seq ascending), in bounded batches;
 *  - flushing when the view has been poked and data is not yet visible to
 *    consumers;
 *  - exactly-once application of the view's writes: the writes of a batch are
 *    committed atomically together with a per-domain applied-through marker,
 *    so a replay after a crash skips what was already applied;
 *  - scheduling (poke → alarm), backoff on errors, status.
 *
 * `apply` may also perform external side effects (e.g. a lake commit); those
 * must be idempotent on their own, since a batch can be delivered again after a
 * crash before its markers committed.
 *
 * One instance per (view, shard): `namespace.getByName(viewInstanceName(view, shard))`.
 */
import { DurableObject } from "cloudflare:workers";
import { Effect } from "effect";
import { fromUtf8, utf8 } from "../core/bytes.ts";
import type { SlateError } from "../core/errors.ts";
import type { Op, Version } from "../core/types.ts";
import { routingSegment, shardFor } from "../routing.ts";
import { backoffMs, doStorage, singleFlight } from "./durable.ts";
import { type Env, shardClient } from "./shard-owner.ts";

/** Read access for `apply`: the latest committed values on this view's shard. */
export interface ViewReader {
  readonly shard: number;
  get(key: Uint8Array): Effect.Effect<Uint8Array | null, SlateError>;
  /** Keys under `prefix`, in key order. */
  scan(prefix: Uint8Array): Effect.Effect<{ key: Uint8Array; value: Uint8Array }[], SlateError>;
}

export interface ViewDefinition<E = never> {
  /** Cursor / marker name: [A-Za-z0-9_.:-], ≤ 56 chars. */
  name: string;
  /** Keys the view consumes (routing segments may vary; the prefix scopes the history pin). */
  prefix: Uint8Array;
  /** Max seqs per batch (default 2000). */
  maxSeqs?: number;
  /**
   * Apply one batch (versions in commit order; deletes have value null). Returns
   * writes to commit atomically with the batch's progress. Writes must stay on this
   * shard (keys whose routing segment maps here); the runner refuses others.
   */
  apply(batch: Version[], read: ViewReader): Effect.Effect<Op[], E | SlateError>;
}

export interface ViewStatus {
  name: string;
  shard: number;
  steps: number;
  versions: number;
  writes: number;
  attempts: number;
  lastError: string | null;
  pokedAt: number;
  alarmAt: number | null;
}

export const viewInstanceName = (name: string, shard: number) => `view:${name}:${shard}`;
/** Per-domain applied-through marker (sorts before every other key of the domain). */
export const viewMarkerKey = (segment: Uint8Array, name: string) => utf8(`${fromUtf8(segment)}/\u0000view\u0000${name}`);
const isMarker = (key: Uint8Array) => fromUtf8(key).includes("/\u0000view\u0000");

interface Book {
  shard: number;
  steps: number;
  versions: number;
  writes: number;
  attempts: number;
  lastError: string | null;
  pokedAt: number;
}

export abstract class ViewRunner<E extends Env = Env, VE = never> extends DurableObject<E> {
  protected abstract view(): ViewDefinition<VE>;
  /** Poll interval while recently poked (ms). */
  protected idleMs = 1000;
  private book: Book | null = null;
  private readonly storage = doStorage(this.ctx);
  private readonly flight = singleFlight<boolean | "error">();

  private load(shard?: number) {
    return Effect.gen({ self: this }, function* () {
      this.book ??= (yield* this.storage.get<Book>("book")) ?? { shard: shard ?? -1, steps: 0, versions: 0, writes: 0, attempts: 0, lastError: null, pokedAt: 0 };
      if (shard !== undefined) this.book.shard = shard;
      return this.book;
    });
  }
  private save() {
    return Effect.suspend(() => this.storage.put("book", this.book));
  }

  /** New data may be available on `shard`: make sure a step runs soon. */
  poke(shard: number) {
    return Effect.runPromise(
      Effect.gen({ self: this }, function* () {
        const b = yield* this.load(shard);
        b.pokedAt = Date.now();
        yield* this.save();
        if ((yield* this.storage.getAlarm) === null) yield* this.storage.setAlarm(Date.now() + 20);
        return true;
      }),
    );
  }

  override alarm() {
    return Effect.runPromise(
      Effect.gen({ self: this }, function* () {
        const b = yield* this.load();
        if (b.shard < 0) return;
        const r = yield* this.step();
        if (r === "error") yield* this.storage.setAlarm(Date.now() + backoffMs(b.attempts));
        else if (r) yield* this.storage.setAlarm(Date.now() + 5);
        else if (Date.now() - b.pokedAt < 60_000) yield* this.storage.setAlarm(Date.now() + this.idleMs);
      }),
    );
  }

  /** Apply everything committed so far (flushing as needed); bounded. */
  drain(shard: number, maxSteps = 100) {
    return Effect.runPromise(
      Effect.gen({ self: this }, function* () {
        const b = yield* this.load(shard);
        b.pokedAt = Date.now();
        for (let i = 0; i < maxSteps; i++) {
          const r = yield* this.step();
          if (r === "error") return { steps: i, error: b.lastError };
          if (!r) return { steps: i, error: null };
        }
        return { steps: maxSteps, error: null };
      }),
    );
  }

  status(): Promise<ViewStatus> {
    return Effect.runPromise(
      Effect.gen({ self: this }, function* () {
        const b = yield* this.load();
        return { name: this.view().name, ...b, alarmAt: yield* this.storage.getAlarm };
      }),
    );
  }

  /** One step (single flight); failures are recorded in the book and reported as "error". */
  private step() {
    return this.flight(
      Effect.gen({ self: this }, function* () {
        const b = yield* this.load();
        const r = yield* Effect.exit(this.stepEffect(b));
        if (r._tag === "Success") {
          b.attempts = 0;
          if (r.value) {
            b.steps++;
            b.lastError = null;
          }
        } else {
          b.attempts++;
          b.lastError = String(r.cause).slice(0, 2000);
        }
        yield* this.save();
        return r._tag === "Success" ? r.value : "error";
      }),
    );
  }

  /** One batch: plan → ordered changes → apply → atomic writes + markers → advance. */
  private stepEffect(b: Book): Effect.Effect<boolean, SlateError | VE | Error> {
    const v = this.view();
    const shard = b.shard;
    const owner = shardClient(this.env, shard);
    const shardCount = Number(this.env.SHARD_COUNT ?? "4");
    const read = this.reader(shard);
    return Effect.gen(function* () {
      yield* owner.registerCursor(v.name, { from: 0, pinsChanges: true, prefix: v.prefix });
      let plan = yield* owner.consumerPlan(v.name, v.maxSeqs ?? 2000);
      if (!plan && Date.now() - b.pokedAt < 60_000) {
        const st = yield* owner.status();
        if (st.lastSeq > st.flushedSeq) {
          yield* owner.flush();
          plan = yield* owner.consumerPlan(v.name, v.maxSeqs ?? 2000);
        }
      }
      if (!plan) return false;
      const all = yield* owner.changesInOrder({ from: plan.from, to: plan.upTo, prefix: v.prefix });
      // Replay guard: skip versions at or below their domain's applied-through marker.
      const markers = new Map<string, number>();
      const batch: Version[] = [];
      for (const x of all.items) {
        if (isMarker(x.key)) continue;
        const seg = routingSegment(x.key);
        const k = fromUtf8(seg);
        if (!markers.has(k)) {
          const m = yield* read.get(viewMarkerKey(seg, v.name));
          markers.set(k, m ? Number(fromUtf8(m)) : 0);
        }
        if (x.seq > markers.get(k)!) batch.push(x);
      }
      const ops = batch.length ? yield* v.apply(batch, read) : [];
      for (const op of ops) if (shardFor(op.key, shardCount) !== shard) return yield* Effect.fail(new Error(`view ${v.name} wrote ${JSON.stringify(fromUtf8(op.key))}, which is not on shard ${shard}`));
      const touched = new Set(batch.map((x) => fromUtf8(routingSegment(x.key))));
      for (const seg of touched) ops.push({ kind: "put", key: viewMarkerKey(utf8(seg), v.name), value: utf8(String(plan.upTo)) });
      if (ops.length) yield* owner.write(ops, `view:${v.name}:${shard}:${plan.from}-${plan.upTo}`);
      yield* owner.advanceCursor(v.name, plan.from, plan.upTo, `view:${batch.length}`);
      b.versions += batch.length;
      b.writes += ops.length;
      return true;
    });
  }

  private reader(shard: number): ViewReader {
    const owner = shardClient(this.env, shard);
    return {
      shard,
      get: (key) => owner.get(key).pipe(Effect.map((r) => r.value)),
      scan: (prefix) =>
        Effect.gen(function* () {
          const end = prefix.slice();
          end[end.length - 1]!++;
          const out: { key: Uint8Array; value: Uint8Array }[] = [];
          let start = prefix;
          for (;;) {
            const page = yield* owner.scan({ start, end, limit: 1000 });
            out.push(...page.items);
            if (!page.more || !page.items.length) return out;
            const last = page.items[page.items.length - 1]!.key;
            start = new Uint8Array(last.length + 1);
            start.set(last);
          }
        }),
    };
  }
}
