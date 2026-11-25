/**
 * IdentityMaterializer Durable Object (one per shard): applies the shard's
 * identity facts (pid:<team>/edge|force|idf/...) to the derived person state,
 * in shard commit order, through a DB consumer cursor. Option B of
 * docs/identity-design.md.
 *
 *  - Poked (throttled) by the identity routes; also polls while it was poked
 *    recently. A poke asks the shard to flush first: a consumer only sees
 *    flushed versions, and otherwise merges would wait for the idle flush.
 *  - One step = one cursor range: read every fact version in the range (all
 *    versions, sorted by seq), compute the derived writes, commit them as ONE
 *    batch (idempotent request id), then advance the cursor. The batch carries a
 *    per-team applied-through marker, so a replay after a crash is a no-op.
 *  - The cursor does NOT pin the shard's change history: identity facts are
 *    append-only and write-once, so compaction (which always keeps a key's newest
 *    version) can never remove a fact before it is read. A lagging materializer
 *    therefore never holds back export, eviction or other consumers.
 *  - Each step reads only the `pid:` key range (prefix-filtered change reads),
 *    never event data.
 */
import { DurableObject } from "cloudflare:workers";
import { fromUtf8, utf8 } from "@slate/lsm-r2-db";
import { shardClient } from "@slate/lsm-r2-db/cloudflare";
import { Effect } from "effect";
import { backoffMs, describeCause, doStorage, singleFlight } from "./durable.ts";
import { applyFacts, type FactVersion, IDENTITY_CURSOR, IdentityError, type IdentityStore, parseFact } from "./identity.ts";
import type { AnalyticsEnv } from "./worker.ts";

/** IdentityStore over a shard owner's get/scan RPCs (latest committed values). */
export function shardIdentityStore(env: AnalyticsEnv, shard: number): IdentityStore {
  const owner = shardClient(env, shard);
  return {
    get: (k) => owner.get(utf8(k)).pipe(Effect.map((r) => (r.value === null ? null : fromUtf8(r.value)))),
    scan: (prefix) =>
      Effect.gen(function* () {
        const p = utf8(prefix);
        const end = p.slice();
        end[end.length - 1]!++;
        const out: { key: string; value: string }[] = [];
        let start = p;
        for (;;) {
          const page = yield* owner.scan({ start, end, limit: 1000 });
          for (const it of page.items) out.push({ key: fromUtf8(it.key), value: fromUtf8(it.value) });
          if (!page.more || !page.items.length) return out;
          const last = page.items[page.items.length - 1]!.key;
          start = new Uint8Array(last.length + 1);
          start.set(last);
        }
      }),
  };
}

interface Book {
  shard: number;
  pokedAt: number;
  steps: number;
  facts: number;
  applied: number;
  parked: number;
  recomputed: number;
  attempts: number;
  lastError: string | null;
}

export class IdentityMaterializer extends DurableObject<AnalyticsEnv> {
  private book: Book | null = null;
  private readonly storage = doStorage(this.ctx);
  private readonly flight = singleFlight<boolean | "error">();

  private load(shard?: number) {
    return Effect.gen({ self: this }, function* () {
      this.book ??= (yield* this.storage.get<Book>("book")) ?? { shard: shard ?? -1, pokedAt: 0, steps: 0, facts: 0, applied: 0, parked: 0, recomputed: 0, attempts: 0, lastError: null };
      if (shard !== undefined) this.book.shard = shard;
      return this.book;
    });
  }
  private save() {
    return Effect.suspend(() => this.storage.put("book", this.book));
  }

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
        const more = yield* this.step(true);
        if (more === "error") yield* this.storage.setAlarm(Date.now() + backoffMs(b.attempts));
        else if (more) yield* this.storage.setAlarm(Date.now() + 5);
        else if (Date.now() - b.pokedAt < 60_000) yield* this.storage.setAlarm(Date.now() + Number(this.env.IDENTITY_IDLE_MS ?? 1000));
      }),
    );
  }

  private step(flushIfPoked = false) {
    return this.flight(this.doStep(flushIfPoked));
  }

  /** One bounded step; failures are recorded (lastError, attempts) and reported as "error". */
  private doStep(flushIfPoked: boolean): Effect.Effect<boolean | "error"> {
    return Effect.gen({ self: this }, function* () {
      const b = yield* this.load();
      const r = yield* Effect.result(this.apply(b, flushIfPoked));
      if (r._tag === "Failure") {
        b.attempts++;
        b.lastError = describeCause(r.failure);
      }
      yield* this.save();
      return r._tag === "Success" ? r.success : "error";
    });
  }

  private apply(b: Book, flushIfPoked: boolean) {
    return Effect.gen({ self: this }, function* () {
      const shard = b.shard;
      const owner = shardClient(this.env, shard);
      // pinsChanges: false — identity facts are append-only, so nothing unread can be compacted away,
      // and a lagging identity cursor must not hold back other consumers or retention.
      yield* owner.registerCursor(IDENTITY_CURSOR, { from: 0, pinsChanges: false });
      let plan = yield* owner.consumerPlan(IDENTITY_CURSOR, 2000);
      if (!plan && flushIfPoked && Date.now() - b.pokedAt < 60_000) {
        const st = yield* owner.status();
        if (st.lastSeq > st.flushedSeq) {
          yield* owner.flush();
          plan = yield* owner.consumerPlan(IDENTITY_CURSOR, 2000);
        }
      }
      if (!plan) {
        b.attempts = 0;
        return false;
      }
      // Every version of every pid: key in the range (prefix-filtered; key order, re-sorted by seq in applyFacts).
      const facts: FactVersion[] = [];
      let after: Uint8Array | undefined;
      for (;;) {
        const page = yield* owner.changes({ from: plan.from, to: plan.upTo, prefix: utf8("pid:"), ...(after ? { after } : {}), limit: 5000 });
        // `after` resumes past a whole key: a key whose versions straddle the page end is re-read next page.
        let items = page.items;
        if (page.more && items.length) {
          const last = fromUtf8(items[items.length - 1]!.key);
          const kept = items.filter((v) => fromUtf8(v.key) !== last);
          if (!kept.length) return yield* new IdentityError({ status: 500, message: `more than 5000 versions of ${JSON.stringify(last)} in one range` });
          items = kept;
        }
        for (const v of items) {
          const key = fromUtf8(v.key);
          if (parseFact(key)) facts.push({ key, value: v.value === null ? null : fromUtf8(v.value), seq: v.seq });
        }
        if (!page.more || !items.length) break;
        after = items[items.length - 1]!.key;
      }
      const r = yield* applyFacts(shardIdentityStore(this.env, shard), facts, { maxGroup: Number(this.env.IDENTITY_MAX_GROUP ?? 1000) });
      if (r.writes.size) {
        const ops = [...r.writes].map(([k, v]) => (v === null ? { kind: "del" as const, key: utf8(k) } : { kind: "put" as const, key: utf8(k), value: utf8(v) }));
        yield* owner.write(ops, `identity:${shard}:${plan.from}-${plan.upTo}`);
      }
      yield* owner.advanceCursor(IDENTITY_CURSOR, plan.from, plan.upTo, `identity:${facts.length}`);
      b.steps++;
      b.facts += facts.length;
      b.applied += r.applied;
      b.parked += r.parked;
      b.recomputed += r.recomputed;
      b.attempts = 0;
      b.lastError = null;
      return true;
    });
  }

  /** Apply everything committed so far (flushing first); admin/test use. */
  drain(shard: number, maxSteps = 100) {
    return Effect.runPromise(
      Effect.gen({ self: this }, function* () {
        const b = yield* this.load(shard);
        b.pokedAt = Date.now();
        for (let i = 0; i < maxSteps; i++) {
          const r = yield* this.step(true);
          if (r === "error") return { steps: i, error: b.lastError };
          if (!r) return { steps: i, error: null };
        }
        return { steps: maxSteps, error: null };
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
}
