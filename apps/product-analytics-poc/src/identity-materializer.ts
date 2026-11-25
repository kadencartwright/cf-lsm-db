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
import { utf8 } from "@slate/lsm-r2-db";
import { shardStub, unwrapRpc } from "@slate/lsm-r2-db/cloudflare";
import { applyFacts, type FactVersion, IDENTITY_CURSOR, type IdentityStore, parseFact } from "./identity.ts";
import type { ShardStatus } from "./coordinator.ts";
import type { AnalyticsEnv } from "./worker.ts";

const te = new TextEncoder();
const td = new TextDecoder();

/** IdentityStore over a shard owner's get/scan RPCs (latest committed values). */
export function shardIdentityStore(env: AnalyticsEnv, shard: number): IdentityStore {
  const owner = shardStub(env, shard);
  return {
    get: async (k) => {
      const r = (await unwrapRpc(owner.get(shard, te.encode(k)))) as { value: Uint8Array | null };
      return r.value === null ? null : td.decode(r.value);
    },
    scan: async (prefix) => {
      const p = te.encode(prefix);
      const end = p.slice();
      end[end.length - 1]!++;
      const out: { key: string; value: string }[] = [];
      let start = p;
      for (;;) {
        const page = (await unwrapRpc(owner.scan(shard, { start, end, limit: 1000 }))) as { items: { key: Uint8Array; value: Uint8Array }[]; more: boolean };
        for (const it of page.items) out.push({ key: td.decode(it.key), value: td.decode(it.value) });
        if (!page.more || !page.items.length) return out;
        const last = page.items[page.items.length - 1]!.key;
        start = new Uint8Array(last.length + 1);
        start.set(last);
      }
    },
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
  private running: Promise<boolean | "error"> | null = null;

  private async load(shard?: number) {
    this.book ??= (await this.ctx.storage.get<Book>("book")) ?? { shard: shard ?? -1, pokedAt: 0, steps: 0, facts: 0, applied: 0, parked: 0, recomputed: 0, attempts: 0, lastError: null };
    if (shard !== undefined) this.book.shard = shard;
    return this.book;
  }
  private save() {
    return this.ctx.storage.put("book", this.book);
  }

  async poke(shard: number) {
    const b = await this.load(shard);
    b.pokedAt = Date.now();
    await this.save();
    if ((await this.ctx.storage.getAlarm()) === null) await this.ctx.storage.setAlarm(Date.now() + 20);
    return true;
  }

  override async alarm() {
    const b = await this.load();
    if (b.shard < 0) return;
    const more = await this.step(true);
    if (more === "error") await this.ctx.storage.setAlarm(Date.now() + Math.min(60_000, 250 * 2 ** Math.min(b.attempts, 8)) * (0.75 + Math.random() / 2));
    else if (more) await this.ctx.storage.setAlarm(Date.now() + 5);
    else if (Date.now() - b.pokedAt < 60_000) await this.ctx.storage.setAlarm(Date.now() + Number(this.env.IDENTITY_IDLE_MS ?? 1000));
  }

  step(flushIfPoked = false): Promise<boolean | "error"> {
    this.running ??= this.doStep(flushIfPoked).finally(() => (this.running = null));
    return this.running;
  }

  private async doStep(flushIfPoked: boolean): Promise<boolean | "error"> {
    const b = await this.load();
    const shard = b.shard;
    const owner = shardStub(this.env, shard);
    try {
      // pinsChanges: false — identity facts are append-only, so nothing unread can be compacted away,
      // and a lagging identity cursor must not hold back other consumers or retention.
      await unwrapRpc(owner.registerCursor(shard, IDENTITY_CURSOR, { from: 0, pinsChanges: false }));
      let plan = (await unwrapRpc(owner.consumerPlan(shard, IDENTITY_CURSOR, 2000))) as { from: number; upTo: number; tables: never[] } | null;
      if (!plan && flushIfPoked && Date.now() - b.pokedAt < 60_000) {
        const st = (await unwrapRpc(owner.status(shard))) as ShardStatus;
        if (st.lastSeq > st.flushedSeq) {
          await unwrapRpc(owner.flush(shard));
          plan = (await unwrapRpc(owner.consumerPlan(shard, IDENTITY_CURSOR, 2000))) as typeof plan;
        }
      }
      if (!plan) {
        b.attempts = 0;
        await this.save();
        return false;
      }
      // Every version of every pid: key in the range (prefix-filtered; key order, re-sorted by seq in applyFacts).
      const facts: FactVersion[] = [];
      let after: Uint8Array | undefined;
      for (;;) {
        const page = (await unwrapRpc(owner.changes(shard, { from: plan.from, to: plan.upTo, prefix: utf8("pid:"), after, limit: 5000 }))) as { items: { key: Uint8Array; value: Uint8Array | null; seq: number }[]; more: boolean };
        // `after` resumes past a whole key: a key whose versions straddle the page end is re-read next page.
        let items = page.items;
        if (page.more && items.length) {
          const last = td.decode(items[items.length - 1]!.key);
          const kept = items.filter((v) => td.decode(v.key) !== last);
          if (!kept.length) throw new Error(`more than 5000 versions of ${JSON.stringify(last)} in one range`);
          items = kept;
        }
        for (const v of items) {
          const key = td.decode(v.key);
          if (parseFact(key)) facts.push({ key, value: v.value === null ? null : td.decode(v.value), seq: v.seq });
        }
        if (!page.more || !items.length) break;
        after = items[items.length - 1]!.key;
      }
      const r = await applyFacts(shardIdentityStore(this.env, shard), facts, { maxGroup: Number(this.env.IDENTITY_MAX_GROUP ?? 1000) });
      if (r.writes.size) {
        const ops = [...r.writes].map(([k, v]) => (v === null ? { kind: "del" as const, key: te.encode(k) } : { kind: "put" as const, key: te.encode(k), value: te.encode(v) }));
        await unwrapRpc(owner.write(shard, ops, `identity:${shard}:${plan.from}-${plan.upTo}`));
      }
      await unwrapRpc(owner.advanceCursor(shard, IDENTITY_CURSOR, plan.from, plan.upTo, `identity:${facts.length}`));
      b.steps++;
      b.facts += facts.length;
      b.applied += r.applied;
      b.parked += r.parked;
      b.recomputed += r.recomputed;
      b.attempts = 0;
      b.lastError = null;
      await this.save();
      return true;
    } catch (x) {
      b.attempts++;
      b.lastError = String((x as Error)?.stack ?? x).slice(0, 2000);
      await this.save();
      return "error";
    }
  }

  /** Apply everything committed so far (flushing first); admin/test use. */
  async drain(shard: number, maxSteps = 100) {
    await this.load(shard);
    this.book!.pokedAt = Date.now();
    for (let i = 0; i < maxSteps; i++) {
      const r = await this.step(true);
      if (r === "error") return { steps: i, error: this.book!.lastError };
      if (!r) return { steps: i, error: null };
    }
    return { steps: maxSteps, error: null };
  }

  async status() {
    const b = await this.load();
    return { ...b, alarmAt: await this.ctx.storage.getAlarm() };
  }
}
