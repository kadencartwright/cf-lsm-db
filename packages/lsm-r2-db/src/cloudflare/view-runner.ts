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
import { fromUtf8, utf8 } from "../core/bytes.ts";
import type { Op, Version } from "../core/types.ts";
import { routingSegment, shardFor } from "../routing.ts";
import { type Env, shardStub, unwrapRpc } from "./shard-owner.ts";

/** Read access for `apply`: the latest committed values on this view's shard. */
export interface ViewReader {
  readonly shard: number;
  get(key: Uint8Array): Promise<Uint8Array | null>;
  /** Keys under `prefix`, in key order. */
  scan(prefix: Uint8Array): AsyncIterable<{ key: Uint8Array; value: Uint8Array }>;
}

export interface ViewDefinition {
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
  apply(batch: Version[], read: ViewReader): Promise<Op[]>;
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

export abstract class ViewRunner<E extends Env = Env> extends DurableObject<E> {
  protected abstract view(): ViewDefinition;
  /** Poll interval while recently poked (ms). */
  protected idleMs = 1000;
  private book: Book | null = null;
  private running: Promise<boolean | "error"> | null = null;

  private async load(shard?: number): Promise<Book> {
    this.book ??= (await this.ctx.storage.get<Book>("book")) ?? { shard: shard ?? -1, steps: 0, versions: 0, writes: 0, attempts: 0, lastError: null, pokedAt: 0 };
    if (shard !== undefined) this.book.shard = shard;
    return this.book;
  }
  private save() {
    return this.ctx.storage.put("book", this.book);
  }

  /** New data may be available on `shard`: make sure a step runs soon. */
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
    const r = await this.step();
    if (r === "error") await this.ctx.storage.setAlarm(Date.now() + Math.min(60_000, 250 * 2 ** Math.min(b.attempts, 8)) * (0.75 + Math.random() / 2));
    else if (r) await this.ctx.storage.setAlarm(Date.now() + 5);
    else if (Date.now() - b.pokedAt < 60_000) await this.ctx.storage.setAlarm(Date.now() + this.idleMs);
  }

  /** Apply everything committed so far (flushing as needed); bounded. */
  async drain(shard: number, maxSteps = 100) {
    const b = await this.load(shard);
    b.pokedAt = Date.now();
    for (let i = 0; i < maxSteps; i++) {
      const r = await this.step();
      if (r === "error") return { steps: i, error: this.book!.lastError };
      if (!r) return { steps: i, error: null };
    }
    return { steps: maxSteps, error: null };
  }

  async status(): Promise<ViewStatus> {
    const b = await this.load();
    return { name: this.view().name, ...b, alarmAt: await this.ctx.storage.getAlarm() };
  }

  private step(): Promise<boolean | "error"> {
    this.running ??= this.doStep().finally(() => (this.running = null));
    return this.running;
  }

  private async doStep(): Promise<boolean | "error"> {
    const b = await this.load();
    const v = this.view();
    const shard = b.shard;
    const owner = shardStub(this.env, shard);
    const shardCount = Number(this.env.SHARD_COUNT ?? "4");
    try {
      await unwrapRpc(owner.registerCursor(shard, v.name, { from: 0, pinsChanges: true, prefix: v.prefix }));
      type Plan = { from: number; upTo: number } | null;
      let plan = (await unwrapRpc(owner.consumerPlan(shard, v.name, v.maxSeqs ?? 2000))) as Plan;
      if (!plan && Date.now() - b.pokedAt < 60_000) {
        const st = (await unwrapRpc(owner.status(shard))) as { lastSeq: number; flushedSeq: number };
        if (st.lastSeq > st.flushedSeq) {
          await unwrapRpc(owner.flush(shard));
          plan = (await unwrapRpc(owner.consumerPlan(shard, v.name, v.maxSeqs ?? 2000))) as Plan;
        }
      }
      if (!plan) {
        b.attempts = 0;
        await this.save();
        return false;
      }
      const all = (await unwrapRpc(owner.changesInOrder(shard, { from: plan.from, to: plan.upTo, prefix: v.prefix }))) as { items: Version[] };
      const read = this.reader(shard);
      // Replay guard: skip versions at or below their domain's applied-through marker.
      const markers = new Map<string, number>();
      const batch: Version[] = [];
      for (const x of all.items) {
        if (isMarker(x.key)) continue;
        const seg = routingSegment(x.key);
        const k = fromUtf8(seg);
        if (!markers.has(k)) {
          const m = await read.get(viewMarkerKey(seg, v.name));
          markers.set(k, m ? Number(fromUtf8(m)) : 0);
        }
        if (x.seq > markers.get(k)!) batch.push(x);
      }
      const ops = batch.length ? await v.apply(batch, read) : [];
      for (const op of ops) if (shardFor(op.key, shardCount) !== shard) throw new Error(`view ${v.name} wrote ${JSON.stringify(fromUtf8(op.key))}, which is not on shard ${shard}`);
      const touched = new Set(batch.map((x) => fromUtf8(routingSegment(x.key))));
      for (const seg of touched) ops.push({ kind: "put", key: viewMarkerKey(utf8(seg), v.name), value: utf8(String(plan.upTo)) });
      if (ops.length) await unwrapRpc(owner.write(shard, ops, `view:${v.name}:${shard}:${plan.from}-${plan.upTo}`));
      await unwrapRpc(owner.advanceCursor(shard, v.name, plan.from, plan.upTo, `view:${batch.length}`));
      b.steps++;
      b.versions += batch.length;
      b.writes += ops.length;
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

  private reader(shard: number): ViewReader {
    const owner = shardStub(this.env, shard);
    return {
      shard,
      get: async (key) => ((await unwrapRpc(owner.get(shard, key))) as { value: Uint8Array | null }).value,
      async *scan(prefix) {
        const end = prefix.slice();
        end[end.length - 1]!++;
        let start = prefix;
        for (;;) {
          const page = (await unwrapRpc(owner.scan(shard, { start, end, limit: 1000 }))) as { items: { key: Uint8Array; value: Uint8Array }[]; more: boolean };
          for (const it of page.items) yield it;
          if (!page.more || !page.items.length) return;
          const last = page.items[page.items.length - 1]!.key;
          start = new Uint8Array(last.length + 1);
          start.set(last);
        }
      },
    };
  }
}
