/**
 * Object storage abstraction. The engine only needs this narrow surface, which
 * maps 1:1 onto the R2 Workers binding. `R2Store` is the production adapter;
 * `MemStore` exists for fast pure-Node model tests; `FaultStore` wraps any store
 * (including the real emulated R2 binding) to inject crashes, lost responses,
 * delays and pauses; `CountingStore` instruments operation counts.
 */

export interface ObjectInfo {
  key: string;
  size: number;
  /** Upload time in ms since epoch (from the store). */
  uploaded: number;
}

export type ByteRange = { offset: number; length: number } | { suffix: number };

export interface ListPage {
  objects: ObjectInfo[];
  cursor: string | undefined;
}

export interface ObjectStore {
  get(key: string, range?: ByteRange): Promise<Uint8Array | null>;
  head(key: string): Promise<ObjectInfo | null>;
  /** Unconditional put. Used only for uniquely named immutable artifacts and the advisory head hint. */
  put(key: string, data: Uint8Array): Promise<void>;
  /** Conditional create (If-None-Match: *). Returns false when the key already exists. */
  putIfAbsent(key: string, data: Uint8Array): Promise<boolean>;
  list(prefix: string, opts?: { startAfter?: string; cursor?: string; limit?: number }): Promise<ListPage>;
  delete(keys: string[]): Promise<void>;
}

export class R2Store implements ObjectStore {
  constructor(private readonly bucket: R2Bucket) {}
  async get(key: string, range?: ByteRange) {
    const obj = await this.bucket.get(key, range ? { range } : undefined);
    if (!obj) return null;
    return new Uint8Array(await obj.arrayBuffer());
  }
  async head(key: string) {
    const h = await this.bucket.head(key);
    return h ? { key: h.key, size: h.size, uploaded: h.uploaded.getTime() } : null;
  }
  async put(key: string, data: Uint8Array) {
    await this.bucket.put(key, data);
  }
  async putIfAbsent(key: string, data: Uint8Array) {
    const r = await this.bucket.put(key, data, { onlyIf: { etagDoesNotMatch: "*" } });
    return r !== null;
  }
  async list(prefix: string, opts: { startAfter?: string; cursor?: string; limit?: number } = {}) {
    const r = await this.bucket.list({
      prefix,
      limit: opts.limit ?? 1000,
      ...(opts.cursor ? { cursor: opts.cursor } : opts.startAfter ? { startAfter: opts.startAfter } : {}),
    });
    return {
      objects: r.objects.map((o) => ({ key: o.key, size: o.size, uploaded: o.uploaded.getTime() })),
      cursor: r.truncated ? r.cursor : undefined,
    };
  }
  async delete(keys: string[]) {
    // R2 delete accepts up to 1000 keys per call.
    for (let i = 0; i < keys.length; i += 1000) await this.bucket.delete(keys.slice(i, i + 1000));
  }
}

/** In-memory store for pure-Node model tests. Semantics mirror R2 strong consistency. */
export class MemStore implements ObjectStore {
  readonly objects = new Map<string, { data: Uint8Array; uploaded: number }>();
  constructor(private readonly now: () => number = () => Date.now()) {}
  async get(key: string, range?: ByteRange) {
    const o = this.objects.get(key);
    if (!o) return null;
    if (!range) return o.data.slice();
    if ("suffix" in range) return o.data.slice(Math.max(0, o.data.length - range.suffix));
    return o.data.slice(range.offset, range.offset + range.length);
  }
  async head(key: string) {
    const o = this.objects.get(key);
    return o ? { key, size: o.data.length, uploaded: o.uploaded } : null;
  }
  async put(key: string, data: Uint8Array) {
    this.objects.set(key, { data: data.slice(), uploaded: this.now() });
  }
  async putIfAbsent(key: string, data: Uint8Array) {
    if (this.objects.has(key)) return false;
    await this.put(key, data);
    return true;
  }
  async list(prefix: string, opts: { startAfter?: string; cursor?: string; limit?: number } = {}) {
    const after = opts.cursor ?? opts.startAfter ?? "";
    const limit = opts.limit ?? 1000;
    const keys = [...this.objects.keys()].filter((k) => k.startsWith(prefix) && k > after).sort();
    const page = keys.slice(0, limit);
    return {
      objects: page.map((k) => ({ key: k, size: this.objects.get(k)!.data.length, uploaded: this.objects.get(k)!.uploaded })),
      cursor: keys.length > limit ? page[page.length - 1] : undefined,
    };
  }
  async delete(keys: string[]) {
    for (const k of keys) this.objects.delete(k);
  }
}

export type StoreOp = "get" | "head" | "put" | "putIfAbsent" | "list" | "delete";

export interface OpCounts {
  get: number;
  rangeGet: number;
  head: number;
  put: number;
  putIfAbsent: number;
  putIfAbsentConflict: number;
  list: number;
  delete: number;
  deletedKeys: number;
  bytesRead: number;
  bytesWritten: number;
  /** R2 pricing classes: A = put/list (and conditional put), B = get/head. Deletes are free. */
  classA: number;
  classB: number;
}

export const emptyCounts = (): OpCounts => ({
  get: 0,
  rangeGet: 0,
  head: 0,
  put: 0,
  putIfAbsent: 0,
  putIfAbsentConflict: 0,
  list: 0,
  delete: 0,
  deletedKeys: 0,
  bytesRead: 0,
  bytesWritten: 0,
  classA: 0,
  classB: 0,
});

export class CountingStore implements ObjectStore {
  counts = emptyCounts();
  constructor(readonly inner: ObjectStore) {}
  reset() {
    const c = this.counts;
    this.counts = emptyCounts();
    return c;
  }
  async get(key: string, range?: ByteRange) {
    if (range) this.counts.rangeGet++;
    else this.counts.get++;
    this.counts.classB++;
    const r = await this.inner.get(key, range);
    if (r) this.counts.bytesRead += r.length;
    return r;
  }
  async head(key: string) {
    this.counts.head++;
    this.counts.classB++;
    return this.inner.head(key);
  }
  async put(key: string, data: Uint8Array) {
    this.counts.put++;
    this.counts.classA++;
    this.counts.bytesWritten += data.length;
    return this.inner.put(key, data);
  }
  async putIfAbsent(key: string, data: Uint8Array) {
    this.counts.putIfAbsent++;
    this.counts.classA++;
    this.counts.bytesWritten += data.length;
    const ok = await this.inner.putIfAbsent(key, data);
    if (!ok) this.counts.putIfAbsentConflict++;
    return ok;
  }
  async list(prefix: string, opts?: { startAfter?: string; cursor?: string; limit?: number }) {
    this.counts.list++;
    this.counts.classA++;
    return this.inner.list(prefix, opts);
  }
  async delete(keys: string[]) {
    this.counts.delete++;
    this.counts.deletedKeys += keys.length;
    return this.inner.delete(keys);
  }
}

// ---------------- fault injection ----------------

export class InjectedFault extends Error {
  override name = "InjectedFault";
}
/** Thrown to simulate the process dying at a precise point. The engine poisons itself. */
export class CrashFault extends Error {
  override name = "CrashFault";
}

export interface FaultContext {
  op: StoreOp;
  key: string;
  phase: "before" | "after";
}

/**
 * A fault rule. `before` faults happen without performing the operation;
 * `after` faults perform it and then lose the response (an ambiguous outcome).
 */
export interface FaultRule {
  op?: StoreOp | StoreOp[];
  keyIncludes?: string;
  phase: "before" | "after";
  action: "error" | "crash" | "delay" | "pause";
  /** How many times the rule fires (default 1). */
  times?: number;
  delayMs?: number;
  /** For `pause`: resolves when released. */
  gate?: Promise<void>;
  /** Invoked when the rule fires (e.g. to signal a test that a writer is paused). */
  onFire?: (ctx: FaultContext) => void;
}

export class FaultStore implements ObjectStore {
  rules: FaultRule[] = [];
  fired: FaultContext[] = [];
  constructor(readonly inner: ObjectStore) {}

  add(rule: FaultRule) {
    this.rules.push({ times: 1, ...rule });
    return this;
  }
  clear() {
    this.rules = [];
  }

  private async hit(op: StoreOp, key: string, phase: "before" | "after") {
    for (const r of this.rules) {
      if (r.phase !== phase || (r.times ?? 1) <= 0) continue;
      const ops = r.op === undefined ? undefined : Array.isArray(r.op) ? r.op : [r.op];
      if (ops && !ops.includes(op)) continue;
      if (r.keyIncludes !== undefined && !key.includes(r.keyIncludes)) continue;
      r.times = (r.times ?? 1) - 1;
      const ctx = { op, key, phase };
      this.fired.push(ctx);
      r.onFire?.(ctx);
      switch (r.action) {
        case "error":
          throw new InjectedFault(`injected ${phase} ${op} ${key}`);
        case "crash":
          throw new CrashFault(`crash ${phase} ${op} ${key}`);
        case "delay":
          await new Promise((res) => setTimeout(res, r.delayMs ?? 10));
          break;
        case "pause":
          await r.gate;
          break;
      }
    }
  }
  private async wrap<T>(op: StoreOp, key: string, f: () => Promise<T>): Promise<T> {
    await this.hit(op, key, "before");
    const r = await f();
    await this.hit(op, key, "after");
    return r;
  }
  get(key: string, range?: ByteRange) {
    return this.wrap("get", key, () => this.inner.get(key, range));
  }
  head(key: string) {
    return this.wrap("head", key, () => this.inner.head(key));
  }
  put(key: string, data: Uint8Array) {
    return this.wrap("put", key, () => this.inner.put(key, data));
  }
  putIfAbsent(key: string, data: Uint8Array) {
    return this.wrap("putIfAbsent", key, () => this.inner.putIfAbsent(key, data));
  }
  list(prefix: string, opts?: { startAfter?: string; cursor?: string; limit?: number }) {
    return this.wrap("list", prefix, () => this.inner.list(prefix, opts));
  }
  delete(keys: string[]) {
    return this.wrap("delete", keys.join(","), () => this.inner.delete(keys));
  }
}

export function gate(): { promise: Promise<void>; release: () => void } {
  let release!: () => void;
  const promise = new Promise<void>((r) => (release = r));
  return { promise, release };
}
