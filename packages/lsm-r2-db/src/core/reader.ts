/**
 * Independent reader: serves fixed-snapshot and "published head" reads from R2
 * without routing data through the owner.
 *
 * Protected mode (a LeasePort is configured): the reader obtains a persisted
 * reader lease from the owner, which hands over the exact view (tables + WAL
 * tail) at the lease generation. GC never deletes an object of a leased view
 * while the lease is live; before every object fetch the session checks its
 * lease (minus the clock-skew margin), renews it if allowed, and otherwise fails
 * with LeaseExpired. A long or paused read therefore stays protected or fails
 * and must reopen; it never reads a partially collected view.
 *
 * Best-effort mode (no LeasePort, R2-only): the reader folds the commit chain
 * itself and is protected only by the owner's gcGraceMs. A collected object is
 * detected (MissingObjectError) and the read retries on a refreshed manifest.
 */
import { CorruptionError, sha256Hex } from "./bytes.ts";
import { decodeWal } from "./log.ts";
import type { LeaseGrant } from "./engine.ts";
import { applyRecord, loadChain, readCommit, type ShardState, type WalRef } from "./manifest.ts";
import { Memtable } from "./memtable.ts";
import type { ByteRange, ObjectStore } from "./store.ts";
import { isolateCache, MissingObjectError, RangeCache, TableReader } from "./tables.ts";
import { err } from "./types.ts";
import { type ReadView, type ScanOptions, viewGet, viewScan } from "./view.ts";

interface Cached {
  state: ShardState;
  loadedAt: number;
  tail?: Memtable;
}

/** How a reader obtains leases (an owner RPC; reader-only clients need only read access to it). */
export interface LeasePort {
  acquire(shard: number, o: { ttlMs?: number; minSeq?: number; minGen?: number; shared?: boolean }): Promise<LeaseGrant>;
  renew(shard: number, id: string, ttlMs?: number): Promise<{ expiresAt: number }>;
  release?(shard: number, id: string): Promise<unknown>;
}

export interface ReaderOptions {
  /** Best-effort mode: max age of a cached manifest. Must stay below the owner's gcGraceMs. */
  maxManifestAgeMs: number;
  clock?: () => number;
  /** Protected mode. */
  leases?: LeasePort;
  /** Owner's historyRetainMs (default 1h): a cached manifest older than this is reloaded, not walked forward. */
  historyRetainMs?: number;
}

/** Store wrapper that checks the session's lease before every fetch. */
class GuardedStore implements ObjectStore {
  constructor(
    private readonly inner: ObjectStore,
    private readonly guard: () => Promise<void>,
  ) {}
  async get(key: string, range?: ByteRange) {
    await this.guard();
    return this.inner.get(key, range);
  }
  async head(key: string) {
    await this.guard();
    return this.inner.head(key);
  }
  put(): Promise<void> {
    throw new Error("read-only");
  }
  putIfAbsent(): Promise<boolean> {
    throw new Error("read-only");
  }
  list(prefix: string, opts?: { startAfter?: string; cursor?: string; limit?: number }) {
    return this.inner.list(prefix, opts);
  }
  delete(): Promise<void> {
    throw new Error("read-only");
  }
}

/**
 * A leased, fixed view of one shard. Reads at the lease's seq, or at a snapshot
 * seq that was live when the session opened (the leased files keep those
 * versions even if the snapshot later expires).
 */
export class ReadSession {
  readonly tables: TableReader;
  private tail: Memtable | null = null;
  private closed = false;
  stats = { renewals: 0, guardChecks: 0 };
  constructor(
    private readonly store: ObjectStore,
    public grant: LeaseGrant,
    private readonly port: LeasePort,
    private readonly cache: RangeCache,
    private readonly now: () => number,
    private readonly o: { autoRenew: boolean; ttlMs?: number; atSeq: number },
  ) {
    this.tables = new TableReader(new GuardedStore(store, () => this.guard()), cache);
  }
  get atSeq() {
    return this.o.atSeq;
  }
  get expiresAt() {
    return this.grant.expiresAt;
  }

  /** Throws LeaseExpired unless the lease (minus skew) still protects the view. */
  async guard() {
    this.stats.guardChecks++;
    if (this.closed) throw err.leaseExpired("read session closed");
    if (this.now() < this.grant.expiresAt - this.grant.skewMs) return;
    if (!this.o.autoRenew) throw err.leaseExpired(`reader lease ${this.grant.id} expired; reopen the read`);
    try {
      const r = await this.port.renew(this.grant.shard, this.grant.id, this.o.ttlMs);
      this.grant = { ...this.grant, expiresAt: r.expiresAt };
      this.stats.renewals++;
    } catch (x) {
      throw err.leaseExpired(`reader lease ${this.grant.id} could not be renewed (${String((x as Error)?.message ?? x)}); reopen the read`);
    }
    if (this.now() >= this.grant.expiresAt - this.grant.skewMs) throw err.leaseExpired(`reader lease ${this.grant.id} expired; reopen the read`);
  }

  /** Explicit renewal for callers that pause between pages. */
  async renew() {
    const r = await this.port.renew(this.grant.shard, this.grant.id, this.o.ttlMs);
    this.grant = { ...this.grant, expiresAt: r.expiresAt };
    this.stats.renewals++;
    return r;
  }

  private async view(): Promise<ReadView> {
    if (!this.tail) this.tail = await walTail(this.grant.view.wals, this.store, this.cache, () => this.guard());
    return { mem: [this.tail], l0: this.grant.view.l0, l1: this.grant.view.l1, atSeq: this.o.atSeq };
  }

  private async run<T>(f: (v: ReadView) => Promise<T>): Promise<T> {
    try {
      return await f(await this.view());
    } catch (x) {
      if (x instanceof MissingObjectError) {
        await this.guard(); // expired → LeaseExpired
        throw err.corrupt(`object ${x.key} of a leased view is missing (lease ${this.grant.id} live)`);
      }
      throw x;
    }
  }

  async get(key: Uint8Array) {
    return this.run(async (v) => {
      const r = await viewGet(this.tables, v, key);
      return r && r.value !== null ? r.value : null;
    });
  }
  scan(o: ScanOptions) {
    return this.run((v) => viewScan(this.tables, v, o));
  }
  async close() {
    if (this.closed) return;
    this.closed = true;
    if (!this.grant.shared) await this.port.release?.(this.grant.shard, this.grant.id).catch(() => undefined);
  }
}

async function walTail(wals: WalRef[], store: ObjectStore, cache: RangeCache, guard?: () => Promise<void>): Promise<Memtable> {
  const m = new Memtable();
  for (const w of wals) {
    // WAL objects are immutable: decoded entries are cached by object identity.
    const ck = `wal:${w.key}#${w.sha256}`;
    let entries = cache.get<ReturnType<typeof decodeWal>>(ck);
    if (!entries) {
      await guard?.();
      const b = await store.get(w.key);
      if (!b) throw new MissingObjectError(w.key);
      if ((await sha256Hex(b)) !== w.sha256) throw new CorruptionError(`WAL ${w.key} hash mismatch`);
      entries = decodeWal(b);
      cache.set(ck, entries, b.length * 2);
    }
    for (const e of entries) m.apply(e.seq, e.ops);
  }
  return m;
}

export class SnapshotReader {
  private manifests = new Map<number, Cached>();
  readonly tables: TableReader;
  private readonly now: () => number;
  stats = { manifestLoads: 0, manifestRefreshes: 0, walLoads: 0 };

  constructor(
    private readonly store: ObjectStore,
    private readonly opts: ReaderOptions,
    private readonly cache: RangeCache = isolateCache,
  ) {
    this.tables = new TableReader(store, cache);
    this.now = opts.clock ?? Date.now;
  }

  /** Current published manifest, refreshed by probing the next commit slots. */
  async manifest(shard: number, force = false): Promise<Cached> {
    const c = this.manifests.get(shard);
    const now = this.now();
    if (c && !force && now - c.loadedAt < this.opts.maxManifestAgeMs) return c;
    let state: ShardState;
    // History older than historyRetainMs may be reclaimed: only walk forward from a recent manifest.
    if (c && now - c.loadedAt < (this.opts.historyRetainMs ?? 3_600_000) - 10_000) {
      this.stats.manifestRefreshes++;
      state = c.state;
      for (;;) {
        const r = await readCommit(this.store, shard, state.gen + 1);
        if (!r) break;
        state = applyRecord(state, r.record, r.hash);
        if (state.gen - c.state.gen > 256) {
          // Far behind: reload from the newest checkpoint instead of walking.
          state = (await loadChain(this.store, shard)).state;
          break;
        }
      }
    } else {
      this.stats.manifestLoads++;
      state = (await loadChain(this.store, shard)).state;
    }
    const next: Cached = { state, loadedAt: now, tail: c && c.state.hash === state.hash ? c.tail : undefined };
    this.manifests.set(shard, next);
    return next;
  }

  private async tailOf(c: Cached): Promise<Memtable> {
    if (c.tail) return c.tail;
    this.stats.walLoads += c.state.wals.length;
    c.tail = await walTail(c.state.wals, this.store, this.cache);
    return c.tail;
  }

  /**
   * Open a leased read session (protected mode). With `snapshotId`, reads at the
   * snapshot's seq; otherwise at the lease's committed seq (>= minSeq).
   */
  async open(shard: number, o: { snapshotId?: string; minSeq?: number; ttlMs?: number; autoRenew?: boolean; shared?: boolean } = {}): Promise<ReadSession> {
    const port = this.opts.leases;
    if (!port) throw err.invalid("protected reads need a LeasePort");
    let grant = await port.acquire(shard, { ttlMs: o.ttlMs, minSeq: o.minSeq, shared: o.shared });
    let atSeq = grant.seq;
    if (o.snapshotId) {
      let snap = grant.snapshots.find((x) => x.id === o.snapshotId);
      if (!snap) {
        // Shared grant may predate the snapshot: take a fresh dedicated lease.
        grant = await port.acquire(shard, { ttlMs: o.ttlMs, minSeq: o.minSeq, shared: false });
        snap = grant.snapshots.find((x) => x.id === o.snapshotId);
      }
      if (!snap || snap.expiresAt <= this.now())
        throw err.snapExpired(`snapshot ${o.snapshotId} on shard ${shard} is not retained (expired, released, or unknown); open a new snapshot`);
      atSeq = snap.seq;
    }
    return new ReadSession(this.store, grant, port, this.cache, this.now, { autoRenew: o.autoRenew ?? true, ttlMs: o.ttlMs, atSeq });
  }

  private async leased<T>(shard: number, o: { snapshotId?: string; minSeq?: number }, f: (s: ReadSession) => Promise<T>) {
    const sess = await this.open(shard, o);
    try {
      return { result: await f(sess), seq: sess.atSeq, expiresAt: sess.expiresAt, gen: sess.grant.gen };
    } finally {
      await sess.close();
    }
  }

  private async withSnapshot<T>(shard: number, snapshotId: string, f: (v: ReadView) => Promise<T>) {
    for (let i = 0; ; i++) {
      const c = await this.manifest(shard, i > 0);
      const snap = c.state.snapshots.find((s) => s.id === snapshotId);
      if (!snap || snap.expiresAt <= this.now()) {
        if (i === 0) continue; // maybe created after our cached manifest
        throw err.snapExpired(`snapshot ${snapshotId} on shard ${shard} is not retained (expired, released, or unknown); open a new snapshot`);
      }
      try {
        const view: ReadView = { mem: [await this.tailOf(c)], l0: c.state.l0, l1: c.state.l1, atSeq: snap.seq };
        return { result: await f(view), seq: snap.seq, expiresAt: snap.expiresAt, gen: c.state.gen };
      } catch (x) {
        if (x instanceof MissingObjectError && i < 3) continue; // superseded file collected: refresh manifest
        throw x;
      }
    }
  }

  getAt(shard: number, snapshotId: string, key: Uint8Array) {
    if (this.opts.leases) return this.leased(shard, { snapshotId }, (s) => s.get(key));
    return this.withSnapshot(shard, snapshotId, async (v) => {
      const r = await viewGet(this.tables, v, key);
      return r && r.value !== null ? r.value : null;
    });
  }

  scanAt(shard: number, snapshotId: string, o: ScanOptions) {
    if (this.opts.leases) return this.leased(shard, { snapshotId }, (s) => s.scan(o));
    return this.withSnapshot(shard, snapshotId, (v) => viewScan(this.tables, v, o));
  }

  /** Read the latest *published* state (bounded staleness), optionally requiring a session watermark. */
  async getPublished(shard: number, key: Uint8Array, minSeq = 0) {
    if (this.opts.leases) {
      const r = await this.leased(shard, { minSeq }, (s) => s.get(key));
      return { value: r.result, seq: r.seq, gen: r.gen };
    }
    for (let i = 0; ; i++) {
      const c = await this.manifest(shard, i > 0);
      if (c.state.lastSeq < minSeq) {
        if (i < 3) continue;
        throw err.seq(`published seq ${c.state.lastSeq} < required ${minSeq}`);
      }
      try {
        const v: ReadView = { mem: [await this.tailOf(c)], l0: c.state.l0, l1: c.state.l1, atSeq: c.state.lastSeq };
        const r = await viewGet(this.tables, v, key);
        return { value: r && r.value !== null ? r.value : null, seq: c.state.lastSeq, gen: c.state.gen };
      } catch (x) {
        if (x instanceof MissingObjectError && i < 3) continue;
        throw x;
      }
    }
  }
}
