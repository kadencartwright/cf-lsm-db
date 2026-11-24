/**
 * Independent reader: serves fixed-snapshot reads (and "published head" reads)
 * from R2 alone, with no owner involvement. It discovers the manifest through
 * the validated commit chain, overlays the published-but-unflushed WAL tail,
 * and reads SST blocks with ranged GETs through the immutable cache.
 */
import { CorruptionError, sha256Hex } from "./bytes.ts";
import { decodeWal } from "./log.ts";
import { applyRecord, loadChain, readCommit, type ShardState } from "./manifest.ts";
import { Memtable } from "./memtable.ts";
import type { ObjectStore } from "./store.ts";
import { isolateCache, MissingObjectError, RangeCache, TableReader } from "./tables.ts";
import { err } from "./types.ts";
import { type ReadView, type ScanOptions, viewGet, viewScan } from "./view.ts";

interface Cached {
  state: ShardState;
  loadedAt: number;
  tail?: Memtable;
}

export interface ReaderOptions {
  /** Max age of a cached manifest. Must stay below the owner's gcGraceMs. */
  maxManifestAgeMs: number;
  clock?: () => number;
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
    if (c) {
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
    const m = new Memtable();
    for (const w of c.state.wals) {
      // WAL objects are immutable: decoded entries are cached by object identity.
      const ck = `wal:${w.key}#${w.sha256}`;
      let entries = this.cache.get<ReturnType<typeof decodeWal>>(ck);
      if (!entries) {
        const b = await this.store.get(w.key);
        if (!b) throw new MissingObjectError(w.key);
        if ((await sha256Hex(b)) !== w.sha256) throw new CorruptionError(`WAL ${w.key} hash mismatch`);
        this.stats.walLoads++;
        entries = decodeWal(b);
        this.cache.set(ck, entries, b.length * 2);
      }
      for (const e of entries) m.apply(e.seq, e.ops);
    }
    c.tail = m;
    return m;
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
    return this.withSnapshot(shard, snapshotId, async (v) => {
      const r = await viewGet(this.tables, v, key);
      return r && r.value !== null ? r.value : null;
    });
  }

  scanAt(shard: number, snapshotId: string, o: ScanOptions) {
    return this.withSnapshot(shard, snapshotId, (v) => viewScan(this.tables, v, o));
  }

  /** Read the latest *published* state (bounded staleness), optionally requiring a session watermark. */
  async getPublished(shard: number, key: Uint8Array, minSeq = 0) {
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
