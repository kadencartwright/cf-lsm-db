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
 * detected (MissingObject) and the read retries on a refreshed manifest.
 */
import { Effect, type Scope } from "effect";
import { sha256Hex } from "./bytes.ts";
import { isSlateError, MissingObject, type SlateError } from "./errors.ts";
import type { LeaseGrant } from "./engine.ts";
import { decodeWal } from "./log.ts";
import { applyRecord, loadChain, readCommit, type ShardState, type WalRef } from "./manifest.ts";
import { Memtable } from "./memtable.ts";
import type { ByteRange, ListOptions, ObjectStoreShape } from "./store.ts";
import { decode, isolateCache, type RangeCache, type ReadError, TableReader } from "./tables.ts";
import { err } from "./types.ts";
import { type ReadView, type ScanOptions, type ScanResult, viewGet, viewScan } from "./view.ts";

interface Cached {
  state: ShardState;
  loadedAt: number;
  tail?: Memtable;
}

/** How a reader obtains leases (an owner RPC; reader-only clients need only read access to it). */
export interface LeasePort<E = SlateError> {
  acquire(shard: number, o: { ttlMs?: number; minSeq?: number; minGen?: number; shared?: boolean }): Effect.Effect<LeaseGrant, E>;
  renew(shard: number, id: string, ttlMs?: number): Effect.Effect<{ expiresAt: number }, E>;
  release?(shard: number, id: string): Effect.Effect<unknown, E>;
}

export interface ReaderOptions {
  /** Best-effort mode: max age of a cached manifest. Must stay below the owner's gcGraceMs. */
  maxManifestAgeMs: number;
  clock?: () => number;
  /** Protected mode. */
  leases?: LeasePort<unknown>;
  /** Owner's historyRetainMs (default 1h): a cached manifest older than this is reloaded, not walked forward. */
  historyRetainMs?: number;
}

/** Errors of reader operations. */
export type ReaderError = SlateError | ReadError;

/** Store view that checks the session's lease before every fetch (read-only). */
function guardedStore(inner: ObjectStoreShape, guard: Effect.Effect<void, SlateError>): ObjectStoreShape {
  const readOnly = Effect.die(new Error("read-only store"));
  return {
    get: (key: string, range?: ByteRange) => guard.pipe(Effect.andThen(inner.get(key, range))) as never,
    head: (key: string) => guard.pipe(Effect.andThen(inner.head(key))) as never,
    put: () => readOnly,
    putIfAbsent: () => readOnly,
    list: (prefix: string, opts?: ListOptions) => inner.list(prefix, opts),
    delete: () => readOnly,
  };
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
    private readonly store: ObjectStoreShape,
    public grant: LeaseGrant,
    private readonly port: LeasePort<unknown>,
    private readonly cache: RangeCache,
    private readonly now: () => number,
    private readonly o: { autoRenew: boolean; ttlMs?: number; atSeq: number },
  ) {
    this.tables = new TableReader(guardedStore(store, this.guard()), cache);
  }
  get atSeq() {
    return this.o.atSeq;
  }
  get expiresAt() {
    return this.grant.expiresAt;
  }

  /** Fails with LeaseExpired unless the lease (minus skew) still protects the view. */
  guard(): Effect.Effect<void, SlateError> {
    const self = this;
    return Effect.gen(function* () {
      self.stats.guardChecks++;
      if (self.closed) return yield* Effect.fail(err.leaseExpired("read session closed"));
      if (self.now() < self.grant.expiresAt - self.grant.skewMs) return;
      if (!self.o.autoRenew) return yield* Effect.fail(err.leaseExpired(`reader lease ${self.grant.id} expired; reopen the read`));
      const r = yield* self.port
        .renew(self.grant.shard, self.grant.id, self.o.ttlMs)
        .pipe(Effect.mapError((x) => err.leaseExpired(`reader lease ${self.grant.id} could not be renewed (${String((x as { message?: string })?.message ?? x)}); reopen the read`)));
      self.grant = { ...self.grant, expiresAt: r.expiresAt };
      self.stats.renewals++;
      if (self.now() >= self.grant.expiresAt - self.grant.skewMs) return yield* Effect.fail(err.leaseExpired(`reader lease ${self.grant.id} expired; reopen the read`));
    });
  }

  /** Explicit renewal for callers that pause between pages. */
  renew() {
    return this.port.renew(this.grant.shard, this.grant.id, this.o.ttlMs).pipe(
      Effect.tap((r) =>
        Effect.sync(() => {
          this.grant = { ...this.grant, expiresAt: r.expiresAt };
          this.stats.renewals++;
        }),
      ),
    );
  }

  private view(): Effect.Effect<ReadView, ReaderError> {
    return Effect.gen({ self: this }, function* () {
      if (!this.tail) this.tail = yield* walTail(this.grant.view.wals, this.store, this.cache, this.guard());
      return { mem: [this.tail], l0: this.grant.view.l0, l1: this.grant.view.l1, atSeq: this.o.atSeq };
    });
  }

  private run<A>(f: (v: ReadView) => Effect.Effect<A, ReaderError>): Effect.Effect<A, ReaderError> {
    return this.view().pipe(
      Effect.flatMap(f),
      Effect.catchTag("MissingObject", (x) => this.guard().pipe(Effect.andThen(Effect.fail(err.corrupt(`object ${x.key} of a leased view is missing (lease ${this.grant.id} live)`))))),
    );
  }

  get(key: Uint8Array): Effect.Effect<Uint8Array | null, ReaderError> {
    return this.run((v) => viewGet(this.tables, v, key).pipe(Effect.map((r) => (r && r.value !== null ? r.value : null))));
  }
  scan(o: ScanOptions): Effect.Effect<ScanResult, ReaderError> {
    return this.run((v) => viewScan(this.tables, v, o));
  }
  close(): Effect.Effect<void> {
    return Effect.suspend(() => {
      if (this.closed) return Effect.void;
      this.closed = true;
      if (this.grant.shared || !this.port.release) return Effect.void;
      return this.port.release(this.grant.shard, this.grant.id).pipe(Effect.ignore);
    });
  }
}

const walTail = (wals: WalRef[], store: ObjectStoreShape, cache: RangeCache, guard?: Effect.Effect<void, SlateError>): Effect.Effect<Memtable, ReaderError> =>
  Effect.gen(function* () {
    const m = new Memtable();
    for (const w of wals) {
      // WAL objects are immutable: decoded entries are cached by object identity.
      const ck = `wal:${w.key}#${w.sha256}`;
      let entries = cache.get<ReturnType<typeof decodeWal>>(ck);
      if (!entries) {
        if (guard) yield* guard;
        const b = yield* store.get(w.key);
        if (!b) return yield* Effect.fail(new MissingObject({ key: w.key }));
        if ((yield* sha256Hex(b)) !== w.sha256) return yield* Effect.fail(err.corrupt(`WAL ${w.key} hash mismatch`));
        entries = yield* decode(() => decodeWal(b));
        cache.set(ck, entries, b.length * 2);
      }
      for (const e of entries) m.apply(e.seq, e.ops);
    }
    return m;
  });

const isMissing = (x: unknown) => (x as { _tag?: string } | null)?._tag === "MissingObject";

export class SnapshotReader {
  private manifests = new Map<number, Cached>();
  readonly tables: TableReader;
  private readonly now: () => number;
  stats = { manifestLoads: 0, manifestRefreshes: 0, walLoads: 0 };

  constructor(
    private readonly store: ObjectStoreShape,
    private readonly opts: ReaderOptions,
    private readonly cache: RangeCache = isolateCache,
  ) {
    this.tables = new TableReader(store, cache);
    this.now = opts.clock ?? Date.now;
  }

  /** Current published manifest, refreshed by probing the next commit slots. */
  manifest(shard: number, force = false): Effect.Effect<Cached, ReaderError> {
    return Effect.gen({ self: this }, function* () {
      const c = this.manifests.get(shard);
      const now = this.now();
      if (c && !force && now - c.loadedAt < this.opts.maxManifestAgeMs) return c;
      let state: ShardState;
      // History older than historyRetainMs may be reclaimed: only walk forward from a recent manifest.
      if (c && now - c.loadedAt < (this.opts.historyRetainMs ?? 3_600_000) - 10_000) {
        this.stats.manifestRefreshes++;
        state = c.state;
        for (;;) {
          const r = yield* readCommit(this.store, shard, state.gen + 1);
          if (!r) break;
          const prev = state;
          state = yield* decode(() => applyRecord(prev, r.record, r.hash));
          if (state.gen - c.state.gen > 256) {
            // Far behind: reload from the newest checkpoint instead of walking.
            state = (yield* loadChain(this.store, shard)).state;
            break;
          }
        }
      } else {
        this.stats.manifestLoads++;
        state = (yield* loadChain(this.store, shard)).state;
      }
      const next: Cached = { state, loadedAt: now, tail: c && c.state.hash === state.hash ? c.tail : undefined };
      this.manifests.set(shard, next);
      return next;
    });
  }

  private tailOf(c: Cached): Effect.Effect<Memtable, ReaderError> {
    if (c.tail) return Effect.succeed(c.tail);
    this.stats.walLoads += c.state.wals.length;
    return walTail(c.state.wals, this.store, this.cache).pipe(Effect.tap((t) => Effect.sync(() => void (c.tail = t))));
  }

  /**
   * Open a leased read session (protected mode). With `snapshotId`, reads at the
   * snapshot's seq; otherwise at the lease's committed seq (>= minSeq). Close it
   * with `close()`, or use `session` for a scoped one.
   */
  open(shard: number, o: { snapshotId?: string; minSeq?: number; ttlMs?: number; autoRenew?: boolean; shared?: boolean } = {}): Effect.Effect<ReadSession, ReaderError> {
    return Effect.gen({ self: this }, function* () {
      const port = this.opts.leases;
      if (!port) return yield* Effect.fail(err.invalid("protected reads need a LeasePort"));
      const lift = <A>(e: Effect.Effect<A, unknown>) => e.pipe(Effect.mapError((x) => (isSlateError(x) ? x : err.unavailable(String((x as { message?: string })?.message ?? x)))));
      let grant = yield* lift(port.acquire(shard, { ttlMs: o.ttlMs, minSeq: o.minSeq, shared: o.shared }));
      let atSeq = grant.seq;
      if (o.snapshotId) {
        let snap = grant.snapshots.find((x) => x.id === o.snapshotId);
        if (!snap) {
          // Shared grant may predate the snapshot: take a fresh dedicated lease.
          grant = yield* lift(port.acquire(shard, { ttlMs: o.ttlMs, minSeq: o.minSeq, shared: false }));
          snap = grant.snapshots.find((x) => x.id === o.snapshotId);
        }
        if (!snap || snap.expiresAt <= this.now()) return yield* Effect.fail(err.snapExpired(`snapshot ${o.snapshotId} on shard ${shard} is not retained (expired, released, or unknown); open a new snapshot`));
        atSeq = snap.seq;
      }
      return new ReadSession(this.store, grant, port, this.cache, this.now, { autoRenew: o.autoRenew ?? true, ttlMs: o.ttlMs, atSeq });
    });
  }

  /** A read session closed (its dedicated lease released) when the scope closes. */
  session(shard: number, o: Parameters<SnapshotReader["open"]>[1] = {}): Effect.Effect<ReadSession, ReaderError, Scope.Scope> {
    return Effect.acquireRelease(this.open(shard, o), (s) => s.close());
  }

  private leased<A>(shard: number, o: { snapshotId?: string; minSeq?: number }, f: (s: ReadSession) => Effect.Effect<A, ReaderError>) {
    return Effect.acquireUseRelease(
      this.open(shard, o),
      (sess) => f(sess).pipe(Effect.map((result) => ({ result, seq: sess.atSeq, expiresAt: sess.expiresAt, gen: sess.grant.gen }))),
      (sess) => sess.close(),
    );
  }

  private withSnapshot<A>(shard: number, snapshotId: string, f: (v: ReadView) => Effect.Effect<A, ReaderError>): Effect.Effect<{ result: A; seq: number; expiresAt: number; gen: number }, ReaderError> {
    return Effect.gen({ self: this }, function* () {
      for (let i = 0; ; i++) {
        const c = yield* this.manifest(shard, i > 0);
        const snap = c.state.snapshots.find((s) => s.id === snapshotId);
        if (!snap || snap.expiresAt <= this.now()) {
          if (i === 0) continue; // maybe created after our cached manifest
          return yield* Effect.fail(err.snapExpired(`snapshot ${snapshotId} on shard ${shard} is not retained (expired, released, or unknown); open a new snapshot`));
        }
        const r = yield* Effect.exit(
          Effect.gen({ self: this }, function* () {
            const view: ReadView = { mem: [yield* this.tailOf(c)], l0: c.state.l0, l1: c.state.l1, atSeq: snap.seq };
            return yield* f(view);
          }),
        );
        if (r._tag === "Success") return { result: r.value, seq: snap.seq, expiresAt: snap.expiresAt, gen: c.state.gen };
        if (i < 3 && r.cause.reasons.some((x) => x._tag === "Fail" && isMissing(x.error))) continue; // superseded file collected: refresh manifest
        return yield* Effect.failCause(r.cause);
      }
    });
  }

  getAt(shard: number, snapshotId: string, key: Uint8Array) {
    if (this.opts.leases) return this.leased(shard, { snapshotId }, (s) => s.get(key));
    return this.withSnapshot(shard, snapshotId, (v) => viewGet(this.tables, v, key).pipe(Effect.map((r) => (r && r.value !== null ? r.value : null))));
  }

  scanAt(shard: number, snapshotId: string, o: ScanOptions) {
    if (this.opts.leases) return this.leased(shard, { snapshotId }, (s) => s.scan(o));
    return this.withSnapshot(shard, snapshotId, (v) => viewScan(this.tables, v, o));
  }

  /** Read the latest *published* state (bounded staleness), optionally requiring a session watermark. */
  getPublished(shard: number, key: Uint8Array, minSeq = 0): Effect.Effect<{ value: Uint8Array | null; seq: number; gen: number }, ReaderError> {
    return Effect.gen({ self: this }, function* () {
      if (this.opts.leases) {
        const r = yield* this.leased(shard, { minSeq }, (s) => s.get(key));
        return { value: r.result, seq: r.seq, gen: r.gen };
      }
      for (let i = 0; ; i++) {
        const c = yield* this.manifest(shard, i > 0);
        if (c.state.lastSeq < minSeq) {
          if (i < 3) continue;
          return yield* Effect.fail(err.seq(`published seq ${c.state.lastSeq} < required ${minSeq}`));
        }
        const r = yield* Effect.exit(
          Effect.gen({ self: this }, function* () {
            const v: ReadView = { mem: [yield* this.tailOf(c)], l0: c.state.l0, l1: c.state.l1, atSeq: c.state.lastSeq };
            return yield* viewGet(this.tables, v, key);
          }),
        );
        if (r._tag === "Success") return { value: r.value && r.value.value !== null ? r.value.value : null, seq: c.state.lastSeq, gen: c.state.gen };
        if (i < 3 && r.cause.reasons.some((x) => x._tag === "Fail" && isMissing(x.error))) continue;
        return yield* Effect.failCause(r.cause);
      }
    });
  }
}
