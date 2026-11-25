/**
 * In-process multi-shard facade over ShardEngine, for embedding the database in
 * a single process (Node, tests, examples) on any ObjectStore. Hosts that place
 * shards in separate actors (Durable Objects, Rivet) use ShardEngine directly.
 *
 * Routing is static (see routing.ts): keys sharing a routing segment (text before
 * the first "/") live on one shard, so batches and scans within a segment are
 * single-shard and atomic/consistent. There are no cross-shard transactions and
 * no global snapshot.
 */
import { Effect, type Scope } from "effect";
import { prefixEnd } from "./core/bytes.ts";
import { type EngineDeps, type LeaseGrant, ShardEngine } from "./core/engine.ts";
import { type LeasePort, type ReaderError, type ReadSession, SnapshotReader } from "./core/reader.ts";
import type { ObjectStoreShape } from "./core/store.ts";
import { RangeCache } from "./core/tables.ts";
import { defaultConfig, type EngineConfig, err, type Op, type SlateError, type WriteReceipt } from "./core/types.ts";
import { shardFor } from "./routing.ts";

export interface DatabaseOptions {
  store: ObjectStoreShape;
  shards: number;
  config?: Partial<EngineConfig>;
  clock?: () => number;
  /** Extra per-shard engine deps (e.g. dispatch for compaction). */
  deps?: Partial<Omit<EngineDeps, "store" | "shard" | "config">>;
}

export class Database {
  private constructor(
    readonly store: ObjectStoreShape,
    readonly engines: ShardEngine[],
    readonly reader: SnapshotReader,
  ) {}

  /** Open every shard; the engines' background work stops when the scope closes. */
  static open(o: DatabaseOptions): Effect.Effect<Database, SlateError, Scope.Scope> {
    return Effect.gen(function* () {
      const config = { ...defaultConfig, ...o.config };
      const engines: ShardEngine[] = [];
      for (let i = 0; i < o.shards; i++) engines.push(yield* ShardEngine.open({ store: o.store, shard: i, config, clock: o.clock, ...o.deps }));
      const leases: LeasePort = {
        acquire: (shard, x) => engines[shard]!.acquireReadLease(x),
        renew: (shard, id, ttl) => engines[shard]!.renewReadLease(id, ttl),
        release: (shard, id) => engines[shard]!.releaseReadLease(id),
      };
      return new Database(o.store, engines, new SnapshotReader(o.store, { maxManifestAgeMs: 0, clock: o.clock, leases: leases as LeasePort<unknown>, historyRetainMs: config.historyRetainMs }, new RangeCache(config.cacheBytes)));
    });
  }

  get shardCount() {
    return this.engines.length;
  }
  shardOf(key: Uint8Array) {
    return shardFor(key, this.engines.length);
  }
  engine(shard: number): Effect.Effect<ShardEngine, SlateError> {
    const e = this.engines[shard];
    return e ? Effect.succeed(e) : Effect.fail(err.invalid(`no shard ${shard}`));
  }

  /** Atomic batch; every key must route to the same shard. Idempotent with `requestId`. */
  write(ops: Op[], requestId?: string): Effect.Effect<WriteReceipt, SlateError> {
    if (!ops.length) return Effect.fail(err.invalid("batch must contain at least one op"));
    const s = this.shardOf(ops[0]!.key);
    for (const op of ops) if (this.shardOf(op.key) !== s) return Effect.fail(err.invalid("batch spans shards; cross-shard transactions are not supported"));
    return this.engine(s).pipe(Effect.flatMap((e) => e.write(ops, requestId)));
  }

  get(key: Uint8Array, minSeq?: number) {
    return this.engine(this.shardOf(key)).pipe(Effect.flatMap((e) => e.get(key, minSeq)));
  }

  /** Ordered scan of a prefix (the prefix must include the routing segment). */
  scanPrefix(prefix: Uint8Array, o: { limit?: number; after?: Uint8Array; minSeq?: number } = {}) {
    const start = o.after ? Uint8Array.from([...o.after, 0]) : prefix;
    return this.engine(this.shardOf(prefix)).pipe(Effect.flatMap((e) => e.scan({ start, end: prefixEnd(prefix), limit: o.limit ?? 100 }, o.minSeq)));
  }

  /** Durable snapshot lease on one shard (point-in-time reads through `openRead`). */
  snapshot(shard: number, ttlMs?: number) {
    return this.engine(shard).pipe(Effect.flatMap((e) => e.createSnapshot(ttlMs)));
  }

  /** Leased, fixed view of one shard; reads at a snapshot's seq if given. Closed with the scope. */
  openRead(shard: number, o: { snapshotId?: string; minSeq?: number; ttlMs?: number; autoRenew?: boolean } = {}): Effect.Effect<ReadSession, ReaderError, Scope.Scope> {
    return this.reader.session(shard, o);
  }

  acquireLease(shard: number, o?: Parameters<ShardEngine["acquireReadLease"]>[0]): Effect.Effect<LeaseGrant, SlateError> {
    return this.engine(shard).pipe(Effect.flatMap((e) => e.acquireReadLease(o)));
  }

  /** A deterministic maintenance pass over every shard (flush, plan, GC, checkpoint). */
  maintain() {
    return Effect.forEach(this.engines, (e) => e.maintain());
  }

  /** Wait for background work (orderly shutdown and tests). */
  idle() {
    return Effect.forEach(this.engines, (e) => e.idle(), { discard: true });
  }
}
