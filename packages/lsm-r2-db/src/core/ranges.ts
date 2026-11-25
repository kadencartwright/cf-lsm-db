/**
 * Tiers below the decoded RAM cache, for immutable object ranges only (SST
 * tails and blocks, whole WAL objects). Manifests, commit probes and leases never
 * pass through here.
 *
 * - `LocalRangeTier` (seam A): synchronous, colocated storage (e.g. Durable
 *   Object SQLite). Best-effort: a throw is a miss, bytes are verified by the
 *   same decode/CRC/sha256 checks as R2 bytes, and `offer` must not block or wait
 *   for durability (the tier decides admission and when to write).
 * - `RangeSource` (seam B): where immutable ranges come from on a local miss. The
 *   default reads the object store; remote caches decorate it. A reader session's
 *   lease guard wraps the outermost source.
 */
import { Effect } from "effect";
import type { StorageError } from "./errors.ts";
import type { ObjectStoreShape } from "./store.ts";

export type RangeKind = "tail" | "block" | "wal" | "span";
/** Why a range is read: tiers may admit point reads and skip scans. Compaction spans are never offered. */
export type ReadIntent = "point" | "scan" | "compaction";

/** A byte range of an object that is never rewritten. `check` (footer CRC or sha256) pins its identity. */
export interface ImmutableRange {
  key: string;
  check: string;
  offset: number;
  /** null = the whole object. */
  length: number | null;
  kind: RangeKind;
  intent: ReadIntent;
}

/** Stable id of a range (namespacing across deployments is the tier's job). */
export const rangeId = (r: ImmutableRange) => `${r.key}#${r.check}@${r.offset}+${r.length ?? "all"}`;

export interface LocalRangeTier {
  /** Bytes of `id`, or undefined. Synchronous; may throw (treated as a miss). */
  getSync(id: string): Uint8Array | undefined;
  /** Bytes just read from the source and verified. Non-blocking; the tier may ignore it. */
  offer(id: string, bytes: Uint8Array, range: ImmutableRange): void;
  /** Remove an entry whose bytes failed verification. */
  drop(id: string): void;
}

export interface RangeSource {
  get(range: ImmutableRange): Effect.Effect<Uint8Array | null, StorageError>;
}

/** The pass-through source: ranged GETs on the object store. */
export const storeSource = (store: ObjectStoreShape): RangeSource => ({
  get: (r) => store.get(r.key, r.length === null ? undefined : { offset: r.offset, length: r.length }),
});

/** Run `guard` before every source read (reader sessions: the lease check, renewing if allowed). */
export const guardedSource = <E>(inner: RangeSource, guard: Effect.Effect<void, E>): RangeSource => ({
  get: (r) => guard.pipe(Effect.andThen(inner.get(r))) as Effect.Effect<Uint8Array | null, StorageError>,
});

/**
 * What the synchronous `getCached` path may read from the local tier:
 * "none" = RAM only, "tails" = also SST tails, "all" = tails and blocks.
 * (Phase 1 benchmarks all three before one is chosen.)
 */
export type SyncProbe = "none" | "tails" | "all";

export interface TableTiers {
  local?: LocalRangeTier;
  source?: RangeSource;
  syncProbe?: SyncProbe;
  /** Skip the async-path probe of a range the sync path just missed (default true). */
  probeMemo?: boolean;
}

export interface TierStats {
  /** Async-path local probes. */
  localHits: number;
  localMisses: number;
  /** Sync-path (getCached) local probes. */
  syncLocalHits: number;
  syncLocalMisses: number;
  /** Async probes of a range the sync path had just missed (memo off). */
  duplicateProbes: number;
  /** Async probes skipped by the memo. */
  memoSkips: number;
  /** Local bytes that failed verification (dropped, re-read from the source). */
  localCorrupt: number;
  /** Tier calls that threw (treated as misses / ignored). */
  localErrors: number;
  offers: number;
  sourceGets: number;
}
export const emptyTierStats = (): TierStats => ({ localHits: 0, localMisses: 0, syncLocalHits: 0, syncLocalMisses: 0, duplicateProbes: 0, memoSkips: 0, localCorrupt: 0, localErrors: 0, offers: 0, sourceGets: 0 });
