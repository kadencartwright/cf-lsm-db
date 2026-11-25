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
/**
 * Why a range is read. "point" and "scan" (the first blocks of a range scan)
 * fill RAM and may be admitted; "bulk" (a scan past its first blocks) uses RAM
 * and local hits but fills neither; "compaction" bypasses both tiers.
 */
export type ReadIntent = "point" | "scan" | "bulk" | "compaction";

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

/**
 * Which source-read ranges are offered to the local tier (offers cost durable
 * writes; hits never do). Point and short-scan reads only; never compaction or
 * bulk-scan reads.
 *   "all"          every eligible tail and block on its first source read (A)
 *   "second-fetch" tails and blocks on their second source read (B)
 *   "meta-second"  tails at once; blocks on their second source read (C)
 *   "meta-repeat"  tails at once; blocks on their `repeat`-th logical access,
 *                  RAM hits included, using the bytes RAM already holds (D)
 * WAL objects are offered only with `wal: true` (they are short-lived: flushed
 * into tables soon after they are written).
 */
export type AdmissionPolicy = "all" | "second-fetch" | "meta-second" | "meta-repeat";
export interface AdmissionConfig {
  policy: AdmissionPolicy;
  /** meta-repeat: logical accesses before a block is offered (>= 2). */
  repeat: number;
  /** Source reads remembered for second-fetch decisions (32-bit hashes, FIFO). */
  seenEntries: number;
  wal: boolean;
}
/**
 * Default: meta-repeat. Measured (results/admission-bench.json): it is the only
 * policy that persists a small hot working set that RAM never evicts (restart
 * R2 GETs 2,740 → 46 uniform, 1,827 → 771 hot, where meta-second and
 * second-fetch save nothing), matches second-fetch when the working set exceeds
 * RAM, and writes fewer rows than "all" when blocks are read once.
 */
export const defaultAdmission: AdmissionConfig = { policy: "meta-repeat", repeat: 2, seenEntries: 65_536, wal: false };

/** A bounded FIFO set of 32-bit hashes of range ids (about 4 bytes per entry plus the set). */
export class SeenSet {
  private ring: Int32Array;
  private set = new Set<number>();
  private pos = 0;
  private filled = 0;
  constructor(readonly capacity: number) {
    this.ring = new Int32Array(Math.max(1, capacity));
  }
  static hash(id: string): number {
    let h = 0x811c9dc5;
    for (let i = 0; i < id.length; i++) h = Math.imul(h ^ id.charCodeAt(i), 0x01000193);
    return h | 0;
  }
  /** True if `id` was seen before; records it either way. */
  seen(id: string): boolean {
    const h = SeenSet.hash(id);
    if (this.set.has(h)) return true;
    if (this.filled === this.ring.length) this.set.delete(this.ring[this.pos]!);
    else this.filled++;
    this.ring[this.pos] = h;
    this.pos = (this.pos + 1) % this.ring.length;
    this.set.add(h);
    return false;
  }
  get size() {
    return this.set.size;
  }
}

export interface TableTiers {
  local?: LocalRangeTier;
  source?: RangeSource;
  syncProbe?: SyncProbe;
  /** Skip the async-path probe of a range the sync path just missed (default true). */
  probeMemo?: boolean;
  admission?: Partial<AdmissionConfig>;
  /** Blocks of one scan iterator read with intent "scan" before it switches to "bulk" (default 4). */
  shortScanBlocks?: number;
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
  /** By range kind: RAM hits, local hits (both paths), source reads, offers. */
  byKind: Record<"tail" | "block" | "wal", { ram: number; local: number; source: number; offers: number }>;
  /** Offers made later from RAM bytes (meta-repeat). */
  lateOffers: number;
  /** Source reads not offered: first sight (second-fetch policies), bulk, compaction, WAL. */
  notAdmitted: number;
  /** Bulk-scan blocks read without filling RAM. */
  bulkReads: number;
}
const kindStats = () => ({ ram: 0, local: 0, source: 0, offers: 0 });
export const emptyTierStats = (): TierStats => ({ localHits: 0, localMisses: 0, syncLocalHits: 0, syncLocalMisses: 0, duplicateProbes: 0, memoSkips: 0, localCorrupt: 0, localErrors: 0, offers: 0, sourceGets: 0, byKind: { tail: kindStats(), block: kindStats(), wal: kindStats() }, lateOffers: 0, notAdmitted: 0, bulkReads: 0 });
