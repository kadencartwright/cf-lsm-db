/** Shared domain types for the engine. All persisted shapes are versioned. */

export type Op =
  | { readonly kind: "put"; readonly key: Uint8Array; readonly value: Uint8Array }
  | { readonly kind: "del"; readonly key: Uint8Array };

/** A version record: tombstones carry `value === null`. */
export interface Version {
  readonly key: Uint8Array;
  readonly seq: number;
  readonly value: Uint8Array | null;
}

export interface EngineConfig {
  /** Target uncompressed bytes per SST data block. */
  blockBytes: number;
  /** Max bytes per SST produced by compaction (flush emits one L0 table). */
  tableBytes: number;
  bloomBitsPerKey: number;
  /** Group commit: seal a WAL group once this many op bytes are pending. */
  groupBytes: number;
  /** Group commit: max wait before sealing a non-full group (0 = next macrotask). */
  groupDelayMs: number;
  /** Max sealed groups uploading/publishing concurrently (WAL uploads overlap; commits stay serial). */
  pipelineDepth: number;
  /** Max pending (accepted but unpublished) bytes before new writes are rejected. */
  maxPendingBytes: number;
  /** Flush the committed hot tail once the memtable reaches this many bytes. */
  flushBytes: number;
  /** Hard bound on unflushed memtable bytes; writes wait then fail with Backpressure. */
  maxUnflushedBytes: number;
  backpressureWaitMs: number;
  /** Write a checkpoint after this many generations. */
  checkpointEvery: number;
  /** Idempotency receipts are retained (and dedupe guaranteed) for this long after commit. */
  dedupeWindowMs: number;
  /** Compaction triggers once L0 has this many tables. */
  l0CompactTrigger: number;
  maxCompactionInputBytes: number;
  /** Compaction input read-ahead: bytes fetched per ranged GET (bounded memory per input). */
  compactionReadaheadBytes: number;
  /** Compaction job lease; an unfinished job is aborted after this. */
  jobLeaseMs: number;
  /**
   * Retired objects are deleted only after this grace. Lease-holding readers are
   * protected for as long as their lease lives; the grace only covers best-effort,
   * lease-less readers (whose reads fail loudly, never silently, if it is exceeded).
   */
  gcGraceMs: number;
  /** Default / maximum reader lease TTL. */
  readerLeaseTtlMs: number;
  maxReaderLeaseTtlMs: number;
  /** Assumed bound on clock skew between owner, readers and GC (added on both sides of lease expiry). */
  clockSkewMs: number;
  /**
   * Commit/checkpoint history is kept at least this long (restore/audit window);
   * older history below a durable checkpoint is reclaimed behind a fenced floor.
   * Also bounds how long a publisher may go unconfirmed before it re-checks the floor.
   */
  historyRetainMs: number;
  /** Minimum generations between history reclamation passes. */
  historyGcEveryGens: number;
  /** Unreferenced objects (crashed uploads, abandoned job outputs) are deleted only after this. */
  orphanGraceMs: number;
  /** Minimum interval between orphan scans (each LISTs the shard's data prefixes). */
  orphanScanIntervalMs: number;
  /** Flush a non-empty hot tail after this idle time even below flushBytes (bounds replay). */
  idleFlushMs: number;
  maxGcDeletes: number;
  defaultSnapshotTtlMs: number;
  maxSnapshotTtlMs: number;
  /** Bytes of immutable ranges cached per isolate. */
  cacheBytes: number;
  /** Retry budget for ambiguous storage outcomes before the writer poisons itself. */
  storageRetries: number;
  maxKeyBytes: number;
  maxValueBytes: number;
  maxBatchBytes: number;
  maxBatchOps: number;
}

export const defaultConfig: EngineConfig = {
  blockBytes: 4096,
  tableBytes: 4 * 1024 * 1024,
  bloomBitsPerKey: 10,
  groupBytes: 256 * 1024,
  groupDelayMs: 2,
  pipelineDepth: 2,
  maxPendingBytes: 8 * 1024 * 1024,
  flushBytes: 2 * 1024 * 1024,
  maxUnflushedBytes: 16 * 1024 * 1024,
  backpressureWaitMs: 2000,
  checkpointEvery: 64,
  dedupeWindowMs: 10 * 60 * 1000,
  l0CompactTrigger: 4,
  maxCompactionInputBytes: 64 * 1024 * 1024,
  compactionReadaheadBytes: 1024 * 1024,
  jobLeaseMs: 5 * 60 * 1000,
  gcGraceMs: 2 * 60 * 1000,
  readerLeaseTtlMs: 60 * 1000,
  maxReaderLeaseTtlMs: 60 * 60 * 1000,
  clockSkewMs: 2000,
  historyRetainMs: 60 * 60 * 1000,
  historyGcEveryGens: 256,
  orphanGraceMs: 30 * 60 * 1000,
  orphanScanIntervalMs: 30 * 60 * 1000,
  idleFlushMs: 60 * 1000,
  maxGcDeletes: 256,
  defaultSnapshotTtlMs: 10 * 60 * 1000,
  maxSnapshotTtlMs: 24 * 60 * 60 * 1000,
  cacheBytes: 16 * 1024 * 1024,
  storageRetries: 6,
  maxKeyBytes: 1024,
  maxValueBytes: 256 * 1024,
  maxBatchBytes: 1024 * 1024,
  maxBatchOps: 1000,
};

export class SlateError extends Error {
  constructor(
    readonly code: SlateErrorCode,
    message: string,
    readonly status: number,
    readonly details?: unknown,
  ) {
    super(message);
    this.name = `SlateError(${code})`;
  }
  toJSON() {
    return { error: this.code, message: this.message, details: this.details };
  }
}

export type SlateErrorCode =
  | "InvalidRequest"
  | "IdempotencyKeyReused"
  | "Backpressure"
  | "Fenced"
  | "Ambiguous"
  | "Unavailable"
  | "SequenceNotReached"
  | "SnapshotExpired"
  | "SnapshotNotFound"
  | "LeaseExpired"
  | "Unauthorized"
  | "Forbidden"
  | "Corruption"
  | "StaleJob"
  | "Crashed";

export const err = {
  invalid: (m: string) => new SlateError("InvalidRequest", m, 400),
  idem: (m: string) => new SlateError("IdempotencyKeyReused", m, 422),
  backpressure: (m: string) => new SlateError("Backpressure", m, 503),
  fenced: (m: string, d?: unknown) => new SlateError("Fenced", m, 503, d),
  ambiguous: (m: string) => new SlateError("Ambiguous", m, 503),
  unavailable: (m: string) => new SlateError("Unavailable", m, 503),
  seq: (m: string) => new SlateError("SequenceNotReached", m, 409),
  snapExpired: (m: string) => new SlateError("SnapshotExpired", m, 410),
  snapMissing: (m: string) => new SlateError("SnapshotNotFound", m, 404),
  leaseExpired: (m: string) => new SlateError("LeaseExpired", m, 410),
  corrupt: (m: string) => new SlateError("Corruption", m, 500),
  staleJob: (m: string) => new SlateError("StaleJob", m, 409),
};

export interface WriteReceipt {
  shard: number;
  seq: number;
  gen: number;
  epoch: number;
  requestId: string | null;
  deduplicated: boolean;
}
