/**
 * @slate/lsm-r2-db — public API.
 *
 * An ordered key/value LSM database whose only durable authority is an object
 * store with create-if-absent (R2, S3 with If-None-Match, or memory for tests).
 * Each shard has a single writer (ShardEngine) hosted anywhere: a Durable Object
 * (./cloudflare), a Rivet actor (hosts/rivet), or a plain process (Database).
 *
 * Contract highlights (see docs/architecture.md):
 *  - atomic, idempotent per-shard batches (requestId receipts survive R2-only recovery)
 *  - MVCC reads; durable snapshot leases; persisted reader leases for R2-direct readers
 *  - live keys are kept indefinitely; only explicit deletes or an opt-in retention
 *    policy remove data — consumer cursors never imply deletion
 *  - fenced, checkpoint-aware reclamation of metadata history
 *
 * This module knows nothing about any application (no analytics, table formats,
 * codecs or catalogs); those compose on top of these APIs.
 */
export { ObjectStore, type ObjectStoreShape, type ObjectInfo, type ByteRange, type ListPage, type ListOptions, type OpCounts, type CountingStore, countingStore, emptyCounts } from "./core/store.ts";
export { layerMemory, type MemStore, memStore } from "./adapters/memory.ts";
export { layerR2, r2Store } from "./adapters/r2.ts";
export * as Errors from "./core/errors.ts";
export { isSlateError, errorBody, statusOf, StoreError, MissingObject, type StorageError } from "./core/errors.ts";
export { type Pull, toStream as pullToStream, collect as collectPull } from "./core/pull.ts";
export {
  type CompactionJob,
  type CompactionMessage,
  type ConsumerPlan,
  type EngineDeps,
  type EngineMetrics,
  type InstallResult,
  type LeaseGrant,
  type GrantView,
  type ViewCaps,
  type WorkerCaps,
  grantRuns,
  ShardEngine,
  changeStream,
} from "./core/engine.ts";
export { type SortedRun, type RunChange, RunChangeError, applyRunChange, checkRuns } from "./core/runs.ts";
export { runCompaction, type OwnerPort, type CompactionOutcome } from "./core/compactor.ts";
export { SnapshotReader, ReadSession, type LeasePort, type ReaderOptions, type ReaderError } from "./core/reader.ts";
export { readChanges } from "./core/changes.ts";
export { type ShardState, type CommitRecord, type CursorRec, type RetentionPolicyRec, type ReaderLeaseRec, type SnapshotRec, keys, loadChain, readFloor } from "./core/manifest.ts";
export type { SstRef } from "./core/sst.ts";
export { TableReader, RangeCache, isolateCache, type ReadError, type WalEntries } from "./core/tables.ts";
export { type ImmutableRange, type LocalRangeTier, type RangeKind, type RangeSource, type ReadIntent, type SyncProbe, type TableTiers, type TierStats, emptyTierStats, guardedSource, rangeId, storeSource } from "./core/ranges.ts";
export type { ReadView, ScanOptions, ScanResult } from "./core/view.ts";
export { defaultConfig, type EngineConfig, err, type Op, SlateError, type SlateErrorCode, type Version, type WriteReceipt } from "./core/types.ts";
export { compareBytes, concat, CorruptionError, fromBase64, fromHex, fromUtf8, newId, prefixEnd, randomId, sha256Hex, toBase64, toHex, utf8 } from "./core/bytes.ts";
export { routingSegment, shardFor, shardObjectName } from "./routing.ts";
export { Database, type DatabaseOptions } from "./database.ts";
export { SlateClient, SlateHttpError, SlateTransportError, type SlateClientError, type SlateClientOptions, type BatchOp, type Receipt } from "./client.ts";
