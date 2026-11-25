/**
 * Lake error model: schema-backed tagged errors (serializable across RPC/HTTP),
 * alongside the DB's `StorageError` for object-store failures.
 */
import type { StorageError } from "@slate/lsm-r2-db";
import { Schema } from "effect";

/** An Iceberg invariant or protocol failure (missing table, commit rejected, attempts exhausted…). */
export class LakeError extends Schema.TaggedError<LakeError>()("LakeError", { message: Schema.String }) {}
/** Malformed or unsupported Avro (manifests, manifest lists). */
export class AvroError extends Schema.TaggedError<AvroError>()("AvroError", { message: Schema.String }) {}
/** Parquet encoding failed (e.g. a required column holds null), or the wasm writer trapped. */
export class ParquetError extends Schema.TaggedError<ParquetError>()("ParquetError", { message: Schema.String }) {}
/** The REST catalog could not be reached or answered unexpectedly. */
export class CatalogClientError extends Schema.TaggedError<CatalogClientError>()("CatalogClientError", { status: Schema.Number, message: Schema.String }) {}
/** lake-compute failed: `grpcStatus` is the gRPC status (-1 = transport / HTTP failure). */
export class ComputeError extends Schema.TaggedError<ComputeError>()("ComputeError", { grpcStatus: Schema.Number, message: Schema.String }) {}

/** Everything the appender, exporter and compaction can fail with. */
export type LakeIoError = StorageError | LakeError | AvroError | ParquetError | CatalogClientError | ComputeError;
