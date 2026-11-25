/**
 * Error model. Every failure the engine reports is a schema-backed tagged error:
 * yieldable in `Effect.gen`, matchable with `Effect.catchTag`, and serializable
 * across RPC/HTTP boundaries (the Cloudflare host encodes them with their schema).
 *
 * Storage adapters fail with `StoreError` (transient by default); fault-injection
 * stores in tests fail with `InjectedFault` (transient) or `CrashFault` (the process
 * "dies": the engine poisons itself). `Corruption` is never retried.
 */
import { Schema } from "effect";

const fields = { message: Schema.String, details: Schema.optional(Schema.Unknown) };

export class InvalidRequest extends Schema.TaggedError<InvalidRequest>()("InvalidRequest", fields) {}
export class IdempotencyKeyReused extends Schema.TaggedError<IdempotencyKeyReused>()("IdempotencyKeyReused", fields) {}
export class Backpressure extends Schema.TaggedError<Backpressure>()("Backpressure", fields) {}
export class Fenced extends Schema.TaggedError<Fenced>()("Fenced", fields) {}
export class Ambiguous extends Schema.TaggedError<Ambiguous>()("Ambiguous", fields) {}
export class Unavailable extends Schema.TaggedError<Unavailable>()("Unavailable", fields) {}
export class SequenceNotReached extends Schema.TaggedError<SequenceNotReached>()("SequenceNotReached", fields) {}
export class SnapshotExpired extends Schema.TaggedError<SnapshotExpired>()("SnapshotExpired", fields) {}
export class SnapshotNotFound extends Schema.TaggedError<SnapshotNotFound>()("SnapshotNotFound", fields) {}
export class LeaseExpired extends Schema.TaggedError<LeaseExpired>()("LeaseExpired", fields) {}
export class Unauthorized extends Schema.TaggedError<Unauthorized>()("Unauthorized", fields) {}
export class Forbidden extends Schema.TaggedError<Forbidden>()("Forbidden", fields) {}
export class Corruption extends Schema.TaggedError<Corruption>()("Corruption", fields) {}
export class StaleJob extends Schema.TaggedError<StaleJob>()("StaleJob", fields) {}
export class Crashed extends Schema.TaggedError<Crashed>()("Crashed", fields) {}
/**
 * The caller does not support the shard's layout format (e.g. a reader that only
 * understands L0 + L1 asking for a view after sorted runs were activated). Never
 * retried: the caller must be upgraded. (Callers that predate this tag decode it
 * as an unknown error, which also fails closed.)
 */
export class IncompatibleFormat extends Schema.TaggedError<IncompatibleFormat>()("IncompatibleFormat", fields) {}

/** Errors the engine and its hosts report to callers. */
export const SlateError = Schema.Union([
  InvalidRequest,
  IdempotencyKeyReused,
  Backpressure,
  Fenced,
  Ambiguous,
  Unavailable,
  SequenceNotReached,
  SnapshotExpired,
  SnapshotNotFound,
  LeaseExpired,
  Unauthorized,
  Forbidden,
  Corruption,
  StaleJob,
  Crashed,
  IncompatibleFormat,
]);
export type SlateError = typeof SlateError.Type;
export type SlateErrorCode = SlateError["_tag"];

/** HTTP status for each error. */
export const statusOf: Record<SlateErrorCode, number> = {
  InvalidRequest: 400,
  IdempotencyKeyReused: 422,
  Backpressure: 503,
  Fenced: 503,
  Ambiguous: 503,
  Unavailable: 503,
  SequenceNotReached: 409,
  SnapshotExpired: 410,
  SnapshotNotFound: 404,
  LeaseExpired: 410,
  Unauthorized: 401,
  Forbidden: 403,
  Corruption: 500,
  StaleJob: 409,
  Crashed: 503,
  IncompatibleFormat: 426,
};

const tags = new Set<string>(Object.keys(statusOf));
export const isSlateError = (u: unknown): u is SlateError => typeof u === "object" && u !== null && tags.has((u as { _tag?: string })._tag ?? "");

/** JSON body for an error response. */
export const errorBody = (e: SlateError) => ({ error: e._tag, message: e.message, details: e.details });

// ---------------- storage ----------------

/** A storage operation failed (network, 5xx, timeout). Retryable. */
export class StoreError extends Schema.TaggedError<StoreError>()("StoreError", { op: Schema.String, key: Schema.String, message: Schema.String }) {}
/** Test-only: an injected transient failure. Retryable. */
export class InjectedFault extends Schema.TaggedError<InjectedFault>()("InjectedFault", { message: Schema.String }) {}
/** Test-only: the process "dies" at this point. Never retried; the engine poisons itself. */
export class CrashFault extends Schema.TaggedError<CrashFault>()("CrashFault", { message: Schema.String }) {}

export type StorageError = StoreError | InjectedFault | CrashFault;
/** A referenced object is gone (owner replaced, or storage lost data). */
export class MissingObject extends Schema.TaggedError<MissingObject>()("MissingObject", { key: Schema.String }) {}

/** Constructors (keep call sites short). */
export const err = {
  invalid: (message: string, details?: unknown) => new InvalidRequest({ message, details }),
  idem: (message: string) => new IdempotencyKeyReused({ message }),
  backpressure: (message: string) => new Backpressure({ message }),
  fenced: (message: string, details?: unknown) => new Fenced({ message, details }),
  ambiguous: (message: string) => new Ambiguous({ message }),
  unavailable: (message: string) => new Unavailable({ message }),
  seq: (message: string) => new SequenceNotReached({ message }),
  snapExpired: (message: string) => new SnapshotExpired({ message }),
  snapMissing: (message: string) => new SnapshotNotFound({ message }),
  leaseExpired: (message: string) => new LeaseExpired({ message }),
  corrupt: (message: string) => new Corruption({ message }),
  staleJob: (message: string) => new StaleJob({ message }),
  crashed: (message: string) => new Crashed({ message }),
  incompatible: (message: string, details?: unknown) => new IncompatibleFormat({ message, details }),
};
