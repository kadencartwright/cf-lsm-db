/**
 * Incremental connector for a paginated SaaS API (Stripe-like): objects after a
 * checkpoint ordered by (updated, id), then a deletion-events feed. Retries 429
 * (honoring Retry-After) and 5xx with exponential backoff. Uses the HttpClient
 * in context (a real `fetch` in production, the fake API in tests).
 */
import { Effect, Schema } from "effect";
import { HttpClient, HttpClientRequest } from "effect/http";

/** Where a table's sync stands in the source. */
export interface Checkpoint {
  /** Exclusive (updated, id) position in the object stream. */
  cursor: string | null;
  /** Last deletion event applied. */
  deletedSeq: number;
}
export const initialCheckpoint: Checkpoint = { cursor: null, deletedSeq: 0 };

export interface Page {
  upserts: Record<string, unknown>[];
  /** Primary keys deleted in the source. */
  deletes: string[];
  next: Checkpoint;
  /** More changes are immediately available. */
  more: boolean;
  requests: number;
  retries: number;
}

/** The source refused or failed (after retries); `status` is the HTTP status (-1: transport). */
export class SourceError extends Schema.TaggedError<SourceError>()("SourceError", { status: Schema.Number, message: Schema.String }) {}

/** One source the sync can pull pages from. */
export interface Source {
  readonly name: string;
  nextPage(resource: string, ck: Checkpoint): Effect.Effect<Page, SourceError>;
}

export interface SaasOptions {
  baseUrl: string;
  apiKey: string;
  pageSize?: number;
  maxAttempts?: number;
}

/** The SaaS source over the HttpClient in context. */
export const saasSource = (o: SaasOptions): Effect.Effect<Source, never, HttpClient.HttpClient> =>
  Effect.gen(function* () {
    const http = yield* HttpClient.HttpClient;
    const base = o.baseUrl.replace(/\/$/, "");

    /** GET one JSON document, retrying 429 / 5xx / transport errors. */
    const call = (path: string, counters: { requests: number; retries: number }) =>
      Effect.gen(function* () {
        for (let attempt = 1; ; attempt++) {
          counters.requests++;
          const res = yield* http.execute(HttpClientRequest.get(`${base}${path}`, { headers: { authorization: `Bearer ${o.apiKey}` } })).pipe(Effect.result);
          let wait: number;
          if (res._tag === "Success" && res.success.status >= 200 && res.success.status < 300) {
            return (yield* res.success.json.pipe(Effect.mapError((e) => new SourceError({ status: res.success.status, message: `malformed JSON from ${path}: ${e.message}` })))) as Record<string, unknown>;
          }
          if (res._tag === "Success") {
            const r = res.success;
            const retryable = r.status === 429 || r.status >= 500;
            if (!retryable || attempt >= (o.maxAttempts ?? 8)) {
              const body = yield* r.text.pipe(Effect.orElseSucceed(() => ""));
              return yield* new SourceError({ status: r.status, message: `${path}: HTTP ${r.status} ${body.slice(0, 200)}` });
            }
            const ra = Number(r.headers["retry-after"]);
            wait = r.status === 429 && Number.isFinite(ra) ? ra * 1000 : Math.min(10_000, 100 * 2 ** attempt);
          } else {
            const cause = (res.failure as { cause?: { message?: string } }).cause;
            if (attempt >= (o.maxAttempts ?? 8)) return yield* new SourceError({ status: -1, message: `${path}: ${res.failure.message}${cause ? `: ${cause.message ?? String(cause)}` : ""}` });
            wait = Math.min(10_000, 100 * 2 ** attempt);
          }
          counters.retries++;
          yield* Effect.sleep(wait);
        }
      });

    return {
      name: "saas",
      nextPage: (resource, ck) =>
        Effect.gen(function* () {
          const counters = { requests: 0, retries: 0 };
          const limit = o.pageSize ?? 100;
          const q = new URLSearchParams({ limit: String(limit) });
          if (ck.cursor) q.set("starting_after", ck.cursor);
          const objs = yield* call(`/v1/${resource}?${q}`, counters);
          const data = (objs.data as Record<string, unknown>[]) ?? [];
          // Objects first; once caught up, the deletion feed. An object page is never the last word.
          if (data.length) return { upserts: data, deletes: [], next: { ...ck, cursor: String(objs.next_cursor) }, more: true, ...counters };
          const dels = yield* call(`/v1/events/deleted?since_seq=${ck.deletedSeq}&limit=${limit}`, counters);
          const events = (dels.data as { seq: number; resource: string; id: string }[]) ?? [];
          const last = events[events.length - 1];
          return {
            upserts: [],
            deletes: events.filter((e) => e.resource === resource).map((e) => e.id),
            next: { ...ck, deletedSeq: last ? last.seq : ck.deletedSeq },
            more: Boolean(dels.has_more),
            ...counters,
          };
        }),
    };
  });
