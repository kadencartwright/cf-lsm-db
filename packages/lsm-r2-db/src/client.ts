/**
 * Typed HTTP client for the API Worker, on `effect/http`. Every call is an Effect
 * that fails with `SlateHttpError` (the API answered with an error status) or
 * `SlateTransportError` (no usable answer). Writes with a requestId are safe to
 * retry on transport errors / 5xx: the shard returns the original receipt within
 * the dedupe window, so `batch` retries those with backoff.
 *
 * Build one with `SlateClient.make(...)` under any `HttpClient` layer
 * (`FetchHttpClient.layer` works in Workers and Node).
 */
import { Effect, Schedule, Schema } from "effect";
import { HttpBody, HttpClient, HttpClientRequest } from "effect/http";

export interface Receipt {
  shard: number;
  seq: number;
  gen: number;
  epoch: number;
  requestId: string | null;
  deduplicated: boolean;
}
export type BatchOp = { op: "put"; key: string; value: string } | { op: "delete"; key: string };

/** The API answered with a non-success status. `code` is the API's error tag (e.g. "Backpressure"). */
export class SlateHttpError extends Schema.TaggedError<SlateHttpError>()("SlateHttpError", {
  status: Schema.Number,
  code: Schema.String,
  message: Schema.String,
}) {}
/** Network failure, or a response that is not the API's JSON. Outcome of a write is unknown. */
export class SlateTransportError extends Schema.TaggedError<SlateTransportError>()("SlateTransportError", { message: Schema.String }) {}
export type SlateClientError = SlateHttpError | SlateTransportError;

const retryable = (e: SlateClientError) => e._tag === "SlateTransportError" || e.status >= 500;

export interface SlateClientOptions {
  baseUrl: string;
  /** Retries of an idempotent (requestId) batch on transport errors / 5xx (default 5). */
  retries?: number;
  /** Bearer token (the API refuses unauthenticated calls). */
  token?: string | undefined;
}

export class SlateClient {
  private constructor(
    readonly baseUrl: string,
    private readonly retries: number,
    private readonly token: string | undefined,
    private readonly http: HttpClient.HttpClient,
  ) {}

  static make(o: SlateClientOptions): Effect.Effect<SlateClient, never, HttpClient.HttpClient> {
    return Effect.gen(function* () {
      return new SlateClient(o.baseUrl, o.retries ?? 5, o.token, yield* HttpClient.HttpClient);
    });
  }

  private req<T>(method: "GET" | "POST" | "DELETE", path: string, body?: unknown, okStatuses: readonly number[] = [200]): Effect.Effect<{ status: number; body: T }, SlateClientError> {
    const headers: Record<string, string> = this.token ? { authorization: `Bearer ${this.token}` } : {};
    const payload = body === undefined ? undefined : typeof body === "string" ? HttpBody.text(body) : HttpBody.text(JSON.stringify(body), "application/json");
    const request = HttpClientRequest.make(method)(this.baseUrl + path, { headers, ...(payload ? { body: payload } : {}) });
    return this.http.execute(request).pipe(
      Effect.flatMap((r) => Effect.map(r.json, (b) => ({ status: r.status, body: b as T }))),
      Effect.mapError((e) => new SlateTransportError({ message: e.message })),
      Effect.flatMap((r) => {
        if (okStatuses.includes(r.status)) return Effect.succeed(r);
        const b = r.body as { error?: string; message?: string };
        return Effect.fail(new SlateHttpError({ status: r.status, code: b?.error ?? "", message: b?.message ?? "" }));
      }),
    );
  }

  /** Atomic single-shard batch; retried with the same requestId on ambiguous failures. */
  batch(ops: BatchOp[], requestId?: string): Effect.Effect<Receipt, SlateClientError> {
    const once = this.req<Receipt>("POST", "/v1/batch", { ops, requestId }).pipe(Effect.map((r) => r.body));
    if (!requestId || this.retries <= 0) return once;
    return once.pipe(Effect.retry({ while: retryable, times: this.retries, schedule: Schedule.exponential(20) }));
  }
  put(key: string, value: string, requestId?: string) {
    return this.batch([{ op: "put", key, value }], requestId);
  }
  delete(key: string, requestId?: string) {
    return this.batch([{ op: "delete", key }], requestId);
  }
  get(key: string, opts: { minSeq?: number } = {}) {
    const q = opts.minSeq !== undefined ? `?minSeq=${opts.minSeq}` : "";
    return this.body<{ shard: number; seq: number; found: boolean; value: string | null }>("GET", `/v1/kv/${encodeURIComponent(key)}${q}`, undefined, [200, 404]);
  }
  scan(prefix: string, opts: { limit?: number; after?: string | undefined; minSeq?: number } = {}) {
    const p = new URLSearchParams({ prefix, limit: String(opts.limit ?? 100) });
    if (opts.after) p.set("after", opts.after);
    if (opts.minSeq !== undefined) p.set("minSeq", String(opts.minSeq));
    return this.body<{ shard: number; seq: number; items: { key: string; value: string }[]; more: boolean; nextAfter: string | null }>("GET", `/v1/scan?${p}`);
  }
  snapshot(shard: number, ttlMs?: number) {
    return this.body<{ shard: number; id: string; seq: number; expiresAt: number }>("POST", "/v1/snapshots", { shard, ttlMs });
  }
  snapshotGet(shard: number, id: string, key: string) {
    return this.body<{ found: boolean; value: string | null; seq: number }>("GET", `/v1/snapshots/${shard}/${id}/kv/${encodeURIComponent(key)}`, undefined, [200, 404]);
  }
  snapshotScan(shard: number, id: string, prefix: string, limit = 100) {
    return this.body<{ items: { key: string; value: string }[]; more: boolean; seq: number }>("GET", `/v1/snapshots/${shard}/${id}/scan?prefix=${encodeURIComponent(prefix)}&limit=${limit}`);
  }
  releaseSnapshot(shard: number, id: string) {
    return this.body<{ released: boolean }>("DELETE", `/v1/snapshots/${shard}/${id}`);
  }
  route(key: string) {
    return this.body<{ shard: number }>("GET", `/v1/route?key=${encodeURIComponent(key)}`).pipe(Effect.map((r) => r.shard));
  }
  admin<T = any>(shard: number, op: "status" | "flush" | "compact" | "gc" | "checkpoint" | "maintain" | "reset-counters") {
    return this.body<T>(op === "status" ? "GET" : "POST", `/admin/${shard}/${op}`);
  }
  readerMetrics() {
    return this.body<any>("GET", "/admin/reader");
  }
  resetReader() {
    return this.body<any>("DELETE", "/admin/reader");
  }
  test<T = any>(method: "GET" | "POST" | "DELETE", path: string, body?: unknown) {
    return this.body<T>(method, `/test/${path}`, body);
  }

  private body<T>(method: "GET" | "POST" | "DELETE", path: string, body?: unknown, ok?: readonly number[]) {
    return this.req<T>(method, path, body, ok).pipe(Effect.map((r) => r.body));
  }
}
