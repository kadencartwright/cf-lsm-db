/**
 * The shop as a customer of the product-analytics stack: a small client for its
 * capture, identify and fresh-query APIs (like a PostHog server SDK), over the
 * HttpClient in context. In the Worker the transport is a service binding or
 * the analytics URL; in tests, a fake.
 */
import { Effect, Schema } from "effect";
import { HttpBody, HttpClient, HttpClientRequest } from "effect/http";

export interface AnalyticsConfig {
  /** Base URL of the analytics Worker, e.g. http://127.0.0.1:1338 */
  url: string;
  /** The shop's team (project) id in the analytics stack. */
  team: number;
  /** Token with write role (capture, identify). */
  writeToken: string;
  /** Token with read role (queries). */
  readToken: string;
}

/** The analytics stack refused or failed (`status` -1: transport). */
export class AnalyticsError extends Schema.TaggedError<AnalyticsError>()("AnalyticsError", { status: Schema.Number, message: Schema.String }) {}

/** One event in the analytics capture API's shape. */
export interface CaptureEvent {
  event: string;
  distinct_id: string;
  timestamp?: number;
  uuid?: string;
  session_id?: string;
  properties?: Record<string, unknown>;
}

export interface QueryResult {
  columns: string[];
  rows: Record<string, unknown>[];
  cuts: { shard: number; watermark: number; cut: number; tailRows: number }[];
  coldFiles: number;
  identity: { overrides: number; watermark: number | null };
  ms: number;
}

export interface Analytics {
  /** Capture events (≤ 500 per call); `requestId` makes a retry idempotent. */
  capture(events: readonly CaptureEvent[], requestId?: string): Effect.Effect<{ seq: number; shard: number }, AnalyticsError>;
  /** Link an anonymous distinct id to a known user (the user is marked identified). */
  identify(anon: string, user: string): Effect.Effect<unknown, AnalyticsError>;
  /** A fresh query (Iceberg ∪ DB tail) over this team's `events` view. */
  query(sql: string, setup?: readonly string[]): Effect.Effect<QueryResult, AnalyticsError>;
}

export const analyticsClient = (c: AnalyticsConfig): Effect.Effect<Analytics, never, HttpClient.HttpClient> =>
  Effect.gen(function* () {
    const http = yield* HttpClient.HttpClient;
    const base = c.url.replace(/\/$/, "");
    const post = <A>(path: string, token: string, body: unknown) =>
      http.execute(HttpClientRequest.post(`${base}${path}`, { headers: { authorization: `Bearer ${token}` }, body: HttpBody.text(JSON.stringify(body), "application/json") })).pipe(
        Effect.mapError((e) => new AnalyticsError({ status: -1, message: e.message })),
        Effect.flatMap((r) =>
          r.json.pipe(
            Effect.orElseSucceed(() => null),
            Effect.flatMap((b) => (r.status >= 200 && r.status < 300 ? Effect.succeed(b as A) : Effect.fail(new AnalyticsError({ status: r.status, message: `${path}: ${JSON.stringify(b).slice(0, 300)}` })))),
          ),
        ),
      );
    return {
      capture: (events, requestId) => post<{ seq: number; shard: number }>("/analytics/v1/capture", c.writeToken, { team: c.team, events, ...(requestId ? { requestId } : {}) }),
      identify: (anon, user) => post("/analytics/v1/identify", c.writeToken, { team: c.team, anon, user }),
      query: (sql, setup = []) => post<QueryResult>("/analytics/v1/query", c.readToken, { team: c.team, sql, setup }),
    };
  });

/** Browser and OS from a User-Agent string (enough for breakdowns). */
export function parseUserAgent(ua: string): { browser: string; os: string } {
  const browser = /Edg\//.test(ua) ? "Edge" : /Firefox\//.test(ua) ? "Firefox" : /Chrome\//.test(ua) ? "Chrome" : /Safari\//.test(ua) ? "Safari" : "Other";
  const os = /Windows/.test(ua) ? "Windows" : /iPhone|iPad/.test(ua) ? "iOS" : /Android/.test(ua) ? "Android" : /Mac OS X/.test(ua) ? "macOS" : /Linux/.test(ua) ? "Linux" : "Other";
  return { browser, os };
}
