/**
 * The BI app's API (same origin; the app's Worker adds the team and tokens and
 * forwards to the analytics stack's insights API). Responses are decoded with
 * the analytics app's insight Schemas.
 */
import { Dashboard, DataSchema, type Insight, InsightResult, SavedInsight } from "@slate/product-analytics-poc/insights";
import { Effect, Schema } from "effect";
import { HttpBody, HttpClient, HttpClientRequest } from "effect/http";
import { Insight as InsightSchema } from "@slate/product-analytics-poc/insights";

export class ApiError extends Schema.TaggedError<ApiError>()("ApiError", { status: Schema.Number, message: Schema.String }) {}

const call = <A, I>(schema: Schema.Codec<A, I>, method: "GET" | "POST" | "PUT" | "DELETE", path: string, body?: unknown) =>
  Effect.gen(function* () {
    const http = yield* HttpClient.HttpClient;
    const res = yield* http
      .execute(HttpClientRequest.make(method)(path, body === undefined ? {} : { body: HttpBody.text(JSON.stringify(body), "application/json") }))
      .pipe(Effect.mapError((e) => new ApiError({ status: -1, message: e.message })));
    const json = yield* res.json.pipe(Effect.mapError((e) => new ApiError({ status: res.status, message: e.message })));
    if (res.status < 200 || res.status >= 300) return yield* new ApiError({ status: res.status, message: String((json as { message?: string })?.message ?? `HTTP ${res.status}`) });
    return yield* Schema.decodeUnknownEffect(schema)(json).pipe(Effect.mapError((e) => new ApiError({ status: res.status, message: `unexpected response: ${e.message}` })));
  });

const encodeInsight = Schema.encodeSync(InsightSchema);

export const fetchSchema = call(DataSchema, "GET", "/api/schema");
export const runInsight = (insight: Insight) => call(InsightResult, "POST", "/api/run", { insight: encodeInsight(insight) });
export const fetchSaved = call(Schema.Struct({ insights: Schema.Array(SavedInsight), dashboards: Schema.Array(Dashboard) }), "GET", "/api/saved");
export const saveInsight = (id: string, name: string, insight: Insight) => call(SavedInsight, "PUT", `/api/saved/${encodeURIComponent(id)}`, { name, insight: encodeInsight(insight) });
export const deleteInsight = (id: string) => call(Schema.Struct({ deleted: Schema.String }), "DELETE", `/api/saved/${encodeURIComponent(id)}`);
export const saveDashboard = (d: { id: string; name: string; insightIds: readonly string[] }) => call(Dashboard, "PUT", `/api/dashboards/${encodeURIComponent(d.id)}`, { name: d.name, insightIds: d.insightIds });
export const deleteDashboard = (id: string) => call(Schema.Struct({ deleted: Schema.String }), "DELETE", `/api/dashboards/${encodeURIComponent(id)}`);
