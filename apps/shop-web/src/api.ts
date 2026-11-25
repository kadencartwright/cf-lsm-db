/**
 * The shop API as Effects (same origin: the storefront Worker forwards /api).
 * Every call carries the shopper headers; responses are decoded with the
 * shared domain Schemas.
 */
import { Account, Cart, Insights, Order, Product, SHOPPER_HEADERS, type TrackedEvent } from "@slate/shop/domain";
import { Effect, Schema } from "effect";
import { HttpBody, HttpClient, HttpClientRequest } from "effect/http";

export const Shopper = Schema.Struct({ visitorId: Schema.String, sessionId: Schema.String, email: Schema.Option(Schema.String) });
export type Shopper = typeof Shopper.Type;

/** The analytics distinct id: the email once logged in, else the browser's visitor id. */
export const distinctId = (s: Shopper) => (s.email._tag === "Some" ? s.email.value : s.visitorId);

export class ApiError extends Schema.TaggedError<ApiError>()("ApiError", { status: Schema.Number, message: Schema.String }) {}

const call = <A, I>(schema: Schema.Codec<A, I>, s: Shopper, method: "GET" | "POST" | "PUT", path: string, body?: unknown) =>
  Effect.gen(function* () {
    const http = yield* HttpClient.HttpClient;
    const headers = { [SHOPPER_HEADERS.visitor]: s.visitorId, [SHOPPER_HEADERS.distinct]: distinctId(s), [SHOPPER_HEADERS.session]: s.sessionId };
    const res = yield* http
      .execute(HttpClientRequest.make(method)(path, { headers, ...(body === undefined ? {} : { body: HttpBody.text(JSON.stringify(body), "application/json") }) }))
      .pipe(Effect.mapError((e) => new ApiError({ status: -1, message: e.message })));
    const json = yield* res.json.pipe(Effect.mapError((e) => new ApiError({ status: res.status, message: e.message })));
    if (res.status < 200 || res.status >= 300) return yield* new ApiError({ status: res.status, message: String((json as { message?: string })?.message ?? `HTTP ${res.status}`) });
    return yield* Schema.decodeUnknownEffect(schema)(json).pipe(Effect.mapError((e) => new ApiError({ status: res.status, message: `unexpected response: ${e.message}` })));
  });

export const fetchProducts = (s: Shopper) => call(Schema.Array(Product), s, "GET", "/api/products");
export const fetchCart = (s: Shopper) => call(Cart, s, "GET", "/api/cart");
export const setQty = (s: Shopper, productId: string, qty: number) => call(Cart, s, "PUT", `/api/cart/${encodeURIComponent(productId)}`, { qty });
export const placeOrder = (s: Shopper, email: string | null, idempotencyKey: string) => call(Order, s, "POST", "/api/checkout", { email, idempotencyKey });
export const login = (s: Shopper, email: string) => call(Account, s, "POST", "/api/login", { email });
export const fetchInsights = (s: Shopper, days: number) => call(Insights, s, "GET", `/api/insights?days=${days}`);
export const track = (s: Shopper, events: readonly TrackedEvent[]) => call(Schema.Struct({ sent: Schema.Number }), s, "POST", "/api/e", { events });
