/**
 * Shop API Worker. The shop's data lives in its own @slate/lsm-r2-db shards
 * (the engine is a general-purpose DB here, nothing analytics-specific); the
 * shop reports product analytics to the analytics stack like any customer of
 * a PostHog-style product would.
 *
 * Data (routing segment = ordering domain):
 *   catalog/p/<productId>              product JSON (seeded once, idempotently)
 *   shopper:<visitor>/cart/<productId> quantity
 *   shopper:<visitor>/order/<orderId>  order JSON (written atomically with the cart clear)
 *   account:<email>/profile            account JSON
 *
 * API (JSON; shopper identity in the x-visitor-id / x-distinct-id / x-session-id headers):
 *   GET  /api/products[?category=]     GET /api/products/<id>
 *   GET  /api/cart                     PUT /api/cart/<productId> {qty}   (0 removes)
 *   POST /api/checkout {email?}        → order; emits order_completed + product_purchased (server truth)
 *   POST /api/login {email}            → account; identify(visitor → email) + logged_in
 *   POST /api/e {events}               browser events → analytics capture (browser/OS/country added here)
 *   GET  /api/insights?days=14         the Insights dashboard (fresh queries on the analytics stack)
 */
import { prefixEnd, shardFor, type SlateError, utf8, fromUtf8 } from "@slate/lsm-r2-db";
import { bodyJson, createSlateHandler, type Env as EngineEnv, json, respond, ShardOwner, shardClient, WorkerEnv } from "@slate/lsm-r2-db/cloudflare";
import { Effect, Schema } from "effect";
import { FetchHttpClient, HttpRouter, HttpServerRequest } from "effect/http";
import { type Analytics, analyticsClient, type CaptureEvent, parseUserAgent } from "./analytics.ts";
import { CATALOG } from "./catalog.ts";
import { type Cart, categories, type Category, type Order, type PricedLine, type Product, SHOPPER_HEADERS, TrackedEvent } from "./domain.ts";
import { insights } from "./insights.ts";

export { ShardOwner };

export interface ShopEnv extends EngineEnv {
  /** The analytics stack: a service binding, else ANALYTICS_URL over the network. */
  ANALYTICS?: Fetcher;
  ANALYTICS_URL?: string;
  ANALYTICS_TEAM?: string;
  ANALYTICS_WRITE_TOKEN?: string;
  ANALYTICS_READ_TOKEN?: string;
  /** "1": honor x-event-time (backfilling history with the simulator). Never in production. */
  SHOP_BACKFILL?: string;
}

const shopEnv = WorkerEnv.pipe(Effect.map((e) => e as ShopEnv));
const shards = (env: ShopEnv) => Number(env.SHARD_COUNT ?? "4");
const db = (env: ShopEnv, key: string) => shardClient(env, shardFor(utf8(key), shards(env)));
const bad = (message: string, status = 400) => json({ error: status === 404 ? "NotFound" : "InvalidRequest", message }, status);
/** A request the shop refuses (mapped to a JSON error response). */
class ShopError extends Schema.TaggedError<ShopError>()("ShopError", { status: Schema.Number, message: Schema.String }) {}

/** All keys under `prefix` (one ordering domain → one shard), in key order. */
const scanAll = (env: ShopEnv, prefix: string) =>
  Effect.gen(function* () {
    const owner = db(env, prefix);
    const p = utf8(prefix);
    const out: { key: string; value: string }[] = [];
    let start = p;
    for (;;) {
      const page = yield* owner.scan({ start, end: prefixEnd(p), limit: 1000 });
      for (const it of page.items) out.push({ key: fromUtf8(it.key), value: fromUtf8(it.value) });
      if (!page.more || !page.items.length) return out;
      start = Uint8Array.from([...page.items[page.items.length - 1]!.key, 0]);
    }
  });

// ---------------- catalog ----------------

let seeded = false;
/** Products from the DB, seeding the catalog once (the requestId makes concurrent seeds one write). */
const products = (env: ShopEnv): Effect.Effect<Product[], SlateError> =>
  Effect.gen(function* () {
    if (!seeded) {
      yield* db(env, "catalog/").write(
        CATALOG.map((p) => ({ kind: "put" as const, key: utf8(`catalog/p/${p.id}`), value: utf8(JSON.stringify(p)) })),
        "seed-catalog-v1",
      );
      seeded = true;
    }
    return (yield* scanAll(env, "catalog/p/")).map((x) => JSON.parse(x.value) as Product);
  });

// ---------------- shopper ----------------

interface ShopperCtx {
  visitorId: string;
  distinctId: string;
  sessionId: string;
  browser: string;
  os: string;
  country: string;
  /** Event time: now, or x-event-time when backfill is enabled. */
  at: number;
}
const ID = /^[A-Za-z0-9@._+-]{1,128}$/;
const shopper = Effect.gen(function* () {
  const env = yield* shopEnv;
  const req = yield* HttpServerRequest.HttpServerRequest;
  const h = req.headers;
  const visitorId = h[SHOPPER_HEADERS.visitor] ?? "";
  if (!ID.test(visitorId)) return yield* new ShopError({ status: 400, message: `${SHOPPER_HEADERS.visitor} header required` });
  const distinctId = ID.test(h[SHOPPER_HEADERS.distinct] ?? "") ? h[SHOPPER_HEADERS.distinct]! : visitorId;
  const { browser, os } = parseUserAgent(h["user-agent"] ?? "");
  const t = Number(h[SHOPPER_HEADERS.time]);
  return {
    visitorId,
    distinctId,
    sessionId: h[SHOPPER_HEADERS.session] ?? "",
    browser,
    os,
    country: (h["cf-ipcountry"] ?? "").slice(0, 2).toUpperCase(),
    at: env.SHOP_BACKFILL === "1" && Number.isFinite(t) && t > 0 ? t : Date.now(),
  } satisfies ShopperCtx;
});
const shopperDomain = (s: ShopperCtx) => `shopper:${s.visitorId}`;

const cartOf = (env: ShopEnv, s: ShopperCtx): Effect.Effect<Cart, SlateError> =>
  Effect.gen(function* () {
    const byId = new Map((yield* products(env)).map((p) => [p.id, p] as const));
    const lines: PricedLine[] = [];
    for (const it of yield* scanAll(env, `${shopperDomain(s)}/cart/`)) {
      const p = byId.get(it.key.split("/").pop()!);
      const qty = Number(it.value);
      if (p && qty > 0) lines.push({ productId: p.id, name: p.name, qty, unitCents: p.priceCents });
    }
    return { lines, totalCents: lines.reduce((a, l) => a + l.qty * l.unitCents, 0) };
  });

// ---------------- analytics ----------------

const analytics = (env: ShopEnv): Effect.Effect<Analytics | null> => {
  if (!env.ANALYTICS_URL && !env.ANALYTICS) return Effect.succeed(null);
  const binding = env.ANALYTICS;
  return analyticsClient({ url: env.ANALYTICS_URL ?? "http://analytics", team: Number(env.ANALYTICS_TEAM ?? 1), writeToken: env.ANALYTICS_WRITE_TOKEN ?? "", readToken: env.ANALYTICS_READ_TOKEN ?? "" }).pipe(
    Effect.provide(FetchHttpClient.layer),
    Effect.provideService(FetchHttpClient.Fetch, binding ? (((u: string | URL | Request, i?: RequestInit) => binding.fetch(new Request(u, i))) as typeof fetch) : fetch),
  );
};

/** Server-side context every event carries (like an SDK's super-properties). */
const enrich = (s: ShopperCtx, e: { event: string; properties?: Record<string, unknown>; uuid?: string; timestamp?: number }): CaptureEvent => ({
  event: e.event,
  distinct_id: s.distinctId,
  timestamp: e.timestamp ?? s.at,
  ...(e.uuid ? { uuid: e.uuid } : {}),
  session_id: s.sessionId,
  properties: { ...e.properties, $browser: s.browser, $os: s.os, ...(s.country ? { $geoip_country_code: s.country } : {}), $visitor_id: s.visitorId },
});

/** Capture without ever failing the shopper's request (analytics is best effort; retries dedupe by requestId). */
const track = (env: ShopEnv, events: CaptureEvent[], requestId?: string) =>
  Effect.gen(function* () {
    const a = yield* analytics(env);
    if (!a || !events.length) return { sent: 0 };
    yield* a.capture(events, requestId).pipe(Effect.retry({ times: 2 }), Effect.timeout(5000));
    return { sent: events.length };
  }).pipe(Effect.catch(() => Effect.succeed({ sent: 0 })));

// ---------------- routes ----------------

const api = Effect.gen(function* () {
  const env = yield* shopEnv;
  const req = yield* HttpServerRequest.HttpServerRequest;
  const u = new URL(req.url, "http://shop");
  const parts = u.pathname.split("/").filter(Boolean).map(decodeURIComponent);
  const [, resource, id] = parts;
  const m = req.method;

  if (m === "GET" && resource === "products") {
    const all = yield* products(env);
    if (id) {
      const p = all.find((x) => x.id === id);
      return p ? json(p) : bad(`no product ${id}`, 404);
    }
    const c = u.searchParams.get("category");
    return json(c && categories.includes(c as Category) ? all.filter((p) => p.category === c) : all);
  }

  if (m === "GET" && resource === "insights") {
    const a = yield* analytics(env);
    if (!a) return json({ error: "Unavailable", message: "analytics is not configured" }, 503);
    return json(yield* insights(a, Number(u.searchParams.get("days") ?? 14)));
  }

  const s = yield* shopper;

  if (resource === "cart" && m === "GET") return json(yield* cartOf(env, s));
  if (resource === "cart" && m === "PUT" && id) {
    if (!(yield* products(env)).some((p) => p.id === id)) return bad(`no product ${id}`, 404);
    const { qty } = yield* bodyJson<{ qty: number }>();
    if (!Number.isSafeInteger(qty) || qty < 0 || qty > 99) return bad("qty must be 0..99");
    const key = utf8(`${shopperDomain(s)}/cart/${id}`);
    yield* db(env, shopperDomain(s)).write([qty === 0 ? { kind: "del", key } : { kind: "put", key, value: utf8(String(qty)) }]);
    return json(yield* cartOf(env, s));
  }

  if (resource === "checkout" && m === "POST") {
    const b = yield* bodyJson<{ email?: string | null; idempotencyKey?: string }>({});
    const cart = yield* cartOf(env, s);
    if (!cart.lines.length) return bad("cart is empty");
    const key = typeof b.idempotencyKey === "string" && ID.test(b.idempotencyKey) ? b.idempotencyKey : crypto.randomUUID();
    const order: Order = { id: `o-${key.slice(0, 24)}`, lines: cart.lines, totalCents: cart.totalCents, email: typeof b.email === "string" && b.email.includes("@") ? b.email : null, createdAt: s.at };
    // The order and the emptied cart commit together (one ordering domain per shopper); a retry with the same key is deduplicated.
    yield* db(env, shopperDomain(s)).write(
      [
        { kind: "put", key: utf8(`${shopperDomain(s)}/order/${order.id}`), value: utf8(JSON.stringify(order)) },
        ...cart.lines.map((l) => ({ kind: "del" as const, key: utf8(`${shopperDomain(s)}/cart/${l.productId}`) })),
      ],
      `checkout:${s.visitorId}:${key}`.slice(0, 128),
    );
    // Revenue comes from the server (the browser only reports intent), one event per line for product breakdowns.
    const events = [
      enrich(s, { event: "order_completed", uuid: `${order.id}`, properties: { order_id: order.id, revenue_cents: order.totalCents, items: order.lines.reduce((a, l) => a + l.qty, 0), $current_url: "/checkout" } }),
      ...order.lines.map((l) => enrich(s, { event: "product_purchased", uuid: `${order.id}-${l.productId}`, properties: { order_id: order.id, product_id: l.productId, qty: l.qty, revenue_cents: l.qty * l.unitCents } })),
    ];
    yield* track(env, events, `order:${order.id}`);
    return json(order);
  }

  if (resource === "login" && m === "POST") {
    const { email } = yield* bodyJson<{ email: string }>();
    if (typeof email !== "string" || !/^[^@\s]{1,64}@[^@\s]{1,64}$/.test(email) || !ID.test(email)) return bad("a valid email is required");
    const profileKey = utf8(`account:${email}/profile`);
    const existing = yield* db(env, `account:${email}`).get(profileKey);
    const isNew = existing.value === null;
    if (isNew) yield* db(env, `account:${email}`).write([{ kind: "put", key: profileKey, value: utf8(JSON.stringify({ email, createdAt: s.at, firstVisitor: s.visitorId })) }], `signup:${email}`.slice(0, 128));
    // identify: the anonymous history of this browser now belongs to the person behind this email.
    const a = yield* analytics(env);
    if (a && s.visitorId !== email) yield* a.identify(s.visitorId, email).pipe(Effect.ignore);
    yield* track(env, [enrich({ ...s, distinctId: email }, { event: isNew ? "signed_up" : "logged_in", properties: { $current_url: "/account" } })]);
    return json({ email, isNew });
  }

  if (resource === "e" && m === "POST") {
    const body = yield* bodyJson<{ events: unknown[] }>();
    const decoded = Schema.decodeUnknownOption(Schema.Array(TrackedEvent))(body.events);
    if (decoded._tag === "None" || decoded.value.length > 100) return bad("events: 1..100 tracked events required");
    const backfill = env.SHOP_BACKFILL === "1";
    return json(yield* track(env, decoded.value.map((e) => enrich(s, { ...e, timestamp: backfill && e.timestamp ? e.timestamp : s.at }))));
  }

  return bad("unknown endpoint", 404);
}).pipe(Effect.catchTag("ShopError", (e) => Effect.succeed(bad(e.message, e.status))));

export default createSlateHandler<ShopEnv>({ routes: HttpRouter.add("*", "/api/*", respond(api)), health: () => ({ app: "shop" }) });
