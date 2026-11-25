/**
 * The shop API in workerd: catalog, cart, checkout, login and event forwarding
 * over its own engine shards, and exactly what it reports to analytics.
 */
import { exports } from "cloudflare:workers";
import { describe, expect, it } from "@effect/vitest";
import { Effect } from "effect";

const SELF = (exports as unknown as { default: Fetcher }).default;
const FAKE = (exports as unknown as { FakeAnalytics: Fetcher }).FakeAnalytics;

const shopper = (visitor: string, distinct = visitor, extra: Record<string, string> = {}) => ({
  "x-visitor-id": visitor,
  "x-distinct-id": distinct,
  "x-session-id": `s-${visitor}`,
  "user-agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_5) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.5 Safari/605.1.15",
  "cf-ipcountry": "NZ",
  ...extra,
});
const call = (method: string, path: string, headers: Record<string, string> = {}, body?: unknown) =>
  Effect.promise(async () => {
    const r = await SELF.fetch(`http://shop${path}`, { method, headers: { "content-type": "application/json", ...headers }, body: body === undefined ? undefined : JSON.stringify(body) });
    return { status: r.status, body: (await r.json()) as any };
  });
const recorded = Effect.promise(async () => (await FAKE.fetch("http://analytics/__recorded")).json() as Promise<any>);
const reset = Effect.promise(() => FAKE.fetch("http://analytics/__reset"));

describe("shop API", () => {
  it.live("catalog, cart, checkout: the order and the emptied cart commit together; revenue is reported once", () =>
    Effect.gen(function* () {
      yield* reset;
      const all = (yield* call("GET", "/api/products")).body;
      expect(all.length).toBe(16);
      expect((yield* call("GET", "/api/products?category=outdoors")).body.map((p: any) => p.id)).toContain("p-tent");
      expect((yield* call("GET", "/api/products/p-nope")).status).toBe(404);

      const h = shopper("v-alice");
      expect((yield* call("GET", "/api/cart")).status).toBe(400); // shopper headers required
      yield* call("PUT", "/api/cart/p-tent", h, { qty: 1 });
      yield* call("PUT", "/api/cart/p-mugs", h, { qty: 3 });
      const cart = (yield* call("PUT", "/api/cart/p-mugs", h, { qty: 2 })).body;
      expect(cart.lines.map((l: any) => [l.productId, l.qty])).toEqual([["p-mugs", 2], ["p-tent", 1]]);
      expect(cart.totalCents).toBe(2 * 3400 + 21900);
      expect((yield* call("PUT", "/api/cart/p-mugs", h, { qty: 100 })).status).toBe(400);

      const order = (yield* call("POST", "/api/checkout", h, { email: "alice@example.test", idempotencyKey: "k-1" })).body;
      expect(order).toMatchObject({ id: "o-k-1", totalCents: 28700, email: "alice@example.test" });
      expect((yield* call("GET", "/api/cart", h)).body.lines).toEqual([]);
      // A retried checkout (same key) does not place a second order or report revenue twice.
      expect((yield* call("POST", "/api/checkout", h, { idempotencyKey: "k-1" })).status).toBe(400); // cart already empty
      const r = yield* recorded;
      const events = r.captures.flatMap((c: any) => c.events);
      const completed = events.filter((e: any) => e.event === "order_completed");
      expect(completed).toHaveLength(1);
      expect(completed[0]).toMatchObject({ distinct_id: "v-alice", uuid: "o-k-1", properties: { revenue_cents: 28700, items: 3, $browser: "Safari", $os: "macOS", $geoip_country_code: "NZ" } });
      const lines = events.filter((e: any) => e.event === "product_purchased");
      expect(lines.map((e: any) => [e.properties.product_id, e.properties.revenue_cents]).sort()).toEqual([["p-mugs", 6800], ["p-tent", 21900]]);
      expect(r.captures.every((c: any) => c.team === 7 && c.auth === "Bearer shop-writer")).toBe(true);
    }),
  );

  it.live("login identifies the browser's anonymous history with the person; events are forwarded with server context", () =>
    Effect.gen(function* () {
      yield* reset;
      const anon = shopper("v-bob");
      const fwd = yield* call("POST", "/api/e", anon, { events: [{ event: "$pageview", uuid: "u-1", properties: { $current_url: "/products/p-lamp" }, timestamp: 1 }, { event: "product_viewed", uuid: "u-2", properties: { product_id: "p-lamp" } }] });
      expect(fwd.body.sent).toBe(2);
      const first = (yield* call("POST", "/api/login", anon, { email: "bob@example.test" })).body;
      expect(first).toEqual({ email: "bob@example.test", isNew: true });
      expect((yield* call("POST", "/api/login", shopper("v-bob-phone"), { email: "bob@example.test" })).body.isNew).toBe(false);
      expect((yield* call("POST", "/api/login", anon, { email: "not-an-email" })).status).toBe(400);
      expect((yield* call("POST", "/api/e", anon, { events: [{ event: 1 }] })).status).toBe(400);
      const r = yield* recorded;
      expect(r.identifies.map((i: any) => [i.anon, i.user])).toEqual([["v-bob", "bob@example.test"], ["v-bob-phone", "bob@example.test"]]);
      const events = r.captures.flatMap((c: any) => c.events);
      const pv = events.find((e: any) => e.uuid === "u-1");
      expect(pv.timestamp).toBeGreaterThan(1); // client timestamps are ignored without backfill
      expect(pv.properties).toMatchObject({ $current_url: "/products/p-lamp", $browser: "Safari", $visitor_id: "v-bob" });
      expect(events.map((e: any) => [e.event, e.distinct_id]).filter(([e]: string[]) => e === "signed_up" || e === "logged_in")).toEqual([["signed_up", "bob@example.test"], ["logged_in", "bob@example.test"]]);
    }),
  );

  it.live("insights: every dashboard query is a read-token fresh query; results are shaped for the dashboard", () =>
    Effect.gen(function* () {
      yield* reset;
      const ins = (yield* call("GET", "/api/insights?days=7")).body;
      expect(ins.headline).toEqual({ visitors: 10, orders: 3, revenueCents: 21500, conversion: 0.2, avgOrderCents: 7167 });
      expect(ins.funnel.map((s: any) => s.persons)).toEqual([9, 5, 3, 2]);
      expect(ins.topProducts).toEqual([{ productId: "p-tent", name: "Two-Person Tent", units: 1, revenueCents: 21900 }]);
      expect(ins.freshness).toMatchObject({ tailRows: 42, coldFiles: 12, identityOverrides: 1 });
      const r = yield* recorded;
      expect(r.queries).toHaveLength(6);
      expect(r.queries.every((q: any) => q.auth === "Bearer shop-reader" && [q.sql, ...q.setup].join(" ").includes("INTERVAL '7 days'"))).toBe(true);
      expect(r.queries.find((q: any) => q.setup.length)?.setup[0]).toMatch(/^CREATE TABLE f AS/);
    }),
  );
});
