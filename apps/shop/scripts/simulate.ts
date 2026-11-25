/**
 * Shopper simulator: drives the shop API the way the storefront does (same
 * events, same properties), for many simulated people over the last N days,
 * and keeps the ground truth the Insights dashboard must reproduce.
 *
 * People: 1 or 2 devices (browser + OS); some sign up / log in (on every device
 * they use, so analytics merges their devices into one person); browsing
 * sessions of landing → product views → maybe add to cart → maybe checkout →
 * maybe order, with conversion depending on the browser. Event times are
 * backdated (requires SHOP_BACKFILL=1 on the shop API).
 *
 *   pnpm --filter @slate/shop simulate -- <shop api url> [people=200] [days=14]
 */
import { CATALOG } from "../src/catalog.ts";
import { FUNNEL_STEPS } from "../src/insights.ts";
import type { Cart, Order } from "../src/domain.ts";
import { runLocal } from "@slate/lsm-r2-db/dev-tools";
import { Console, Effect } from "effect";
import { HttpBody, HttpClient, HttpClientRequest } from "effect/http";

const UA = {
  Chrome: "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
  Safari: "Mozilla/5.0 (iPhone; CPU iPhone OS 18_1 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.1 Mobile/15E148 Safari/604.1",
  Firefox: "Mozilla/5.0 (X11; Linux x86_64; rv:133.0) Gecko/20100101 Firefox/133.0",
  Edge: "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36 Edg/131.0.0.0",
} as const;
type Browser = keyof typeof UA;
/** Browsers differ in how likely their users are to add to cart (the story the dashboard should show). */
const ADD_RATE: Record<Browser, number> = { Safari: 0.5, Chrome: 0.4, Firefox: 0.3, Edge: 0.2 };
const COUNTRIES = ["US", "GB", "DE", "NZ", "JP", "BR"];

export interface Truth {
  /** device (visitor id) → its events (step, time, browser) */
  events: Map<string, { event: string; ts: number; browser: string }[]>;
  /** device → the email it logged in with: identify merges ALL of that device's events into the person */
  deviceEmail: Map<string, string>;
  orders: Order[];
  /** order id → browser that placed it */
  orderBrowser: Map<string, Browser>;
  requests: number;
}

function rng(seed: number) {
  let x = seed >>> 0 || 1;
  return () => ((x = (Math.imul(x, 1664525) + 1013904223) >>> 0) / 2 ** 32);
}

/** Simulate `people` shoppers against the shop API at `api`. */
export const simulate = (o: { api: string; people: number; days: number; seed?: number; concurrency?: number }) =>
  Effect.gen(function* () {
    const http = yield* HttpClient.HttpClient;
    const r = rng(o.seed ?? 42);
    const pick = <A>(xs: readonly A[]) => xs[Math.floor(r() * xs.length)]!;
    const truth: Truth = { events: new Map(), deviceEmail: new Map(), orders: [], orderBrowser: new Map(), requests: 0 };
    const now = Date.now();
    const DAY = 86_400_000;

    // Plan everything up front (deterministic for a seed), then run people concurrently.
    interface Device {
      visitorId: string;
      browser: Browser;
      country: string;
    }
    interface Session {
      device: Device;
      start: number;
      login: boolean;
      views: string[];
      add: boolean;
      checkout: boolean;
      order: boolean;
    }
    const plans = Array.from({ length: o.people }, (_, i) => {
      const id = `${(o.seed ?? 42).toString(36)}${i.toString(36)}`;
      const email = r() < 0.4 ? `shopper${id}@example.test` : null;
      const devices: Device[] = Array.from({ length: email && r() < 0.5 ? 2 : 1 }, (_, d) => ({ visitorId: `sim-${id}-${d}`, browser: pick(Object.keys(UA) as Browser[]), country: pick(COUNTRIES) }));
      const sessions: Session[] = [];
      let t = now - (1 + r() * (o.days - 1.5)) * DAY; // stays inside the dashboard's window
      for (let k = 0, n = 1 + Math.floor(r() * 3); k < n && t < now - 60_000; k++) {
        const device = devices[Math.min(devices.length - 1, k)]!;
        const add = r() < ADD_RATE[device.browser];
        const checkout = add && r() < 0.65;
        sessions.push({ device, start: t, login: Boolean(email) && (k > 0 || r() < 0.6), views: Array.from({ length: 1 + Math.floor(r() * 4) }, () => pick(CATALOG).id), add, checkout, order: checkout && r() < 0.75 });
        t += (0.1 + r() * 2.5) * DAY;
      }
      return { email, devices, sessions };
    });

    const call = <A>(dev: Device, distinct: string, sessionId: string, at: number, method: "GET" | "PUT" | "POST", path: string, body?: unknown) =>
      Effect.gen(function* () {
        truth.requests++;
        const res = yield* http.execute(
          HttpClientRequest.make(method)(`${o.api}${path}`, {
            headers: { "x-visitor-id": dev.visitorId, "x-distinct-id": distinct, "x-session-id": sessionId, "x-event-time": String(Math.round(at)), "user-agent": UA[dev.browser], "cf-ipcountry": dev.country },
            ...(body === undefined ? {} : { body: HttpBody.text(JSON.stringify(body), "application/json") }),
          }),
        );
        const json = yield* res.json;
        if (res.status !== 200) return yield* Effect.fail(`${method} ${path}: ${res.status} ${JSON.stringify(json).slice(0, 200)}`);
        return json as A;
      });

    const runPerson = (p: (typeof plans)[number]) =>
      Effect.gen(function* () {
        const loggedIn = new Set<string>();
        for (const s of p.sessions) {
          const dev = s.device;
          const sessionId = `${dev.visitorId}-${Math.round(s.start)}`;
          let at = s.start;
          const tick = () => (at += 5_000 + r() * 90_000);
          if (s.login && p.email && !loggedIn.has(dev.visitorId)) {
            yield* call(dev, dev.visitorId, sessionId, tick(), "POST", "/api/login", { email: p.email });
            loggedIn.add(dev.visitorId);
            truth.deviceEmail.set(dev.visitorId, p.email);
          }
          const distinct = loggedIn.has(dev.visitorId) ? p.email! : dev.visitorId;
          const note = (event: string, ts: number) => {
            const list = truth.events.get(dev.visitorId) ?? [];
            list.push({ event, ts, browser: dev.browser });
            truth.events.set(dev.visitorId, list);
          };
          const track = (events: { event: string; properties: Record<string, unknown> }[]) => {
            const ts = tick();
            for (const e of events) note(e.event, ts);
            return call(dev, distinct, sessionId, ts, "POST", "/api/e", { events: events.map((e, j) => ({ ...e, uuid: `${sessionId}-${Math.round(ts)}-${j}`, timestamp: Math.round(ts) })) });
          };
          yield* track([{ event: "$pageview", properties: { $current_url: "/", page: "Shop" } }]);
          for (const pid of s.views) yield* track([{ event: "$pageview", properties: { $current_url: `/products/${pid}`, page: "Product" } }, { event: "product_viewed", properties: { product_id: pid, $current_url: `/products/${pid}` } }]);
          if (!s.add) continue;
          const pid = s.views[s.views.length - 1]!;
          const cart = yield* call<Cart>(dev, distinct, sessionId, tick(), "GET", "/api/cart");
          const qty = (cart.lines.find((l) => l.productId === pid)?.qty ?? 0) + 1;
          yield* call(dev, distinct, sessionId, at, "PUT", `/api/cart/${pid}`, { qty });
          yield* track([{ event: "added_to_cart", properties: { product_id: pid, qty: 1 } }]);
          if (!s.checkout) continue;
          const current = yield* call<Cart>(dev, distinct, sessionId, tick(), "GET", "/api/cart");
          yield* track([{ event: "$pageview", properties: { $current_url: "/checkout", page: "Checkout" } }, { event: "checkout_started", properties: { items: current.lines.reduce((a, l) => a + l.qty, 0), value_cents: current.totalCents, $current_url: "/checkout" } }]);
          if (!s.order) continue;
          const ts = tick();
          const order = yield* call<Order>(dev, distinct, sessionId, ts, "POST", "/api/checkout", { email: p.email, idempotencyKey: `${sessionId}-order` });
          note("order_completed", ts);
          truth.orders.push(order);
          truth.orderBrowser.set(order.id, dev.browser);
        }
      });

    yield* Effect.forEach(plans, runPerson, { concurrency: o.concurrency ?? 8, discard: true });
    return truth;
  });

/** What the dashboard must show for this truth (same definitions as src/insights.ts). */
export function expected(truth: Truth) {
  // Persons: a device that ever logged in belongs to its email's person (before and after login).
  const byPerson = new Map<string, { event: string; ts: number; browser: string }[]>();
  for (const [device, evs] of truth.events) {
    const person = truth.deviceEmail.get(device) ?? device;
    byPerson.set(person, [...(byPerson.get(person) ?? []), ...evs]);
  }
  const events = byPerson;
  const persons = [...events.keys()];
  const firstAfter = (list: { event: string; ts: number }[], event: string, from: number) => list.filter((e) => e.event === event && e.ts >= from).reduce((m, e) => Math.min(m, e.ts), Infinity);
  const funnel = FUNNEL_STEPS.map(() => 0);
  for (const p of persons) {
    const list = events.get(p)!;
    let t = -Infinity;
    for (const [i, step] of FUNNEL_STEPS.entries()) {
      t = firstAfter(list, step, t);
      if (t === Infinity) break;
      funnel[i]!++;
    }
  }
  const revenue = truth.orders.reduce((a, o) => a + o.totalCents, 0);
  const buyers = persons.filter((p) => events.get(p)!.some((e) => e.event === "order_completed")).length;
  const units = new Map<string, { units: number; revenue: number }>();
  for (const o of truth.orders)
    for (const l of o.lines) {
      const u = units.get(l.productId) ?? { units: 0, revenue: 0 };
      u.units += l.qty;
      u.revenue += l.qty * l.unitCents;
      units.set(l.productId, u);
    }
  const browsers = new Map<string, { visitors: Set<string>; buyers: Set<string> }>();
  for (const p of persons)
    for (const e of events.get(p)!) {
      const b = browsers.get(e.browser) ?? { visitors: new Set(), buyers: new Set() };
      b.visitors.add(p);
      if (e.event === "order_completed") b.buyers.add(p);
      browsers.set(e.browser, b);
    }
  return {
    visitors: persons.length,
    orders: truth.orders.length,
    revenueCents: revenue,
    buyers,
    funnel,
    topProducts: [...units].sort((a, b) => b[1].revenue - a[1].revenue || (a[0] < b[0] ? -1 : 1)).slice(0, 8).map(([productId, u]) => ({ productId, units: u.units, revenueCents: u.revenue })),
    byBrowser: Object.fromEntries([...browsers].map(([b, x]) => [b, { visitors: x.visitors.size, buyers: x.buyers.size }])),
  };
}

if (import.meta.filename === process.argv[1]) {
  const [api, people, days] = process.argv.slice(2).filter((a) => !a.startsWith("--"));
  runLocal(
    Effect.gen(function* () {
      if (!api) return yield* Effect.fail("usage: simulate <shop api url> [people] [days]");
      const truth = yield* simulate({ api, people: Number(people ?? 200), days: Number(days ?? 14) });
      yield* Console.log(JSON.stringify({ requests: truth.requests, ...expected(truth) }, null, 2));
    }),
  );
}
