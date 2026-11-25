/**
 * The shop's Insights dashboard, computed by the analytics stack's fresh
 * queries (SQL on lake-compute over Iceberg ∪ the DB tail, with identity-merged
 * `person_id`). Every number counts PERSONS, not distinct ids: a shopper who
 * browsed on a phone and bought on a laptop after logging in is one visitor and
 * one buyer.
 */
import { Effect } from "effect";
import type { Analytics, AnalyticsError, QueryResult } from "./analytics.ts";
import { productById } from "./catalog.ts";
import type { Insights } from "./domain.ts";

export const FUNNEL_STEPS = ["product_viewed", "added_to_cart", "checkout_started", "order_completed"] as const;

const since = (days: number) => `now() - INTERVAL '${Math.max(1, Math.min(90, Math.floor(days)))} days'`;
const num = (v: unknown) => (v === null || v === undefined ? 0 : Number(v));
const day = (v: unknown) => String(v).slice(0, 10);

export const queries = (days: number) => {
  const s = since(days);
  return {
    headline: `SELECT count(DISTINCT person_id) visitors,
        sum(CASE WHEN event = 'order_completed' THEN 1 ELSE 0 END) orders,
        sum(CASE WHEN event = 'order_completed' THEN json_num(properties, 'revenue_cents') ELSE 0 END) revenue,
        count(DISTINCT CASE WHEN event = 'order_completed' THEN person_id END) buyers
      FROM events WHERE timestamp >= ${s}`,
    visitorsByDay: `SELECT date_trunc('day', timestamp) d, count(DISTINCT person_id) v FROM events WHERE timestamp >= ${s} GROUP BY 1 ORDER BY 1`,
    revenueByDay: `SELECT date_trunc('day', timestamp) d, sum(json_num(properties, 'revenue_cents')) v FROM events WHERE event = 'order_completed' AND timestamp >= ${s} GROUP BY 1 ORDER BY 1`,
    // Ordered funnel per person: each step's first occurrence at or after the previous step's.
    funnelSetup: [
      `CREATE TABLE f AS SELECT person_id p, event, timestamp ts FROM events WHERE timestamp >= ${s} AND event IN (${FUNNEL_STEPS.map((x) => `'${x}'`).join(", ")})`,
    ],
    funnel: `WITH s1 AS (SELECT p, min(ts) t FROM f WHERE event = 'product_viewed' GROUP BY p),
        s2 AS (SELECT s1.p, min(f.ts) t FROM s1 JOIN f ON f.p = s1.p WHERE f.event = 'added_to_cart' AND f.ts >= s1.t GROUP BY s1.p),
        s3 AS (SELECT s2.p, min(f.ts) t FROM s2 JOIN f ON f.p = s2.p WHERE f.event = 'checkout_started' AND f.ts >= s2.t GROUP BY s2.p),
        s4 AS (SELECT s3.p FROM s3 JOIN f ON f.p = s3.p WHERE f.event = 'order_completed' AND f.ts >= s3.t GROUP BY s3.p)
      SELECT (SELECT count(*) FROM s1) a, (SELECT count(*) FROM s2) b, (SELECT count(*) FROM s3) c, (SELECT count(*) FROM s4) d`,
    topProducts: `SELECT json_str(properties, 'product_id') pid, sum(json_num(properties, 'qty')) units, sum(json_num(properties, 'revenue_cents')) revenue
      FROM events WHERE event = 'product_purchased' AND timestamp >= ${s} GROUP BY 1 ORDER BY revenue DESC, pid LIMIT 8`,
    byBrowser: `SELECT COALESCE(browser, 'Other') b, count(DISTINCT person_id) visitors, count(DISTINCT CASE WHEN event = 'order_completed' THEN person_id END) buyers
      FROM events WHERE timestamp >= ${s} GROUP BY 1 ORDER BY visitors DESC, b`,
  };
};

/** Run every Insights query (3 at a time) and shape the dashboard. */
export const insights = (a: Analytics, days: number): Effect.Effect<Insights, AnalyticsError> =>
  Effect.gen(function* () {
    const q = queries(days);
    const t0 = Date.now();
    const [headline, visitorsByDay, revenueByDay, funnel, topProducts, byBrowser] = yield* Effect.all(
      [a.query(q.headline), a.query(q.visitorsByDay), a.query(q.revenueByDay), a.query(q.funnel, q.funnelSetup), a.query(q.topProducts), a.query(q.byBrowser)],
      { concurrency: 3 },
    );
    return shape(days, { headline, visitorsByDay, revenueByDay, funnel, topProducts, byBrowser }, Date.now() - t0);
  });

/** Query results → the dashboard (pure; unit-tested). */
export function shape(days: number, r: Record<"headline" | "visitorsByDay" | "revenueByDay" | "funnel" | "topProducts" | "byBrowser", QueryResult>, ms: number): Insights {
  const h = r.headline.rows[0] ?? {};
  const visitors = num(h.visitors);
  const orders = num(h.orders);
  const revenueCents = num(h.revenue);
  const buyers = num(h.buyers);
  const f = r.funnel.rows[0] ?? {};
  const all = Object.values(r);
  return {
    days,
    headline: { visitors, orders, revenueCents, conversion: visitors ? buyers / visitors : 0, avgOrderCents: orders ? Math.round(revenueCents / orders) : 0 },
    visitorsByDay: r.visitorsByDay.rows.map((x) => ({ day: day(x.d), value: num(x.v) })),
    revenueByDay: r.revenueByDay.rows.map((x) => ({ day: day(x.d), value: num(x.v) })),
    funnel: FUNNEL_STEPS.map((step, i) => ({ step, persons: num(f[["a", "b", "c", "d"][i]!]) })),
    topProducts: r.topProducts.rows.map((x) => ({ productId: String(x.pid), name: productById.get(String(x.pid))?.name ?? String(x.pid), units: num(x.units), revenueCents: num(x.revenue) })),
    byBrowser: r.byBrowser.rows.map((x) => ({ browser: String(x.b), visitors: num(x.visitors), buyers: num(x.buyers) })),
    freshness: {
      tailRows: all.reduce((s, x) => s + (x.cuts ?? []).reduce((t, c) => t + c.tailRows, 0), 0),
      coldFiles: all.reduce((s, x) => s + (x.coldFiles ?? 0), 0),
      identityOverrides: Math.max(0, ...all.map((x) => x.identity?.overrides ?? 0)),
      ms,
    },
  };
}
