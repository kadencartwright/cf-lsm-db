/** Insights shaping and user-agent parsing (pure). The SQL itself is verified end to end by `pnpm demo`. */
import { describe, expect, it } from "@effect/vitest";
import { parseUserAgent, type QueryResult } from "../../src/analytics.ts";
import { FUNNEL_STEPS, queries, shape } from "../../src/insights.ts";

const result = (rows: Record<string, unknown>[], tailRows = 0): QueryResult => ({ columns: [], rows, cuts: [{ shard: 0, watermark: 0, cut: 1, tailRows }], coldFiles: 1, identity: { overrides: 2, watermark: 1 }, ms: 1 });

describe("insights", () => {
  it("shapes query rows into the dashboard", () => {
    const ins = shape(
      14,
      {
        headline: result([{ visitors: 40, orders: 5, revenue: 50_000, buyers: 4 }], 3),
        visitorsByDay: result([{ d: "2026-11-20T00:00:00Z", v: 7 }]),
        revenueByDay: result([{ d: "2026-11-20T00:00:00Z", v: 50_000 }]),
        funnel: result([{ a: 30, b: 12, c: 6, d: 4 }]),
        topProducts: result([{ pid: "p-tent", units: 2, revenue: 43_800 }, { pid: "p-gone", units: 1, revenue: 100 }]),
        byBrowser: result([{ b: "Safari", visitors: 20, buyers: 3 }]),
      },
      9,
    );
    expect(ins.headline).toEqual({ visitors: 40, orders: 5, revenueCents: 50_000, conversion: 0.1, avgOrderCents: 10_000 });
    expect(ins.visitorsByDay).toEqual([{ day: "2026-11-20", value: 7 }]);
    expect(ins.funnel).toEqual(FUNNEL_STEPS.map((step, i) => ({ step, persons: [30, 12, 6, 4][i] })));
    expect(ins.topProducts.map((p) => p.name)).toEqual(["Two-Person Tent", "p-gone"]); // unknown ids keep their id
    expect(ins.freshness).toEqual({ tailRows: 3, coldFiles: 6, identityOverrides: 2, ms: 9 });
  });

  it("empty results give zeros, not NaN", () => {
    const empty = result([]);
    const ins = shape(7, { headline: empty, visitorsByDay: empty, revenueByDay: empty, funnel: empty, topProducts: empty, byBrowser: empty }, 0);
    expect(ins.headline).toEqual({ visitors: 0, orders: 0, revenueCents: 0, conversion: 0, avgOrderCents: 0 });
    expect(ins.funnel.every((s) => s.persons === 0)).toBe(true);
  });

  it("clamps the range and scopes every query to it", () => {
    const q = queries(1000);
    for (const sql of [q.headline, q.visitorsByDay, q.revenueByDay, q.topProducts, q.byBrowser, ...q.funnelSetup]) expect(sql).toContain("INTERVAL '90 days'");
    expect(queries(0).headline).toContain("INTERVAL '1 days'");
  });
});

describe("user agents", () => {
  it.each([
    ["Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36 Edg/131.0.0.0", "Edge", "Windows"],
    ["Mozilla/5.0 (iPhone; CPU iPhone OS 18_1 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.1 Mobile/15E148 Safari/604.1", "Safari", "iOS"],
    ["Mozilla/5.0 (X11; Linux x86_64; rv:133.0) Gecko/20100101 Firefox/133.0", "Firefox", "Linux"],
    ["Mozilla/5.0 (Linux; Android 14) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Mobile Safari/537.36", "Chrome", "Android"],
    ["curl/8.0", "Other", "Other"],
  ])("%s", (ua, browser, os) => {
    expect(parseUserAgent(ua)).toEqual({ browser, os });
  });
});
