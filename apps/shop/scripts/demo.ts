/**
 * End-to-end shop demo (local only): analytics stack + lake-compute container +
 * shop (API + Foldkit storefront); the simulator backfills N days of shoppers
 * through the shop API; then the Insights dashboard (fresh queries on the
 * analytics stack) is compared with the simulator's ground truth, number for
 * number. `--keep` leaves everything running so you can browse the storefront
 * and its /insights page (Ctrl-C to stop).
 *
 *   pnpm --filter @slate/shop demo [-- people=200 days=14 --keep]
 */
import { join, resolve } from "node:path";
import { runLocal } from "@slate/lsm-r2-db/dev-tools";
import { Console, Effect, FileSystem, Schedule } from "effect";
import { HttpBody, HttpClient, HttpClientRequest } from "effect/http";
import type { Insights } from "../src/domain.ts";
import { expected, simulate } from "./simulate.ts";
import { analyticsStack, shopStack } from "./stack.ts";

const arg = (k: string, d: number) => Number(process.argv.find((a) => a.startsWith(`${k}=`))?.split("=")[1] ?? d);
const keep = process.argv.includes("--keep");

runLocal(
  Effect.gen(function* () {
    const people = arg("people", 200);
    const days = arg("days", 14);
    const tag = Date.now().toString(36);
    const analytics = yield* analyticsStack({ instance: `shopdemo-a-${tag}` });
    const shop = yield* shopStack({ instance: `shopdemo-s-${tag}`, analytics, backfill: true });
    const http = yield* HttpClient.HttpClient;

    const t0 = Date.now();
    const truth = yield* simulate({ api: shop.apiUrl, people, days });
    const want = expected(truth);
    yield* Console.log(`simulated ${people} people over ${days} days: ${truth.requests} shop API calls in ${((Date.now() - t0) / 1000).toFixed(1)} s; ${want.visitors} persons, ${want.orders} orders, $${(want.revenueCents / 100).toFixed(2)}`);

    // The dashboard, through the storefront origin (as the browser fetches it). Identity merges are
    // applied asynchronously by the analytics stack's materializer: poll until persons converge.
    const fetchInsights = http.get(`${shop.webUrl}/api/insights?days=${days}`).pipe(Effect.flatMap((r) => r.json), Effect.map((j) => j as Insights));
    const t1 = Date.now();
    const ins = yield* fetchInsights.pipe(
      Effect.flatMap((i) => (i.headline && i.headline.visitors === want.visitors && i.headline.orders === want.orders ? Effect.succeed(i) : Effect.fail(i))),
      Effect.retry({ schedule: Schedule.spaced(2000), times: 90 }),
      Effect.catch(() => fetchInsights),
    );
    const converged = ((Date.now() - t1) / 1000).toFixed(1);

    const checks = {
      visitors: [ins.headline.visitors, want.visitors],
      orders: [ins.headline.orders, want.orders],
      revenueCents: [ins.headline.revenueCents, want.revenueCents],
      conversion: [ins.headline.conversion.toFixed(6), (want.visitors ? want.buyers / want.visitors : 0).toFixed(6)],
      funnel: [JSON.stringify(ins.funnel.map((f) => f.persons)), JSON.stringify(want.funnel)],
      topProducts: [JSON.stringify(ins.topProducts.map((p) => [p.productId, p.units, p.revenueCents])), JSON.stringify(want.topProducts.map((p) => [p.productId, p.units, p.revenueCents]))],
      byBrowser: [JSON.stringify(Object.fromEntries(ins.byBrowser.map((b) => [b.browser, { visitors: b.visitors, buyers: b.buyers }]).sort())), JSON.stringify(Object.fromEntries(Object.entries(want.byBrowser).sort()))],
      revenueByDay: [ins.revenueByDay.reduce((a, d) => a + d.value, 0), want.revenueCents],
    } as const;
    const failed: [string, readonly [unknown, unknown]][] = Object.entries(checks).filter(([, [got, exp]]) => String(got) !== String(exp));
    for (const [k, [got, exp]] of Object.entries(checks)) yield* Console.log(`${String(got) === String(exp) ? "ok  " : "FAIL"} ${k.padEnd(14)} dashboard=${got}${String(got) === String(exp) ? "" : `  expected=${exp}`}`);
    yield* Console.log(`dashboard converged ${converged} s after the last event; fresh query: ${ins.freshness.tailRows} tail rows, ${ins.freshness.coldFiles} cold files, ${ins.freshness.identityOverrides} merged ids, ${(ins.freshness.ms / 1000).toFixed(1)} s`);

    // ---- the self-serve insights (BI) app, through its own /api (the browser's path) ----
    const bi = <A>(method: "POST" | "PUT" | "GET", path: string, body?: unknown) =>
      http.execute(HttpClientRequest.make(method)(`${analytics.biUrl}${path}`, body === undefined ? {} : { body: HttpBody.text(JSON.stringify(body), "application/json") })).pipe(
        Effect.flatMap((r) => Effect.map(r.json, (j) => ({ status: r.status, j }))),
        Effect.flatMap(({ status, j }) => (status >= 200 && status < 300 ? Effect.succeed(j as A) : Effect.fail(`BI ${method} ${path}: ${status} ${JSON.stringify(j).slice(0, 500)}`))),
      );
    const span = days + 1; // BI ranges start at a bucket boundary: one extra day covers the whole simulation
    const trends = (series: unknown[], breakdown: unknown = null) => bi<{ lines: { label: string; breakdown: string | null; values: number[]; total: number }[] }>("POST", "/api/run", { insight: { _tag: "Trends", series, dateRange: { days: span }, interval: "day", breakdown, filters: [], display: "line" } });
    const orderTrends = yield* trends([{ event: "order_completed", math: "total", filters: [] }, { event: "order_completed", math: "sum", mathProperty: "revenue_cents", filters: [] }, { event: null, math: "unique_persons", filters: [] }]);
    const byBrowser = yield* trends([{ event: null, math: "unique_persons", filters: [] }], { _tag: "Column", name: "browser" });
    const funnel = yield* bi<{ rows: { breakdown: string | null; counts: number[] }[] }>("POST", "/api/run", {
      insight: { _tag: "Funnel", steps: ["product_viewed", "added_to_cart", "checkout_started", "order_completed"].map((event) => ({ event, filters: [] })), dateRange: { days: span }, windowMinutes: 60 * 24 * 90, breakdown: null, filters: [] },
    });
    const savedOne = yield* bi<{ id: string }>("PUT", "/api/saved/demo-revenue", { name: "Revenue per day", insight: { _tag: "Trends", series: [{ event: "order_completed", math: "sum", mathProperty: "revenue_cents", filters: [] }], dateRange: { days: 14 }, interval: "day", breakdown: null, filters: [], display: "line" } });
    yield* bi("PUT", "/api/dashboards/demo-main", { name: "Shop overview", insightIds: [savedOne.id] });
    const listed = yield* bi<{ insights: { id: string }[]; dashboards: { id: string; insightIds: string[] }[] }>("GET", "/api/saved");
    const [orderLine, revenueLine, personsLine] = orderTrends.lines;
    const biChecks = {
      "bi orders/day": [orderLine?.values.reduce((a, v) => a + v, 0), want.orders],
      "bi revenue sum": [revenueLine?.total, want.revenueCents],
      "bi persons": [personsLine?.total, want.visitors],
      "bi funnel": [JSON.stringify(funnel.rows?.[0]?.counts), JSON.stringify(want.funnel)],
      "bi by browser": [JSON.stringify(Object.fromEntries((byBrowser.lines ?? []).map((l) => [l.breakdown, l.total]).sort())), JSON.stringify(Object.fromEntries(Object.entries(want.byBrowser).map(([b, x]) => [b, x.visitors]).sort()))],
      "bi saved": [listed.dashboards?.find((d) => d.id === "demo-main")?.insightIds.join(","), "demo-revenue"],
    } as const;
    for (const [k, [got, exp]] of Object.entries(biChecks)) {
      const ok = String(got) === String(exp);
      if (!ok) failed.push([k, [String(got), String(exp)] as never]);
      yield* Console.log(`${ok ? "ok  " : "FAIL"} ${k.padEnd(14)} ${ok ? String(got) : `got=${got} expected=${exp}`}`);
    }

    const fs = yield* FileSystem.FileSystem;
    const results = resolve(import.meta.dirname, "../../../results");
    yield* fs.makeDirectory(results, { recursive: true });
    yield* fs.writeFileString(join(results, "shop-demo.json"), JSON.stringify({ at: new Date().toISOString(), people, days, requests: truth.requests, expected: want, insights: ins, convergedSeconds: Number(converged), pass: failed.length === 0 }, null, 2));
    yield* Console.log(failed.length ? `RESULT: FAIL (${failed.map(([k]) => k).join(", ")})` : "RESULT: PASS");
    if (keep) {
      yield* Console.log(`\nLOCAL ONLY. Browse:\n  storefront  ${shop.webUrl}\n  insights    ${shop.webUrl}/insights\n  BI app      ${analytics.biUrl}\nCtrl-C to stop.`);
      yield* shop.fixture.exited;
    }
    if (failed.length) return yield* Effect.fail("dashboard does not match the simulator's ground truth");
  }),
);
