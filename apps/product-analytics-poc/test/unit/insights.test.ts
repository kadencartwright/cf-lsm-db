/**
 * Self-serve insights: compiled SQL executed by the REAL query engine (the
 * native lake-compute binary, DataFusion) over random events, compared with an
 * independent TypeScript oracle of the same semantics: per-bucket and
 * whole-range aggregates (unique counts are not sums), top-8 breakdowns with
 * the tail folded into "Other" before aggregating, ordered funnels with a
 * conversion window and a first-step breakdown. Plus the compiler's safety.
 *
 * Needs the binary: `pnpm --filter @slate/lake-iceberg compute:build`.
 */
import { type ChildProcess, spawn } from "node:child_process";
import { createServer } from "node:net";
import { resolve } from "node:path";
import { describe, expect, it } from "@effect/vitest";
import { LakeComputeClient } from "@slate/lake-iceberg/compute";
import { Effect, Schedule, Schema } from "effect";
import { FetchHttpClient } from "effect/http";
import { BREAKDOWN_LIMIT, compileTrends, filterExpr, lit, truncate } from "../../src/insights/compile.ts";
import { discover, runFunnel, runTrends, type TeamQuery } from "../../src/insights/run.ts";
import { type Filter, type Funnel, Insight, type PropertyRef, type Series, type Trends } from "../../src/insights/spec.ts";
import { EVENTS_SCHEMA } from "../../src/schema.ts";

const BIN = resolve(import.meta.dirname, "../../../../packages/lake-iceberg/compute/target/release/slate-lake-compute");
const freePort = () => new Promise<number>((r) => { const s = createServer().listen(0, "127.0.0.1", () => { const p = (s.address() as { port: number }).port; s.close(() => r(p)); }); });

/** The native engine for the duration of a test. */
const engine = Effect.acquireRelease(
  Effect.gen(function* () {
    const port = yield* Effect.promise(freePort);
    const child: ChildProcess = spawn(BIN, [], { env: { PATH: process.env.PATH ?? "", PORT: String(port), COMPUTE_TOKEN: "t" }, stdio: "ignore" });
    const client = yield* LakeComputeClient.make(`http://127.0.0.1:${port}`, { token: "t" }).pipe(Effect.provide(FetchHttpClient.layer));
    yield* client.health().pipe(Effect.retry({ times: 100, schedule: Schedule.spaced(50) }), Effect.orDie);
    return { client, child };
  }),
  ({ child }) => Effect.sync(() => void child.kill("SIGKILL")),
);

// ---------------- random events ----------------

const DAY = 86_400_000;
const NOW = Date.UTC(2026, 10, 25, 15, 30);
interface Ev { uuid: string; event: string; distinct_id: string; person_id: string; ts: number; session_id: string; browser: string; os: string; country: string; current_url: string; props: Record<string, unknown> }
function events(seed: number, n: number): Ev[] {
  let x = seed;
  const r = () => ((x = (Math.imul(x, 1664525) + 1013904223) >>> 0) / 2 ** 32);
  const pick = <A>(xs: readonly A[]) => xs[Math.floor(r() * xs.length)]!;
  return Array.from({ length: n }, (_, i) => {
    const person = Math.floor(r() * 120);
    const e = pick(["$pageview", "$pageview", "product_viewed", "added_to_cart", "order_completed"]);
    const props: Record<string, unknown> = {};
    if (r() < 0.85) props.product_id = `p-${Math.floor(r() * 14)}`; // 14 values (> 8: "Other"), sometimes missing: "(none)"
    if (e === "order_completed") props.revenue_cents = 100 * Math.floor(1 + r() * 300);
    if (r() < 0.3) props.coupon = r() < 0.5 ? "SAVE10" : "FREESHIP";
    return {
      uuid: `u${i}`, event: e, distinct_id: `d${person}-${Math.floor(r() * 2)}`, person_id: `person:${person}`,
      ts: NOW - Math.floor(r() * 20 * DAY), session_id: `s${person}-${Math.floor(r() * 4)}`,
      browser: pick(["Chrome", "Safari", "Firefox", "Edge"]), os: "macOS", country: pick(["US", "NZ", "DE"]), current_url: "/", props,
    };
  });
}
const SCHEMA = { ...EVENTS_SCHEMA, fields: [...EVENTS_SCHEMA.fields, { id: 99, name: "person_id", required: true, type: "string" }] };
const toRows = (evs: Ev[]) => evs.map((e) => ({ uuid: e.uuid, team_id: 1, event: e.event, distinct_id: e.distinct_id, person_id: e.person_id, timestamp: e.ts * 1000, session_id: e.session_id, browser: e.browser, os: e.os, country: e.country, current_url: e.current_url, properties: JSON.stringify(e.props), _shard: 0, _seq: 0 }));
const teamQuery = (client: LakeComputeClient, evs: Ev[]): TeamQuery<unknown> => (sql, setup = []) =>
  client.query(sql, [{ name: "events", schema: SCHEMA, rows: toRows(evs) }], setup).pipe(Effect.map((r) => ({ rows: r.rows, cuts: [], coldFiles: 0, identity: { overrides: 0 } })));

// ---------------- oracle ----------------

const text = (e: Ev, p: PropertyRef): string | null => {
  if (p._tag === "Column") return (e as unknown as Record<string, string>)[p.name] ?? null;
  const v = e.props[p.key];
  return v === undefined || v === null ? null : typeof v === "string" ? v : JSON.stringify(v);
};
const numOf = (e: Ev, p: PropertyRef) => { const v = p._tag === "Property" ? e.props[p.key] : text(e, p); const n = typeof v === "number" ? v : Number(v); return v === undefined || v === null || v === "" || !Number.isFinite(n) ? null : n; };
const passes = (e: Ev, f: Filter) => {
  const t = text(e, f.property);
  const v = String(f.value ?? "");
  const n = numOf(e, f.property);
  switch (f.op) {
    case "eq": return t === v;
    case "neq": return t === null || t !== v;
    case "contains": return t !== null && t.includes(v);
    case "not_contains": return t === null || !t.includes(v);
    case "gt": return n !== null && n > Number(f.value);
    case "gte": return n !== null && n >= Number(f.value);
    case "lt": return n !== null && n < Number(f.value);
    case "lte": return n !== null && n <= Number(f.value);
    case "is_set": return t !== null && t !== "";
    case "is_not_set": return t === null || t === "";
  }
};
const agg = (s: Series, evs: Ev[]) => {
  const xs = evs.map((e) => (s.mathProperty ? numOf(e, { _tag: "Property", key: s.mathProperty }) : null)).filter((v): v is number => v !== null);
  switch (s.math) {
    case "total": return evs.length;
    case "unique_persons": return new Set(evs.map((e) => e.person_id)).size;
    case "unique_sessions": return new Set(evs.map((e) => e.session_id)).size;
    case "sum": return xs.reduce((a, b) => a + b, 0);
    case "avg": return xs.length ? xs.reduce((a, b) => a + b, 0) / xs.length : 0;
    case "min": return xs.length ? Math.min(...xs) : 0;
    case "max": return xs.length ? Math.max(...xs) : 0;
  }
};
/** label key → {values by bucket, total}, per the documented semantics. */
function oracleTrends(q: Trends, evs: Ev[]) {
  const { start, buckets } = compileTrends(q, NOW);
  const out = new Map<string, { values: number[]; total: number }>();
  q.series.forEach((s, si) => {
    const mine = evs.filter((e) => e.ts >= start && (s.event === null || e.event === s.event) && q.filters.every((f) => passes(e, f)) && s.filters.every((f) => passes(e, f)));
    const b = (e: Ev) => (q.breakdown ? text(e, q.breakdown) ?? "(none)" : "");
    const counts = new Map<string, number>();
    for (const e of mine) counts.set(b(e), (counts.get(b(e)) ?? 0) + 1);
    const top = new Set([...counts].sort((x, y) => y[1] - x[1] || (x[0] < y[0] ? -1 : x[0] > y[0] ? 1 : 0)).slice(0, BREAKDOWN_LIMIT).map(([v]) => v));
    const groups = new Map<string, Ev[]>();
    for (const e of mine) { const k = q.breakdown ? (top.has(b(e)) ? b(e) : "Other") : ""; groups.set(k, [...(groups.get(k) ?? []), e]); }
    for (const [k, g] of groups)
      out.set(`${si}|${k}`, { values: buckets.map((bt) => agg(s, g.filter((e) => truncate(e.ts, q.interval) === bt))), total: agg(s, g) });
  });
  return out;
}
function oracleFunnel(q: Funnel, evs: Ev[]) {
  const start = NOW - q.dateRange.days * DAY;
  const inRange = evs.filter((e) => e.ts >= start && q.filters.every((f) => passes(e, f)));
  const matches = (e: Ev, i: number) => e.event === q.steps[i]!.event && q.steps[i]!.filters.every((f) => passes(e, f));
  const byPerson = new Map<string, Ev[]>();
  for (const e of inRange) byPerson.set(e.person_id, [...(byPerson.get(e.person_id) ?? []), e]);
  const counts = new Map<string, number[]>();
  for (const list of byPerson.values()) {
    const first = list.filter((e) => matches(e, 0));
    if (!first.length) continue;
    const t0 = Math.min(...first.map((e) => e.ts));
    const b = q.breakdown ? first.filter((e) => e.ts === t0).map((e) => text(e, q.breakdown!) ?? "(none)").sort()[0]! : "";
    const c = counts.get(b) ?? q.steps.map(() => 0);
    c[0]!++;
    let t = t0;
    for (let i = 1; i < q.steps.length; i++) {
      const next = list.filter((e) => matches(e, i) && e.ts >= t && e.ts <= t0 + q.windowMinutes * 60_000).map((e) => e.ts);
      if (!next.length) break;
      t = Math.min(...next);
      c[i]!++;
    }
    counts.set(b, c);
  }
  return counts;
}

// ---------------- tests ----------------

const product: PropertyRef = { _tag: "Property", key: "product_id" };
const trendsCases: Trends[] = [
  { _tag: "Trends", series: [{ event: "$pageview", math: "total", filters: [] }, { event: null, math: "unique_persons", filters: [] }], dateRange: { days: 14 }, interval: "day", breakdown: null, filters: [], display: "line" },
  { _tag: "Trends", series: [{ event: "order_completed", math: "sum", mathProperty: "revenue_cents", filters: [] }, { event: "product_viewed", math: "unique_persons", filters: [{ property: { _tag: "Column", name: "browser" }, op: "neq", value: "Edge" }] }], dateRange: { days: 10 }, interval: "day", breakdown: product, filters: [], display: "line" },
  { _tag: "Trends", series: [{ event: "order_completed", math: "avg", mathProperty: "revenue_cents", filters: [{ property: { _tag: "Property", key: "revenue_cents" }, op: "gte", value: 5000 }] }, { event: null, math: "unique_sessions", filters: [{ property: { _tag: "Property", key: "coupon" }, op: "is_set" }] }], dateRange: { days: 20 }, interval: "week", breakdown: { _tag: "Column", name: "country" }, filters: [{ property: { _tag: "Property", key: "product_id" }, op: "contains", value: "1" }], display: "bar" },
  { _tag: "Trends", series: [{ event: "added_to_cart", math: "total", filters: [{ property: { _tag: "Property", key: "coupon" }, op: "not_contains", value: "SAVE" }] }], dateRange: { days: 3 }, interval: "hour", breakdown: null, filters: [], display: "table" },
];

describe("insights on the real engine vs an oracle", () => {
  it.live("trends: every bucket and whole-range value, with and without breakdowns", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { client } = yield* engine;
        const evs = events(7, 4000);
        for (const q of trendsCases) {
          const r = yield* runTrends(q, teamQuery(client, evs), NOW);
          const want = oracleTrends(q, evs);
          const got = new Map(r.lines.map((l) => [`${l.seriesIndex}|${l.breakdown ?? ""}`, { values: l.values, total: l.total }]));
          expect([...got.keys()].sort(), JSON.stringify(q.series.map((s) => s.event))).toEqual([...want.keys()].sort());
          for (const [k, w] of want) {
            const g = got.get(k)!;
            expect(g.values.map((v) => +v.toFixed(6)), k).toEqual(w.values.map((v) => +v.toFixed(6)));
            expect(+g.total.toFixed(6), k).toBe(+w.total.toFixed(6));
          }
          if (q.breakdown) expect(r.lines.filter((l) => l.seriesIndex === 0).length).toBeLessThanOrEqual(BREAKDOWN_LIMIT + 1);
          expect(r.buckets.length).toBe(compileTrends(q, NOW).buckets.length);
        }
      }),
    ),
  );

  it.live("funnels: ordered steps within the window, overall and by first-step breakdown", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { client } = yield* engine;
        const evs = events(11, 5000);
        const cases: Funnel[] = [
          { _tag: "Funnel", steps: [{ event: "$pageview", filters: [] }, { event: "added_to_cart", filters: [] }, { event: "order_completed", filters: [] }], dateRange: { days: 20 }, windowMinutes: 60 * 24 * 3, breakdown: null, filters: [] },
          { _tag: "Funnel", steps: [{ event: "product_viewed", filters: [] }, { event: "order_completed", filters: [{ property: { _tag: "Property", key: "revenue_cents" }, op: "gt", value: 10000 }] }], dateRange: { days: 14 }, windowMinutes: 60 * 24, breakdown: product, filters: [{ property: { _tag: "Column", name: "country" }, op: "neq", value: "DE" }] },
        ];
        for (const q of cases) {
          const r = yield* runFunnel(q, teamQuery(client, evs), NOW);
          const want = oracleFunnel(q, evs);
          const overall = q.steps.map((_, i) => [...want.values()].reduce((a, c) => a + c[i]!, 0));
          expect(r.rows[0]).toEqual({ breakdown: null, counts: overall });
          expect(overall[0]).toBeGreaterThan(overall[overall.length - 1]!);
          if (q.breakdown) {
            const ranked = [...want].sort((a, b) => b[1][0]! - a[1][0]! || a[0].localeCompare(b[0]));
            const expected = ranked.slice(0, BREAKDOWN_LIMIT).map(([b, counts]) => ({ breakdown: b, counts }));
            if (ranked.length > BREAKDOWN_LIMIT) expected.push({ breakdown: "Other", counts: q.steps.map((_, i) => ranked.slice(BREAKDOWN_LIMIT).reduce((a, [, c]) => a + c[i]!, 0)) });
            expect(r.rows.slice(1)).toEqual(expected);
          }
        }
      }),
    ),
  );

  it.live("discovery: events by volume and their property keys, numeric ones flagged", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { client } = yield* engine;
        const s = yield* discover(teamQuery(client, events(3, 1500)), NOW);
        expect(s.events[0]!.event).toBe("$pageview");
        const orders = s.events.find((e) => e.event === "order_completed")!;
        expect(orders.properties).toContainEqual({ key: "revenue_cents", numeric: true });
        expect(orders.properties).toContainEqual({ key: "product_id", numeric: false });
      }),
    ),
  );
});

describe("compiler safety", () => {
  it("values are literals, keys and columns are validated", () => {
    expect(lit("a'b")).toBe("'a''b'");
    expect(filterExpr({ property: { _tag: "Column", name: "browser" }, op: "eq", value: "x'); DROP TABLE events; --" })).toBe("browser = 'x''); DROP TABLE events; --'");
    expect(() => filterExpr({ property: { _tag: "Property", key: "a') OR 1=1 --" }, op: "is_set" })).toThrow();
    expect(() => filterExpr({ property: { _tag: "Property", key: "n" }, op: "gt", value: "1; --" })).toThrow();
    // The spec schema refuses unknown columns and bad keys before compiling.
    const bad = { _tag: "Trends", series: [{ event: "x", math: "total", filters: [{ property: { _tag: "Column", name: "properties" }, op: "eq", value: "1" }] }], dateRange: { days: 7 }, interval: "day", breakdown: null, filters: [], display: "line" };
    expect(Schema.decodeUnknownOption(Insight)(bad)._tag).toBe("None");
    expect(Schema.decodeUnknownOption(Insight)({ ...bad, series: [{ event: "x", math: "total", filters: [] }] })._tag).toBe("Some");
    expect(Schema.decodeUnknownOption(Insight)({ ...bad, dateRange: { days: 9999 }, series: [{ event: "x", math: "total", filters: [] }] })._tag).toBe("None");
  });
});
