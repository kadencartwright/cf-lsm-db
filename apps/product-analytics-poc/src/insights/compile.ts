/**
 * Insight spec → SQL over the fresh-query `events` view (DataFusion dialect on
 * lake-compute). Safety: identifiers come only from whitelists (columns,
 * intervals, aggregates) or validated patterns (property keys, checked again
 * here); every value is a quoted literal; numbers are checked finite.
 *
 * Trends: one query for all series, every aggregate computed per series, with
 * GROUPING SETS giving per-bucket rows AND whole-range rows (unique counts over
 * a range are not sums of per-bucket uniques). Breakdowns keep each series' top
 * 8 values by event count; the rest fold into "Other" BEFORE aggregating, so
 * "Other" counts distinct persons correctly too.
 *
 * Funnels: a person's first step-1 event starts their attempt; each later step
 * is the first matching event at or after the previous step and within the
 * window of step 1. Breakdown = the property at that first step-1 event.
 */
import type { Filter, Funnel, Interval, PropertyRef, Series, Trends } from "./spec.ts";

export class CompileError extends Error {}

const KEY = /^[$A-Za-z0-9_.:-]{1,64}$/;
export const BREAKDOWN_LIMIT = 8;

/** A SQL string literal. */
export const lit = (s: string) => `'${s.replaceAll("'", "''")}'`;
const num = (v: unknown) => {
  const n = typeof v === "number" ? v : Number(v);
  if (!Number.isFinite(n)) throw new CompileError(`not a number: ${JSON.stringify(v)}`);
  return String(n);
};
const key = (k: string) => {
  if (!KEY.test(k)) throw new CompileError(`invalid property key ${JSON.stringify(k)}`);
  return lit(k);
};

/** A property as text. */
export const textExpr = (p: PropertyRef) => (p._tag === "Column" ? p.name : `json_str(properties, ${key(p.key)})`);
/** A property as a number (NULL when absent or not numeric). */
export const numExpr = (p: PropertyRef) => (p._tag === "Column" ? `try_cast(${p.name} AS DOUBLE)` : `json_num(properties, ${key(p.key)})`);

export function filterExpr(f: Filter): string {
  const t = textExpr(f.property);
  const v = f.value === undefined ? "" : String(f.value);
  switch (f.op) {
    case "eq":
      return `${t} = ${lit(v)}`;
    case "neq":
      return `(${t} IS NULL OR ${t} <> ${lit(v)})`;
    case "contains":
      return `strpos(${t}, ${lit(v)}) > 0`;
    case "not_contains":
      return `(${t} IS NULL OR strpos(${t}, ${lit(v)}) = 0)`;
    case "gt":
      return `${numExpr(f.property)} > ${num(f.value)}`;
    case "gte":
      return `${numExpr(f.property)} >= ${num(f.value)}`;
    case "lt":
      return `${numExpr(f.property)} < ${num(f.value)}`;
    case "lte":
      return `${numExpr(f.property)} <= ${num(f.value)}`;
    case "is_set":
      return `(${t} IS NOT NULL AND ${t} <> '')`;
    case "is_not_set":
      return `(${t} IS NULL OR ${t} = '')`;
  }
}
const all = (conds: readonly string[]) => (conds.length ? conds.join(" AND ") : "TRUE");
const eventCond = (event: string | null) => (event === null ? "TRUE" : `event = ${lit(event)}`);

// ---------------- time ----------------

const DAY = 86_400_000;
/** The first bucket of a range of `days` ending now (UTC; weeks start Monday). */
export function rangeStart(now: number, days: number, interval: Interval): number {
  return truncate(now - days * DAY + (interval === "hour" ? 0 : DAY), interval);
}
export function truncate(t: number, interval: Interval): number {
  const d = new Date(t);
  switch (interval) {
    case "hour":
      return Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate(), d.getUTCHours());
    case "day":
      return Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate());
    case "week": {
      const day = Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate());
      return day - ((d.getUTCDay() + 6) % 7) * DAY;
    }
    case "month":
      return Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), 1);
  }
}
const next = (t: number, interval: Interval) => {
  const d = new Date(t);
  return interval === "hour" ? t + 3_600_000 : interval === "day" ? t + DAY : interval === "week" ? t + 7 * DAY : Date.UTC(d.getUTCFullYear(), d.getUTCMonth() + 1, 1);
};
/** Every bucket start from `start` through `now`. */
export function buckets(start: number, now: number, interval: Interval): number[] {
  const out: number[] = [];
  for (let t = start; t <= now && out.length < 2000; t = next(t, interval)) out.push(t);
  return out;
}
/** A timestamp literal (microseconds, UTC). */
const tsLit = (ms: number) => `to_timestamp_micros(${Math.round(ms) * 1000})`;

// ---------------- trends ----------------

export interface CompiledTrends {
  sql: string;
  start: number;
  buckets: number[];
}

const seriesValue = (s: Series) => {
  if (s.math === "sum" || s.math === "avg" || s.math === "min" || s.math === "max") {
    if (!s.mathProperty) throw new CompileError(`${s.math} needs a numeric property`);
    return numExpr({ _tag: "Property", key: s.mathProperty });
  }
  return "CAST(NULL AS DOUBLE)";
};

export function compileTrends(q: Trends, now: number): CompiledTrends {
  const start = rangeStart(now, q.dateRange.days, q.interval);
  const where = (s: Series) => all([`timestamp >= ${tsLit(start)}`, eventCond(s.event), ...q.filters.map(filterExpr), ...s.filters.map(filterExpr)]);
  const b = q.breakdown ? `COALESCE(${textExpr(q.breakdown)}, '(none)')` : "''";
  const e = q.series.map((s, i) => `SELECT ${i} AS s, timestamp AS ts, person_id, session_id, ${seriesValue(s)} AS x, ${b} AS b FROM events WHERE ${where(s)}`).join("\n    UNION ALL ");
  const bucket = `date_trunc(${lit(q.interval)}, e.ts)`;
  const aggs = "count(*) AS c, count(DISTINCT e.person_id) AS up, count(DISTINCT e.session_id) AS us, sum(e.x) AS su, avg(e.x) AS av, min(e.x) AS mi, max(e.x) AS ma";
  const sql = q.breakdown
    ? `WITH e AS (
    ${e}
  ),
  ranked AS (SELECT s, b, row_number() OVER (PARTITION BY s ORDER BY count(*) DESC, b) AS r FROM e GROUP BY s, b),
  top AS (SELECT s, b FROM ranked WHERE r <= ${BREAKDOWN_LIMIT}),
  k AS (SELECT e.*, COALESCE(top.b, 'Other') AS bk FROM e LEFT JOIN top ON top.s = e.s AND top.b = e.b)
SELECT e.s, ${bucket} AS t, e.bk, ${aggs}
FROM k AS e
GROUP BY GROUPING SETS ((e.s, ${bucket}, e.bk), (e.s, e.bk))`
    : `WITH e AS (
    ${e}
  )
SELECT e.s, ${bucket} AS t, '' AS bk, ${aggs}
FROM e
GROUP BY GROUPING SETS ((e.s, ${bucket}), (e.s))`;
  return { sql, start, buckets: buckets(start, now, q.interval) };
}

/** The aggregate a series' math reads from a result row. */
export const pick = (s: Series, row: Record<string, unknown>) => {
  const v = row[{ total: "c", unique_persons: "up", unique_sessions: "us", sum: "su", avg: "av", min: "mi", max: "ma" }[s.math]];
  return v === null || v === undefined ? 0 : Number(v);
};

// ---------------- funnels ----------------

export interface CompiledFunnel {
  setup: string[];
  sql: string;
}

export function compileFunnel(q: Funnel, now: number): CompiledFunnel {
  const start = now - q.dateRange.days * DAY;
  const conds = q.steps.map((s) => all([eventCond(s.event), ...s.filters.map(filterExpr)]));
  const b = q.breakdown ? `COALESCE(${textExpr(q.breakdown)}, '(none)')` : "''";
  const setup = [
    `CREATE TABLE f AS SELECT person_id AS p, timestamp AS ts, ${b} AS b, ${conds.map((c, i) => `(${c}) AS c${i + 1}`).join(", ")}
     FROM events WHERE timestamp >= ${tsLit(start)} AND ${all(q.filters.map(filterExpr))} AND (${conds.map((c) => `(${c})`).join(" OR ")})`,
  ];
  const win = `INTERVAL '${Math.round(q.windowMinutes)} minutes'`;
  const ctes = [
    `s1 AS (SELECT p, min(ts) AS t0 FROM f WHERE c1 GROUP BY p)`,
    // The breakdown value at the first step (ties at the same instant: the smallest value).
    `a1 AS (SELECT s1.p, s1.t0, s1.t0 AS t, min(f.b) AS b FROM s1 JOIN f ON f.p = s1.p AND f.ts = s1.t0 AND f.c1 GROUP BY s1.p, s1.t0)`,
    ...q.steps.slice(1).map((_, j) => {
      const i = j + 2;
      return `a${i} AS (SELECT a.p, a.t0, min(f.ts) AS t, a.b FROM a${i - 1} AS a JOIN f ON f.p = a.p WHERE f.c${i} AND f.ts >= a.t AND f.ts <= a.t0 + ${win} GROUP BY a.p, a.t0, a.b)`;
    }),
  ];
  const sql = `WITH ${ctes.join(",\n  ")}
${q.steps.map((_, j) => `SELECT ${j + 1} AS step, b, count(*) AS n FROM a${j + 1} GROUP BY b`).join("\nUNION ALL ")}`;
  return { setup, sql };
}
