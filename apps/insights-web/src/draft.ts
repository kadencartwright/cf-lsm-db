/**
 * Editing an insight draft: pure functions from (draft, edit) to draft. The
 * update loop calls these; the server validates the result again.
 */
import type { DataSchema, Filter, FilterOp, Funnel, Insight, MathKind, PropertyRef, Series, Trends } from "@slate/product-analytics-poc/insights";

/** Property choices in selects are encoded as "col:<name>" / "prop:<key>"; "" = none. */
export const encodeProperty = (p: PropertyRef | null) => (p === null ? "" : p._tag === "Column" ? `col:${p.name}` : `prop:${p.key}`);
export const decodeProperty = (s: string): PropertyRef | null => {
  if (s.startsWith("col:")) return { _tag: "Column", name: s.slice(4) as never };
  if (s.startsWith("prop:")) return { _tag: "Property", key: s.slice(5) };
  return null;
};

export const NUMERIC_OPS: readonly FilterOp[] = ["gt", "gte", "lt", "lte"];
export const OP_LABELS: Record<FilterOp, string> = { eq: "equals", neq: "does not equal", contains: "contains", not_contains: "does not contain", gt: ">", gte: "≥", lt: "<", lte: "≤", is_set: "is set", is_not_set: "is not set" };
export const MATH_LABELS: Record<MathKind, string> = { total: "Total count", unique_persons: "Unique persons", unique_sessions: "Unique sessions", sum: "Sum of", avg: "Average of", min: "Minimum of", max: "Maximum of" };
export const needsProperty = (m: MathKind) => m === "sum" || m === "avg" || m === "min" || m === "max";

export const defaultTrends = (): Trends => ({ _tag: "Trends", series: [{ event: "$pageview", math: "total", filters: [] }], dateRange: { days: 14 }, interval: "day", breakdown: null, filters: [], display: "line" });
export const defaultFunnel = (): Funnel => ({ _tag: "Funnel", steps: [{ event: "$pageview", filters: [] }, { event: "$pageview", filters: [] }], dateRange: { days: 14 }, windowMinutes: 60 * 24, breakdown: null, filters: [] });

/** Switch kind, carrying over what both kinds share (range, filters, breakdown, the first events). */
export function switchKind(d: Insight, kind: Insight["_tag"]): Insight {
  if (d._tag === kind) return d;
  if (kind === "Funnel") {
    const events = (d as Trends).series.map((s) => s.event).filter((e): e is string => e !== null);
    const f = defaultFunnel();
    return { ...f, dateRange: d.dateRange, filters: d.filters, breakdown: d.breakdown, steps: events.length >= 2 ? events.slice(0, 6).map((event) => ({ event, filters: [] })) : f.steps };
  }
  const t = defaultTrends();
  return { ...t, dateRange: d.dateRange, filters: d.filters, breakdown: d.breakdown, series: (d as Funnel).steps.slice(0, 5).map((s) => ({ event: s.event, math: "total", filters: s.filters })) };
}

const replaceAt = <A>(xs: readonly A[], i: number, f: (a: A) => A) => xs.map((x, j) => (j === i ? f(x) : x));
const removeAt = <A>(xs: readonly A[], i: number) => xs.filter((_, j) => j !== i);

export const updateSeries = (d: Insight, i: number, f: (s: Series) => Series): Insight => (d._tag === "Trends" ? { ...d, series: replaceAt(d.series, i, f) } : d);
export const addSeries = (d: Insight): Insight => (d._tag === "Trends" && d.series.length < 5 ? { ...d, series: [...d.series, { event: d.series[d.series.length - 1]?.event ?? "$pageview", math: "total", filters: [] }] } : d);
export const removeSeries = (d: Insight, i: number): Insight => (d._tag === "Trends" && d.series.length > 1 ? { ...d, series: removeAt(d.series, i) } : d);

export const setStepEvent = (d: Insight, i: number, event: string): Insight => (d._tag === "Funnel" ? { ...d, steps: replaceAt(d.steps, i, (s) => ({ ...s, event })) } : d);
export const addStep = (d: Insight): Insight => (d._tag === "Funnel" && d.steps.length < 6 ? { ...d, steps: [...d.steps, { event: d.steps[d.steps.length - 1]!.event, filters: [] }] } : d);
export const removeStep = (d: Insight, i: number): Insight => (d._tag === "Funnel" && d.steps.length > 2 ? { ...d, steps: removeAt(d.steps, i) } : d);

/** Where a filter list lives: the whole insight, one series, or one funnel step. */
export type FilterScope = { scope: "global" } | { scope: "series"; i: number } | { scope: "step"; i: number };
export const filtersAt = (d: Insight, s: FilterScope): readonly Filter[] =>
  s.scope === "global" ? d.filters : s.scope === "series" ? (d._tag === "Trends" ? (d.series[s.i]?.filters ?? []) : []) : d._tag === "Funnel" ? (d.steps[s.i]?.filters ?? []) : [];
export function mapFilters(d: Insight, s: FilterScope, f: (fs: readonly Filter[]) => readonly Filter[]): Insight {
  if (s.scope === "global") return { ...d, filters: f(d.filters).slice(0, 10) } as Insight;
  if (s.scope === "series" && d._tag === "Trends") return { ...d, series: replaceAt(d.series, s.i, (x) => ({ ...x, filters: f(x.filters).slice(0, 10) })) };
  if (s.scope === "step" && d._tag === "Funnel") return { ...d, steps: replaceAt(d.steps, s.i, (x) => ({ ...x, filters: f(x.filters).slice(0, 10) })) };
  return d;
}
export const newFilter = (schema: DataSchema | null): Filter => ({ property: { _tag: "Column", name: "browser" }, op: "eq", value: schema ? "" : "" });
export const setFilterField = (f: Filter, field: "property" | "op" | "value", value: string): Filter =>
  field === "property" ? { ...f, property: decodeProperty(value) ?? f.property } : field === "op" ? { ...f, op: value as FilterOp } : { ...f, value };

/** The draft is ready to run (names, properties and numbers in place). */
export function problems(d: Insight): string[] {
  const out: string[] = [];
  const checkFilters = (fs: readonly Filter[], where: string) =>
    fs.forEach((f, j) => {
      if (NUMERIC_OPS.includes(f.op) && (String(f.value ?? "").trim() === "" || !Number.isFinite(Number(f.value)))) out.push(`${where} filter ${j + 1}: needs a number`);
      if ((f.op === "eq" || f.op === "neq" || f.op === "contains" || f.op === "not_contains") && String(f.value ?? "") === "") out.push(`${where} filter ${j + 1}: needs a value`);
    });
  checkFilters(d.filters, "Global");
  if (d._tag === "Trends") d.series.forEach((s, i) => (needsProperty(s.math) && !s.mathProperty ? out.push(`Series ${i + 1}: pick a numeric property`) : null, checkFilters(s.filters, `Series ${i + 1}`)));
  else d.steps.forEach((s, i) => checkFilters(s.filters, `Step ${i + 1}`));
  return out;
}

/** Every property the schema knows (columns first), for breakdown and filter pickers. */
export function propertyChoices(schema: DataSchema | null): { value: string; label: string }[] {
  const cols = (schema?.columns ?? ["event", "browser", "os", "country", "current_url"]).map((c) => ({ value: `col:${c}`, label: c }));
  const keys = [...new Set((schema?.events ?? []).flatMap((e) => e.properties.map((p) => p.key)))].sort();
  return [...cols, ...keys.map((k) => ({ value: `prop:${k}`, label: k }))];
}
/** Numeric properties of an event (any event: all numeric keys). */
export const numericKeys = (schema: DataSchema | null, event: string | null) =>
  [...new Set((schema?.events ?? []).filter((e) => event === null || e.event === event).flatMap((e) => e.properties.filter((p) => p.numeric).map((p) => p.key)))].sort();
