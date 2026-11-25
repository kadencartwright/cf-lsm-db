/**
 * Insight specs: what a self-serve insight IS, as data (Effect Schema). The BI
 * app builds these; the server compiles them to SQL (compile.ts). Clients never
 * send SQL, so every identifier is whitelisted or validated and every value is
 * a quoted literal.
 */
import { Schema } from "effect";

/** Event columns a property may refer to directly. */
export const COLUMNS = ["event", "distinct_id", "browser", "os", "country", "current_url", "session_id"] as const;
export const Column = Schema.Literals(COLUMNS);
export type Column = typeof Column.Type;

/** A property: an event column, or a key of the event's JSON properties. */
export const PropertyRef = Schema.Union([
  Schema.TaggedStruct("Column", { name: Column }),
  Schema.TaggedStruct("Property", { key: Schema.String.check(Schema.isPattern(/^[$A-Za-z0-9_.:-]{1,64}$/)) }),
]);
export type PropertyRef = typeof PropertyRef.Type;

export const FilterOp = Schema.Literals(["eq", "neq", "contains", "not_contains", "gt", "gte", "lt", "lte", "is_set", "is_not_set"]);
export type FilterOp = typeof FilterOp.Type;

export const Filter = Schema.Struct({
  property: PropertyRef,
  op: FilterOp,
  /** Compared as text for eq/neq/contains, as a number for gt/gte/lt/lte; ignored for is_set / is_not_set. */
  value: Schema.optional(Schema.Union([Schema.String, Schema.Number])),
});
export type Filter = typeof Filter.Type;

export const MATHS = ["total", "unique_persons", "unique_sessions", "sum", "avg", "min", "max"] as const;
export const Math_ = Schema.Literals(MATHS);
export type MathKind = typeof Math_.Type;

/** One trend line: which events, how they are aggregated, which subset. */
export const Series = Schema.Struct({
  /** null = any event. */
  event: Schema.NullOr(Schema.String.check(Schema.isMaxLength(200))),
  math: Math_,
  /** The numeric property sum/avg/min/max aggregate (an event property key). */
  mathProperty: Schema.optional(Schema.String.check(Schema.isPattern(/^[$A-Za-z0-9_.:-]{1,64}$/))),
  filters: Schema.Array(Filter).check(Schema.isMaxLength(10)),
  label: Schema.optional(Schema.String.check(Schema.isMaxLength(80))),
});
export type Series = typeof Series.Type;

export const DateRange = Schema.Struct({ days: Schema.Number.check(Schema.isInt(), Schema.isBetween({ minimum: 1, maximum: 365 })) });
export type DateRange = typeof DateRange.Type;

export const Interval = Schema.Literals(["hour", "day", "week", "month"]);
export type Interval = typeof Interval.Type;

export const Display = Schema.Literals(["line", "bar", "table", "number"]);
export type Display = typeof Display.Type;

export const Trends = Schema.TaggedStruct("Trends", {
  series: Schema.Array(Series).check(Schema.isMinLength(1), Schema.isMaxLength(5)),
  dateRange: DateRange,
  interval: Interval,
  /** Split each series by a property's values: the top 8, the rest as "Other". */
  breakdown: Schema.NullOr(PropertyRef),
  /** Filters on every series. */
  filters: Schema.Array(Filter).check(Schema.isMaxLength(10)),
  display: Display,
});
export type Trends = typeof Trends.Type;

export const FunnelStep = Schema.Struct({ event: Schema.String.check(Schema.isMaxLength(200)), filters: Schema.Array(Filter).check(Schema.isMaxLength(10)), label: Schema.optional(Schema.String.check(Schema.isMaxLength(80))) });
export type FunnelStep = typeof FunnelStep.Type;

export const Funnel = Schema.TaggedStruct("Funnel", {
  steps: Schema.Array(FunnelStep).check(Schema.isMinLength(2), Schema.isMaxLength(6)),
  dateRange: DateRange,
  /** Every later step must happen within this many minutes of the first. */
  windowMinutes: Schema.Number.check(Schema.isInt(), Schema.isBetween({ minimum: 1, maximum: 60 * 24 * 90 })),
  /** Split by a property's value at the person's first step (top 8, rest "Other"). */
  breakdown: Schema.NullOr(PropertyRef),
  filters: Schema.Array(Filter).check(Schema.isMaxLength(10)),
});
export type Funnel = typeof Funnel.Type;

export const Insight = Schema.Union([Trends, Funnel]);
export type Insight = typeof Insight.Type;

// ---------------- results ----------------

export const TrendLine = Schema.Struct({
  seriesIndex: Schema.Number,
  label: Schema.String,
  /** Breakdown value ("Other" for the folded tail), or null without a breakdown. */
  breakdown: Schema.NullOr(Schema.String),
  /** One value per bucket (missing buckets are 0). */
  values: Schema.Array(Schema.Number),
  /** The aggregate over the whole range (for unique counts: distinct over the range, not a sum of buckets). */
  total: Schema.Number,
});
export type TrendLine = typeof TrendLine.Type;

export const Freshness = Schema.Struct({ tailRows: Schema.Number, coldFiles: Schema.Number, identityOverrides: Schema.Number, ms: Schema.Number });
export type Freshness = typeof Freshness.Type;

export const TrendsResult = Schema.TaggedStruct("TrendsResult", {
  /** Bucket starts, ISO (UTC). */
  buckets: Schema.Array(Schema.String),
  lines: Schema.Array(TrendLine),
  sql: Schema.String,
  freshness: Freshness,
});
export type TrendsResult = typeof TrendsResult.Type;

export const FunnelRow = Schema.Struct({ breakdown: Schema.NullOr(Schema.String), counts: Schema.Array(Schema.Number) });
export type FunnelRow = typeof FunnelRow.Type;

export const FunnelResult = Schema.TaggedStruct("FunnelResult", {
  steps: Schema.Array(Schema.String),
  /** The overall row first, then one per breakdown value. */
  rows: Schema.Array(FunnelRow),
  sql: Schema.String,
  freshness: Freshness,
});
export type FunnelResult = typeof FunnelResult.Type;

export const InsightResult = Schema.Union([TrendsResult, FunnelResult]);
export type InsightResult = typeof InsightResult.Type;

// ---------------- discovery and saved objects ----------------

export const EventInfo = Schema.Struct({ event: Schema.String, count: Schema.Number, properties: Schema.Array(Schema.Struct({ key: Schema.String, numeric: Schema.Boolean })) });
export type EventInfo = typeof EventInfo.Type;
export const DataSchema = Schema.Struct({ events: Schema.Array(EventInfo), columns: Schema.Array(Column) });
export type DataSchema = typeof DataSchema.Type;

export const SavedInsight = Schema.Struct({ id: Schema.String, name: Schema.String, insight: Insight, updatedAt: Schema.Number });
export type SavedInsight = typeof SavedInsight.Type;

export const Dashboard = Schema.Struct({ id: Schema.String, name: Schema.String, insightIds: Schema.Array(Schema.String), updatedAt: Schema.Number });
export type Dashboard = typeof Dashboard.Type;
