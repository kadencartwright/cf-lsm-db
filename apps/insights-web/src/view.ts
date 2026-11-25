import { barList, chartCard, compact, dataTable, type Hovering, kpiRow, multiLineChart, percent } from "@slate/foldkit-viz";
import { COLUMNS, type Filter, type FunnelResult, type Insight, type InsightResult, MATHS, type TrendsResult } from "@slate/product-analytics-poc/insights";
import { Option } from "effect";
import type { Document, Html, HtmlBuilder } from "foldkit/html";
import * as D from "./draft.ts";
import { Message, type Model, type Tile } from "./main.ts";
import { AppRoute, dashboardRouter, homeRouter, insightRouter, newInsightRouter } from "./route.ts";

type H = HtmlBuilder<Message>;
type Target = { scope: "global" } | { scope: "series" | "step"; i: number };

const btn = "rounded-md bg-stone-900 text-white px-3 py-1.5 text-sm font-medium hover:bg-stone-700 disabled:opacity-40";
const ghost = "rounded-md border px-2.5 py-1 text-sm hover:bg-stone-100";
const LETTERS = "ABCDE";
const RANGES = [7, 14, 30, 90];
const WINDOWS: [number, string][] = [[60, "1 hour"], [60 * 24, "1 day"], [60 * 24 * 7, "7 days"], [60 * 24 * 14, "14 days"], [60 * 24 * 30, "30 days"]];

const select = (h: H, label: string, value: string, options: readonly { value: string; label: string }[], on: (v: string) => Message, extra = "") =>
  h.select([h.AriaLabel(label), h.Class(extra), h.OnChange(on)], options.map((o) => h.option([h.Value(o.value), h.Selected(o.value === value)], [o.label])));

const eventOptions = (model: Model, allowAll: boolean) => {
  const evs = Option.match(model.schema, { onNone: () => [] as { value: string; label: string }[], onSome: (s) => s.events.map((e) => ({ value: e.event, label: `${e.event} (${compact(e.count)})` })) });
  return [...(allowAll ? [{ value: "", label: "All events" }] : []), ...evs];
};
/** Keep the current value selectable even before discovery arrives. */
const withCurrent = (opts: { value: string; label: string }[], v: string) => (opts.some((o) => o.value === v) ? opts : [{ value: v, label: v || "All events" }, ...opts]);

// ---------------- builder ----------------

const filterRows = (model: Model, target: Target, filters: readonly Filter[], h: H) =>
  h.div(
    [h.Class("flex flex-col gap-1.5")],
    [
      ...filters.map((f, j) =>
        h.div(
          [h.Class("flex flex-wrap items-center gap-1.5")],
          [
            select(h, "Filter property", D.encodeProperty(f.property), withCurrent(D.propertyChoices(Option.getOrNull(model.schema)), D.encodeProperty(f.property)), (value) => Message.ChangedFilter({ target, j, field: "property", value })),
            select(h, "Filter operator", f.op, Object.entries(D.OP_LABELS).map(([value, label]) => ({ value, label })), (value) => Message.ChangedFilter({ target, j, field: "op", value })),
            ...(f.op === "is_set" || f.op === "is_not_set" ? [] : [h.input([h.AriaLabel("Filter value"), h.Class("w-28"), h.Value(String(f.value ?? "")), h.OnInput((value) => Message.ChangedFilter({ target, j, field: "value", value }))])]),
            h.button([h.Class("text-stone-500 hover:text-stone-900 px-1"), h.AriaLabel("Remove filter"), h.OnClick(Message.RemovedFilter({ target, j }))], ["×"]),
          ],
        ),
      ),
      h.button([h.Class("self-start text-sm text-stone-600 hover:text-stone-900"), h.OnClick(Message.AddedFilter({ target }))], ["+ Filter"]),
    ],
  );

const trendsBuilder = (model: Model, d: Extract<Insight, { _tag: "Trends" }>, h: H) => [
  ...d.series.map((s, i) => {
    const keys = D.numericKeys(Option.getOrNull(model.schema), s.event);
    return h.div(
      [h.Class("viz-card p-3 flex flex-col gap-2")],
      [
        h.div(
          [h.Class("flex items-center gap-2")],
          [
            h.span([h.Class("text-xs font-semibold rounded px-1.5 py-0.5 text-white"), h.Style({ background: `var(--series-${i + 1})` })], [LETTERS[i]!]),
            select(h, `Series ${LETTERS[i]} event`, s.event ?? "", withCurrent(eventOptions(model, true), s.event ?? ""), (event) => Message.ChangedSeriesEvent({ i, event }), "flex-1 min-w-0"),
            ...(d.series.length > 1 ? [h.button([h.Class("text-stone-500 hover:text-stone-900 px-1"), h.AriaLabel(`Remove series ${LETTERS[i]}`), h.OnClick(Message.RemovedSeries({ i }))], ["×"])] : []),
          ],
        ),
        h.div(
          [h.Class("flex flex-wrap gap-2")],
          [
            select(h, "Aggregation", s.math, MATHS.map((m) => ({ value: m, label: D.MATH_LABELS[m] })), (math) => Message.ChangedSeriesMath({ i, math })),
            ...(D.needsProperty(s.math) ? [select(h, "Numeric property", s.mathProperty ?? "", withCurrent(keys.map((k) => ({ value: k, label: k })), s.mathProperty ?? ""), (key) => Message.ChangedSeriesProperty({ i, key }))] : []),
          ],
        ),
        filterRows(model, { scope: "series", i }, s.filters, h),
      ],
    );
  }),
  ...(d.series.length < 5 ? [h.button([h.Class(`${ghost} self-start`), h.OnClick(Message.AddedSeries())], ["+ Add series"])] : []),
];

const funnelBuilder = (model: Model, d: Extract<Insight, { _tag: "Funnel" }>, h: H) => [
  ...d.steps.map((s, i) =>
    h.div(
      [h.Class("viz-card p-3 flex flex-col gap-2")],
      [
        h.div(
          [h.Class("flex items-center gap-2")],
          [
            h.span([h.Class("text-xs font-semibold viz-secondary w-12")], [`Step ${i + 1}`]),
            select(h, `Step ${i + 1} event`, s.event, withCurrent(eventOptions(model, false), s.event), (event) => Message.ChangedStepEvent({ i, event }), "flex-1 min-w-0"),
            ...(d.steps.length > 2 ? [h.button([h.Class("text-stone-500 hover:text-stone-900 px-1"), h.AriaLabel(`Remove step ${i + 1}`), h.OnClick(Message.RemovedStep({ i }))], ["×"])] : []),
          ],
        ),
        filterRows(model, { scope: "step", i }, s.filters, h),
      ],
    ),
  ),
  ...(d.steps.length < 6 ? [h.button([h.Class(`${ghost} self-start`), h.OnClick(Message.AddedStep())], ["+ Add step"])] : []),
  h.label([h.Class("flex items-center gap-2 text-sm")], ["Conversion window", select(h, "Conversion window", String(d.windowMinutes), WINDOWS.map(([m, l]) => ({ value: String(m), label: l })), (v) => Message.ChangedWindow({ minutes: Number(v) }))]),
];

const section = (title: string, body: readonly Html[], h: H) => h.section([h.Class("flex flex-col gap-2")], [h.h3([h.Class("text-xs font-semibold uppercase tracking-wide viz-secondary")], [title]), ...body]);

const builder = (model: Model, h: H) => {
  const d = model.draft;
  const problems = D.problems(d);
  return h.div(
    [h.Class("flex flex-col gap-5")],
    [
      h.div(
        [h.Class("flex rounded-md border p-0.5 self-start"), h.Role("tablist")],
        (["Trends", "Funnel"] as const).map((k) => h.button([h.Role("tab"), h.Attribute("aria-selected", String(d._tag === k)), h.Class(`px-3 py-1 rounded text-sm ${d._tag === k ? "bg-stone-900 text-white" : ""}`), h.OnClick(Message.SelectedKind({ kind: k }))], [k])),
      ),
      section(d._tag === "Trends" ? "Series" : "Steps", d._tag === "Trends" ? trendsBuilder(model, d, h) : funnelBuilder(model, d, h), h),
      section("Filters (all " + (d._tag === "Trends" ? "series" : "steps") + ")", [filterRows(model, { scope: "global" }, d.filters, h)], h),
      section(
        "Breakdown",
        [select(h, "Breakdown", D.encodeProperty(d.breakdown), [{ value: "", label: "None" }, ...withCurrent(D.propertyChoices(Option.getOrNull(model.schema)), D.encodeProperty(d.breakdown)).filter((o) => o.value !== "")], (value) => Message.ChangedBreakdown({ value }))],
        h,
      ),
      section(
        "Range",
        [
          h.div(
            [h.Class("flex flex-wrap gap-2")],
            [
              select(h, "Date range", String(d.dateRange.days), RANGES.map((n) => ({ value: String(n), label: `Last ${n} days` })), (v) => Message.ChangedDays({ days: Number(v) })),
              ...(d._tag === "Trends"
                ? [
                    select(h, "Interval", d.interval, ["hour", "day", "week", "month"].map((v) => ({ value: v, label: `By ${v}` })), (value) => Message.ChangedInterval({ value })),
                    select(h, "Display", d.display, [{ value: "line", label: "Line" }, { value: "bar", label: "Bar (totals)" }, { value: "table", label: "Table" }, { value: "number", label: "Number" }], (value) => Message.ChangedDisplay({ value })),
                  ]
                : []),
            ],
          ),
        ],
        h,
      ),
      ...(problems.length ? [h.ul([h.Class("text-sm text-red-700"), h.Role("alert")], problems.map((p) => h.li([], [p])))] : []),
      h.button([h.Class(btn), h.Disabled(problems.length > 0 || model.runStatus === "pending"), h.OnClick(Message.ClickedRun())], [model.runStatus === "pending" ? "Running…" : "Run"]),
    ],
  );
};

// ---------------- results ----------------

const bucketLabel = (interval: string) => (iso: string) => {
  const d = new Date(iso);
  const day = d.toLocaleDateString("en-US", { month: "short", day: "numeric", timeZone: "UTC" });
  return interval === "hour" ? `${day} ${String(d.getUTCHours()).padStart(2, "0")}:00` : interval === "week" ? `Week of ${day}` : interval === "month" ? d.toLocaleDateString("en-US", { month: "short", year: "numeric", timeZone: "UTC" }) : day;
};
const fmt = (n: number) => (Number.isInteger(n) ? compact(n) : n.toLocaleString("en-US", { maximumFractionDigits: 2 }));
const MAX_LINES = 8;

const trendsView = (r: TrendsResult, d: Insight, hv: Hovering<Message>, h: H, compactView = false): Html => {
  const display = d._tag === "Trends" ? d.display : "line";
  const interval = d._tag === "Trends" ? d.interval : "day";
  // One series broken down: name each line by its breakdown value alone.
  const single = new Set(r.lines.map((l) => l.seriesIndex)).size === 1;
  const named = (l: TrendsResult["lines"][number]): string => (single && l.breakdown !== null ? l.breakdown : l.label);
  const lines = r.lines.slice(0, MAX_LINES);
  const hidden = r.lines.length - lines.length;
  const table = dataTable(
    ["Bucket", ...r.lines.map((l) => named(l))],
    [...r.buckets.map((b, i) => [bucketLabel(interval)(b), ...r.lines.map((l) => fmt(l.values[i] ?? 0))]), ["Whole range", ...r.lines.map((l) => fmt(l.total))]],
    h,
  );
  const chart =
    display === "number"
      ? kpiRow({ label: (r.lines[0] ? named(r.lines[0]) : "") ?? "", value: fmt(r.lines[0]?.total ?? 0) }, r.lines.slice(1, compactView ? 1 : 4).map((l) => ({ label: named(l), value: fmt(l.total) })), h)
      : display === "bar"
        ? barList("Totals", r.lines.map((l) => ({ label: named(l), value: l.total, tip: fmt(l.total) })), hv, h)
        : display === "table"
          ? table
          : multiLineChart("Trend", r.buckets, lines.map((l) => ({ label: named(l), values: l.values, other: l.breakdown === "Other" })), fmt, hv, h, bucketLabel(interval));
  return h.div(
    [],
    [
      chart,
      ...(hidden > 0 && display === "line" ? [h.p([h.Class("text-xs viz-muted mt-1")], [`Showing ${MAX_LINES} of ${r.lines.length} lines; the table has all of them.`])] : []),
      ...(display === "table" || compactView ? [] : [h.details([h.Class("mt-3 text-sm")], [h.summary([h.Class("viz-secondary cursor-pointer")], ["Table"]), table])]),
    ],
  );
};

const funnelView = (r: FunnelResult, hv: Hovering<Message>, h: H, compactView = false): Html => {
  const overall = r.rows[0]?.counts ?? [];
  const first = overall[0] ?? 0;
  const rows = r.steps.map((s, i) => ({
    label: `${i + 1}. ${s}`,
    value: overall[i] ?? 0,
    tip: `${compact(overall[i] ?? 0)} · ${first ? percent((overall[i] ?? 0) / first) : "0%"}`,
    detail: i ? `${overall[i - 1] ? percent((overall[i] ?? 0) / overall[i - 1]!) : "0%"} of step ${i}` : "entered the funnel",
  }));
  const breakdown = r.rows.slice(1);
  return h.div(
    [h.Class("flex flex-col gap-3")],
    [
      barList("Funnel", rows, hv, h),
      ...(breakdown.length && !compactView
        ? [
            dataTable(
              ["Breakdown", ...r.steps.map((_, i) => `Step ${i + 1}`), "Conversion"],
              breakdown.map((b) => [b.breakdown ?? "", ...b.counts.map((c) => compact(c)), b.counts[0] ? percent(b.counts[b.counts.length - 1]! / b.counts[0]) : "0%"]),
              h,
            ),
          ]
        : []),
    ],
  );
};

export const resultView = (result: InsightResult, d: Insight, model: Model, h: H, compactView = false): Html => {
  const hv: Hovering<Message> = { hover: model.hover, onHover: (chart, index) => Message.HoveredPoint({ chart, index }), onLeave: Message.LeftChart() };
  return result._tag === "TrendsResult" ? trendsView(result, d, hv, h, compactView) : funnelView(result, hv, h, compactView);
};

const editorView = (model: Model, h: H) => {
  const savedId = Option.getOrNull(model.draftId);
  const notFound = model.route._tag === "Insight" && model.savedStatus === "ready" && !model.saved.some((s) => s.id === (model.route as { id: string }).id);
  if (notFound) return h.p([h.Class("p-8")], ["This insight does not exist (any more)."]);
  return h.div(
    [h.Class("max-w-7xl mx-auto px-4 py-6 grid gap-6 lg:grid-cols-[22rem_1fr]")],
    [
      h.aside([], [builder(model, h)]),
      h.div(
        [h.Class("flex flex-col gap-4 min-w-0")],
        [
          h.div(
            [h.Class("flex flex-wrap items-center gap-2")],
            [
              h.input([h.AriaLabel("Insight name"), h.Placeholder("Name this insight"), h.Class("flex-1 min-w-48 text-lg"), h.Value(model.name), h.OnInput((value) => Message.ChangedName({ value }))]),
              h.button([h.Class(btn), h.Disabled(model.saveStatus === "pending"), h.OnClick(Message.ClickedSave())], [savedId ? (model.dirty ? "Save changes" : "Saved") : "Save"]),
              ...(savedId && model.dashboards.length
                ? [select(h, "Add to dashboard", "", [{ value: "", label: "Add to dashboard…" }, ...model.dashboards.filter((d) => !d.insightIds.includes(savedId)).map((d) => ({ value: d.id, label: d.name }))], (dashboardId) => Message.ClickedAddToDashboard({ dashboardId }))]
                : []),
              ...(savedId ? [h.button([h.Class(ghost), h.OnClick(Message.ClickedDeleteInsight({ id: savedId }))], ["Delete"])] : []),
            ],
          ),
          ...(model.saveStatus === "failed" ? [h.p([h.Class("text-sm text-red-700"), h.Role("alert")], [model.saveError])] : []),
          h.section(
            [h.Class(`viz-card p-5 ${model.runStatus === "pending" && Option.isSome(model.result) ? "viz-refetching" : ""}`)],
            Option.match(model.result, {
              onNone: () => [h.p([h.Class("viz-secondary py-16 text-center")], [model.runStatus === "failed" ? `The query failed: ${model.runError}` : "Running…"])],
              onSome: (r) => [
                resultView(r, model.draft, model, h),
                ...(model.runStatus === "failed" ? [h.p([h.Class("text-sm text-red-700 mt-2"), h.Role("alert")], [`Refresh failed: ${model.runError}`])] : []),
                h.details([h.Class("mt-3 text-sm")], [h.summary([h.Class("viz-secondary cursor-pointer")], ["SQL"]), h.pre([h.Class("text-xs overflow-x-auto p-3 mt-2 rounded"), h.Style({ background: "var(--page)" })], [r.sql])]),
                h.p([h.Class("text-xs viz-muted mt-3")], [`Fresh query: ${compact(r.freshness.tailRows)} unexported events from the DB tail, ${compact(r.freshness.coldFiles)} Parquet files, ${compact(r.freshness.identityOverrides)} merged identities, ${(r.freshness.ms / 1000).toFixed(1)} s.`]),
              ],
            }),
          ),
        ],
      ),
    ],
  );
};

// ---------------- home and dashboards ----------------

const homeView = (model: Model, h: H) =>
  h.div(
    [h.Class("max-w-5xl mx-auto px-4 py-8 grid gap-8 md:grid-cols-2")],
    [
      h.section(
        [h.Class("flex flex-col gap-3")],
        [
          h.div([h.Class("flex items-center justify-between")], [h.h2([h.Class("text-lg font-semibold")], ["Saved insights"]), h.a([h.Href(newInsightRouter()), h.Class(btn)], ["New insight"])]),
          model.saved.length
            ? h.ul([h.Class("viz-card divide-y"), h.Style({ "border-color": "var(--border)" })], model.saved.map((s) => h.li([h.Class("flex items-center justify-between p-3")], [h.a([h.Href(insightRouter({ id: s.id })), h.Class("font-medium hover:underline")], [s.name]), h.span([h.Class("text-xs viz-secondary")], [s.insight._tag])])))
            : h.p([h.Class("viz-secondary text-sm")], [model.savedStatus === "pending" ? "Loading…" : "No saved insights yet."]),
        ],
      ),
      h.section(
        [h.Class("flex flex-col gap-3")],
        [
          h.h2([h.Class("text-lg font-semibold")], ["Dashboards"]),
          h.ul([h.Class("viz-card divide-y")], model.dashboards.map((d) => h.li([h.Class("flex items-center justify-between p-3")], [h.a([h.Href(dashboardRouter({ id: d.id })), h.Class("font-medium hover:underline")], [d.name]), h.span([h.Class("text-xs viz-secondary")], [`${d.insightIds.length} insights`])]))),
          h.form(
            [h.Class("flex gap-2"), h.OnSubmit(Message.ClickedCreateDashboard())],
            [h.input([h.AriaLabel("New dashboard name"), h.Placeholder("New dashboard name"), h.Class("flex-1"), h.Value(model.newDashboardName), h.OnInput((value) => Message.ChangedNewDashboardName({ value }))]), h.button([h.Type("submit"), h.Class(ghost)], ["Create"])],
          ),
        ],
      ),
    ],
  );

const tileView = (model: Model, dashboardId: string, id: string, h: H) => {
  const s = model.saved.find((x) => x.id === id);
  if (!s) return h.div([], []);
  const tile: Tile = model.tiles[id] ?? { status: "pending", result: Option.none(), error: "" };
  return chartCard(
    s.name,
    `${s.insight._tag} · last ${s.insight.dateRange.days} days`,
    Option.match(tile.result, { onNone: () => h.p([h.Class("viz-secondary py-10 text-center text-sm")], [tile.status === "failed" ? tile.error : "Running…"]), onSome: (r) => resultView(r, s.insight, model, h, true) }),
    h.div([h.Class("flex gap-3 mt-2")], [h.a([h.Href(insightRouter({ id })), h.Class("underline")], ["Open"]), h.button([h.Class("underline viz-secondary"), h.OnClick(Message.ClickedRemoveFromDashboard({ dashboardId, insightId: id }))], ["Remove from dashboard"])]),
    h,
    tile.status === "pending" && Option.isSome(tile.result),
  );
};

const dashboardView = (model: Model, id: string, h: H) => {
  const d = model.dashboards.find((x) => x.id === id);
  if (!d) return h.p([h.Class("p-8 viz-secondary")], [model.savedStatus === "pending" ? "Loading…" : "No such dashboard."]);
  return h.div(
    [h.Class("max-w-7xl mx-auto px-4 py-6 flex flex-col gap-4")],
    [
      h.div([h.Class("flex items-center gap-3")], [h.h1([h.Class("text-2xl font-semibold flex-1")], [d.name]), h.button([h.Class(ghost), h.OnClick(Message.ClickedRefreshDashboard())], ["Refresh"]), h.button([h.Class(ghost), h.OnClick(Message.ClickedDeleteDashboard({ id }))], ["Delete dashboard"])]),
      d.insightIds.length
        ? h.div([h.Class("grid gap-4 md:grid-cols-2")], d.insightIds.map((i) => tileView(model, id, i, h)))
        : h.p([h.Class("viz-secondary")], ["Empty. Open a saved insight and use “Add to dashboard”."]),
    ],
  );
};

export const view = (model: Model, h: H): Document => {
  const content = AppRoute.match(model.route, {
    Home: () => homeView(model, h),
    NewInsight: () => editorView(model, h),
    Insight: () => editorView(model, h),
    Dashboard: ({ id }) => dashboardView(model, id, h),
    NotFound: ({ path }) => h.p([h.Class("p-8")], [`Nothing at ${path}.`]),
  });
  const title = AppRoute.match(model.route, {
    Home: () => "Insights",
    NewInsight: () => "New insight | Insights",
    Insight: () => `${model.name || "Insight"} | Insights`,
    Dashboard: ({ id }) => `${model.dashboards.find((d) => d.id === id)?.name ?? "Dashboard"} | Insights`,
    NotFound: () => "Not found | Insights",
  });
  return {
    title,
    body: h.div(
      [h.Class("viz-root min-h-screen")],
      [
        h.header(
          [h.Class("border-b"), h.Style({ "border-color": "var(--border)", background: "var(--surface-1)" })],
          [
            h.nav(
              [h.Class("max-w-7xl mx-auto px-4 py-3 flex items-center gap-4")],
              [
                h.a([h.Href(homeRouter()), h.Class("font-semibold")], ["Insights"]),
                h.a([h.Href(newInsightRouter()), h.Class("text-sm viz-secondary hover:underline")], ["New insight"]),
                ...model.dashboards.slice(0, 5).map((d) => h.a([h.Href(dashboardRouter({ id: d.id })), h.Class("text-sm viz-secondary hover:underline")], [d.name])),
              ],
            ),
          ],
        ),
        h.main([], [content]),
      ],
    ),
  };
};

export const columnsList = COLUMNS;
