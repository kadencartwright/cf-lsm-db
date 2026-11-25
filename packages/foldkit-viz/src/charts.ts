/**
 * Dashboard charts as Foldkit views (SVG + HTML, no chart library).
 *
 * Specs (dataviz method): single-series blue, thin marks (2px lines, ≤24px
 * bars with 4px rounded data-ends square at the baseline, ≥8px end dots with a
 * 2px surface ring, area wash at 10%), hairline solid grid, text in text
 * tokens only, selective direct labels (the end value, bar tips), clean axis
 * ticks. Hover is part of every chart: line charts snap a crosshair to the
 * nearest day through one hit band per point; bars are their own hit targets.
 * Hit targets are focusable, so keyboard focus shows the same tooltip. Every
 * chart has a table view.
 */
import type { Option } from "effect";
import type { Html, HtmlBuilder } from "foldkit/html";

export interface Hovering<M> {
  hover: Option.Option<{ chart: string; index: number }>;
  onHover: (chart: string, index: number) => M;
  onLeave: M;
}
const hoveredIndex = <M>(hv: Hovering<M>, chart: string) => (hv.hover._tag === "Some" && hv.hover.value.chart === chart ? hv.hover.value.index : -1);

// ---------------- number formats ----------------

export const compact = (n: number) => (Math.abs(n) >= 1_000_000 ? `${(n / 1_000_000).toFixed(1)}M` : Math.abs(n) >= 10_000 ? `${(n / 1000).toFixed(1)}K` : Math.round(n).toLocaleString("en-US"));
export const money = (cents: number) => (Math.abs(cents) >= 1_000_000 ? `$${compact(cents / 100)}` : `$${(cents / 100).toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`);
export const moneyAxis = (cents: number) => `$${compact(cents / 100)}`;
export const percent = (r: number) => `${(r * 100).toFixed(1)}%`;
const shortDay = (iso: string) => new Date(`${iso}T00:00:00Z`).toLocaleDateString("en-US", { month: "short", day: "numeric", timeZone: "UTC" });

/** A clean axis maximum and its ticks (1, 2, 2.5 or 5 × 10^k steps, 4 intervals). */
export function niceTicks(max: number): number[] {
  if (!(max > 0)) return [0, 1];
  const raw = max / 4;
  const mag = 10 ** Math.floor(Math.log10(raw));
  const step = [1, 2, 2.5, 5, 10].map((m) => m * mag).find((s) => s >= raw)!;
  const top = Math.ceil(max / step) * step;
  return Array.from({ length: Math.round(top / step) + 1 }, (_, i) => i * step);
}

// ---------------- figures ----------------

export interface Stat {
  label: string;
  value: string;
}

/** KPI row: the hero figure first (≥48px), then stat tiles. */
export const kpiRow = <M>(hero: Stat, stats: readonly Stat[], h: HtmlBuilder<M>): Html =>
  h.div(
    [h.Class("grid gap-4 grid-cols-2 md:grid-cols-5")],
    [
      h.div(
        [h.Class("viz-card p-5 col-span-2")],
        [h.p([h.Class("text-sm viz-secondary")], [hero.label]), h.p([h.Class("font-semibold tracking-tight"), h.Style({ "font-size": "52px", "line-height": "1.1" })], [hero.value])],
      ),
      ...stats.map((s) => h.div([h.Class("viz-card p-5")], [h.p([h.Class("text-sm viz-secondary")], [s.label]), h.p([h.Class("text-2xl font-semibold mt-1")], [s.value])])),
    ],
  );

// ---------------- chart frame ----------------

const W = 640;
const H = 220;
const PAD = { l: 48, r: 56, t: 16, b: 28 };
const plotW = W - PAD.l - PAD.r;
const plotH = H - PAD.t - PAD.b;

const attr = <M>(h: HtmlBuilder<M>, o: Record<string, string | number>) => Object.entries(o).map(([k, v]) => h.Attribute(k, String(v)));

/** A titled card with the chart, and its table view behind a disclosure. */
export const chartCard = <M>(title: string, subtitle: string, chart: Html, table: Html, h: HtmlBuilder<M>, refetching = false): Html =>
  h.section(
    [h.Class(`viz-card p-5 ${refetching ? "viz-refetching" : ""}`)],
    [
      h.h3([h.Class("font-semibold")], [title]),
      h.p([h.Class("text-sm viz-secondary mb-3")], [subtitle]),
      chart,
      h.details([h.Class("mt-3 text-sm")], [h.summary([h.Class("viz-secondary cursor-pointer")], ["Table"]), table]),
    ],
  );

export const dataTable = <M>(headers: readonly string[], rows: readonly (readonly string[])[], h: HtmlBuilder<M>): Html =>
  h.table(
    [h.Class("w-full mt-2 viz-tabular")],
    [
      h.thead([], [h.tr([], headers.map((x, i) => h.th([h.Class(`py-1 font-medium viz-secondary ${i ? "text-right" : "text-left"}`)], [x])))]),
      h.tbody([], rows.map((r) => h.tr([h.Class("border-t"), h.Style({ "border-color": "var(--grid)" })], r.map((c, i) => h.td([h.Class(`py-1 ${i ? "text-right" : ""}`)], [c]))))),
    ],
  );

const yAxis = <M>(ticks: number[], top: number, fmt: (n: number) => string, h: HtmlBuilder<M>) =>
  ticks.map((t) => {
    const y = PAD.t + plotH - (t / top) * plotH;
    return h.g(
      [],
      [
        h.line([...attr(h, { x1: PAD.l, x2: W - PAD.r, y1: y, y2: y, stroke: t === 0 ? "var(--axis)" : "var(--grid)", "stroke-width": 1, "shape-rendering": "crispEdges" })], []),
        h.text([...attr(h, { x: PAD.l - 8, y: y + 4, "text-anchor": "end", "font-size": 11, fill: "var(--text-muted)" }), h.Class("viz-tabular")], [fmt(t)]),
      ],
    );
  });

const xLabels = <M>(days: readonly string[], xOf: (i: number) => number, h: HtmlBuilder<M>) => {
  const idx = days.length <= 1 ? [0] : [0, Math.floor((days.length - 1) / 2), days.length - 1];
  return [...new Set(idx)].filter((i) => days[i] !== undefined).map((i) => h.text([...attr(h, { x: xOf(i), y: H - 8, "text-anchor": i === 0 ? "start" : i === days.length - 1 ? "end" : "middle", "font-size": 11, fill: "var(--text-muted)" })], [shortDay(days[i]!)]));
};

/** Tooltip over the plot: value leads, label follows; positioned at the hovered x. */
const tooltip = <M>(xFrac: number, value: string, label: string, h: HtmlBuilder<M>) =>
  h.div(
    [
      h.Class("absolute top-0 pointer-events-none viz-card px-2 py-1 text-xs shadow-sm"),
      h.Style({ left: `${Math.min(82, Math.max(0, xFrac * 100 - 6))}%`, "white-space": "nowrap" }),
      h.Role("status"),
    ],
    [h.div([h.Class("font-semibold viz-tabular")], [value]), h.div([h.Class("viz-secondary")], [label])],
  );

const empty = <M>(h: HtmlBuilder<M>) => h.p([h.Class("text-sm viz-muted py-12 text-center")], ["No data in this range yet."]);

// ---------------- line (one series) ----------------

/** Trend over time for one series: 2px line, 10% area wash, end dot + end label, crosshair tooltip. */
export const lineChart = <M>(chart: string, points: readonly { day: string; value: number }[], fmt: (n: number) => string, hv: Hovering<M>, h: HtmlBuilder<M>): Html => {
  if (!points.length) return empty(h);
  const ticks = niceTicks(Math.max(...points.map((p) => p.value)));
  const top = ticks[ticks.length - 1]!;
  const xOf = (i: number) => PAD.l + (points.length === 1 ? plotW / 2 : (i / (points.length - 1)) * plotW);
  const yOf = (v: number) => PAD.t + plotH - (v / top) * plotH;
  const pts = points.map((p, i) => `${xOf(i).toFixed(1)},${yOf(p.value).toFixed(1)}`);
  const area = `M${xOf(0)},${yOf(0)} L${pts.join(" L")} L${xOf(points.length - 1)},${yOf(0)} Z`;
  const last = points.length - 1;
  const hi = hoveredIndex(hv, chart);
  const band = points.length === 1 ? plotW : plotW / (points.length - 1);
  return h.div(
    [h.Class("relative")],
    [
      h.svg(
        [h.ViewBox(`0 0 ${W} ${H}`), h.Class("w-full h-auto block"), h.Role("img"), h.AriaLabel(`${chart}: ${points.length} days, latest ${fmt(points[last]!.value)}`)],
        [
          ...yAxis(ticks, top, fmt, h),
          h.path([...attr(h, { d: area, fill: "var(--series-1-wash)" })], []),
          h.polyline([...attr(h, { points: pts.join(" "), fill: "none", stroke: "var(--series-1)", "stroke-width": 2, "stroke-linejoin": "round", "stroke-linecap": "round" })], []),
          ...(hi >= 0 ? [h.line([...attr(h, { x1: xOf(hi), x2: xOf(hi), y1: PAD.t, y2: PAD.t + plotH, stroke: "var(--text-muted)", "stroke-width": 1 })], [])] : []),
          h.circle([...attr(h, { cx: xOf(hi >= 0 ? hi : last), cy: yOf(points[hi >= 0 ? hi : last]!.value), r: 4, fill: "var(--series-1)", stroke: "var(--surface-1)", "stroke-width": 2 })], []),
          // Direct label: the end value only.
          h.text([...attr(h, { x: xOf(last) + 8, y: yOf(points[last]!.value) + 4, "font-size": 12, "font-weight": 600, fill: "var(--text-primary)" }), h.Class("viz-tabular")], [fmt(points[last]!.value)]),
          ...xLabels(points.map((p) => p.day), xOf, h),
          // One hit band per day: the crosshair snaps to the nearest point.
          ...points.map((p, i) =>
            h.rect(
              [
                ...attr(h, { x: Math.max(PAD.l, xOf(i) - band / 2), y: PAD.t, width: Math.min(band, W - PAD.r - Math.max(PAD.l, xOf(i) - band / 2)), height: plotH }),
                h.Class("viz-hit"),
                h.Tabindex(0),
                h.AriaLabel(`${shortDay(p.day)}: ${fmt(p.value)}`),
                h.OnMouseEnter(hv.onHover(chart, i)),
                h.OnFocus(hv.onHover(chart, i)),
                h.OnMouseLeave(hv.onLeave),
                h.OnBlur(hv.onLeave),
              ],
              [],
            ),
          ),
        ],
      ),
      ...(hi >= 0 ? [tooltip(xOf(hi) / W, fmt(points[hi]!.value), shortDay(points[hi]!.day), h)] : []),
    ],
  );
};

// ---------------- columns (one series) ----------------

/** Magnitude per day: ≤24px columns, 4px rounded top, square at the baseline, value on hover. */
export const columnChart = <M>(chart: string, points: readonly { day: string; value: number }[], fmt: (n: number) => string, axisFmt: (n: number) => string, hv: Hovering<M>, h: HtmlBuilder<M>): Html => {
  if (!points.length) return empty(h);
  const ticks = niceTicks(Math.max(...points.map((p) => p.value)));
  const top = ticks[ticks.length - 1]!;
  const slot = plotW / points.length;
  const bw = Math.min(24, Math.max(2, slot - 2)); // the 2px surface gap between neighbors
  const xOf = (i: number) => PAD.l + i * slot + slot / 2;
  const yOf = (v: number) => PAD.t + plotH - (v / top) * plotH;
  const hi = hoveredIndex(hv, chart);
  const column = (i: number, v: number) => {
    const x = xOf(i) - bw / 2;
    const y = yOf(v);
    const base = yOf(0);
    const r = Math.min(4, bw / 2, base - y);
    return `M${x},${base} L${x},${y + r} Q${x},${y} ${x + r},${y} L${x + bw - r},${y} Q${x + bw},${y} ${x + bw},${y + r} L${x + bw},${base} Z`;
  };
  // Direct label: the largest column only (the axis, tooltip and table carry the rest).
  const maxI = points.reduce((m, p, i) => (p.value > points[m]!.value ? i : m), 0);
  return h.div(
    [h.Class("relative")],
    [
      h.svg(
        [h.ViewBox(`0 0 ${W} ${H}`), h.Class("w-full h-auto block"), h.Role("img"), h.AriaLabel(`${chart}: ${points.length} days`)],
        [
          ...yAxis(ticks, top, axisFmt, h),
          ...points.map((p, i) => (p.value > 0 ? h.path([...attr(h, { d: column(i, p.value), fill: "var(--series-1)", "data-hovered": i === hi ? "true" : "false" }), h.Class("viz-bar")], []) : h.g([], []))),
          h.text([...attr(h, { x: xOf(maxI), y: yOf(points[maxI]!.value) - 6, "text-anchor": "middle", "font-size": 11, "font-weight": 600, fill: "var(--text-primary)" }), h.Class("viz-tabular")], [axisFmt(points[maxI]!.value)]),
          ...xLabels(points.map((p) => p.day), xOf, h),
          ...points.map((p, i) =>
            h.rect(
              [
                ...attr(h, { x: PAD.l + i * slot, y: PAD.t, width: slot, height: plotH }),
                h.Class("viz-hit"),
                h.Tabindex(0),
                h.AriaLabel(`${shortDay(p.day)}: ${fmt(p.value)}`),
                h.OnMouseEnter(hv.onHover(chart, i)),
                h.OnFocus(hv.onHover(chart, i)),
                h.OnMouseLeave(hv.onLeave),
                h.OnBlur(hv.onLeave),
              ],
              [],
            ),
          ),
        ],
      ),
      ...(hi >= 0 ? [tooltip(xOf(hi) / W, fmt(points[hi]!.value), shortDay(points[hi]!.day), h)] : []),
    ],
  );
};

// ---------------- ranked / ordered horizontal bars ----------------

export interface BarRow {
  label: string;
  value: number;
  /** Text at the bar tip. */
  tip: string;
  /** Extra detail shown on hover / focus. */
  detail?: string;
}

/** One hue, one baseline, ≤24px bars with a 4px rounded data-end, value at the tip. */
export const barList = <M>(chart: string, rows: readonly BarRow[], hv: Hovering<M>, h: HtmlBuilder<M>): Html => {
  if (!rows.length) return empty(h);
  const max = Math.max(...rows.map((r) => r.value), 1);
  const hi = hoveredIndex(hv, chart);
  // Room for the longest tip label beside the longest bar (labels never overflow the card).
  const tipRoom = Math.max(...rows.map((r) => r.tip.length)) + 2;
  return h.ul(
    [h.Class("space-y-2"), h.AriaLabel(chart)],
    rows.map((r, i) =>
      h.li(
        [h.Class("grid items-center gap-3"), h.Style({ "grid-template-columns": "minmax(7rem, 11rem) 1fr" })],
        [
          h.span([h.Class("text-sm truncate")], [r.label]),
          h.div(
            [h.Class("flex items-center gap-2 min-w-0"), h.Tabindex(0), h.AriaLabel(`${r.label}: ${r.tip}${r.detail ? `, ${r.detail}` : ""}`), h.OnMouseEnter(hv.onHover(chart, i)), h.OnFocus(hv.onHover(chart, i)), h.OnMouseLeave(hv.onLeave), h.OnBlur(hv.onLeave)],
            [
              h.div(
                [
                  h.Class("viz-bar shrink-0"),
                  h.Attribute("data-hovered", i === hi ? "true" : "false"),
                  h.Style({ width: `calc((100% - ${tipRoom}ch) * ${(r.value / max).toFixed(4)})`, "min-width": r.value > 0 ? "2px" : "0", height: "20px", background: "var(--series-1)", "border-radius": "0 4px 4px 0" }),
                ],
                [],
              ),
              h.span([h.Class("text-sm font-medium viz-tabular whitespace-nowrap")], [r.tip]),
              ...(i === hi && r.detail ? [h.span([h.Class("text-xs viz-secondary whitespace-nowrap")], [r.detail])] : []),
            ],
          ),
        ],
      ),
    ),
  );
};

// ---------------- meter list ----------------

export interface MeterRow {
  label: string;
  ratio: number;
  figure: string;
}

/** Several ratios, one per row, each against its own whole: name, meter (fill on a lighter track of the same ramp), figure. */
export const meterList = <M>(rows: readonly MeterRow[], h: HtmlBuilder<M>): Html => {
  if (!rows.length) return empty(h);
  return h.ul(
    [h.Class("space-y-3")],
    rows.map((r) =>
      h.li(
        [h.Class("grid items-center gap-3"), h.Style({ "grid-template-columns": "minmax(5rem, 8rem) 1fr minmax(8rem, auto)" })],
        [
          h.span([h.Class("text-sm")], [r.label]),
          h.div(
            [h.Role("meter"), h.Attribute("aria-valuenow", (r.ratio * 100).toFixed(1)), h.Attribute("aria-valuemin", "0"), h.Attribute("aria-valuemax", "100"), h.AriaLabel(`${r.label}: ${percent(r.ratio)}`), h.Style({ height: "8px", "border-radius": "4px", background: "var(--meter-track)", overflow: "hidden" })],
            [h.div([h.Style({ width: `${Math.min(100, r.ratio * 100).toFixed(2)}%`, height: "100%", background: "var(--series-1)", "border-radius": "4px" })], [])],
          ),
          h.span([h.Class("text-sm viz-tabular text-right")], [r.figure]),
        ],
      ),
    ),
  );
};

// ---------------- multi-series line (breakdowns, several series) ----------------

export interface LineSeries {
  label: string;
  values: readonly number[];
  /** Folded tail: drawn in the de-emphasis gray, listed last. */
  other?: boolean;
}

/** Categorical color for the i-th series (fixed order, never cycled: callers fold past 8 into "Other"). */
export const seriesColor = (i: number, other = false) => (other ? "var(--series-other)" : `var(--series-${(i % 8) + 1})`);

/** The legend: always present for ≥ 2 series; line keys mirror the marks. */
export const legend = <M>(items: readonly { label: string; color: string; mark?: "line" | "rect" }[], h: HtmlBuilder<M>): Html =>
  h.ul(
    [h.Class("flex flex-wrap gap-x-4 gap-y-1 text-xs mb-2"), h.AriaLabel("Legend")],
    items.map((it) =>
      h.li(
        [h.Class("flex items-center gap-1.5 viz-secondary")],
        [h.span([h.AriaHidden(true), h.Style(it.mark === "rect" ? { width: "10px", height: "10px", "border-radius": "2px", background: it.color } : { width: "14px", height: "2px", "border-radius": "1px", background: it.color })], []), h.span([], [it.label])],
      ),
    ),
  );

/**
 * Several series over shared buckets: 2px lines in categorical order, a legend,
 * end labels only when ≤ 4 series (and never overlapping: skipped when two ends
 * are closer than a label's height), and a crosshair tooltip listing every
 * series at the hovered bucket.
 */
export const multiLineChart = <M>(chart: string, buckets: readonly string[], series: readonly LineSeries[], fmt: (n: number) => string, hv: Hovering<M>, h: HtmlBuilder<M>, bucketLabel: (iso: string) => string = (iso) => shortDay(iso.slice(0, 10))): Html => {
  if (!buckets.length || !series.length) return empty(h);
  const ticks = niceTicks(Math.max(...series.flatMap((s) => s.values)));
  const top = ticks[ticks.length - 1]!;
  const n = buckets.length;
  const xOf = (i: number) => PAD.l + (n === 1 ? plotW / 2 : (i / (n - 1)) * plotW);
  const yOf = (v: number) => PAD.t + plotH - (v / top) * plotH;
  const hi = hoveredIndex(hv, chart);
  const colorOf = (i: number) => seriesColor(i, series[i]!.other);
  const ends = series.map((s, i) => ({ i, y: yOf(s.values[n - 1] ?? 0) })).sort((a, b) => a.y - b.y);
  const labeled = new Set<number>();
  if (series.length <= 4) for (const [k, e] of ends.entries()) if (k === 0 || e.y - ends[k - 1]!.y >= 13) labeled.add(e.i);
  const band = n === 1 ? plotW : plotW / (n - 1);
  const days = buckets.map((b) => b.slice(0, 10));
  return h.div(
    [],
    [
      series.length > 1 ? legend(series.map((s, i) => ({ label: s.label, color: colorOf(i) })), h) : h.div([], []),
      h.div(
        [h.Class("relative")],
        [
          h.svg(
            [h.ViewBox(`0 0 ${W} ${H}`), h.Class("w-full h-auto block"), h.Role("img"), h.AriaLabel(`${chart}: ${series.length} series over ${n} buckets`)],
            [
              ...yAxis(ticks, top, fmt, h),
              ...series.map((s, i) =>
                h.polyline([...attr(h, { points: s.values.map((v, j) => `${xOf(j).toFixed(1)},${yOf(v).toFixed(1)}`).join(" "), fill: "none", stroke: colorOf(i), "stroke-width": 2, "stroke-linejoin": "round", "stroke-linecap": "round" })], []),
              ),
              ...(hi >= 0
                ? [
                    h.line([...attr(h, { x1: xOf(hi), x2: xOf(hi), y1: PAD.t, y2: PAD.t + plotH, stroke: "var(--text-muted)", "stroke-width": 1 })], []),
                    ...series.map((s, i) => h.circle([...attr(h, { cx: xOf(hi), cy: yOf(s.values[hi] ?? 0), r: 4, fill: colorOf(i), stroke: "var(--surface-1)", "stroke-width": 2 })], [])),
                  ]
                : []),
              ...series.flatMap((s, i) =>
                labeled.has(i)
                  ? [h.text([...attr(h, { x: xOf(n - 1) + 8, y: yOf(s.values[n - 1] ?? 0) + 4, "font-size": 12, "font-weight": 600, fill: "var(--text-primary)" }), h.Class("viz-tabular")], [fmt(s.values[n - 1] ?? 0)])]
                  : [],
              ),
              ...xLabels(days, xOf, h),
              ...buckets.map((b, i) =>
                h.rect(
                  [
                    ...attr(h, { x: Math.max(PAD.l, xOf(i) - band / 2), y: PAD.t, width: Math.min(band, W - PAD.r - Math.max(PAD.l, xOf(i) - band / 2)), height: plotH }),
                    h.Class("viz-hit"),
                    h.Tabindex(0),
                    h.AriaLabel(`${bucketLabel(b)}: ${series.map((s) => `${s.label} ${fmt(s.values[i] ?? 0)}`).join(", ")}`),
                    h.OnMouseEnter(hv.onHover(chart, i)),
                    h.OnFocus(hv.onHover(chart, i)),
                    h.OnMouseLeave(hv.onLeave),
                    h.OnBlur(hv.onLeave),
                  ],
                  [],
                ),
              ),
            ],
          ),
          ...(hi >= 0
            ? [
                // One tooltip, every series: values lead, labels follow, line keys (no boxes).
                h.div(
                  [h.Class("absolute top-0 pointer-events-none viz-card px-2 py-1 text-xs shadow-sm"), h.Style({ left: `${Math.min(70, Math.max(0, (xOf(hi) / W) * 100 - 6))}%`, "white-space": "nowrap" }), h.Role("status")],
                  [
                    h.div([h.Class("viz-secondary mb-0.5")], [bucketLabel(buckets[hi]!)]),
                    ...series.map((s, i) =>
                      h.div(
                        [h.Class("flex items-center gap-1.5")],
                        [h.span([h.AriaHidden(true), h.Style({ width: "10px", height: "2px", background: colorOf(i) })], []), h.span([h.Class("font-semibold viz-tabular")], [fmt(s.values[hi] ?? 0)]), h.span([h.Class("viz-secondary")], [s.label])],
                      ),
                    ),
                  ],
                ),
              ]
            : []),
        ],
      ),
    ],
  );
};
