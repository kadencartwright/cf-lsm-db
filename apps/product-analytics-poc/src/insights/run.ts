/**
 * Running insights: compile → fresh query (Iceberg ∪ DB tail, identity-merged
 * person_id) → shaped results. Also event/property discovery and the saved
 * insights + dashboards (stored in this app's DB, per team).
 */
import { fromUtf8, prefixEnd, type SlateError, utf8 } from "@slate/lsm-r2-db";
import { Effect, Schema } from "effect";
import { BREAKDOWN_LIMIT, CompileError, compileFunnel, compileTrends, pick } from "./compile.ts";
import { COLUMNS, Dashboard, type DataSchema, type Freshness, type Funnel, type FunnelResult, type Insight, type InsightResult, SavedInsight, type Trends, type TrendsResult } from "./spec.ts";

/** One fresh query for the team (`FreshQuery.team` in the Worker, a stand-in in tests). */
export interface QueryResultLike {
  rows: Record<string, unknown>[];
  cuts: { tailRows: number }[];
  coldFiles: number;
  identity: { overrides: number };
}
export type TeamQuery<E> = (sql: string, setup?: string[]) => Effect.Effect<QueryResultLike, E>;

/** An insight the server refuses to run (bad spec). */
export class InsightError extends Schema.TaggedError<InsightError>()("InsightError", { message: Schema.String }) {}

const freshness = (r: QueryResultLike, ms: number): Freshness => ({ tailRows: r.cuts.reduce((a, c) => a + c.tailRows, 0), coldFiles: r.coldFiles, identityOverrides: r.identity.overrides, ms });
const compile = <A>(f: () => A) => Effect.try({ try: f, catch: (e) => new InsightError({ message: e instanceof CompileError ? e.message : String(e) }) });
const seriesLabel = (q: Trends, i: number) => {
  const s = q.series[i]!;
  if (s.label) return s.label;
  const what = s.event ?? "All events";
  return { total: what, unique_persons: `${what} · unique persons`, unique_sessions: `${what} · sessions`, sum: `${what} · sum of ${s.mathProperty}`, avg: `${what} · avg ${s.mathProperty}`, min: `${what} · min ${s.mathProperty}`, max: `${what} · max ${s.mathProperty}` }[s.math];
};

export const runTrends = <E>(q: Trends, query: TeamQuery<E>, now = Date.now()): Effect.Effect<TrendsResult, E | InsightError> =>
  Effect.gen(function* () {
    const c = yield* compile(() => compileTrends(q, now));
    const t0 = Date.now();
    const r = yield* query(c.sql);
    const index = new Map(c.buckets.map((b, i) => [b, i] as const));
    const lines = new Map<string, { seriesIndex: number; breakdown: string | null; values: number[]; total: number }>();
    const line = (s: number, bk: string) => {
      const k = `${s}\u0000${bk}`;
      let l = lines.get(k);
      if (!l) lines.set(k, (l = { seriesIndex: s, breakdown: q.breakdown ? bk : null, values: c.buckets.map(() => 0), total: 0 }));
      return l;
    };
    for (const row of r.rows) {
      const s = Number(row.s);
      const series = q.series[s];
      if (!series) continue;
      const l = line(s, String(row.bk ?? ""));
      const v = pick(series, row);
      if (row.t === undefined || row.t === null) l.total = v; // the whole-range grouping set
      else {
        const i = index.get(Date.parse(String(row.t)));
        if (i !== undefined) l.values[i] = v;
      }
    }
    // Series in order; within a series the biggest breakdown values first, "Other" last.
    const ordered = [...lines.values()].sort((a, b) => a.seriesIndex - b.seriesIndex || Number(a.breakdown === "Other") - Number(b.breakdown === "Other") || b.total - a.total || String(a.breakdown).localeCompare(String(b.breakdown)));
    return {
      _tag: "TrendsResult" as const,
      buckets: c.buckets.map((b) => new Date(b).toISOString()),
      lines: ordered.map((l) => ({ ...l, label: q.breakdown ? `${seriesLabel(q, l.seriesIndex)} · ${l.breakdown}` : seriesLabel(q, l.seriesIndex) })),
      sql: c.sql,
      freshness: freshness(r, Date.now() - t0),
    };
  });

export const runFunnel = <E>(q: Funnel, query: TeamQuery<E>, now = Date.now()): Effect.Effect<FunnelResult, E | InsightError> =>
  Effect.gen(function* () {
    const c = yield* compile(() => compileFunnel(q, now));
    const t0 = Date.now();
    const r = yield* query(c.sql, c.setup);
    const k = q.steps.length;
    const byValue = new Map<string, number[]>();
    for (const row of r.rows) {
      const b = String(row.b ?? "");
      const counts = byValue.get(b) ?? Array.from({ length: k }, () => 0);
      counts[Number(row.step) - 1] = Number(row.n);
      byValue.set(b, counts);
    }
    const overall = Array.from({ length: k }, (_, i) => [...byValue.values()].reduce((a, cs) => a + cs[i]!, 0));
    const rows: { breakdown: string | null; counts: number[] }[] = [{ breakdown: null, counts: overall }];
    if (q.breakdown) {
      // Persons have one breakdown value each, so the folded tail is a plain sum.
      const ranked = [...byValue].sort((a, b) => b[1][0]! - a[1][0]! || a[0].localeCompare(b[0]));
      for (const [v, counts] of ranked.slice(0, BREAKDOWN_LIMIT)) rows.push({ breakdown: v, counts });
      const rest = ranked.slice(BREAKDOWN_LIMIT);
      if (rest.length) rows.push({ breakdown: "Other", counts: Array.from({ length: k }, (_, i) => rest.reduce((a, [, cs]) => a + cs[i]!, 0)) });
    }
    return {
      _tag: "FunnelResult" as const,
      steps: q.steps.map((s) => s.label ?? s.event),
      rows,
      sql: [...c.setup, c.sql].join(";\n\n"),
      freshness: freshness(r, Date.now() - t0),
    };
  });

export const runInsight = <E>(q: Insight, query: TeamQuery<E>, now = Date.now()): Effect.Effect<InsightResult, E | InsightError> => (q._tag === "Trends" ? runTrends(q, query, now) : runFunnel(q, query, now));

/** Events (by volume, last 30 days) and the property keys seen on a recent sample of each. */
export const discover = <E>(query: TeamQuery<E>, now = Date.now()): Effect.Effect<DataSchema, E> =>
  Effect.gen(function* () {
    const since = `to_timestamp_micros(${(now - 30 * 86_400_000) * 1000})`;
    const [counts, sample] = yield* Effect.all(
      [query(`SELECT event, count(*) AS c FROM events WHERE timestamp >= ${since} GROUP BY event ORDER BY c DESC, event LIMIT 200`), query(`SELECT event, properties FROM events WHERE timestamp >= ${since} ORDER BY timestamp DESC LIMIT 5000`)],
      { concurrency: 2 },
    );
    const props = new Map<string, Map<string, boolean>>();
    for (const row of sample.rows) {
      let o: unknown;
      try {
        o = JSON.parse(String(row.properties ?? "{}"));
      } catch {
        continue;
      }
      if (!o || typeof o !== "object" || Array.isArray(o)) continue;
      const m = props.get(String(row.event)) ?? new Map<string, boolean>();
      for (const [key, v] of Object.entries(o as Record<string, unknown>)) {
        if (!/^[$A-Za-z0-9_.:-]{1,64}$/.test(key) || v === null) continue;
        const numeric = typeof v === "number" || (typeof v === "string" && v.trim() !== "" && Number.isFinite(Number(v)));
        m.set(key, (m.get(key) ?? true) && numeric);
      }
      props.set(String(row.event), m);
    }
    return {
      events: counts.rows.map((r) => ({
        event: String(r.event),
        count: Number(r.c),
        properties: [...(props.get(String(r.event)) ?? new Map())].map(([key, numeric]) => ({ key, numeric })).sort((a, b) => a.key.localeCompare(b.key)),
      })),
      columns: [...COLUMNS],
    };
  });

// ---------------- saved insights and dashboards (this app's DB) ----------------

/** The DB operations the saved objects need (a shard client in the Worker). */
export interface SavedStore {
  get(key: Uint8Array): Effect.Effect<{ value: Uint8Array | null }, SlateError>;
  scan(o: { start: Uint8Array; end: Uint8Array; limit: number }): Effect.Effect<{ items: { key: Uint8Array; value: Uint8Array }[]; more: boolean }, SlateError>;
  write(ops: ({ kind: "put"; key: Uint8Array; value: Uint8Array } | { kind: "del"; key: Uint8Array })[]): Effect.Effect<unknown, SlateError>;
}

/** All of a team's BI objects share one ordering domain: `bi:<team>`. */
export const biDomain = (team: number) => `bi:${team}`;
const kindPrefix = (team: number, kind: "insight" | "dashboard") => `${biDomain(team)}/${kind}/`;

const listKind = <A, I>(db: SavedStore, team: number, kind: "insight" | "dashboard", schema: Schema.Codec<A, I>) =>
  Effect.gen(function* () {
    const p = utf8(kindPrefix(team, kind));
    const out: A[] = [];
    let start = p;
    for (;;) {
      const page = yield* db.scan({ start, end: prefixEnd(p)!, limit: 500 });
      for (const it of page.items) {
        const decoded = Schema.decodeUnknownOption(schema)(JSON.parse(fromUtf8(it.value)));
        if (decoded._tag === "Some") out.push(decoded.value);
      }
      if (!page.more || !page.items.length) return out;
      start = Uint8Array.from([...page.items[page.items.length - 1]!.key, 0]);
    }
  });

export const savedStore = (db: SavedStore, team: number) => ({
  insights: listKind(db, team, "insight", SavedInsight),
  dashboards: listKind(db, team, "dashboard", Dashboard),
  putInsight: (s: SavedInsight) => db.write([{ kind: "put", key: utf8(`${kindPrefix(team, "insight")}${s.id}`), value: utf8(JSON.stringify(Schema.encodeSync(SavedInsight)(s))) }]),
  putDashboard: (d: Dashboard) => db.write([{ kind: "put", key: utf8(`${kindPrefix(team, "dashboard")}${d.id}`), value: utf8(JSON.stringify(Schema.encodeSync(Dashboard)(d))) }]),
  /** Deleting an insight also removes it from every dashboard, atomically (one domain). */
  deleteInsight: (id: string) =>
    Effect.gen(function* () {
      const dashboards = yield* listKind(db, team, "dashboard", Dashboard);
      yield* db.write([
        { kind: "del", key: utf8(`${kindPrefix(team, "insight")}${id}`) },
        ...dashboards.filter((d) => d.insightIds.includes(id)).map((d) => ({ kind: "put" as const, key: utf8(`${kindPrefix(team, "dashboard")}${d.id}`), value: utf8(JSON.stringify({ ...d, insightIds: d.insightIds.filter((x) => x !== id) })) })),
      ]);
    }),
  deleteDashboard: (id: string) => db.write([{ kind: "del", key: utf8(`${kindPrefix(team, "dashboard")}${id}`) }]),
});
