/**
 * The insights (BI) app: Model, Messages, Commands, update. View in view.ts,
 * draft editing in draft.ts. Insights are specs (never SQL); the server
 * compiles and runs them as fresh queries.
 */
import { Dashboard, DataSchema, Insight, InsightResult, SavedInsight } from "@slate/product-analytics-poc/insights";
import { Effect, Option, Schema } from "effect";
import type { HttpClient } from "effect/http";
import { Command, type Runtime, type Update } from "foldkit";
import { defineMessageUnion } from "foldkit/message";
import { load, pushUrl, UrlRequest } from "foldkit/navigation";
import { modifyFields } from "foldkit/struct";
import { Url, toString as urlToString } from "foldkit/url";
import * as Api from "./api.ts";
import * as D from "./draft.ts";
import { AppRoute, urlToAppRoute } from "./route.ts";

// MODEL

const Status = Schema.Literals(["idle", "pending", "ready", "failed"]);
export const Tile = Schema.Struct({ status: Status, result: Schema.Option(InsightResult), error: Schema.String });
export type Tile = typeof Tile.Type;

export const Model = Schema.Struct({
  route: AppRoute,
  schema: Schema.Option(DataSchema),
  saved: Schema.Array(SavedInsight),
  dashboards: Schema.Array(Dashboard),
  savedStatus: Status,
  /** The insight being edited, and which saved insight it is (none: new). */
  draft: Insight,
  draftId: Schema.Option(Schema.String),
  name: Schema.String,
  dirty: Schema.Boolean,
  result: Schema.Option(InsightResult),
  runStatus: Status,
  runError: Schema.String,
  saveStatus: Status,
  saveError: Schema.String,
  newDashboardName: Schema.String,
  /** Dashboard tiles, by saved insight id. */
  tiles: Schema.Record(Schema.String, Tile),
  hover: Schema.Option(Schema.Struct({ chart: Schema.String, index: Schema.Number })),
});
export type Model = typeof Model.Type;

// MESSAGE

const Scope = Schema.Union([Schema.Struct({ scope: Schema.Literal("global") }), Schema.Struct({ scope: Schema.Literals(["series", "step"]), i: Schema.Number })]);

export const Message = defineMessageUnion({
  ClickedLink: { request: UrlRequest },
  ChangedUrl: { url: Url },
  CompletedNavigate: {},
  GotSchema: { schema: DataSchema },
  FailedSchema: { error: Schema.String },
  GotSaved: { insights: Schema.Array(SavedInsight), dashboards: Schema.Array(Dashboard) },
  FailedSaved: { error: Schema.String },
  // editing
  SelectedKind: { kind: Schema.Literals(["Trends", "Funnel"]) },
  ChangedSeriesEvent: { i: Schema.Number, event: Schema.String },
  ChangedSeriesMath: { i: Schema.Number, math: Schema.String },
  ChangedSeriesProperty: { i: Schema.Number, key: Schema.String },
  AddedSeries: {},
  RemovedSeries: { i: Schema.Number },
  ChangedStepEvent: { i: Schema.Number, event: Schema.String },
  AddedStep: {},
  RemovedStep: { i: Schema.Number },
  AddedFilter: { target: Scope },
  ChangedFilter: { target: Scope, j: Schema.Number, field: Schema.Literals(["property", "op", "value"]), value: Schema.String },
  RemovedFilter: { target: Scope, j: Schema.Number },
  ChangedBreakdown: { value: Schema.String },
  ChangedInterval: { value: Schema.String },
  ChangedDays: { days: Schema.Number },
  ChangedDisplay: { value: Schema.String },
  ChangedWindow: { minutes: Schema.Number },
  ChangedName: { value: Schema.String },
  // running and saving
  ClickedRun: {},
  GotResult: { result: InsightResult },
  FailedResult: { error: Schema.String },
  ClickedSave: {},
  Saved: { saved: SavedInsight },
  FailedSave: { error: Schema.String },
  ClickedDeleteInsight: { id: Schema.String },
  DeletedInsight: { id: Schema.String },
  // dashboards
  ChangedNewDashboardName: { value: Schema.String },
  ClickedCreateDashboard: {},
  ClickedAddToDashboard: { dashboardId: Schema.String },
  ClickedRemoveFromDashboard: { dashboardId: Schema.String, insightId: Schema.String },
  SavedDashboard: { dashboard: Dashboard },
  ClickedDeleteDashboard: { id: Schema.String },
  DeletedDashboard: { id: Schema.String },
  GotTile: { id: Schema.String, result: InsightResult },
  FailedTile: { id: Schema.String, error: Schema.String },
  ClickedRefreshDashboard: {},
  // charts
  HoveredPoint: { chart: Schema.String, index: Schema.Number },
  LeftChart: {},
});
export type Message = typeof Message.Type;

// COMMAND

const errorText = (e: { message?: string }) => e.message ?? "request failed";

export const NavigateInternal = Command.define("NavigateInternal", {
  args: { url: Schema.String },
  messages: [Message.CompletedNavigate],
  execute: ({ url }) => pushUrl(url).pipe(Effect.as(Message.CompletedNavigate())),
});
const LoadExternal = Command.define("LoadExternal", {
  args: { href: Schema.String },
  messages: [Message.CompletedNavigate],
  execute: ({ href }) => load(href).pipe(Effect.as(Message.CompletedNavigate())),
});
export const FetchSchema = Command.define("FetchSchema", {
  messages: [Message.GotSchema, Message.FailedSchema],
  execute: Api.fetchSchema.pipe(
    Effect.map((schema) => Message.GotSchema({ schema })),
    Effect.catch((e) => Effect.succeed(Message.FailedSchema({ error: errorText(e) }))),
  ),
});
export const FetchSaved = Command.define("FetchSaved", {
  messages: [Message.GotSaved, Message.FailedSaved],
  execute: Api.fetchSaved.pipe(
    Effect.map((s) => Message.GotSaved({ insights: s.insights, dashboards: s.dashboards })),
    Effect.catch((e) => Effect.succeed(Message.FailedSaved({ error: errorText(e) }))),
  ),
});
export const RunInsight = Command.define("RunInsight", {
  args: { insight: Insight },
  messages: [Message.GotResult, Message.FailedResult],
  interrupt: true, // a newer run replaces an older one in flight
  execute: ({ insight }) =>
    Api.runInsight(insight).pipe(
      Effect.map((result) => Message.GotResult({ result })),
      Effect.catch((e) => Effect.succeed(Message.FailedResult({ error: errorText(e) }))),
    ),
});
export const SaveInsight = Command.define("SaveInsight", {
  args: { id: Schema.NullOr(Schema.String), name: Schema.String, insight: Insight },
  messages: [Message.Saved, Message.FailedSave],
  execute: ({ id, name, insight }) =>
    Effect.sync(() => id ?? crypto.randomUUID().replaceAll("-", "").slice(0, 16)).pipe(
      Effect.flatMap((key) => Api.saveInsight(key, name, insight)),
      Effect.map((saved) => Message.Saved({ saved })),
      Effect.catch((e) => Effect.succeed(Message.FailedSave({ error: errorText(e) }))),
    ),
});
export const DeleteInsight = Command.define("DeleteInsight", {
  args: { id: Schema.String },
  messages: [Message.DeletedInsight, Message.FailedSave],
  execute: ({ id }) =>
    Api.deleteInsight(id).pipe(
      Effect.as(Message.DeletedInsight({ id })),
      Effect.catch((e) => Effect.succeed(Message.FailedSave({ error: errorText(e) }))),
    ),
});
export const SaveDashboard = Command.define("SaveDashboard", {
  args: { id: Schema.NullOr(Schema.String), name: Schema.String, insightIds: Schema.Array(Schema.String) },
  messages: [Message.SavedDashboard, Message.FailedSave],
  execute: ({ id, name, insightIds }) =>
    Effect.sync(() => id ?? crypto.randomUUID().replaceAll("-", "").slice(0, 16)).pipe(
      Effect.flatMap((key) => Api.saveDashboard({ id: key, name, insightIds })),
      Effect.map((dashboard) => Message.SavedDashboard({ dashboard })),
      Effect.catch((e) => Effect.succeed(Message.FailedSave({ error: errorText(e) }))),
    ),
});
export const DeleteDashboard = Command.define("DeleteDashboard", {
  args: { id: Schema.String },
  messages: [Message.DeletedDashboard, Message.FailedSave],
  execute: ({ id }) =>
    Api.deleteDashboard(id).pipe(
      Effect.as(Message.DeletedDashboard({ id })),
      Effect.catch((e) => Effect.succeed(Message.FailedSave({ error: errorText(e) }))),
    ),
});
export const RunTile = Command.define("RunTile", {
  args: { id: Schema.String, insight: Insight },
  messages: [Message.GotTile, Message.FailedTile],
  execute: ({ id, insight }) =>
    Api.runInsight(insight).pipe(
      Effect.map((result) => Message.GotTile({ id, result })),
      Effect.catch((e) => Effect.succeed(Message.FailedTile({ id, error: errorText(e) }))),
    ),
});

// ROUTES

/** State and commands for entering a route (needs the saved list for insight and dashboard pages). */
const enter = (model: Model): Update.Return<Model, Message, HttpClient.HttpClient> =>
  AppRoute.match(model.route, {
    Home: () => ({ model }),
    NotFound: () => ({ model }),
    NewInsight: () => {
      const draft = D.defaultTrends();
      return { model: modifyFields(model, { draft: () => draft, draftId: () => Option.none(), name: () => "", dirty: () => false, result: () => Option.none(), runStatus: () => "pending", saveStatus: () => "idle" }), commands: [RunInsight({ insight: draft })] };
    },
    Insight: ({ id }) => {
      const s = model.saved.find((x) => x.id === id);
      if (!s) return { model };
      return {
        model: modifyFields(model, { draft: () => s.insight, draftId: () => Option.some(s.id), name: () => s.name, dirty: () => false, result: () => Option.none(), runStatus: () => "pending", saveStatus: () => "idle" }),
        commands: [RunInsight({ insight: s.insight })],
      };
    },
    Dashboard: ({ id }) => runDashboard(model, id),
  });

const runDashboard = (model: Model, id: string): Update.Return<Model, Message, HttpClient.HttpClient> => {
  const d = model.dashboards.find((x) => x.id === id);
  if (!d) return { model };
  const items = d.insightIds.flatMap((i) => model.saved.filter((s) => s.id === i));
  return {
    model: modifyFields(model, { tiles: (t) => ({ ...t, ...Object.fromEntries(items.map((s) => [s.id, { status: "pending" as const, result: t[s.id]?.result ?? Option.none(), error: "" }])) }) }),
    commands: items.map((s) => RunTile({ id: s.id, insight: s.insight })),
  };
};

// INIT

export const init: Runtime.RoutingApplicationInit<Model, Message, void, HttpClient.HttpClient> = (url) => {
  const model: Model = {
    route: urlToAppRoute(url),
    schema: Option.none(),
    saved: [],
    dashboards: [],
    savedStatus: "pending",
    draft: D.defaultTrends(),
    draftId: Option.none(),
    name: "",
    dirty: false,
    result: Option.none(),
    runStatus: "idle",
    runError: "",
    saveStatus: "idle",
    saveError: "",
    newDashboardName: "",
    tiles: {},
    hover: Option.none(),
  };
  // Saved objects first: insight and dashboard routes are entered once they arrive.
  const entered = model.route._tag === "NewInsight" ? enter(model) : { model, commands: [] };
  return { model: entered.model, commands: [FetchSchema(), FetchSaved(), ...(entered.commands ?? [])] };
};

// UPDATE

type UpdateReturn = Update.Return<Model, Message, HttpClient.HttpClient>;

/** An edit: mark dirty, clear hover; the result stays until the next run. */
const edit = (model: Model, f: (d: Insight) => Insight): UpdateReturn => ({ model: modifyFields(model, { draft: f, dirty: () => true, hover: () => Option.none() }) });
/** Edits that change what is shown without changing the query re-render only; the rest wait for Run. */
const editAndRun = (model: Model, f: (d: Insight) => Insight): UpdateReturn => {
  const next = edit(model, f).model;
  return D.problems(next.draft).length ? { model: next } : { model: modifyFields(next, { runStatus: () => "pending" }), commands: [RunInsight({ insight: next.draft })] };
};

export const update = (model: Model, message: Message): UpdateReturn =>
  Message.match<UpdateReturn>(message, {
    ClickedLink: ({ request }) =>
      UrlRequest.match<UpdateReturn>(request, {
        Internal: ({ url }) => ({ model, commands: [NavigateInternal({ url: urlToString(url) })] }),
        External: ({ href }) => ({ model, commands: [LoadExternal({ href })] }),
      }),
    ChangedUrl: ({ url }) => enter(modifyFields(model, { route: () => urlToAppRoute(url), hover: () => Option.none() })),
    CompletedNavigate: () => ({ model }),
    GotSchema: ({ schema }) => ({ model: modifyFields(model, { schema: () => Option.some(schema) }) }),
    FailedSchema: () => ({ model }),
    GotSaved: ({ insights, dashboards }) => {
      const first = model.savedStatus === "pending";
      const next = modifyFields(model, { saved: () => insights, dashboards: () => dashboards, savedStatus: () => "ready" });
      return first && (next.route._tag === "Insight" || next.route._tag === "Dashboard") ? enter(next) : { model: next };
    },
    FailedSaved: () => ({ model: modifyFields(model, { savedStatus: () => "failed" }) }),

    SelectedKind: ({ kind }) => editAndRun(model, (d) => D.switchKind(d, kind)),
    ChangedSeriesEvent: ({ i, event }) => editAndRun(model, (d) => D.updateSeries(d, i, (s) => ({ ...s, event: event === "" ? null : event }))),
    ChangedSeriesMath: ({ i, math }) =>
      editAndRun(model, (d) =>
        D.updateSeries(d, i, (s) => {
          const m = math as typeof s.math;
          const keys = D.numericKeys(Option.getOrNull(model.schema), s.event);
          return D.needsProperty(m) ? { ...s, math: m, mathProperty: s.mathProperty ?? keys[0] } : { event: s.event, math: m, filters: s.filters, ...(s.label ? { label: s.label } : {}) };
        }),
      ),
    ChangedSeriesProperty: ({ i, key }) => editAndRun(model, (d) => D.updateSeries(d, i, (s) => ({ ...s, mathProperty: key }))),
    AddedSeries: () => editAndRun(model, D.addSeries),
    RemovedSeries: ({ i }) => editAndRun(model, (d) => D.removeSeries(d, i)),
    ChangedStepEvent: ({ i, event }) => editAndRun(model, (d) => D.setStepEvent(d, i, event)),
    AddedStep: () => editAndRun(model, D.addStep),
    RemovedStep: ({ i }) => editAndRun(model, (d) => D.removeStep(d, i)),
    AddedFilter: ({ target }) => edit(model, (d) => D.mapFilters(d, target, (fs) => [...fs, D.newFilter(Option.getOrNull(model.schema))])),
    ChangedFilter: ({ target, j, field, value }) => edit(model, (d) => D.mapFilters(d, target, (fs) => fs.map((f, k) => (k === j ? D.setFilterField(f, field, value) : f)))),
    RemovedFilter: ({ target, j }) => editAndRun(model, (d) => D.mapFilters(d, target, (fs) => fs.filter((_, k) => k !== j))),
    ChangedBreakdown: ({ value }) => editAndRun(model, (d) => ({ ...d, breakdown: D.decodeProperty(value) })),
    ChangedInterval: ({ value }) => editAndRun(model, (d) => (d._tag === "Trends" ? { ...d, interval: value as typeof d.interval } : d)),
    ChangedDays: ({ days }) => editAndRun(model, (d) => ({ ...d, dateRange: { days } })),
    ChangedWindow: ({ minutes }) => editAndRun(model, (d) => (d._tag === "Funnel" ? { ...d, windowMinutes: minutes } : d)),
    // Display is presentation only: no query.
    ChangedDisplay: ({ value }) => edit(model, (d) => (d._tag === "Trends" ? { ...d, display: value as typeof d.display } : d)),
    ChangedName: ({ value }) => ({ model: modifyFields(model, { name: () => value, dirty: () => true }) }),

    ClickedRun: () =>
      D.problems(model.draft).length || model.runStatus === "pending"
        ? { model }
        : { model: modifyFields(model, { runStatus: () => "pending", runError: () => "" }), commands: [RunInsight({ insight: model.draft })] },
    GotResult: ({ result }) => ({ model: modifyFields(model, { result: () => Option.some(result), runStatus: () => "ready", runError: () => "", hover: () => Option.none() }) }),
    FailedResult: ({ error }) => ({ model: modifyFields(model, { runStatus: () => "failed", runError: () => error }) }),

    ClickedSave: () =>
      !model.name.trim() || model.saveStatus === "pending" || D.problems(model.draft).length
        ? { model: modifyFields(model, { saveError: () => (model.name.trim() ? "" : "Name the insight first."), saveStatus: (s) => (model.name.trim() ? s : "failed") }) }
        : { model: modifyFields(model, { saveStatus: () => "pending", saveError: () => "" }), commands: [SaveInsight({ id: Option.getOrNull(model.draftId), name: model.name.trim(), insight: model.draft })] },
    Saved: ({ saved }) => {
      const isNew = Option.isNone(model.draftId);
      const next = modifyFields(model, { saveStatus: () => "ready", dirty: () => false, draftId: () => Option.some(saved.id), saved: (xs) => [saved, ...xs.filter((x) => x.id !== saved.id)] });
      return isNew ? { model: next, commands: [NavigateInternal({ url: `/insights/${saved.id}` })] } : { model: next };
    },
    FailedSave: ({ error }) => ({ model: modifyFields(model, { saveStatus: () => "failed", saveError: () => error }) }),
    ClickedDeleteInsight: ({ id }) => ({ model, commands: [DeleteInsight({ id })] }),
    DeletedInsight: ({ id }) => ({
      model: modifyFields(model, { saved: (xs) => xs.filter((x) => x.id !== id), dashboards: (ds) => ds.map((d) => ({ ...d, insightIds: d.insightIds.filter((x) => x !== id) })) }),
      commands: model.route._tag === "Insight" && model.route.id === id ? [NavigateInternal({ url: "/" })] : [],
    }),

    ChangedNewDashboardName: ({ value }) => ({ model: modifyFields(model, { newDashboardName: () => value }) }),
    ClickedCreateDashboard: () => (model.newDashboardName.trim() ? { model: modifyFields(model, { newDashboardName: () => "" }), commands: [SaveDashboard({ id: null, name: model.newDashboardName.trim(), insightIds: [] })] } : { model }),
    ClickedAddToDashboard: ({ dashboardId }) => {
      const d = model.dashboards.find((x) => x.id === dashboardId);
      const id = Option.getOrNull(model.draftId);
      return d && id && !d.insightIds.includes(id) ? { model, commands: [SaveDashboard({ id: d.id, name: d.name, insightIds: [...d.insightIds, id] })] } : { model };
    },
    ClickedRemoveFromDashboard: ({ dashboardId, insightId }) => {
      const d = model.dashboards.find((x) => x.id === dashboardId);
      return d ? { model, commands: [SaveDashboard({ id: d.id, name: d.name, insightIds: d.insightIds.filter((x) => x !== insightId) })] } : { model };
    },
    SavedDashboard: ({ dashboard }) => ({ model: modifyFields(model, { dashboards: (ds) => [dashboard, ...ds.filter((d) => d.id !== dashboard.id)] }) }),
    ClickedDeleteDashboard: ({ id }) => ({ model, commands: [DeleteDashboard({ id })] }),
    DeletedDashboard: ({ id }) => ({ model: modifyFields(model, { dashboards: (ds) => ds.filter((d) => d.id !== id) }), commands: model.route._tag === "Dashboard" ? [NavigateInternal({ url: "/" })] : [] }),
    GotTile: ({ id, result }) => ({ model: modifyFields(model, { tiles: (t) => ({ ...t, [id]: { status: "ready" as const, result: Option.some(result), error: "" } }) }) }),
    FailedTile: ({ id, error }) => ({ model: modifyFields(model, { tiles: (t) => ({ ...t, [id]: { status: "failed" as const, result: t[id]?.result ?? Option.none(), error } }) }) }),
    ClickedRefreshDashboard: () => (model.route._tag === "Dashboard" ? runDashboard(model, model.route.id) : { model }),

    HoveredPoint: ({ chart, index }) => ({ model: modifyFields(model, { hover: () => Option.some({ chart, index }) }) }),
    LeftChart: () => ({ model: modifyFields(model, { hover: () => Option.none() }) }),
  });
