/** The BI app's update loop, draft editing, and the Worker's forwarding. */
import type { InsightResult, SavedInsight } from "@slate/product-analytics-poc/insights";
import { Option } from "effect";
import { Command, given, message, model, story } from "foldkit/story";
import { modifyFields } from "foldkit/struct";
import { fromString } from "foldkit/url";
import { describe, expect, test } from "vitest";
import * as D from "./draft.ts";
import { DeleteInsight, FetchSaved, FetchSchema, init, Message, type Model, NavigateInternal, RunInsight, RunTile, SaveDashboard, SaveInsight, update } from "./main.ts";
import { AppRoute } from "./route.ts";
import { forward } from "./worker.ts";

const url = (raw: string) => Option.getOrThrow(fromString(raw));
const base: Model = init(url("http://bi/")).model;
const result: InsightResult = { _tag: "TrendsResult", buckets: ["2026-11-24T00:00:00.000Z", "2026-11-25T00:00:00.000Z"], lines: [{ seriesIndex: 0, label: "$pageview", breakdown: null, values: [3, 5], total: 8 }], sql: "SELECT 1", freshness: { tailRows: 0, coldFiles: 0, identityOverrides: 0, ms: 1 } };
const saved: SavedInsight = { id: "abc", name: "Pageviews", insight: D.defaultTrends(), updatedAt: 1 };

describe("draft editing", () => {
  test("kinds switch carrying range, filters and events", () => {
    const t = { ...D.defaultTrends(), dateRange: { days: 30 }, series: [{ event: "a", math: "total" as const, filters: [] }, { event: "b", math: "total" as const, filters: [] }] };
    const f = D.switchKind(t, "Funnel");
    expect(f._tag === "Funnel" && f.steps.map((s) => s.event)).toEqual(["a", "b"]);
    expect(f.dateRange.days).toBe(30);
    expect(D.switchKind(f, "Trends")._tag).toBe("Trends");
  });
  test("problems block running: numeric filters need numbers, sums need a property", () => {
    const d = D.mapFilters(D.defaultTrends(), { scope: "global" }, () => [{ property: { _tag: "Property", key: "x" }, op: "gt", value: "abc" }]);
    expect(D.problems(d)).toEqual(["Global filter 1: needs a number"]);
    const s = D.updateSeries(D.defaultTrends(), 0, (x) => ({ ...x, math: "sum" }));
    expect(D.problems(s)).toEqual(["Series 1: pick a numeric property"]);
    expect(D.decodeProperty(D.encodeProperty({ _tag: "Property", key: "revenue_cents" }))).toEqual({ _tag: "Property", key: "revenue_cents" });
  });
});

describe("update", () => {
  test("init loads discovery and saved objects; a new insight runs immediately", () => {
    const r = init(url("http://bi/insights/new"));
    expect(r.commands?.map((c) => c.name)).toEqual(["FetchSchema", "FetchSaved", "RunInsight"]);
  });

  test("query edits re-run; display changes do not", () => {
    story(
      update,
      given(base),
      message(Message.ChangedDays({ days: 30 })),
      model((m) => expect(m.draft.dateRange.days).toBe(30)),
      Command.expectExact(RunInsight),
      Command.resolve(RunInsight, Message.GotResult({ result })),
      message(Message.ChangedDisplay({ value: "table" })),
      Command.expectNone(),
      model((m) => expect(m.draft._tag === "Trends" && m.draft.display).toBe("table")),
    );
  });

  test("an invalid draft does not run until fixed", () => {
    story(
      update,
      given(base),
      message(Message.AddedFilter({ target: { scope: "global" } })),
      message(Message.ChangedFilter({ target: { scope: "global" }, j: 0, field: "op", value: "gt" })),
      message(Message.ClickedRun()),
      Command.expectNone(),
      message(Message.ChangedFilter({ target: { scope: "global" }, j: 0, field: "value", value: "5" })),
      message(Message.ClickedRun()),
      Command.expectExact(RunInsight),
      Command.resolve(RunInsight, Message.FailedResult({ error: "boom" })),
      model((m) => expect(m.runError).toBe("boom")),
    );
  });

  test("saving a new insight names it, stores it, and moves to its page", () => {
    story(
      update,
      given(modifyFields(base, { name: () => "Pageviews" })),
      message(Message.ClickedSave()),
      Command.expectExact(SaveInsight),
      Command.resolve(SaveInsight, Message.Saved({ saved })),
      model((m) => {
        expect(m.draftId).toEqual(Option.some("abc"));
        expect(m.saved.map((s) => s.id)).toEqual(["abc"]);
        expect(m.dirty).toBe(false);
      }),
      Command.resolve(NavigateInternal, Message.CompletedNavigate()),
    );
  });

  test("saving without a name is refused", () => {
    story(update, given(base), message(Message.ClickedSave()), Command.expectNone(), model((m) => expect(m.saveError).toMatch(/Name/)));
  });

  test("opening a saved insight loads its spec and runs it; deleting removes it from dashboards", () => {
    const withSaved = modifyFields(base, { saved: () => [saved], dashboards: () => [{ id: "d1", name: "Main", insightIds: ["abc"], updatedAt: 1 }], savedStatus: () => "ready" as const });
    story(
      update,
      given(withSaved),
      message(Message.ChangedUrl({ url: url("http://bi/insights/abc") })),
      model((m) => {
        expect(m.route).toEqual(AppRoute.Insight({ id: "abc" }));
        expect(m.name).toBe("Pageviews");
      }),
      Command.expectExact(RunInsight),
      Command.resolve(RunInsight, Message.GotResult({ result })),
      message(Message.ClickedDeleteInsight({ id: "abc" })),
      Command.resolve(DeleteInsight, Message.DeletedInsight({ id: "abc" })),
      model((m) => {
        expect(m.saved).toEqual([]);
        expect(m.dashboards[0]!.insightIds).toEqual([]);
      }),
      Command.resolve(NavigateInternal, Message.CompletedNavigate()),
    );
  });

  test("a dashboard runs each of its insights as a tile", () => {
    const withSaved = modifyFields(base, { saved: () => [saved, { ...saved, id: "def", name: "Other" }], dashboards: () => [{ id: "d1", name: "Main", insightIds: ["abc", "def"], updatedAt: 1 }], savedStatus: () => "ready" as const });
    story(
      update,
      given(withSaved),
      message(Message.ChangedUrl({ url: url("http://bi/dashboards/d1") })),
      model((m) => expect(Object.keys(m.tiles).sort()).toEqual(["abc", "def"])),
      Command.resolveAll([RunTile, Message.GotTile({ id: "abc", result })], [RunTile, Message.FailedTile({ id: "def", error: "x" })]),
      model((m) => {
        expect(m.tiles.abc!.status).toBe("ready");
        expect(m.tiles.def!.status).toBe("failed");
      }),
      message(Message.ClickedRemoveFromDashboard({ dashboardId: "d1", insightId: "def" })),
      Command.expectExact(SaveDashboard),
      Command.resolve(SaveDashboard, Message.SavedDashboard({ dashboard: { id: "d1", name: "Main", insightIds: ["abc"], updatedAt: 2 } })),
      model((m) => expect(m.dashboards[0]!.insightIds).toEqual(["abc"])),
    );
    expect([FetchSchema, FetchSaved].length).toBe(2);
  });
});

describe("worker forwarding", () => {
  const seen: Request[] = [];
  const env = { ASSETS: { fetch: async () => new Response("asset") }, ANALYTICS: { fetch: async (r: Request) => (seen.push(r), Response.json({ ok: true })) }, BI_TEAM: "7", BI_READ_TOKEN: "r", BI_WRITE_TOKEN: "w" };
  test("adds the team and the right token; unknown routes and bad ids are refused", async () => {
    await forward(new Request("http://bi/api/run", { method: "POST", body: JSON.stringify({ insight: { x: 1 }, team: 999 }) }), env);
    expect(seen[0]!.url).toBe("http://analytics/analytics/v1/insights/run");
    expect(seen[0]!.headers.get("authorization")).toBe("Bearer r");
    expect(await seen[0]!.json()).toEqual({ insight: { x: 1 }, team: 7 }); // the browser cannot pick the team
    await forward(new Request("http://bi/api/saved/abc", { method: "DELETE" }), env);
    expect(seen[1]!.url).toBe("http://analytics/analytics/v1/insights/saved/abc?team=7");
    expect(seen[1]!.headers.get("authorization")).toBe("Bearer w");
    expect((await forward(new Request("http://bi/api/saved/a%2Fb", { method: "PUT", body: "{}" }), env)).status).toBe(404);
    expect((await forward(new Request("http://bi/api/admin", { method: "POST" }), env)).status).toBe(404);
  });
});
