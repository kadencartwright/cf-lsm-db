# Insights app: self-serve BI (apps/insights-web)

A PostHog-style insight builder for one analytics team, written in Foldkit.
You build a **trend** or a **funnel** from the events the team actually has,
save it, and pin saved insights to **dashboards**. Every chart is a fresh
query: Iceberg ∪ the DB tail, with identity-merged `person_id`.

```
browser ── Foldkit app (apps/insights-web) ──/api──► its Worker ──service binding──► analytics Worker
                                                      adds team + token              /analytics/v1/insights/*
                                                                                         │ compile spec → SQL
                                                                                         └─► lake-compute (DataFusion)
```

## Pieces

- **The insight spec** (`apps/product-analytics-poc/src/insights/spec.ts`,
  exported as `@slate/product-analytics-poc/insights`). It is an Effect Schema
  shared by the server and the app.
  - **Trends**: 1–5 series. Each series is an event (or all events), a math
    (total, unique persons, unique sessions, sum, avg, min or max of a numeric
    property) and its own filters.
  - Every insight also has global filters, an optional breakdown, a range of
    1–365 days, an hour/day/week/month interval, and a display (line, bar,
    table or number).
  - **Funnel**: 2–6 ordered steps within a conversion window, per person, with
    an optional breakdown on the first step.
  - **Properties** are either whitelisted columns or `properties` JSON keys.
    Keys must match `[$A-Za-z0-9_.:-]{1,64}`.
- **The compiler** (`compile.ts`) turns a spec into SQL. The browser never
  sends SQL.
  - Values are escaped literals. Property access goes through
    `json_str` / `json_num`. Times are `to_timestamp_micros`.
  - A breakdown keeps the 8 largest values; the rest fold into "Other".
  - Trends compute buckets and whole-range totals in one pass
    (`GROUPING SETS`).
  - Funnels materialize one table of step matches, then join step to step
    within the window.
- **The server** (`run.ts`, routes in the analytics `worker.ts`):
  - `POST insights/run` decodes the spec, compiles it, runs it as a fresh
    query, and shapes the result. Missing buckets are zero-filled. The result
    includes the SQL and freshness: tail rows, cold files, identity overrides,
    and time taken.
  - `GET insights/schema` returns the team's events with counts, plus the
    property keys sampled from the latest 5,000 events (numeric keys marked).
  - Saved insights and dashboards are stored in the analytics DB under
    `bi:<team>/…`. Deleting an insight also removes it from its dashboards, in
    the same commit.
  - Reads need a read token; saves and deletes need a write token.
- **The app** (`apps/insights-web`):
  - Routes: Home (saved insights and dashboards), `/insights/new`,
    `/insights/:id` and `/dashboards/:id`.
  - Any query edit re-runs the insight. The in-flight run is interrupted.
    Display changes only re-render.
  - A draft with problems doesn't run (a numeric filter needs a number; a sum
    needs a property).
  - Its Worker forwards a fixed set of `/api` routes. It sets the team from
    `BI_TEAM` (the browser can't choose it) and adds the matching token.
- **Charts** come from `packages/foldkit-viz`, shared with the storefront.
  - Multi-series lines use the validated categorical order, with a legend and
    end-of-line values, and "Other" in neutral gray.
  - Every chart has crosshair tooltips (hover and focus) and a table view.
  - Funnels show step bars and a per-breakdown table. Dark-mode tokens are
    included.

## Run it

It starts with the analytics stack whenever `BI_TEAM` is set. The shop scripts
set it (`BI_PORT`, default 1342 under `pnpm --filter @slate/shop dev`).
`demo -- --keep` prints the URL.

## Verification

- **Compiler vs. engine:** `test/unit/insights.test.ts` runs the compiled SQL on
  the native `slate-lake-compute` binary. It compares the results with a
  TypeScript oracle over the same events: trends with each math, breakdowns
  with "Other", funnels with windows and breakdowns, discovery, and the
  rejection of unsafe keys. Build the binary first with
  `pnpm --filter @slate/lake-iceberg compute:build`.
- **Story tests** (`main.story.test.ts`):
  - the update loop: re-run vs. re-render, invalid drafts, save and navigate,
    delete with dashboard cleanup, dashboard tiles;
  - draft editing;
  - the Worker's forwarding: the team is forced, the token matches the method,
    and unknown routes and ids are refused.
- **End to end:** the shop demo queries through the BI app's `/api` and must
  match the simulator's ground truth (see [shop-demo.md](shop-demo.md)).

## A DataFusion pitfall (fixed in lake-compute)

Arrow fields read from Parquet carry `PARQUET:field_id` metadata. With aliased
columns inside `UNION ALL` branches over hundreds of cold files, DataFusion 56
failed to plan: "Physical input schema should be the same as the one converted
from logical input schema … field metadata". `register_source` now gives every
query source a metadata-free schema; `read_parquet` gets an explicit schema too.
Field ids still matter when writing, and `rewrite.rs` writes with
`arrow_schema`, which keeps them. A small fixture didn't reproduce the bug (the
real lake had ~600–800 files), so the guard test asserts the property itself:
no query-side field carries metadata.
