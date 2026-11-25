import { pipe, Schema } from "effect";
import { Route } from "foldkit";
import { defineRouteUnion, literal } from "foldkit/route";

export const AppRoute = defineRouteUnion({
  Home: {},
  NewInsight: {},
  Insight: { id: Schema.String },
  Dashboard: { id: Schema.String },
  NotFound: { path: Schema.String },
});
export type AppRoute = typeof AppRoute.Type;

export const homeRouter = pipe(Route.root, Route.mapTo(AppRoute.Home));
export const newInsightRouter = pipe(literal("insights"), Route.slash(literal("new")), Route.mapTo(AppRoute.NewInsight));
export const insightRouter = pipe(literal("insights"), Route.slash(Route.string("id")), Route.mapTo(AppRoute.Insight));
export const dashboardRouter = pipe(literal("dashboards"), Route.slash(Route.string("id")), Route.mapTo(AppRoute.Dashboard));

const routeParser = Route.oneOf(newInsightRouter, insightRouter, dashboardRouter, homeRouter);
export const urlToAppRoute = Route.parseUrlWithFallback(routeParser, AppRoute.NotFound);
