import { pipe, Schema } from "effect";
import { Route } from "foldkit";
import { defineRouteUnion, literal } from "foldkit/route";

// ROUTE

export const AppRoute = defineRouteUnion({
  Shop: { category: Schema.Option(Schema.String) },
  Product: { id: Schema.String },
  Cart: {},
  Checkout: {},
  Order: { id: Schema.String },
  Account: {},
  Insights: {},
  NotFound: { path: Schema.String },
});
export type AppRoute = typeof AppRoute.Type;

// ROUTERS

export const shopRouter = pipe(Route.root, Route.query(Schema.Struct({ category: Schema.OptionFromOptional(Schema.String) })), Route.mapTo(AppRoute.Shop));
export const productRouter = pipe(literal("products"), Route.slash(Route.string("id")), Route.mapTo(AppRoute.Product));
export const cartRouter = pipe(literal("cart"), Route.mapTo(AppRoute.Cart));
export const checkoutRouter = pipe(literal("checkout"), Route.mapTo(AppRoute.Checkout));
export const orderRouter = pipe(literal("orders"), Route.slash(Route.string("id")), Route.mapTo(AppRoute.Order));
export const accountRouter = pipe(literal("account"), Route.mapTo(AppRoute.Account));
export const insightsRouter = pipe(literal("insights"), Route.mapTo(AppRoute.Insights));

// PARSER

const routeParser = Route.oneOf(productRouter, cartRouter, checkoutRouter, orderRouter, accountRouter, insightsRouter, shopRouter);
export const urlToAppRoute = Route.parseUrlWithFallback(routeParser, AppRoute.NotFound);
