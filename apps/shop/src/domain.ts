/**
 * The shop's domain, shared by the API Worker and the Foldkit storefront
 * (`@slate/shop/domain`): Effect Schemas for everything that crosses the API.
 * Money is integer cents throughout.
 */
import { Schema } from "effect";

export const Category = Schema.Literals(["kitchen", "desk", "outdoors", "reading"]);
export type Category = typeof Category.Type;
export const categories: readonly Category[] = ["kitchen", "desk", "outdoors", "reading"];

export const Product = Schema.Struct({
  id: Schema.String,
  name: Schema.String,
  category: Category,
  priceCents: Schema.Number,
  description: Schema.String,
  /** A two-letter monogram and a hue stand in for product photos. */
  badge: Schema.String,
  hue: Schema.Number,
});
export type Product = typeof Product.Type;

export const PricedLine = Schema.Struct({ productId: Schema.String, name: Schema.String, qty: Schema.Number, unitCents: Schema.Number });
export type PricedLine = typeof PricedLine.Type;

export const Cart = Schema.Struct({ lines: Schema.Array(PricedLine), totalCents: Schema.Number });
export type Cart = typeof Cart.Type;

export const Order = Schema.Struct({
  id: Schema.String,
  lines: Schema.Array(PricedLine),
  totalCents: Schema.Number,
  email: Schema.NullOr(Schema.String),
  createdAt: Schema.Number,
});
export type Order = typeof Order.Type;

export const Account = Schema.Struct({ email: Schema.String, isNew: Schema.Boolean });
export type Account = typeof Account.Type;

/** One analytics event as the storefront sends it (the API adds team, browser, OS, country). */
export const TrackedEvent = Schema.Struct({
  event: Schema.String,
  properties: Schema.Record(Schema.String, Schema.Unknown),
  uuid: Schema.String,
  /** ms since epoch; the API uses its own clock unless backfill is enabled. */
  timestamp: Schema.optional(Schema.Number),
});
export type TrackedEvent = typeof TrackedEvent.Type;

/**
 * Who is browsing, sent as headers on every API call: a per-browser visitor id
 * (owns the cart), the analytics distinct id (the email once logged in) and the
 * session. `time` backdates events when backfill is enabled (simulator only).
 */
export const SHOPPER_HEADERS = { visitor: "x-visitor-id", distinct: "x-distinct-id", session: "x-session-id", time: "x-event-time" } as const;

// ---------------- insights ----------------

export const DailyPoint = Schema.Struct({ day: Schema.String, value: Schema.Number });
export type DailyPoint = typeof DailyPoint.Type;

export const FunnelStep = Schema.Struct({ step: Schema.String, persons: Schema.Number });
export type FunnelStep = typeof FunnelStep.Type;

export const TopProduct = Schema.Struct({ productId: Schema.String, name: Schema.String, units: Schema.Number, revenueCents: Schema.Number });
export type TopProduct = typeof TopProduct.Type;

export const BrowserRow = Schema.Struct({ browser: Schema.String, visitors: Schema.Number, buyers: Schema.Number });
export type BrowserRow = typeof BrowserRow.Type;

export const Insights = Schema.Struct({
  days: Schema.Number,
  headline: Schema.Struct({ visitors: Schema.Number, orders: Schema.Number, revenueCents: Schema.Number, conversion: Schema.Number, avgOrderCents: Schema.Number }),
  visitorsByDay: Schema.Array(DailyPoint),
  revenueByDay: Schema.Array(DailyPoint),
  funnel: Schema.Array(FunnelStep),
  topProducts: Schema.Array(TopProduct),
  byBrowser: Schema.Array(BrowserRow),
  /** Fresh-query bookkeeping from the analytics stack (summed over the queries). */
  freshness: Schema.Struct({ tailRows: Schema.Number, coldFiles: Schema.Number, identityOverrides: Schema.Number, ms: Schema.Number }),
});
export type Insights = typeof Insights.Type;

export const formatCents = (c: number) => `$${(c / 100).toFixed(2)}`;
