/**
 * Storefront application: Model, Messages, Commands and update. The view is in
 * view.ts. Product analytics are part of the update loop: every route change
 * tracks a `$pageview`, product pages `product_viewed`, cart changes
 * `added_to_cart` / `removed_from_cart`, the checkout page `checkout_started`.
 * Revenue (`order_completed`) is reported by the API, never by the browser.
 */
import { Cart, Insights, Order, Product } from "@slate/shop/domain";
import { Effect, Option, Schema } from "effect";
import { Command, type Runtime, type Update } from "foldkit";
import { defineMessageUnion } from "foldkit/message";
import { pushUrl, UrlRequest, load } from "foldkit/navigation";
import { modifyFields } from "foldkit/struct";
import { Url, toString as urlToString } from "foldkit/url";
import type { HttpClient } from "effect/http";
import * as Api from "./api.ts";
import { AppRoute, urlToAppRoute } from "./route.ts";

// MODEL

const Status = Schema.Literals(["idle", "pending", "ready", "failed"]);

export const Hover = Schema.Struct({ chart: Schema.String, index: Schema.Number });

export const Model = Schema.Struct({
  route: AppRoute,
  shopper: Api.Shopper,
  products: Schema.Array(Product),
  productsStatus: Status,
  cart: Cart,
  cartStatus: Status,
  checkoutEmail: Schema.String,
  checkoutStatus: Status,
  checkoutError: Schema.String,
  /** Orders placed in this browser session (the order page reads these). */
  orders: Schema.Array(Order),
  loginEmail: Schema.String,
  loginStatus: Status,
  loginMessage: Schema.String,
  insightsDays: Schema.Number,
  insights: Schema.Option(Insights),
  insightsStatus: Status,
  insightsError: Schema.String,
  hover: Schema.Option(Hover),
});
export type Model = typeof Model.Type;

export const Flags = Api.Shopper;
export type Flags = typeof Flags.Type;

// MESSAGE

export const Message = defineMessageUnion({
  ClickedLink: { request: UrlRequest },
  ChangedUrl: { url: Url },
  CompletedNavigate: {},
  CompletedTrack: {},
  CompletedPersist: {},
  GotProducts: { products: Schema.Array(Product) },
  FailedProducts: { error: Schema.String },
  GotCart: { cart: Cart },
  FailedCart: { error: Schema.String },
  ClickedAddToCart: { productId: Schema.String },
  ClickedSetQty: { productId: Schema.String, qty: Schema.Number },
  UpdatedCheckoutEmail: { value: Schema.String },
  SubmittedCheckout: {},
  PlacedOrder: { order: Order },
  FailedOrder: { error: Schema.String },
  UpdatedLoginEmail: { value: Schema.String },
  SubmittedLogin: {},
  LoggedIn: { email: Schema.String, isNew: Schema.Boolean },
  FailedLogin: { error: Schema.String },
  ClickedLogout: {},
  SelectedDays: { days: Schema.Number },
  GotInsights: { insights: Insights },
  FailedInsights: { error: Schema.String },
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

export const FetchProducts = Command.define("FetchProducts", {
  args: { shopper: Api.Shopper },
  messages: [Message.GotProducts, Message.FailedProducts],
  execute: ({ shopper }) =>
    Api.fetchProducts(shopper).pipe(
      Effect.map((products) => Message.GotProducts({ products })),
      Effect.catch((e) => Effect.succeed(Message.FailedProducts({ error: errorText(e) }))),
    ),
});

export const FetchCart = Command.define("FetchCart", {
  args: { shopper: Api.Shopper },
  messages: [Message.GotCart, Message.FailedCart],
  execute: ({ shopper }) =>
    Api.fetchCart(shopper).pipe(
      Effect.map((cart) => Message.GotCart({ cart })),
      Effect.catch((e) => Effect.succeed(Message.FailedCart({ error: errorText(e) }))),
    ),
});

export const SetQty = Command.define("SetQty", {
  args: { shopper: Api.Shopper, productId: Schema.String, qty: Schema.Number },
  messages: [Message.GotCart, Message.FailedCart],
  execute: ({ shopper, productId, qty }) =>
    Api.setQty(shopper, productId, qty).pipe(
      Effect.map((cart) => Message.GotCart({ cart })),
      Effect.catch((e) => Effect.succeed(Message.FailedCart({ error: errorText(e) }))),
    ),
});

export const PlaceOrder = Command.define("PlaceOrder", {
  args: { shopper: Api.Shopper, email: Schema.NullOr(Schema.String) },
  messages: [Message.PlacedOrder, Message.FailedOrder],
  execute: ({ shopper, email }) =>
    Effect.sync(() => crypto.randomUUID()).pipe(
      // One key per click: a network retry of this request cannot place a second order.
      Effect.flatMap((key) => Api.placeOrder(shopper, email, key)),
      Effect.map((order) => Message.PlacedOrder({ order })),
      Effect.catch((e) => Effect.succeed(Message.FailedOrder({ error: errorText(e) }))),
    ),
});

export const Login = Command.define("Login", {
  args: { shopper: Api.Shopper, email: Schema.String },
  messages: [Message.LoggedIn, Message.FailedLogin],
  execute: ({ shopper, email }) =>
    Api.login(shopper, email).pipe(
      Effect.map((a) => Message.LoggedIn({ email: a.email, isNew: a.isNew })),
      Effect.catch((e) => Effect.succeed(Message.FailedLogin({ error: errorText(e) }))),
    ),
});

export const FetchInsights = Command.define("FetchInsights", {
  args: { shopper: Api.Shopper, days: Schema.Number },
  messages: [Message.GotInsights, Message.FailedInsights],
  execute: ({ shopper, days }) =>
    Api.fetchInsights(shopper, days).pipe(
      Effect.map((insights) => Message.GotInsights({ insights })),
      Effect.catch((e) => Effect.succeed(Message.FailedInsights({ error: errorText(e) }))),
    ),
});

/** An event to track: name + properties (uuid and time are assigned when it is sent). */
export const Tracked = Schema.Struct({ event: Schema.String, properties: Schema.Record(Schema.String, Schema.Unknown) });
export type Tracked = typeof Tracked.Type;

/** Analytics is best effort: a failure never reaches the shopper. */
export const Track = Command.define("Track", {
  args: { shopper: Api.Shopper, events: Schema.Array(Tracked) },
  messages: [Message.CompletedTrack],
  execute: ({ shopper, events }) =>
    Effect.sync(() => events.map((e) => ({ ...e, uuid: crypto.randomUUID(), timestamp: Date.now() }))).pipe(
      Effect.flatMap((evs) => Api.track(shopper, evs)),
      Effect.ignore,
      Effect.as(Message.CompletedTrack()),
    ),
});

const EMAIL_KEY = "shop.email";
export const PersistEmail = Command.define("PersistEmail", {
  args: { email: Schema.NullOr(Schema.String) },
  messages: [Message.CompletedPersist],
  execute: ({ email }) =>
    Effect.sync(() => (email === null ? localStorage.removeItem(EMAIL_KEY) : localStorage.setItem(EMAIL_KEY, email))).pipe(
      Effect.ignore,
      Effect.as(Message.CompletedPersist()),
    ),
});
export const readStoredEmail = () => Option.fromNullishOr(localStorage.getItem(EMAIL_KEY));

// TRACKING

/** What a visit to `route` tracks (a $pageview always; plus the funnel step the page is). */
export const routeEvents = (route: AppRoute, path: string, cart: Cart): Tracked[] => {
  const pv: Tracked = { event: "$pageview", properties: { $current_url: path, page: route._tag } };
  return AppRoute.match(route, {
    Product: ({ id }) => [pv, { event: "product_viewed", properties: { product_id: id, $current_url: path } }],
    Checkout: () => (cart.lines.length ? [pv, { event: "checkout_started", properties: { items: cart.lines.reduce((a, l) => a + l.qty, 0), value_cents: cart.totalCents, $current_url: path } }] : [pv]),
    Shop: () => [pv],
    Cart: () => [pv],
    Order: () => [pv],
    Account: () => [pv],
    Insights: () => [pv],
    NotFound: () => [pv],
  });
};

/** Commands a route needs on entry: its tracking, and data it shows. */
const enterRoute = (model: Model, path: string) => {
  const commands = [Track({ shopper: model.shopper, events: routeEvents(model.route, path, model.cart) })];
  return model.route._tag === "Insights" ? [...commands, FetchInsights({ shopper: model.shopper, days: model.insightsDays })] : commands;
};

// INIT

export const init: Runtime.RoutingApplicationInit<Model, Message, Flags, HttpClient.HttpClient> = (flags, url) => {
  const route = urlToAppRoute(url);
  const model: Model = {
    route,
    shopper: flags,
    products: [],
    productsStatus: "pending",
    cart: { lines: [], totalCents: 0 },
    cartStatus: "pending",
    checkoutEmail: flags.email._tag === "Some" ? flags.email.value : "",
    checkoutStatus: "idle",
    checkoutError: "",
    orders: [],
    loginEmail: "",
    loginStatus: "idle",
    loginMessage: "",
    insightsDays: 14,
    insights: Option.none(),
    insightsStatus: route._tag === "Insights" ? "pending" : "idle",
    insightsError: "",
    hover: Option.none(),
  };
  return { model, commands: [FetchProducts({ shopper: flags }), FetchCart({ shopper: flags }), ...enterRoute(model, url.pathname)] };
};

// UPDATE

type UpdateReturn = Update.Return<Model, Message, HttpClient.HttpClient>;

const qtyOf = (model: Model, productId: string) => model.cart.lines.find((l) => l.productId === productId)?.qty ?? 0;

export const update = (model: Model, message: Message): UpdateReturn =>
  Message.match<UpdateReturn>(message, {
    ClickedLink: ({ request }) =>
      UrlRequest.match<UpdateReturn>(request, {
        Internal: ({ url }) => ({ model, commands: [NavigateInternal({ url: urlToString(url) })] }),
        External: ({ href }) => ({ model, commands: [LoadExternal({ href })] }),
      }),
    ChangedUrl: ({ url }) => {
      const next = modifyFields(model, { route: () => urlToAppRoute(url), hover: () => Option.none(), insightsStatus: (s) => (urlToAppRoute(url)._tag === "Insights" ? "pending" : s) });
      return { model: next, commands: enterRoute(next, url.pathname) };
    },
    CompletedNavigate: () => ({ model }),
    CompletedTrack: () => ({ model }),
    CompletedPersist: () => ({ model }),

    GotProducts: ({ products }) => ({ model: modifyFields(model, { products: () => products, productsStatus: () => "ready" }) }),
    FailedProducts: () => ({ model: modifyFields(model, { productsStatus: () => "failed" }) }),
    GotCart: ({ cart }) => ({ model: modifyFields(model, { cart: () => cart, cartStatus: () => "ready" }) }),
    FailedCart: () => ({ model: modifyFields(model, { cartStatus: () => "failed" }) }),

    ClickedAddToCart: ({ productId }) => {
      const qty = qtyOf(model, productId) + 1;
      const product = model.products.find((p) => p.id === productId);
      return {
        model: modifyFields(model, { cartStatus: () => "pending" }),
        commands: [
          SetQty({ shopper: model.shopper, productId, qty }),
          Track({ shopper: model.shopper, events: [{ event: "added_to_cart", properties: { product_id: productId, qty: 1, price_cents: product?.priceCents ?? null, category: product?.category ?? null } }] }),
        ],
      };
    },
    ClickedSetQty: ({ productId, qty }) => {
      const before = qtyOf(model, productId);
      const events: Tracked[] = qty > before ? [{ event: "added_to_cart", properties: { product_id: productId, qty: qty - before } }] : qty < before ? [{ event: "removed_from_cart", properties: { product_id: productId, qty: before - qty } }] : [];
      return {
        model: modifyFields(model, { cartStatus: () => "pending" }),
        commands: [SetQty({ shopper: model.shopper, productId, qty: Math.max(0, Math.min(99, qty)) }), ...(events.length ? [Track({ shopper: model.shopper, events })] : [])],
      };
    },

    UpdatedCheckoutEmail: ({ value }) => ({ model: modifyFields(model, { checkoutEmail: () => value }) }),
    SubmittedCheckout: () =>
      model.checkoutStatus === "pending" || !model.cart.lines.length
        ? { model }
        : { model: modifyFields(model, { checkoutStatus: () => "pending", checkoutError: () => "" }), commands: [PlaceOrder({ shopper: model.shopper, email: model.checkoutEmail.includes("@") ? model.checkoutEmail.trim() : null })] },
    PlacedOrder: ({ order }) => ({
      model: modifyFields(model, { checkoutStatus: () => "ready", orders: (os) => [order, ...os], cart: () => ({ lines: [], totalCents: 0 }) }),
      commands: [NavigateInternal({ url: `/orders/${encodeURIComponent(order.id)}` })],
    }),
    FailedOrder: ({ error }) => ({ model: modifyFields(model, { checkoutStatus: () => "failed", checkoutError: () => error }) }),

    UpdatedLoginEmail: ({ value }) => ({ model: modifyFields(model, { loginEmail: () => value }) }),
    SubmittedLogin: () =>
      model.loginStatus === "pending" ? { model } : { model: modifyFields(model, { loginStatus: () => "pending", loginMessage: () => "" }), commands: [Login({ shopper: model.shopper, email: model.loginEmail.trim() })] },
    LoggedIn: ({ email, isNew }) => ({
      model: modifyFields(model, {
        loginStatus: () => "ready",
        loginMessage: () => (isNew ? `Welcome, ${email}. Your account is ready.` : `Welcome back, ${email}.`),
        // From now on events carry the email as their distinct id; the API linked this browser's history to it.
        shopper: (s) => ({ ...s, email: Option.some(email) }),
        checkoutEmail: () => email,
      }),
      commands: [PersistEmail({ email })],
    }),
    FailedLogin: ({ error }) => ({ model: modifyFields(model, { loginStatus: () => "failed", loginMessage: () => error }) }),
    ClickedLogout: () => ({
      model: modifyFields(model, { shopper: (s) => ({ ...s, email: Option.none() }), loginStatus: () => "idle", loginMessage: () => "", checkoutEmail: () => "" }),
      commands: [PersistEmail({ email: null })],
    }),

    SelectedDays: ({ days }) => ({
      model: modifyFields(model, { insightsDays: () => days, insightsStatus: () => "pending", hover: () => Option.none() }),
      commands: [FetchInsights({ shopper: model.shopper, days })],
    }),
    GotInsights: ({ insights }) => ({ model: modifyFields(model, { insights: () => Option.some(insights), insightsStatus: () => "ready", insightsError: () => "" }) }),
    FailedInsights: ({ error }) => ({ model: modifyFields(model, { insightsStatus: () => "failed", insightsError: () => error }) }),
    HoveredPoint: ({ chart, index }) => ({ model: modifyFields(model, { hover: () => Option.some({ chart, index }) }) }),
    LeftChart: () => ({ model: modifyFields(model, { hover: () => Option.none() }) }),
  });
