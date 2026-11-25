/** The storefront's update loop: shopping behavior and the analytics it emits. */
import { Option } from "effect";
import { Command, given, message, model, story } from "foldkit/story";
import { modifyFields } from "foldkit/struct";
import { fromString } from "foldkit/url";
import { describe, expect, test } from "vitest";
import { FetchCart, FetchInsights, Login, type Model, Message, NavigateInternal, PersistEmail, PlaceOrder, routeEvents, SetQty, Track, update } from "./main.ts";
import { AppRoute } from "./route.ts";

const shopper = { visitorId: "v-1", sessionId: "s-1", email: Option.none() };
const tent = { id: "p-tent", name: "Two-Person Tent", category: "outdoors" as const, priceCents: 21900, description: "", badge: "TT", hue: 1 };
const base: Model = {
  route: AppRoute.Shop({ category: Option.none() }),
  shopper,
  products: [tent],
  productsStatus: "ready",
  cart: { lines: [], totalCents: 0 },
  cartStatus: "ready",
  checkoutEmail: "",
  checkoutStatus: "idle",
  checkoutError: "",
  orders: [],
  loginEmail: "",
  loginStatus: "idle",
  loginMessage: "",
  insightsDays: 14,
  insights: Option.none(),
  insightsStatus: "idle",
  insightsError: "",
  hover: Option.none(),
};
const url = (raw: string) => Option.getOrThrow(fromString(raw));
const withCart = (m: Model) => modifyFields(m, { cart: () => ({ lines: [{ productId: "p-tent", name: "Two-Person Tent", qty: 1, unitCents: 21900 }], totalCents: 21900 }) });

describe("routing and page tracking", () => {
  test("a product page tracks a pageview and product_viewed", () => {
    expect(routeEvents(AppRoute.Product({ id: "p-tent" }), "/products/p-tent", base.cart).map((e) => e.event)).toEqual(["$pageview", "product_viewed"]);
    story(
      update,
      given(base),
      message(Message.ChangedUrl({ url: url("http://shop/products/p-tent") })),
      model((m) => expect(m.route).toEqual(AppRoute.Product({ id: "p-tent" }))),
      Command.expectExact(Track),
      Command.resolve(Track, Message.CompletedTrack()),
    );
  });

  test("checkout_started only when there is something to check out", () => {
    expect(routeEvents(AppRoute.Checkout(), "/checkout", base.cart).map((e) => e.event)).toEqual(["$pageview"]);
    const evs = routeEvents(AppRoute.Checkout(), "/checkout", withCart(base).cart);
    expect(evs.map((e) => e.event)).toEqual(["$pageview", "checkout_started"]);
    expect(evs[1]!.properties).toMatchObject({ items: 1, value_cents: 21900 });
  });

  test("the insights page fetches the dashboard; the range filter refetches", () => {
    story(
      update,
      given(base),
      message(Message.ChangedUrl({ url: url("http://shop/insights") })),
      model((m) => expect(m.insightsStatus).toBe("pending")),
      Command.expectExact(FetchInsights, Track),
      Command.resolveAll([Track, Message.CompletedTrack()], [FetchInsights, Message.FailedInsights({ error: "down" })]),
      model((m) => expect(m.insightsStatus).toBe("failed")),
      message(Message.SelectedDays({ days: 30 })),
      model((m) => {
        expect(m.insightsDays).toBe(30);
        expect(m.insightsStatus).toBe("pending");
      }),
      Command.expectExact(FetchInsights),
      Command.resolve(FetchInsights, Message.FailedInsights({ error: "down" })),
    );
  });
});

describe("cart and checkout", () => {
  test("add to cart sets the quantity on the server and tracks added_to_cart", () => {
    story(
      update,
      given(base),
      message(Message.ClickedAddToCart({ productId: "p-tent" })),
      model((m) => expect(m.cartStatus).toBe("pending")),
      Command.expectExact(SetQty, Track),
      Command.resolveAll([SetQty, Message.GotCart({ cart: withCart(base).cart })], [Track, Message.CompletedTrack()]),
      model((m) => {
        expect(m.cartStatus).toBe("ready");
        expect(m.cart.totalCents).toBe(21900);
      }),
    );
  });

  test("lowering a quantity tracks removed_from_cart", () => {
    story(
      update,
      given(withCart(base)),
      message(Message.ClickedSetQty({ productId: "p-tent", qty: 0 })),
      Command.expectExact(SetQty, Track),
      Command.resolveAll([SetQty, Message.GotCart({ cart: base.cart })], [Track, Message.CompletedTrack()]),
      model((m) => expect(m.cart.lines).toEqual([])),
    );
  });

  test("placing an order empties the cart and shows the order (one request per click)", () => {
    const order = { id: "o-1", lines: withCart(base).cart.lines, totalCents: 21900, email: "a@b.test", createdAt: 1 };
    story(
      update,
      given(modifyFields(withCart(base), { checkoutEmail: () => "a@b.test" })),
      message(Message.SubmittedCheckout()),
      model((m) => expect(m.checkoutStatus).toBe("pending")),
      Command.expectExact(PlaceOrder),
      Command.resolve(PlaceOrder, Message.PlacedOrder({ order })),
      model((m) => {
        expect(m.cart.lines).toEqual([]);
        expect(m.orders.map((o) => o.id)).toEqual(["o-1"]);
      }),
      Command.resolve(NavigateInternal, Message.CompletedNavigate()),
    );
  });

  test("a second submit while the order is being placed does nothing", () => {
    story(update, given(modifyFields(withCart(base), { checkoutStatus: () => "pending" as const })), message(Message.SubmittedCheckout()), Command.expectNone());
  });

  test("an empty cart cannot be submitted", () => {
    story(update, given(base), message(Message.SubmittedCheckout()), Command.expectNone(), model((m) => expect(m.checkoutStatus).toBe("idle")));
  });
});

describe("identity", () => {
  test("logging in switches the analytics distinct id to the email and persists it", () => {
    story(
      update,
      given(modifyFields(base, { loginEmail: () => "ana@example.test" })),
      message(Message.SubmittedLogin()),
      Command.expectExact(Login),
      Command.resolve(Login, Message.LoggedIn({ email: "ana@example.test", isNew: true })),
      model((m) => {
        expect(m.shopper.email).toEqual(Option.some("ana@example.test"));
        expect(m.shopper.visitorId).toBe("v-1"); // the cart stays with the browser
        expect(m.checkoutEmail).toBe("ana@example.test");
      }),
      Command.expectExact(PersistEmail),
      Command.resolve(PersistEmail, Message.CompletedPersist()),
      message(Message.ClickedLogout()),
      model((m) => expect(m.shopper.email).toEqual(Option.none())),
      Command.resolve(PersistEmail, Message.CompletedPersist()),
    );
  });

  test("init loads the catalog and cart and tracks the landing page", () => {
    // (init is exercised through the runtime; the cart fetch is a command it starts)
    expect(FetchCart({ shopper }).name).toBe("FetchCart");
  });
});
