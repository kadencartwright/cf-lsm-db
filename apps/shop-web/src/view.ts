import { categories, formatCents, type Insights, type Product } from "@slate/shop/domain";
import { Option } from "effect";
import type { Document, Html, HtmlBuilder } from "foldkit/html";
import { distinctId } from "./api.ts";
import { barList, chartCard, columnChart, compact, dataTable, type Hovering, kpiRow, lineChart, meterList, money, moneyAxis, percent } from "@slate/foldkit-viz";
import { Message, type Model } from "./main.ts";
import { AppRoute, accountRouter, cartRouter, checkoutRouter, insightsRouter, productRouter, shopRouter } from "./route.ts";

type H = HtmlBuilder<Message>;

const button = "rounded-md bg-stone-900 text-white px-4 py-2 text-sm font-medium hover:bg-stone-700 disabled:opacity-50";
const quiet = "rounded-md border border-stone-300 px-3 py-1.5 text-sm hover:bg-stone-100";
const label = (c: string) => c[0]!.toUpperCase() + c.slice(1);

/** Product art: a monogram on the product's hue (decorative, not data). */
const art = (p: Product, size: string, h: H) =>
  h.div(
    [h.Class(`${size} rounded-lg flex items-center justify-center font-semibold text-white`), h.Style({ background: `hsl(${p.hue} 45% 42%)` }), h.AriaHidden(true)],
    [p.badge],
  );

// ---------------- chrome ----------------

const nav = (model: Model, h: H) => {
  const count = model.cart.lines.reduce((a, l) => a + l.qty, 0);
  const link = (href: string, text: string, active: boolean) => h.a([h.Href(href), h.Class(`px-3 py-1.5 rounded-md text-sm ${active ? "bg-stone-200 font-medium" : "hover:bg-stone-100"}`)], [text]);
  const r = model.route._tag;
  return h.header(
    [h.Class("border-b border-stone-200 bg-white")],
    [
      h.div(
        [h.Class("max-w-6xl mx-auto flex items-center gap-2 px-4 py-3")],
        [
          h.a([h.Href(shopRouter({ category: Option.none() })), h.Class("font-semibold tracking-tight mr-4")], ["Slate Supply Co."]),
          link(shopRouter({ category: Option.none() }), "Shop", r === "Shop" || r === "Product"),
          link(insightsRouter(), "Insights", r === "Insights"),
          h.div([h.Class("flex-1")], []),
          link(accountRouter(), Option.match(model.shopper.email, { onNone: () => "Log in", onSome: (e) => e }), r === "Account"),
          link(cartRouter(), count ? `Cart (${count})` : "Cart", r === "Cart" || r === "Checkout"),
        ],
      ),
    ],
  );
};

// ---------------- shop ----------------

const productCard = (p: Product, h: H) =>
  h.li(
    [h.Class("bg-white rounded-xl border border-stone-200 p-4 flex flex-col gap-3")],
    [
      h.a([h.Href(productRouter({ id: p.id })), h.Class("flex flex-col gap-3")], [art(p, "h-32 w-full text-3xl", h), h.span([h.Class("font-medium")], [p.name])]),
      h.div(
        [h.Class("flex items-center justify-between")],
        [h.span([h.Class("text-stone-700")], [formatCents(p.priceCents)]), h.button([h.Class(quiet), h.OnClick(Message.ClickedAddToCart({ productId: p.id }))], ["Add to cart"])],
      ),
    ],
  );

const shopView = (model: Model, category: Option.Option<string>, h: H) => {
  const selected = Option.getOrNull(category);
  const shown = selected ? model.products.filter((p) => p.category === selected) : model.products;
  return h.div(
    [h.Class("max-w-6xl mx-auto px-4 py-8")],
    [
      h.h1([h.Class("text-2xl font-semibold mb-4")], ["Things for slow mornings"]),
      h.div(
        [h.Class("flex gap-2 mb-6 flex-wrap")],
        [
          h.a([h.Href(shopRouter({ category: Option.none() })), h.Class(`${quiet} ${selected === null ? "bg-stone-200" : ""}`)], ["All"]),
          ...categories.map((c) => h.a([h.Href(shopRouter({ category: Option.some(c) })), h.Class(`${quiet} ${selected === c ? "bg-stone-200" : ""}`)], [label(c)])),
        ],
      ),
      model.productsStatus === "failed"
        ? h.p([h.Class("text-red-700")], ["The catalog could not be loaded."])
        : h.ul([h.Class("grid gap-4 grid-cols-2 md:grid-cols-4")], shown.map((p) => productCard(p, h))),
    ],
  );
};

const productView = (model: Model, id: string, h: H) => {
  const p = model.products.find((x) => x.id === id);
  if (!p) return h.div([h.Class("max-w-4xl mx-auto px-4 py-8")], [h.p([], [model.productsStatus === "ready" ? "No such product." : "Loading…"])]);
  const inCart = model.cart.lines.find((l) => l.productId === id)?.qty ?? 0;
  return h.div(
    [h.Class("max-w-4xl mx-auto px-4 py-8 grid md:grid-cols-2 gap-8")],
    [
      art(p, "h-72 w-full text-6xl", h),
      h.div(
        [h.Class("flex flex-col gap-4")],
        [
          h.p([h.Class("text-sm text-stone-500")], [label(p.category)]),
          h.h1([h.Class("text-2xl font-semibold")], [p.name]),
          h.p([h.Class("text-xl")], [formatCents(p.priceCents)]),
          h.p([h.Class("text-stone-700")], [p.description]),
          h.div([h.Class("flex items-center gap-3")], [h.button([h.Class(button), h.OnClick(Message.ClickedAddToCart({ productId: p.id }))], ["Add to cart"]), ...(inCart ? [h.span([h.Class("text-sm text-stone-600")], [`${inCart} in your cart`])] : [])]),
        ],
      ),
    ],
  );
};

// ---------------- cart & checkout ----------------

const cartLines = (model: Model, editable: boolean, h: H) =>
  h.ul(
    [h.Class("divide-y divide-stone-200 bg-white rounded-xl border border-stone-200")],
    model.cart.lines.map((l) =>
      h.li(
        [h.Class("flex items-center gap-4 p-4")],
        [
          h.a([h.Href(productRouter({ id: l.productId })), h.Class("flex-1 font-medium")], [l.name]),
          editable
            ? h.div(
                [h.Class("flex items-center gap-2")],
                [
                  h.button([h.Class(quiet), h.AriaLabel(`One less ${l.name}`), h.OnClick(Message.ClickedSetQty({ productId: l.productId, qty: l.qty - 1 }))], ["−"]),
                  h.span([h.Class("w-6 text-center tabular-nums")], [String(l.qty)]),
                  h.button([h.Class(quiet), h.AriaLabel(`One more ${l.name}`), h.OnClick(Message.ClickedSetQty({ productId: l.productId, qty: l.qty + 1 }))], ["+"]),
                ],
              )
            : h.span([h.Class("text-stone-600")], [`× ${l.qty}`]),
          h.span([h.Class("w-24 text-right tabular-nums")], [formatCents(l.qty * l.unitCents)]),
        ],
      ),
    ),
  );

const cartView = (model: Model, h: H) =>
  h.div(
    [h.Class("max-w-3xl mx-auto px-4 py-8 flex flex-col gap-4")],
    [
      h.h1([h.Class("text-2xl font-semibold")], ["Your cart"]),
      ...(model.cart.lines.length
        ? [
            cartLines(model, true, h),
            h.div([h.Class("flex items-center justify-between")], [h.span([h.Class("text-lg")], [`Total ${formatCents(model.cart.totalCents)}`]), h.a([h.Href(checkoutRouter()), h.Class(button)], ["Check out"])]),
          ]
        : [h.p([h.Class("text-stone-600")], ["Your cart is empty."]), h.a([h.Href(shopRouter({ category: Option.none() })), h.Class("underline")], ["Continue shopping"])]),
    ],
  );

const checkoutView = (model: Model, h: H) =>
  h.div(
    [h.Class("max-w-3xl mx-auto px-4 py-8 flex flex-col gap-4")],
    [
      h.h1([h.Class("text-2xl font-semibold")], ["Checkout"]),
      ...(model.cart.lines.length
        ? [
            cartLines(model, false, h),
            h.form(
              [h.Class("flex flex-col gap-3 bg-white rounded-xl border border-stone-200 p-4"), h.OnSubmit(Message.SubmittedCheckout())],
              [
                h.label([h.For("checkout-email"), h.Class("text-sm text-stone-600")], ["Email for the receipt (optional)"]),
                h.input([h.Id("checkout-email"), h.Type("email"), h.Value(model.checkoutEmail), h.Class("border border-stone-300 rounded-md px-3 py-2"), h.OnInput((value) => Message.UpdatedCheckoutEmail({ value }))]),
                h.div(
                  [h.Class("flex items-center justify-between")],
                  [
                    h.span([h.Class("text-lg")], [`Total ${formatCents(model.cart.totalCents)}`]),
                    h.button([h.Type("submit"), h.Class(button), h.Disabled(model.checkoutStatus === "pending")], [model.checkoutStatus === "pending" ? "Placing order…" : "Place order"]),
                  ],
                ),
                ...(model.checkoutStatus === "failed" ? [h.p([h.Class("text-red-700 text-sm"), h.Role("alert")], [model.checkoutError])] : []),
              ],
            ),
          ]
        : [h.p([h.Class("text-stone-600")], ["Nothing to check out."])]),
    ],
  );

const orderView = (model: Model, id: string, h: H) => {
  const o = model.orders.find((x) => x.id === id);
  return h.div(
    [h.Class("max-w-3xl mx-auto px-4 py-8 flex flex-col gap-3")],
    o
      ? [
          h.h1([h.Class("text-2xl font-semibold")], ["Thank you!"]),
          h.p([], [`Order ${o.id}: ${o.lines.reduce((a, l) => a + l.qty, 0)} items, ${formatCents(o.totalCents)}${o.email ? `, receipt to ${o.email}` : ""}.`]),
          h.a([h.Href(shopRouter({ category: Option.none() })), h.Class("underline")], ["Keep shopping"]),
        ]
      : [h.p([], ["Order not found in this session."])],
  );
};

// ---------------- account ----------------

const accountView = (model: Model, h: H) =>
  h.div(
    [h.Class("max-w-md mx-auto px-4 py-8 flex flex-col gap-4")],
    Option.match(model.shopper.email, {
      onSome: (email) => [
        h.h1([h.Class("text-2xl font-semibold")], ["Your account"]),
        h.p([], [`Logged in as ${email}.`]),
        ...(model.loginMessage ? [h.p([h.Class("text-sm text-stone-600")], [model.loginMessage])] : []),
        h.p([h.Class("text-sm text-stone-500")], [`Analytics id: ${distinctId(model.shopper)} (this browser: ${model.shopper.visitorId})`]),
        h.button([h.Class(quiet), h.OnClick(Message.ClickedLogout())], ["Log out"]),
      ],
      onNone: () => [
        h.h1([h.Class("text-2xl font-semibold")], ["Log in or sign up"]),
        h.p([h.Class("text-sm text-stone-600")], ["Demo login: an email is enough. Your browsing history in this browser is linked to your account (an analytics identify)."]),
        h.form(
          [h.Class("flex flex-col gap-3"), h.OnSubmit(Message.SubmittedLogin())],
          [
            h.label([h.For("login-email"), h.Class("text-sm text-stone-600")], ["Email"]),
            h.input([h.Id("login-email"), h.Type("email"), h.Value(model.loginEmail), h.Class("border border-stone-300 rounded-md px-3 py-2"), h.OnInput((value) => Message.UpdatedLoginEmail({ value }))]),
            h.button([h.Type("submit"), h.Class(button), h.Disabled(model.loginStatus === "pending")], ["Continue"]),
            ...(model.loginStatus === "failed" ? [h.p([h.Class("text-red-700 text-sm"), h.Role("alert")], [model.loginMessage])] : []),
          ],
        ),
      ],
    }),
  );

// ---------------- insights ----------------

const RANGES = [7, 14, 30] as const;

const insightsBody = (ins: Insights, model: Model, h: H) => {
  const hv: Hovering<Message> = { hover: model.hover, onHover: (chart, index) => Message.HoveredPoint({ chart, index }), onLeave: Message.LeftChart() };
  const refetching = model.insightsStatus === "pending";
  const top = ins.funnel[0]?.persons ?? 0;
  const funnelRows = ins.funnel.map((s, i) => ({
    label: { product_viewed: "Viewed a product", added_to_cart: "Added to cart", checkout_started: "Started checkout", order_completed: "Completed order" }[s.step] ?? s.step,
    value: s.persons,
    tip: `${compact(s.persons)} · ${top ? percent(s.persons / top) : "0%"}`,
    detail: i ? `${ins.funnel[i - 1]!.persons ? percent(s.persons / ins.funnel[i - 1]!.persons) : "0%"} of the previous step` : "everyone who entered the funnel",
  }));
  return [
    kpiRow(
      { label: `Revenue, last ${ins.days} days`, value: money(ins.headline.revenueCents) },
      [
        { label: "Visitors", value: compact(ins.headline.visitors) },
        { label: "Orders", value: compact(ins.headline.orders) },
        { label: "Conversion", value: percent(ins.headline.conversion) },
      ],
      h,
    ),
    h.div(
      [h.Class("grid gap-4 md:grid-cols-2")],
      [
        chartCard("Visitors per day", "Unique persons (identity-merged across devices)", lineChart("Visitors per day", ins.visitorsByDay, compact, hv, h), dataTable(["Day", "Visitors"], ins.visitorsByDay.map((p) => [p.day, compact(p.value)]), h), h, refetching),
        chartCard("Revenue per day", `Average order ${money(ins.headline.avgOrderCents)}`, columnChart("Revenue per day", ins.revenueByDay, money, moneyAxis, hv, h), dataTable(["Day", "Revenue"], ins.revenueByDay.map((p) => [p.day, money(p.value)]), h), h, refetching),
        chartCard("Purchase funnel", "Persons who did each step after the previous one", barList("Purchase funnel", funnelRows, hv, h), dataTable(["Step", "Persons", "Of first step"], funnelRows.map((r) => [r.label, compact(r.value), top ? percent(r.value / top) : "0%"]), h), h, refetching),
        chartCard(
          "Top products by revenue",
          "From server-reported purchases",
          barList("Top products", ins.topProducts.map((p) => ({ label: p.name, value: p.revenueCents, tip: money(p.revenueCents), detail: `${compact(p.units)} units` })), hv, h),
          dataTable(["Product", "Units", "Revenue"], ins.topProducts.map((p) => [p.name, compact(p.units), money(p.revenueCents)]), h),
          h,
          refetching,
        ),
      ],
    ),
    chartCard(
      "Conversion by browser",
      "Share of each browser's visitors who placed an order",
      meterList(ins.byBrowser.map((b) => ({ label: b.browser, ratio: b.visitors ? b.buyers / b.visitors : 0, figure: `${percent(b.visitors ? b.buyers / b.visitors : 0)} · ${compact(b.buyers)} of ${compact(b.visitors)}` })), h),
      dataTable(["Browser", "Visitors", "Buyers", "Conversion"], ins.byBrowser.map((b) => [b.browser, compact(b.visitors), compact(b.buyers), percent(b.visitors ? b.buyers / b.visitors : 0)]), h),
      h,
      refetching,
    ),
    h.p(
      [h.Class("text-xs viz-muted")],
      [`Fresh query: Iceberg snapshot ∪ ${compact(ins.freshness.tailRows)} unexported events from the DB tail, ${compact(ins.freshness.coldFiles)} Parquet files read across queries, ${compact(ins.freshness.identityOverrides)} merged identities, ${(ins.freshness.ms / 1000).toFixed(1)} s.`],
    ),
  ];
};

const insightsView = (model: Model, h: H) =>
  h.div(
    [h.Class("viz-root min-h-screen")],
    [
      h.div(
        [h.Class("max-w-6xl mx-auto px-4 py-8 flex flex-col gap-4")],
        [
          h.div(
            [h.Class("flex items-end justify-between gap-4 flex-wrap")],
            [
              h.div([], [h.h1([h.Class("text-2xl font-semibold")], ["Insights"]), h.p([h.Class("text-sm viz-secondary")], ["Product analytics for this shop, from the product-analytics stack."])]),
              // Filters: one row above the charts; the date range scopes everything below.
              h.div(
                [h.Class("flex gap-1"), h.Role("group"), h.AriaLabel("Date range")],
                RANGES.map((d) =>
                  h.button(
                    [h.Class(`px-3 py-1.5 rounded-md text-sm border ${model.insightsDays === d ? "font-semibold" : "viz-secondary"}`), h.Style({ "border-color": "var(--border)" }), h.Attribute("aria-pressed", String(model.insightsDays === d)), h.OnClick(Message.SelectedDays({ days: d }))],
                    [`${model.insightsDays === d ? "✓ " : ""}Last ${d} days`],
                  ),
                ),
              ),
            ],
          ),
          ...Option.match(model.insights, {
            onSome: (ins) => insightsBody(ins, model, h),
            onNone: () => [h.p([h.Class("viz-secondary py-16 text-center")], [model.insightsStatus === "failed" ? `Insights are unavailable: ${model.insightsError}` : "Running queries…"])],
          }),
          ...(model.insightsStatus === "failed" && Option.isSome(model.insights) ? [h.p([h.Class("text-sm text-red-700"), h.Role("alert")], [`Refresh failed: ${model.insightsError}`])] : []),
        ],
      ),
    ],
  );

// ---------------- document ----------------

const notFound = (path: string, h: H) => h.div([h.Class("max-w-3xl mx-auto px-4 py-16 text-center")], [h.p([], [`Nothing at ${path}.`]), h.a([h.Href(shopRouter({ category: Option.none() })), h.Class("underline")], ["Go to the shop"])]);

export const view = (model: Model, h: H): Document => {
  const content: Html = AppRoute.match(model.route, {
    Shop: ({ category }) => shopView(model, category, h),
    Product: ({ id }) => productView(model, id, h),
    Cart: () => cartView(model, h),
    Checkout: () => checkoutView(model, h),
    Order: ({ id }) => orderView(model, id, h),
    Account: () => accountView(model, h),
    Insights: () => insightsView(model, h),
    NotFound: ({ path }) => notFound(path, h),
  });
  const title = AppRoute.match(model.route, {
    Shop: () => "Slate Supply Co.",
    Product: ({ id }) => `${model.products.find((p) => p.id === id)?.name ?? "Product"} | Slate Supply Co.`,
    Cart: () => "Cart | Slate Supply Co.",
    Checkout: () => "Checkout | Slate Supply Co.",
    Order: () => "Order placed | Slate Supply Co.",
    Account: () => "Account | Slate Supply Co.",
    Insights: () => "Insights | Slate Supply Co.",
    NotFound: () => "Not found | Slate Supply Co.",
  });
  return { title, body: h.div([h.Class("min-h-screen bg-stone-50 text-stone-900")], [nav(model, h), h.main([], [content])]) };
};
