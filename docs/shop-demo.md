# Shop demo (apps/shop, apps/shop-web)

A sample e-commerce shop, "Slate Supply Co.", that uses the product-analytics
stack the way a customer of a PostHog-style product would. Everything runs
locally under `alchemy dev`; nothing is deployed.

```
browser ── Foldkit storefront (apps/shop-web) ──/api──► shop API Worker (apps/shop)
                                                          │  own @slate/lsm-r2-db shards: catalog, carts, orders, accounts
                                                          ├─► analytics capture / identify   (write token)
                                                          └─► analytics fresh queries        (read token) → /insights
```

## Pieces

- **apps/shop**: the API Worker (Effect `HttpRouter`) on its own engine shards.
  - The cart and orders of a visitor share one ordering domain
    (`shopper:<visitor>/…`), so an order and the emptied cart commit atomically.
    A checkout retried with the same idempotency key is deduplicated.
  - Revenue is reported by the server (`order_completed` plus one
    `product_purchased` per line). The browser only reports intent.
  - Login is an analytics `identify(visitor → email)`, so a person's devices
    and anonymous history merge into one person.
  - Browser events arrive at `/api/e`. The API adds browser and OS (from the
    user agent) and country, and forwards them to the analytics capture API.
- **apps/shop-web**: the storefront in Foldkit (client-only app, Tailwind),
  deployed with `Cloudflare.Website.Foldkit`. Its Worker forwards `/api` to the
  shop API over a service binding (one origin). Routes are shop, product, cart,
  checkout, order, account and insights.
  - Tracking lives in `update`: `$pageview` on every route,
    `product_viewed`, `added_to_cart` / `removed_from_cart`,
    `checkout_started`.
- **Insights** (`/insights`): one fresh query per chart on the analytics stack
  (Iceberg ∪ DB tail, identity-merged `person_id`). It shows revenue (hero
  figure), visitors, orders, conversion, visitors per day (line), revenue per
  day (columns), the ordered purchase funnel, top products by revenue and
  conversion by browser (meter list). There is a 7/14/30-day range, hover and
  focus tooltips, a table view per chart and dark-mode tokens.
- **The insights app (BI)**: a self-serve insight builder over the same team,
  running beside the shop (`apps/insights-web`; see
  [insights-app.md](insights-app.md)).
- **lake-compute** gained `json_str(json, key)` / `json_num(json, key)` for
  event properties (the equivalents of PostHog's JSONExtractString / Float).
  No release of `datafusion-functions-json` supports DataFusion 56.

## Run it

```sh
pnpm --filter @slate/shop demo                  # simulate, then verify the dashboard against ground truth
pnpm --filter @slate/shop demo -- --keep        # same, then keep running: browse the printed URLs
pnpm --filter @slate/shop dev                   # both stacks + the BI app, no simulation (ANALYTICS=0: shop alone)
```

These need Docker and the `slate-lake-compute:local` image
(`pnpm --filter @slate/lake-iceberg compute:image`).

## Verification

- **`pnpm demo`:** the simulator (`scripts/simulate.ts`) drives the shop API
  exactly as the storefront does, with people on one or two devices, logins,
  per-browser conversion and backdated history (`SHOP_BACKFILL=1`, dev only).
  It keeps its own ground truth. The dashboard must match it exactly: persons,
  orders, revenue, conversion, every funnel step, top products, per-browser
  visitors and buyers, and revenue by day. The same totals are then queried
  through the BI app's `/api` (trends with three series, a browser breakdown,
  the four-step funnel) and must match too; it also saves an insight and a
  dashboard. Latest recorded run: 60 people over 7 days, 650 API
  calls, all eight dashboard checks and six BI checks PASS, converged 1.5 s
  after the last event (`results/shop-demo.json`).
- **Tests:** the API in workerd against a fake analytics stack (it records
  exactly what the shop reports), Insights shaping and user-agent parsing, and
  Foldkit story tests for the storefront's update loop and its tracking.
