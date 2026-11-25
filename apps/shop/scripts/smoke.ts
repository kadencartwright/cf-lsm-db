/** Start the shop alone, check the storefront serves the app and proxies /api, stop. */
import { runLocal } from "@slate/lsm-r2-db/dev-tools";
import { Console, Effect } from "effect";
import { HttpClient } from "effect/http";
import { shopStack } from "./stack.ts";

runLocal(
  Effect.gen(function* () {
    const shop = yield* shopStack({ instance: `shop-smoke-${Date.now().toString(36)}`, analytics: null });
    const http = yield* HttpClient.HttpClient;
    const root = yield* http.get(`${shop.webUrl}/`);
    const page = yield* http.get(`${shop.webUrl}/products/p-tent`);
    const html = yield* page.text;
    const products = yield* http.get(`${shop.webUrl}/api/products`).pipe(Effect.flatMap((r) => r.json));
    yield* Console.log(JSON.stringify({ root: root.status, page: page.status, hasRoot: html.includes('id="root"'), products: (products as unknown[]).length }));
  }),
);
