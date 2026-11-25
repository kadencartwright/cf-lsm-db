/**
 * Run the shop demo locally until Ctrl-C: the analytics stack (+ lake-compute
 * container) and the shop (API + Foldkit storefront).
 *   pnpm --filter @slate/shop dev            ANALYTICS=0 to run the shop alone
 * Then open the storefront URL it prints; /insights is the analytics dashboard.
 */
import { runLocal } from "@slate/lsm-r2-db/dev-tools";
import { Console, Effect } from "effect";
import { analyticsStack, shopStack } from "./stack.ts";

runLocal(
  Effect.gen(function* () {
    const analytics = process.env.ANALYTICS === "0" ? null : yield* analyticsStack({ instance: "shop-dev-analytics", port: Number(process.env.ANALYTICS_PORT ?? 1338), biPort: Number(process.env.BI_PORT ?? 1342) });
    const shop = yield* shopStack({ instance: "shop-dev", analytics, port: Number(process.env.PORT ?? 1340), webPort: Number(process.env.WEB_PORT ?? 1341) });
    yield* Console.log(`LOCAL ONLY\n  storefront  ${shop.webUrl}\n  insights    ${shop.webUrl}/insights\n  shop API    ${shop.apiUrl}\n  analytics   ${analytics?.url ?? "(off)"}\n  BI app      ${analytics?.biUrl ?? "(off)"}`);
    yield* shop.fixture.exited;
  }),
);
