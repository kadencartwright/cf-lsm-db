/**
 * Test Worker: the shop API with a fake analytics stack (`FakeAnalytics`, a
 * loopback entrypoint) in place of the real one. The fake records every
 * capture and identify and answers queries with canned rows, so tests can
 * check exactly what the shop reports.
 */
import { exports, WorkerEntrypoint } from "cloudflare:workers";
import handler, { type ShopEnv } from "../src/worker.ts";

export { ShardOwner } from "../src/worker.ts";

interface Recorded {
  captures: { team: number; events: Record<string, any>[]; requestId?: string; auth: string | null }[];
  identifies: { team: number; anon: string; user: string; auth: string | null }[];
  queries: { sql: string; setup: string[]; auth: string | null }[];
}
const recorded: Recorded = { captures: [], identifies: [], queries: [] };
const seen = new Set<string>();

export class FakeAnalytics extends WorkerEntrypoint {
  override async fetch(req: Request) {
    const path = new URL(req.url).pathname;
    const auth = req.headers.get("authorization");
    if (path === "/__recorded") return Response.json(recorded);
    if (path === "/__reset") {
      recorded.captures.length = 0;
      recorded.identifies.length = 0;
      recorded.queries.length = 0;
      seen.clear();
      return Response.json({ ok: true });
    }
    const body = (await req.json()) as any;
    if (path === "/analytics/v1/capture") {
      // Like the real API: a repeated requestId is acknowledged but not recorded twice.
      if (!body.requestId || !seen.has(body.requestId)) recorded.captures.push({ ...body, auth });
      if (body.requestId) seen.add(body.requestId);
      return Response.json({ shard: 0, seq: recorded.captures.length });
    }
    if (path === "/analytics/v1/identify") {
      recorded.identifies.push({ ...body, auth });
      return Response.json({ op: "identify", written: 1 });
    }
    if (path === "/analytics/v1/query") {
      recorded.queries.push({ sql: body.sql, setup: body.setup ?? [], auth });
      const sql = String(body.sql);
      const rows = sql.includes("THEN 1 ELSE 0 END) orders")
        ? [{ visitors: 10, orders: 3, revenue: 21500, buyers: 2 }]
        : sql.includes("(SELECT count(*) FROM s4) d")
          ? [{ a: 9, b: 5, c: 3, d: 2 }]
          : sql.includes("product_purchased")
            ? [{ pid: "p-tent", units: 1, revenue: 21900 }]
            : [];
      return Response.json({ columns: [], rows, cuts: [{ shard: 0, watermark: 0, cut: 5, tailRows: 7 }], coldFiles: 2, identity: { overrides: 1, watermark: 3 }, ms: 4 });
    }
    return new Response("not found", { status: 404 });
  }
}

const fake = () => (exports as unknown as { FakeAnalytics: Fetcher }).FakeAnalytics;

export default {
  fetch: (req: Request, env: ShopEnv, ctx: ExecutionContext) => handler.fetch(req, { ...env, ANALYTICS: fake() }, ctx),
  queue: handler.queue as ExportedHandlerQueueHandler<ShopEnv>,
} satisfies ExportedHandler<ShopEnv>;
