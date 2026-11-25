/** Test-only Worker: hosts the catalog Durable Objects at /iceberg (no DB, no application). */
import { Effect } from "effect";
import { type CatalogEnv, IcebergCatalogDO, routeCatalog } from "../src/catalog/worker.ts";
export { IcebergCatalogDO };
export default {
  fetch(req: Request, env: CatalogEnv) {
    if (new URL(req.url).pathname.startsWith("/iceberg/")) return Effect.runPromise(routeCatalog(req, env));
    return new Response("not found", { status: 404 });
  },
} satisfies ExportedHandler<CatalogEnv>;
