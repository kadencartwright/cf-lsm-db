/**
 * Node host for the hand-rolled Iceberg REST catalog (local Docker stack).
 * Storage = the same S3 endpoint as the table data. The Cloudflare host is src/catalog/worker.ts.
 *
 * Env: CATALOG_PORT, S3_ENDPOINT, S3_KEY, S3_SECRET, plus the catalog variables
 *      documented in ./config.ts (auth clients, explicit credential-vending mode).
 */
import { createServer } from "node:http";
import { NodeHttpServer, NodeRuntime } from "@effect/platform-node";
import { countingStore } from "@slate/lsm-r2-db";
import { s3Store } from "@slate/lsm-r2-db/adapters/s3";
import { Console, Effect, Layer } from "effect";
import { FetchHttpClient, HttpServer, HttpServerRequest, HttpServerResponse } from "effect/http";
import { catalogOptionsFromEnv } from "./config.ts";
import { handleCatalogRequest, IcebergCatalog } from "./core.ts";

const port = Number(process.env.CATALOG_PORT ?? 8181);
const endpoint = process.env.S3_ENDPOINT ?? "http://127.0.0.1:19010";

const app = Effect.gen(function* () {
  const s3 = yield* s3Store({ endpoint, bucket: "warehouse", accessKeyId: process.env.S3_KEY ?? "slatelocal", secretAccessKey: process.env.S3_SECRET ?? "slatelocalsecret" });
  yield* s3.ensureBucket();
  const store = countingStore(s3);
  const cat = new IcebergCatalog(store, { warehouse: "s3://warehouse", keyFor: (uri) => uri.replace(/^s3:\/\/warehouse\//, "") });
  const opts = yield* catalogOptionsFromEnv(process.env, store, { prefixFor: (loc) => (loc.startsWith("s3://warehouse/") ? loc.slice("s3://warehouse/".length) : "") });
  if (opts.vendUnavailable && process.env.CATALOG_VEND_MODE) yield* Console.error(`credential vending disabled (fail closed): ${opts.vendUnavailable}`);
  yield* Console.log(`slate iceberg catalog on :${port} → ${endpoint} auth=${!!opts.auth} vend=${opts.vend?.issuer.kind ?? "none"}`);
  return Effect.gen(function* () {
    const req = yield* HttpServerRequest.HttpServerRequest;
    if (req.url === "/__stats") return HttpServerResponse.jsonUnsafe({ catalog: cat.stats, s3: store.counts });
    const web = yield* HttpServerRequest.toWeb(req);
    return HttpServerResponse.fromWeb(yield* handleCatalogRequest(cat, web, opts));
  });
});

const ServerLive = Layer.unwrap(Effect.map(app, (handler) => HttpServer.serve(handler))).pipe(
  Layer.provide(NodeHttpServer.layer(createServer, { port, host: "0.0.0.0" })),
  Layer.provide(FetchHttpClient.layer),
);

NodeRuntime.runMain(Layer.launch(ServerLive));
