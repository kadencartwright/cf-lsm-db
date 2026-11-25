/**
 * Node host for the hand-rolled Iceberg REST catalog (local Docker stack).
 * Storage = the same S3 endpoint as the table data. The Cloudflare host is src/catalog/worker.ts.
 *
 * Env: CATALOG_PORT, S3_ENDPOINT, S3_KEY, S3_SECRET, plus the catalog variables
 *      documented in ./config.ts (auth clients, explicit credential-vending mode).
 */
import { createServer } from "node:http";
import { CountingStore } from "@slate/lsm-r2-db";
import { S3Store } from "@slate/lsm-r2-db/adapters/s3";
import { catalogOptionsFromEnv } from "./config.ts";
import { handleCatalogRequest, IcebergCatalog } from "./core.ts";

const endpoint = process.env.S3_ENDPOINT ?? "http://127.0.0.1:19010";
const key = process.env.S3_KEY ?? "slatelocal";
const secret = process.env.S3_SECRET ?? "slatelocalsecret";
const store = new CountingStore(new S3Store({ endpoint, bucket: "warehouse", accessKeyId: key, secretAccessKey: secret }));
await (store.inner as S3Store).ensureBucket();
const cat = new IcebergCatalog(store, { warehouse: "s3://warehouse", keyFor: (uri) => uri.replace(/^s3:\/\/warehouse\//, "") });

const opts = catalogOptionsFromEnv(process.env, store, { prefixFor: (loc) => (loc.startsWith("s3://warehouse/") ? loc.slice("s3://warehouse/".length) : "") });
if (opts.vendUnavailable && process.env.CATALOG_VEND_MODE) console.error(`credential vending disabled (fail closed): ${opts.vendUnavailable}`);

createServer(async (req, res) => {
  const chunks: Buffer[] = [];
  for await (const c of req) chunks.push(c as Buffer);
  if (req.url === "/__stats") {
    res.writeHead(200, { "content-type": "application/json" });
    return res.end(JSON.stringify({ catalog: cat.stats, s3: store.counts }));
  }
  const hasBody = chunks.length && req.method !== "GET" && req.method !== "HEAD";
  const r = await handleCatalogRequest(cat, new Request(`http://catalog${req.url}`, { method: req.method, headers: req.headers as Record<string, string>, body: hasBody ? Buffer.concat(chunks) : undefined }), opts);
  res.writeHead(r.status, Object.fromEntries(r.headers));
  res.end(r.status === 204 ? undefined : Buffer.from(await r.arrayBuffer()));
}).listen(Number(process.env.CATALOG_PORT ?? 8181), "0.0.0.0", () => console.log(`slate iceberg catalog on :${process.env.CATALOG_PORT ?? 8181} → ${endpoint} auth=${!!opts.auth} vend=${opts.vend?.issuer.kind ?? "none"}`));
