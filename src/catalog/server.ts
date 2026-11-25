/**
 * Node host for the hand-rolled Iceberg REST catalog (local stack). Storage =
 * the same S3 endpoint as the table data. The Cloudflare host is src/catalog/worker.ts.
 *   CATALOG_PORT=8181 S3_ENDPOINT=http://rustfs:9000 node --import tsx src/catalog/server.ts
 */
import { createServer } from "node:http";
import { S3Store } from "../core/s3store.ts";
import { CountingStore } from "../core/store.ts";
import { handleCatalogRequest, IcebergCatalog } from "./core.ts";

const endpoint = process.env.S3_ENDPOINT ?? "http://127.0.0.1:19010";
const store = new CountingStore(new S3Store({ endpoint, bucket: "warehouse", accessKeyId: process.env.S3_KEY ?? "slatelocal", secretAccessKey: process.env.S3_SECRET ?? "slatelocalsecret" }));
await (store.inner as S3Store).ensureBucket();
const cat = new IcebergCatalog(store, { warehouse: "s3://warehouse", keyFor: (uri) => uri.replace(/^s3:\/\/warehouse\//, "") });

createServer(async (req, res) => {
  const chunks: Buffer[] = [];
  for await (const c of req) chunks.push(c as Buffer);
  if (req.url === "/__stats") {
    res.writeHead(200, { "content-type": "application/json" });
    return res.end(JSON.stringify({ catalog: cat.stats, s3: store.counts }));
  }
  const r = await handleCatalogRequest(cat, new Request(`http://catalog${req.url}`, { method: req.method, headers: req.headers as Record<string, string>, body: chunks.length && req.method !== "GET" && req.method !== "HEAD" ? Buffer.concat(chunks) : undefined }));
  res.writeHead(r.status, Object.fromEntries(r.headers));
  res.end(r.status === 204 ? undefined : Buffer.from(await r.arrayBuffer()));
}).listen(Number(process.env.CATALOG_PORT ?? 8181), "0.0.0.0", () => console.log(`slate iceberg catalog on :${process.env.CATALOG_PORT ?? 8181} → ${endpoint}`));
