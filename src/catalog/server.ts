/**
 * Node host for the hand-rolled Iceberg REST catalog (local Docker stack).
 * Storage = the same S3 endpoint as the table data. The Cloudflare host is src/catalog/worker.ts.
 *
 * Env: CATALOG_PORT, S3_ENDPOINT, S3_KEY, S3_SECRET,
 *      CATALOG_AUTH_SECRET + CATALOG_CLIENTS="id:secret:role,..." to require OAuth2 bearer tokens,
 *      CATALOG_VEND=1 to answer X-Iceberg-Access-Delegation: vended-credentials.
 */
import { createServer } from "node:http";
import { S3Store } from "../core/s3store.ts";
import { CountingStore } from "../core/store.ts";
import { type HandlerOptions, handleCatalogRequest, IcebergCatalog, type Role } from "./core.ts";

const endpoint = process.env.S3_ENDPOINT ?? "http://127.0.0.1:19010";
const key = process.env.S3_KEY ?? "slatelocal";
const secret = process.env.S3_SECRET ?? "slatelocalsecret";
const store = new CountingStore(new S3Store({ endpoint, bucket: "warehouse", accessKeyId: key, secretAccessKey: secret }));
await (store.inner as S3Store).ensureBucket();
const cat = new IcebergCatalog(store, { warehouse: "s3://warehouse", keyFor: (uri) => uri.replace(/^s3:\/\/warehouse\//, "") });

const opts: HandlerOptions = {};
if (process.env.CATALOG_AUTH_SECRET) {
  const clients: NonNullable<HandlerOptions["auth"]>["clients"] = {};
  for (const c of (process.env.CATALOG_CLIENTS ?? "").split(",").filter(Boolean)) {
    const [id, s, role] = c.split(":");
    clients[id!] = { secret: s!, role: (role ?? "read") as Role };
  }
  opts.auth = { secret: process.env.CATALOG_AUTH_SECRET, clients };
}
if (process.env.CATALOG_VEND === "1")
  // Local "vending": hands out the configured store keys. On Cloudflare the same hook
  // must mint short-lived R2 credentials scoped to the table prefix (see worker.ts).
  opts.vend = { credentialsFor: () => ({ "s3.endpoint": endpoint, "s3.access-key-id": key, "s3.secret-access-key": secret, "s3.path-style-access": "true", "s3.region": "us-east-1" }) };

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
}).listen(Number(process.env.CATALOG_PORT ?? 8181), "0.0.0.0", () => console.log(`slate iceberg catalog on :${process.env.CATALOG_PORT ?? 8181} → ${endpoint} auth=${!!opts.auth} vend=${!!opts.vend}`));
