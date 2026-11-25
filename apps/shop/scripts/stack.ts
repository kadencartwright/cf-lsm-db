/**
 * Local stacks for the shop demo (all emulated, nothing remote):
 *  - the product-analytics stack (apps/product-analytics-poc) with the Rust
 *    lake-compute container for queries, and two tokens for the shop (write, read);
 *  - the shop stack (API + Foldkit storefront), configured to report to it.
 */
import { randomBytes } from "node:crypto";
import { resolve } from "node:path";
import { exec, type Fixture, fixture, freePort } from "@slate/lsm-r2-db/dev-tools";
import { Console, Effect } from "effect";

const appsDir = resolve(import.meta.dirname, "../..");
const token = (p: string) => `${p}-${randomBytes(12).toString("hex")}`;

export interface AnalyticsStack {
  fixture: Fixture;
  url: string;
  team: number;
  writeToken: string;
  readToken: string;
  /** The self-serve insights (BI) app for the same team. */
  biUrl: string;
}

/** The analytics stack + its lake-compute container (removed when the scope closes). */
export const analyticsStack = (o: { instance: string; compute?: boolean; port?: number; biPort?: number }) =>
  Effect.gen(function* () {
    const biPort = o.biPort ?? (yield* freePort);
    const biRead = token("bi-r");
    const biWrite = token("bi-w");
    const compute = o.compute ?? true;
    const computePort = yield* freePort;
    const gatewayKey = token("gw");
    const computeToken = token("ct");
    const writeToken = token("shop-w");
    const readToken = token("shop-r");
    const f = yield* fixture({
      instance: o.instance,
      port: o.port,
      cwd: resolve(appsDir, "product-analytics-poc"),
      workerName: "slate-analytics",
      config: { flushBytes: 256 * 1024, idleFlushMs: 1000, l0CompactTrigger: 4 },
      env: {
        ANALYTICS_TAIL_EVICTION: "1",
        EXPORT_IDLE_MS: "1000",
        EXPORT_TUNING: JSON.stringify({ maxSeqs: 2000 }),
        IDENTITY_IDLE_MS: "500",
        BI_TEAM: "1",
        BI_READ_TOKEN: biRead,
        BI_WRITE_TOKEN: biWrite,
        BI_PORT: String(biPort),
        ...(compute ? { LAKE_COMPUTE_URL: `http://127.0.0.1:${computePort}`, LAKE_COMPUTE_TOKEN: computeToken, LAKE_GATEWAY_KEY: gatewayKey, COMPACT_INTERVAL_MS: "600000" } : {}),
      },
      tokens: { "shop-writer": { token: writeToken, role: "write" }, "shop-reader": { token: readToken, role: "read" }, "bi-reader": { token: biRead, role: "read" }, "bi-writer": { token: biWrite, role: "write" } },
    });
    if (compute) {
      const name = `slate-shop-compute-${o.instance}`;
      yield* exec("docker", ["rm", "-f", name], { okCodes: [0, 1] });
      // Host network: the container reaches this machine's alchemy dev (the Worker's dev-only S3 gateway).
      yield* exec("docker", ["run", "-d", "--name", name, "--network", "host", "--cpus", "2", "--memory", "4g", "-e", `PORT=${computePort}`, "-e", `COMPUTE_TOKEN=${computeToken}`, "-e", `S3_ENDPOINT=${f.url}/__lake-s3`, "-e", `S3_ACCESS_KEY_ID=${gatewayKey}`, "-e", "S3_SECRET_ACCESS_KEY=unused", "-e", "MEMORY_LIMIT_MB=3072", "slate-lake-compute:local"]);
      yield* Effect.addFinalizer(() => Effect.ignore(exec("docker", ["rm", "-f", name])));
    }
    const biUrl = `http://127.0.0.1:${biPort}`;
    yield* Console.error(`analytics: ${f.url}${compute ? ` (lake-compute :${computePort})` : ""}  insights app: ${biUrl}`);
    return { fixture: f, url: f.url, team: 1, writeToken, readToken, biUrl } satisfies AnalyticsStack;
  });

/** The shop stack (API + storefront). `analytics` null: the shop runs without reporting. */
export const shopStack = (o: { instance: string; analytics: AnalyticsStack | null; backfill?: boolean; port?: number; webPort?: number }) =>
  Effect.gen(function* () {
    const port = o.port ?? (yield* freePort);
    const webPort = o.webPort ?? (yield* freePort);
    const f = yield* fixture({
      instance: o.instance,
      port,
      cwd: resolve(appsDir, "shop"),
      workerName: "slate-shop-api",
      config: { flushBytes: 256 * 1024, idleFlushMs: 1000 },
      env: {
        SHOP_WEB_PORT: String(webPort),
        SHOP_BACKFILL: o.backfill ? "1" : "0",
        ...(o.analytics ? { ANALYTICS_URL: o.analytics.url, ANALYTICS_TEAM: String(o.analytics.team), ANALYTICS_WRITE_TOKEN: o.analytics.writeToken, ANALYTICS_READ_TOKEN: o.analytics.readToken } : {}),
      },
    });
    const webUrl = `http://127.0.0.1:${webPort}`;
    yield* Console.error(`shop api: ${f.url}  storefront: ${webUrl}`);
    return { fixture: f, apiUrl: f.url, webUrl };
  });
