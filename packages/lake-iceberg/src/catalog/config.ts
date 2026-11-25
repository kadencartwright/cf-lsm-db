/**
 * Catalog host configuration from environment variables (shared by the Worker/DO
 * host and the Node host). Credential vending is explicit and fails closed:
 *
 *   CATALOG_VEND_MODE=none (default)          no vending
 *   CATALOG_VEND_MODE=dev-static              fixed local keys; requires CATALOG_DEV_ONLY=1
 *       CATALOG_VEND_S3_ENDPOINT, CATALOG_VEND_ACCESS_KEY_ID, CATALOG_VEND_SECRET_ACCESS_KEY
 *   CATALOG_VEND_MODE=cloudflare-r2-temp      short-lived, table-scoped R2 credentials
 *       CATALOG_R2_ACCOUNT_ID, CATALOG_R2_API_TOKEN (secret), CATALOG_R2_BUCKET,
 *       CATALOG_R2_PARENT_ACCESS_KEY_ID, CATALOG_R2_TTL_SECONDS (default 900)
 *
 * A misconfigured mode never falls back to another one: vended-credential
 * requests then get 503 with the reason.
 */
import type { ObjectStoreShape } from "@slate/lsm-r2-db";
import { Effect } from "effect";
import type { HttpClient } from "effect/http";
import { type ClientConfig, type HandlerOptions, Revocations, type Role } from "./core.ts";
import { CloudflareR2TempCredentialIssuer, type CredentialIssuer, DevStaticIssuer, VendingError } from "./credentials.ts";

export interface CatalogEnvVars {
  CATALOG_AUTH_SECRET?: string;
  /** "id:secret:role[:ns1|ns2],..." */
  CATALOG_CLIENTS?: string;
  CATALOG_VEND_MODE?: string;
  CATALOG_DEV_ONLY?: string;
  CATALOG_VEND_S3_ENDPOINT?: string;
  CATALOG_VEND_ACCESS_KEY_ID?: string;
  CATALOG_VEND_SECRET_ACCESS_KEY?: string;
  CATALOG_R2_ACCOUNT_ID?: string;
  CATALOG_R2_API_TOKEN?: string;
  CATALOG_R2_BUCKET?: string;
  CATALOG_R2_PARENT_ACCESS_KEY_ID?: string;
  CATALOG_R2_TTL_SECONDS?: string;
}

export function parseClients(spec: string | undefined): Record<string, ClientConfig> {
  const clients: Record<string, ClientConfig> = {};
  for (const c of (spec ?? "").split(",").filter(Boolean)) {
    const [id, secret, role, ns] = c.split(":");
    if (!id || !secret) throw new Error(`bad CATALOG_CLIENTS entry ${id}`);
    const r = (role ?? "read") as Role;
    if (!["read", "write", "admin"].includes(r)) throw new Error(`bad role for client ${id}`);
    clients[id] = { secret, role: r, ...(ns ? { namespaces: ns.split("|") } : {}) };
  }
  return clients;
}

/**
 * Catalog handler options from environment variables. Misconfigured vending
 * never fails the catalog: it sets `vendUnavailable`, and vended-credential
 * requests then fail closed.
 */
export function catalogOptionsFromEnv(env: CatalogEnvVars, store: ObjectStoreShape, o: { prefixFor: (location: string) => string }): Effect.Effect<HandlerOptions, never, HttpClient.HttpClient> {
  return Effect.gen(function* () {
    const opts: HandlerOptions = {};
    if (env.CATALOG_AUTH_SECRET) {
      opts.auth = { secret: env.CATALOG_AUTH_SECRET, clients: parseClients(env.CATALOG_CLIENTS) };
      opts.revocations = new Revocations(store);
    }
    const mode = env.CATALOG_VEND_MODE ?? "none";
    const issuer: Effect.Effect<CredentialIssuer | null, VendingError, HttpClient.HttpClient> =
      mode === "none"
        ? Effect.succeed(null)
        : mode === "dev-static"
          ? env.CATALOG_DEV_ONLY !== "1"
            ? Effect.fail(new VendingError({ message: "dev-static vending requires CATALOG_DEV_ONLY=1" }))
            : !env.CATALOG_VEND_S3_ENDPOINT || !env.CATALOG_VEND_ACCESS_KEY_ID || !env.CATALOG_VEND_SECRET_ACCESS_KEY
              ? Effect.fail(new VendingError({ message: "dev-static vending needs CATALOG_VEND_S3_ENDPOINT/ACCESS_KEY_ID/SECRET_ACCESS_KEY" }))
              : DevStaticIssuer.make({ endpoint: env.CATALOG_VEND_S3_ENDPOINT, accessKeyId: env.CATALOG_VEND_ACCESS_KEY_ID, secretAccessKey: env.CATALOG_VEND_SECRET_ACCESS_KEY, devOnly: true })
          : mode === "cloudflare-r2-temp"
            ? CloudflareR2TempCredentialIssuer.make({
                accountId: env.CATALOG_R2_ACCOUNT_ID ?? "",
                apiToken: env.CATALOG_R2_API_TOKEN ?? "",
                bucket: env.CATALOG_R2_BUCKET ?? "",
                parentAccessKeyId: env.CATALOG_R2_PARENT_ACCESS_KEY_ID ?? "",
                ttlSeconds: env.CATALOG_R2_TTL_SECONDS ? Number(env.CATALOG_R2_TTL_SECONDS) : undefined,
                prefixFor: o.prefixFor,
              })
            : Effect.fail(new VendingError({ message: `unknown CATALOG_VEND_MODE ${mode}` }));
    const r = yield* Effect.result(issuer);
    if (r._tag === "Failure") opts.vendUnavailable = r.failure.message;
    else if (r.success) opts.vend = { issuer: r.success };
    return opts;
  });
}
