/**
 * Storage-credential vending for the Iceberg REST catalog.
 *
 * Issuers are explicit: the catalog never falls back from a production issuer to
 * static keys. If the configured issuer cannot mint credentials, vending fails
 * closed (the load request gets 503; no credentials are returned).
 *
 *  - DevStaticIssuer: returns fixed keys (local RustFS / Miniflare only). Must be
 *    constructed with `devOnly: true` and refuses when `production` is claimed.
 *  - CloudflareR2TempCredentialIssuer: Cloudflare's R2 temporary access
 *    credentials API (verified against developers.cloudflare.com, 2026-11):
 *      POST https://api.cloudflare.com/client/v4/accounts/{account_id}/r2/temp-access-credentials
 *      Authorization: Bearer <API token>
 *      { bucket, parentAccessKeyId, permission | actions, ttlSeconds (<= 604800), prefixes?, objects? }
 *      → { success, errors, messages, result: { accessKeyId, secretAccessKey, sessionToken } }
 *    Credentials are bound to one bucket and cannot exceed the parent token.
 *    They cannot be revoked individually before expiry (only by revoking the
 *    parent token, which revokes all of them), so TTLs are kept short.
 *    Exercised here ONLY with local contract/fault tests against a mocked fetch.
 */

export type VendRole = "read" | "write" | "admin";

export interface VendRequest {
  /** Table location URI, e.g. s3://bucket/ns/table */
  location: string;
  role: VendRole;
  namespace: string;
  table: string;
}

export interface VendedCredentials {
  /** Iceberg REST `config` / `storage-credentials` properties. */
  config: Record<string, string>;
  /** When the credentials stop working (ms since epoch); null = never (dev only). */
  expiresAtMs: number | null;
  /** Key prefix the credentials are restricted to (null = whole bucket, dev only). */
  scope: string | null;
}

export interface CredentialIssuer {
  readonly kind: string;
  /** True only for issuers that mint short-lived, scoped credentials. */
  readonly productionGrade: boolean;
  issue(req: VendRequest): Promise<VendedCredentials>;
}

export class VendingError extends Error {
  override name = "VendingError";
}

/** Fixed keys for local emulators. Never production-grade; must be opted into explicitly. */
export class DevStaticIssuer implements CredentialIssuer {
  readonly kind = "dev-static";
  readonly productionGrade = false;
  constructor(private readonly o: { endpoint: string; accessKeyId: string; secretAccessKey: string; region?: string; devOnly: true; production?: boolean }) {
    if (o.devOnly !== true) throw new VendingError("DevStaticIssuer requires devOnly: true");
    if (o.production) throw new VendingError("DevStaticIssuer refuses to run in a production configuration");
  }
  async issue(): Promise<VendedCredentials> {
    return {
      config: { "s3.endpoint": this.o.endpoint, "s3.access-key-id": this.o.accessKeyId, "s3.secret-access-key": this.o.secretAccessKey, "s3.region": this.o.region ?? "auto", "s3.path-style-access": "true" },
      expiresAtMs: null,
      scope: null,
    };
  }
}

export interface R2TempOptions {
  accountId: string;
  /** Cloudflare API token allowed to create temporary credentials (a secret binding). */
  apiToken: string;
  bucket: string;
  /** Access key id of the parent R2 API token (needs Object Read & Write for write roles). */
  parentAccessKeyId: string;
  /** Map a table location URI to its key prefix inside `bucket` (must stay inside the bucket). */
  prefixFor: (location: string) => string;
  ttlSeconds?: number;
  fetch?: typeof fetch;
  now?: () => number;
  /** Override for tests; defaults to the public Cloudflare API. */
  apiBase?: string;
}

/** Least-privilege, table-scoped, short-lived R2 credentials. */
export class CloudflareR2TempCredentialIssuer implements CredentialIssuer {
  readonly kind = "cloudflare-r2-temp";
  readonly productionGrade = true;
  constructor(private readonly o: R2TempOptions) {
    for (const k of ["accountId", "apiToken", "bucket", "parentAccessKeyId"] as const) if (!o[k]) throw new VendingError(`R2 temp credentials: ${k} is required`);
    if (!/^[0-9a-f]{32}$/.test(o.accountId)) throw new VendingError("R2 temp credentials: accountId must be a 32-char hex id");
    const ttl = o.ttlSeconds ?? 900;
    if (!(ttl >= 60 && ttl <= 604_800)) throw new VendingError("R2 temp credentials: ttlSeconds must be within [60, 604800]");
  }

  async issue(req: VendRequest): Promise<VendedCredentials> {
    const prefix = this.o.prefixFor(req.location);
    if (!prefix || prefix.startsWith("/") || prefix.includes("..")) throw new VendingError(`location ${req.location} does not map to a key prefix in bucket ${this.o.bucket}`);
    const scoped = prefix.endsWith("/") ? prefix : `${prefix}/`;
    const ttlSeconds = this.o.ttlSeconds ?? 900;
    const body = {
      bucket: this.o.bucket,
      parentAccessKeyId: this.o.parentAccessKeyId,
      // read → object-read-only; write/admin → object-read-write. Never admin-* (bucket-level) permissions.
      permission: req.role === "read" ? "object-read-only" : "object-read-write",
      ttlSeconds,
      prefixes: [scoped],
    };
    const now = (this.o.now ?? Date.now)();
    const url = `${this.o.apiBase ?? "https://api.cloudflare.com/client/v4"}/accounts/${this.o.accountId}/r2/temp-access-credentials`;
    let r: Response;
    try {
      r = await (this.o.fetch ?? fetch)(url, { method: "POST", headers: { authorization: `Bearer ${this.o.apiToken}`, "content-type": "application/json" }, body: JSON.stringify(body) });
    } catch (x) {
      throw new VendingError(`R2 temp credentials request failed: ${String((x as Error)?.message ?? x)}`);
    }
    let j: { success?: boolean; errors?: { code?: number; message?: string }[]; result?: { accessKeyId?: string; secretAccessKey?: string; sessionToken?: string } };
    try {
      j = (await r.json()) as typeof j;
    } catch {
      throw new VendingError(`R2 temp credentials: non-JSON response (HTTP ${r.status})`);
    }
    const res = j.result;
    if (!r.ok || j.success !== true || !res?.accessKeyId || !res.secretAccessKey || !res.sessionToken)
      throw new VendingError(`R2 temp credentials refused (HTTP ${r.status}): ${(j.errors ?? []).map((e) => `${e.code ?? ""} ${e.message ?? ""}`.trim()).join("; ") || "incomplete result"}`);
    return {
      config: {
        "s3.endpoint": `https://${this.o.accountId}.r2.cloudflarestorage.com`,
        "s3.access-key-id": res.accessKeyId,
        "s3.secret-access-key": res.secretAccessKey,
        "s3.session-token": res.sessionToken,
        "s3.region": "auto",
        "s3.session-token-expires-at-ms": String(now + ttlSeconds * 1000),
      },
      expiresAtMs: now + ttlSeconds * 1000,
      scope: `${this.o.bucket}/${scoped}`,
    };
  }
}
