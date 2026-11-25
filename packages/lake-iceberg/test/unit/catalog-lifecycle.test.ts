/**
 * Catalog lifecycle: fenced pointer-history reclamation, snapshot expiry and
 * file cleanup (refs, query leases, concurrent writes, orphans), transactional
 * create, auth revocation / namespace scope, and credential vending (contract
 * tests against a mocked Cloudflare API; nothing remote is ever called).
 */
import { MemStore } from "@slate/lsm-r2-db";
import { FaultStore, gate } from "@slate/lsm-r2-db/testing";
import { describe, expect, it } from "vitest";
import { catalogOptionsFromEnv } from "../../src/catalog/config.ts";
import { handleCatalogRequest, type HandlerOptions, IcebergCatalog } from "../../src/catalog/core.ts";
import { CloudflareR2TempCredentialIssuer, DevStaticIssuer, VendingError } from "../../src/catalog/credentials.ts";
import { IcebergAppender } from "../../src/iceberg.ts";
import { RestCatalogClient } from "../../src/rest.ts";
import { METRICS_SCHEMA, METRICS_SPEC, metricColumns, metrics } from "../support/rows.ts";

const keyFor = (u: string) => u.replace("s3://wh/", "");
class Clock {
  t = 1_800_000_000_000;
  now = () => this.t;
}

function setup(o: { store?: MemStore | FaultStore; clock?: Clock; opts?: HandlerOptions; fetchHook?: (url: string, init?: RequestInit) => Promise<void> } = {}) {
  const clock = o.clock ?? new Clock();
  const mem = new MemStore(clock.now);
  const store = o.store ?? mem;
  const cat = new IcebergCatalog(store, { warehouse: "s3://wh", keyFor, now: clock.now, pointerRetainMs: 60_000, clockSkewMs: 100 });
  const fetcher = (async (url: string, init?: RequestInit) => {
    await o.fetchHook?.(url, init);
    return handleCatalogRequest(cat, new Request(url, init), o.opts);
  }) as typeof fetch;
  const client = new RestCatalogClient("http://cat", undefined, fetcher);
  return { clock, mem, store, cat, client };
}

async function table(client: RestCatalogClient, name = "m") {
  await client.ensureNamespace("a");
  await client.createTable("a", { name, schema: METRICS_SCHEMA, "partition-spec": METRICS_SPEC });
}
const rows = (from: number, n: number, seed: number) => metricColumns([...metrics(n, seed, 3)].map((r, i) => ({ ...r, _shard: 0, _seq: from + i })));
const snapIds = async (client: RestCatalogClient) => (await client.loadTable("a", "m"))!.metadata.snapshots.map((s: any) => String(s["snapshot-id"]));

describe("pointer history reclamation (fenced floor)", () => {
  it("reclaims pointers below the head after the retention window; the table keeps working", async () => {
    const { clock, mem, cat, client } = setup();
    await table(client);
    const app = new IcebergAppender(mem, keyFor, client, "a", "m");
    for (let i = 0; i < 6; i++) await app.append(rows(i * 10 + 1, 10, i));
    const ptrs = () => [...mem.objects.keys()].filter((k) => k.startsWith("catalog/t/a/m/v/"));
    expect(ptrs().length).toBe(7);
    expect((await cat.reclaimPointers("t", "a", "m")).skipped).toBe("history-too-young");
    clock.t += 120_000;
    const r = await cat.reclaimPointers("t", "a", "m");
    expect(r).toMatchObject({ floor: 7, deleted: 6 });
    expect(ptrs()).toEqual(["catalog/t/a/m/v/0000000000000007"]);
    // A fresh catalog instance (no caches) loads and commits normally.
    const fresh = new IcebergCatalog(mem, { warehouse: "s3://wh", keyFor, now: clock.now, pointerRetainMs: 60_000 });
    expect((await fresh.load("t", "a", "m")).metadata.snapshots.length).toBe(6);
    await app.append(rows(61, 10, 9));
    expect((await client.loadTable("a", "m"))!.metadata.snapshots.length).toBe(7);
  });

  it("a stalled publisher whose version was reclaimed is fenced (409), never a silent commit", async () => {
    const clock = new Clock();
    const mem = new MemStore(clock.now);
    const fs = new FaultStore(mem);
    const a = setup({ store: fs, clock });
    const b = new IcebergCatalog(mem, { warehouse: "s3://wh", keyFor, now: clock.now, pointerRetainMs: 60_000, clockSkewMs: 100 });
    await table(a.client);
    const g = gate();
    let paused = false;
    fs.add({ op: "putIfAbsent", keyIncludes: "catalog/t/a/m/v/0000000000000002", phase: "before", action: "pause", gate: g.promise, onFire: () => (paused = true) });
    const snap = (id: number, parent: number | null) => ({
      requirements: [{ type: "assert-ref-snapshot-id", ref: "main", "snapshot-id": parent }],
      updates: [{ action: "add-snapshot", snapshot: { "snapshot-id": id, "sequence-number": id, ...(parent ? { "parent-snapshot-id": parent } : {}), "timestamp-ms": 1, "manifest-list": `s3://wh/x/${id}.avro`, summary: { operation: "append" }, "schema-id": 0 } }, { action: "set-snapshot-ref", "ref-name": "main", type: "branch", "snapshot-id": id }],
    });
    const stale = a.cat.commit("t", "a", "m", snap(1, null));
    stale.catch(() => undefined);
    while (!paused) await new Promise((r) => setTimeout(r, 1));
    // Meanwhile another catalog host commits v2..v4 and, much later, reclaims history below v4.
    await b.commit("t", "a", "m", snap(1, null));
    await b.commit("t", "a", "m", snap(2, 1));
    await b.commit("t", "a", "m", snap(3, 2));
    clock.t += 120_000;
    expect((await b.reclaimPointers("t", "a", "m")).floor).toBe(4);
    expect(await mem.head("catalog/t/a/m/v/0000000000000002")).toBeNull();
    g.release(); // the stalled create now succeeds on the reclaimed slot...
    await expect(stale).rejects.toMatchObject({ status: 409 }); // ...but the floor check refuses it
    expect(a.cat.stats.staleFenced).toBe(1);
    expect((await b.load("t", "a", "m")).metadata["current-snapshot-id"]).toBe(3);
    clock.t += 120_000;
    await b.commit("t", "a", "m", snap(4, 3));
    clock.t += 120_000;
    await b.reclaimPointers("t", "a", "m");
    expect(await mem.head("catalog/t/a/m/v/0000000000000002")).toBeNull(); // garbage slot reclaimed
  });

  it("never reclaims while a transaction is undecided or a rename is in flight", async () => {
    const { clock, mem, cat, client } = setup();
    await table(client);
    const app = new IcebergAppender(mem, keyFor, client, "a", "m");
    await app.append(rows(1, 10, 1));
    await app.append(rows(11, 10, 2));
    clock.t += 120_000;
    await mem.putIfAbsent("catalog/rename/t/a/m.json", new TextEncoder().encode(JSON.stringify({ id: "x", from: { ns: "a", name: "z", v: 1 }, to: { ns: "a", name: "m" }, metadataLocation: "s3://wh/none", ts: clock.t })));
    expect((await cat.reclaimPointers("t", "a", "m")).skipped).toBe("rename-intent");
  });
});

describe("snapshot expiry and file cleanup", () => {
  it("keeps refs, leased and young snapshots; deletes only files unreachable from every retained snapshot", async () => {
    const { clock, mem, cat, client } = setup();
    await table(client);
    const app = new IcebergAppender(mem, keyFor, client, "a", "m");
    await app.append(rows(1, 300, 1)); // S1
    await app.append(rows(301, 300, 2)); // S2
    const [, s2] = await snapIds(client);
    await client.commitTable("a", "m", { requirements: [], updates: [{ action: "set-snapshot-ref", "ref-name": "audit", type: "tag", "snapshot-id": Number(s2) }] });
    await app.append(rows(601, 300, 3)); // S3
    // Compaction: replace every live file with clustered files (same rows).
    const md = (await client.loadTable("a", "m"))!.metadata;
    const live = await app.liveFiles(md);
    const all = rows(1, 900, 0); // placeholder shape
    void all;
    const merged = { ...rows(1, 300, 1) };
    for (const [k, v] of Object.entries(rows(301, 300, 2))) (merged as any)[k] = [...(merged as any)[k], ...v];
    for (const [k, v] of Object.entries(rows(601, 300, 3))) (merged as any)[k] = [...(merged as any)[k], ...v];
    const rw = await app.rewrite(live.map((f) => f.path), merged, { sortBy: ["tenant", "ts"], maxRowsPerFile: 1000 });
    expect(rw).toMatchObject({ status: "committed", rows: 900, removed: live.length });
    const s3Files = new Set(live.map((f) => keyFor(f.path)));
    // An orphan from a crashed writer (old) and an in-flight write (young).
    await mem.put("a/m/data/day=2026-09-21/orphan-old.parquet", new Uint8Array(10));
    clock.t += 3_600_000;
    await mem.put("a/m/data/day=2026-09-21/inflight-young.parquet", new Uint8Array(10));
    // A query pins the current snapshot.
    const lease = await cat.acquireQueryLease("a", "m", 600_000);
    await app.append(rows(901, 100, 4)); // S5 (concurrent write after the lease)
    clock.t += 1;
    const e1 = await cat.expireSnapshots("a", "m", { maxSnapshotAgeMs: 0, minSnapshotsToKeep: 1 });
    const kept = new Set(await snapIds(client));
    expect(kept.has(s2!)).toBe(true); // tag
    expect(kept.has(String(lease.snapshotId))).toBe(true); // query lease
    expect(e1.expired).toBe(2); // S1, S3
    const c1 = await cat.removeUnreachableFiles("a", "m", 30 * 60_000);
    expect(await mem.head("a/m/data/day=2026-09-21/orphan-old.parquet")).toBeNull();
    expect(await mem.head("a/m/data/day=2026-09-21/inflight-young.parquet")).not.toBeNull();
    // Files of S1/S2 are still reachable through the tag; S3's own files are not.
    const s2Live = await app.liveFiles({ ...(await client.loadTable("a", "m"))!.metadata, "current-snapshot-id": Number(s2) });
    for (const f of s2Live) expect(await mem.head(keyFor(f.path))).not.toBeNull();
    const s3Only = [...s3Files].filter((k) => !s2Live.some((f) => keyFor(f.path) === k));
    expect(s3Only.length).toBeGreaterThan(0);
    for (const k of s3Only) expect(await mem.head(k)).toBeNull();
    expect(c1.deleted).toBeGreaterThan(s3Only.length);
    // Every file of the current snapshot exists, and the row count is intact.
    const cur = (await client.loadTable("a", "m"))!.metadata;
    const curFiles = await app.liveFiles(cur);
    for (const f of curFiles) expect(await mem.head(keyFor(f.path))).not.toBeNull();
    expect(curFiles.reduce((a, f) => a + f.records, 0)).toBe(1000);
    // Drop the tag and the lease: the remaining old snapshots and their files go.
    await client.commitTable("a", "m", { requirements: [], updates: [{ action: "remove-snapshot-ref", "ref-name": "audit" }] });
    await cat.releaseQueryLease("a", "m", lease.id);
    clock.t += 1;
    expect((await cat.expireSnapshots("a", "m", { maxSnapshotAgeMs: 0, minSnapshotsToKeep: 1 })).expired).toBe(2);
    await cat.removeUnreachableFiles("a", "m", 30 * 60_000);
    for (const f of s2Live) expect(await mem.head(keyFor(f.path))).toBeNull();
    for (const f of await app.liveFiles((await client.loadTable("a", "m"))!.metadata)) expect(await mem.head(keyFor(f.path))).not.toBeNull();
  });

  it("an append in flight during cleanup keeps its files (grace) and commits intact", async () => {
    let hold: ReturnType<typeof gate> | null = null;
    let waiting = false;
    const s = setup({
      fetchHook: async (url, init) => {
        if (hold && init?.method === "POST" && url.endsWith("/tables/m")) {
          waiting = true;
          await hold.promise;
        }
      },
    });
    await table(s.client);
    const app = new IcebergAppender(s.mem, keyFor, s.client, "a", "m");
    await app.append(rows(1, 200, 1));
    hold = gate();
    const p = app.append(rows(201, 200, 2));
    while (!waiting) await new Promise((r) => setTimeout(r, 1));
    s.clock.t += 60_000;
    await s.cat.expireSnapshots("a", "m", { maxSnapshotAgeMs: 0 });
    const r = await s.cat.removeUnreachableFiles("a", "m", 10 * 60_000);
    expect(r.deleted).toBe(0);
    hold.release();
    hold = null;
    expect((await p).status).toBe("committed");
    const files = await app.liveFiles((await s.client.loadTable("a", "m"))!.metadata);
    for (const f of files) expect(await s.mem.head(keyFor(f.path))).not.toBeNull();
    expect(files.reduce((a, f) => a + f.records, 0)).toBe(400);
  });
});

describe("transactional create", () => {
  it("assert-create commit creates the table atomically with all updates; a second one conflicts", async () => {
    const { client } = setup();
    await client.ensureNamespace("a");
    const body = {
      requirements: [{ type: "assert-create" }],
      updates: [
        { action: "assign-uuid", uuid: "7f1c0a7e-0000-4000-8000-000000000001" },
        { action: "upgrade-format-version", "format-version": 2 },
        { action: "add-schema", schema: METRICS_SCHEMA, "last-column-id": 7 },
        { action: "set-current-schema", "schema-id": -1 },
        { action: "add-spec", spec: { "spec-id": 0, fields: METRICS_SPEC.fields } },
        { action: "set-default-spec", "spec-id": -1 },
        { action: "set-properties", updates: { owner: "test" } },
      ],
    };
    const r = await client.commitTable("a", "t2", body);
    expect(r.status).toBe(200);
    const t = (await client.loadTable("a", "t2"))!.metadata;
    expect(t["table-uuid"]).toBe("7f1c0a7e-0000-4000-8000-000000000001");
    expect(t.schemas[0].fields.length).toBe(7);
    expect(t["partition-specs"].find((s: any) => s["spec-id"] === t["default-spec-id"]).fields[0].transform).toBe("day");
    expect(t.properties.owner).toBe("test");
    expect((await client.commitTable("a", "t2", body)).status).toBe(409);
  });
});

describe("auth: revocation and namespace scope", () => {
  const tokenFor = async (call: (m: string, p: string, b?: unknown, h?: Record<string, string>) => Promise<any>, id: string, secret: string) =>
    (await call("POST", "/oauth/tokens", new URLSearchParams({ grant_type: "client_credentials", client_id: id, client_secret: secret }).toString(), { "content-type": "application/x-www-form-urlencoded" })).body.access_token as string;
  function authed() {
    const clock = new Clock();
    const mem = new MemStore(clock.now);
    const opts = catalogOptionsFromEnv({ CATALOG_AUTH_SECRET: "k", CATALOG_CLIENTS: "admin:a:admin,scoped:s:write:a|b,reader:r:read" }, mem, { prefixFor: () => "" });
    const cat = new IcebergCatalog(mem, { warehouse: "s3://wh", keyFor });
    const call = async (method: string, path: string, body?: unknown, headers: Record<string, string> = {}) => {
      const r = await handleCatalogRequest(cat, new Request(`http://c/v1${path}`, { method, headers: { "content-type": "application/json", ...headers }, body: body === undefined ? undefined : typeof body === "string" ? body : JSON.stringify(body) }), opts);
      return { status: r.status, body: r.status === 204 ? null : ((await r.json()) as any) };
    };
    return { call, opts };
  }
  it("client revocation invalidates existing tokens (within the cache bound); token revocation; namespace scoping", async () => {
    const { call } = authed();
    const admin = await tokenFor(call, "admin", "a");
    const scoped = await tokenFor(call, "scoped", "s");
    const reader = await tokenFor(call, "reader", "r");
    const H = (t: string) => ({ authorization: `Bearer ${t}` });
    expect((await call("POST", "/namespaces", { namespace: ["a"] }, H(scoped))).status).toBe(200);
    expect((await call("POST", "/namespaces", { namespace: ["c"] }, H(scoped))).status).toBe(403);
    expect((await call("POST", "/namespaces", { namespace: ["c"] }, H(admin))).status).toBe(200);
    expect((await call("GET", "/namespaces", undefined, H(scoped))).body.namespaces).toEqual([["a"]]);
    expect((await call("GET", "/namespaces/c", undefined, H(scoped))).status).toBe(403);
    expect((await call("POST", "/namespaces", { namespace: ["d"] }, H(reader))).status).toBe(403);
    // A reader may revoke its own token (logout), not someone else's.
    expect((await call("POST", "/slate/auth/revoke", { token: admin }, H(reader))).status).toBe(403);
    expect((await call("POST", "/slate/auth/revoke", {}, H(reader))).body.revoked).toBe(true);
    expect((await call("GET", "/namespaces", undefined, H(reader))).status).toBe(401);
    // Admin revokes the scoped client: every token issued before now stops working.
    expect((await call("POST", "/slate/auth/revoke", { client: "scoped" }, H(admin))).status).toBe(200);
    expect((await call("GET", "/namespaces", undefined, H(scoped))).status).toBe(401);
    await new Promise((r) => setTimeout(r, 1100)); // tokens are second-granular: new ones postdate notBefore
    const again = await tokenFor(call, "scoped", "s");
    expect((await call("GET", "/namespaces", undefined, H(again))).status).toBe(200);
  });
});

describe("credential vending", () => {
  const ACCOUNT = "0123456789abcdef0123456789abcdef";
  it("Cloudflare R2 temporary credentials: least-privilege, table-scoped request; parses the documented response", async () => {
    const seen: { url: string; init: RequestInit }[] = [];
    const fetchMock = (async (url: string, init: RequestInit) => {
      seen.push({ url, init });
      return Response.json({ success: true, errors: [], messages: [], result: { accessKeyId: "AK", secretAccessKey: "SK", sessionToken: "ST" } });
    }) as unknown as typeof fetch;
    const issuer = new CloudflareR2TempCredentialIssuer({ accountId: ACCOUNT, apiToken: "tok", bucket: "lake", parentAccessKeyId: "PARENT", ttlSeconds: 600, prefixFor: (l) => l.replace("s3://lake/", ""), fetch: fetchMock, now: () => 1000 });
    const r = await issuer.issue({ location: "s3://lake/analytics/events", role: "read", namespace: "analytics", table: "events" });
    expect(seen[0]!.url).toBe(`https://api.cloudflare.com/client/v4/accounts/${ACCOUNT}/r2/temp-access-credentials`);
    expect((seen[0]!.init.headers as Record<string, string>).authorization).toBe("Bearer tok");
    expect(JSON.parse(String(seen[0]!.init.body))).toEqual({ bucket: "lake", parentAccessKeyId: "PARENT", permission: "object-read-only", ttlSeconds: 600, prefixes: ["analytics/events/"] });
    expect(r.config).toMatchObject({ "s3.access-key-id": "AK", "s3.secret-access-key": "SK", "s3.session-token": "ST", "s3.endpoint": `https://${ACCOUNT}.r2.cloudflarestorage.com`, "s3.region": "auto" });
    expect(r.expiresAtMs).toBe(1000 + 600_000);
    await issuer.issue({ location: "s3://lake/analytics/events", role: "write", namespace: "analytics", table: "events" });
    expect(JSON.parse(String(seen[1]!.init.body)).permission).toBe("object-read-write");
  });

  it("fails closed: API errors, incomplete results, bad scope, misconfiguration and dev keys without opt-in", async () => {
    const respond = (status: number, body: unknown) => (async () => new Response(JSON.stringify(body), { status })) as unknown as typeof fetch;
    const mk = (f: typeof fetch) => new CloudflareR2TempCredentialIssuer({ accountId: ACCOUNT, apiToken: "t", bucket: "lake", parentAccessKeyId: "P", prefixFor: (l) => (l.startsWith("s3://lake/") ? l.slice(10) : ""), fetch: f });
    const req = { location: "s3://lake/ns/t", role: "read" as const, namespace: "ns", table: "t" };
    await expect(mk(respond(403, { success: false, errors: [{ code: 10000, message: "Authentication error" }] })).issue(req)).rejects.toThrow(/10000 Authentication error/);
    await expect(mk(respond(200, { success: true, result: { accessKeyId: "AK" } })).issue(req)).rejects.toThrow(/incomplete/);
    await expect(mk((async () => { throw new Error("ECONNREFUSED"); }) as unknown as typeof fetch).issue(req)).rejects.toThrow(/request failed/);
    await expect(mk(respond(200, {})).issue({ ...req, location: "s3://other/ns/t" })).rejects.toBeInstanceOf(VendingError);
    expect(() => new CloudflareR2TempCredentialIssuer({ accountId: "nope", apiToken: "t", bucket: "b", parentAccessKeyId: "p", prefixFor: () => "x" })).toThrow(/accountId/);
    expect(() => new DevStaticIssuer({ endpoint: "e", accessKeyId: "a", secretAccessKey: "s", devOnly: true, production: true })).toThrow(/production/);
    // Host configuration: no silent fallback to static keys.
    const mem = new MemStore();
    const misconfigured = catalogOptionsFromEnv({ CATALOG_VEND_MODE: "cloudflare-r2-temp", CATALOG_R2_ACCOUNT_ID: ACCOUNT, CATALOG_VEND_S3_ENDPOINT: "http://x", CATALOG_VEND_ACCESS_KEY_ID: "k", CATALOG_VEND_SECRET_ACCESS_KEY: "s" }, mem, { prefixFor: () => "" });
    expect(misconfigured.vend).toBeUndefined();
    expect(misconfigured.vendUnavailable).toMatch(/apiToken is required/);
    const devNoOptIn = catalogOptionsFromEnv({ CATALOG_VEND_MODE: "dev-static", CATALOG_VEND_S3_ENDPOINT: "http://x", CATALOG_VEND_ACCESS_KEY_ID: "k", CATALOG_VEND_SECRET_ACCESS_KEY: "s" }, mem, { prefixFor: () => "" });
    expect(devNoOptIn.vendUnavailable).toMatch(/CATALOG_DEV_ONLY=1/);
    // A load asking for vended credentials gets 503, never keys.
    const { client } = setup({ opts: misconfigured });
    await table(client);
    const r = await handleCatalogRequest(new IcebergCatalog(mem, { warehouse: "s3://wh", keyFor }), new Request("http://c/v1/namespaces/a/tables/m", { headers: { "x-iceberg-access-delegation": "vended-credentials" } }), misconfigured);
    expect([404, 503]).toContain(r.status);
    const cat2 = setup({ opts: misconfigured });
    await table(cat2.client);
    const r2 = await cat2.client.request("GET", "/namespaces/a/tables/m");
    expect(r2.status).toBe(200);
    const vendResp = await handleCatalogRequest(cat2.cat, new Request("http://c/v1/namespaces/a/tables/m", { headers: { "x-iceberg-access-delegation": "vended-credentials" } }), misconfigured);
    expect(vendResp.status).toBe(503);
    expect(JSON.stringify(await vendResp.json())).not.toMatch(/"s3\.access-key-id"/);
  });
});
