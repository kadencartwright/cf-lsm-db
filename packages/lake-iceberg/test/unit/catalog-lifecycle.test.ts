/**
 * Catalog lifecycle: fenced pointer-history reclamation, snapshot expiry and
 * file cleanup (refs, query leases, concurrent writes, orphans), transactional
 * create, auth revocation / namespace scope, and credential vending (contract
 * tests against a mocked Cloudflare API; nothing remote is ever called).
 */
import { memStore, type ObjectStoreShape } from "@slate/lsm-r2-db";
import { faultStore } from "@slate/lsm-r2-db/testing";
import { describe, expect, it } from "@effect/vitest";
import { Deferred, Effect, Exit, Fiber } from "effect";
import { FetchHttpClient } from "effect/http";
import { catalogOptionsFromEnv } from "../../src/catalog/config.ts";
import { handleCatalogRequest, type HandlerOptions, IcebergCatalog } from "../../src/catalog/core.ts";
import { CloudflareR2TempCredentialIssuer, DevStaticIssuer } from "../../src/catalog/credentials.ts";
import { IcebergAppender } from "../../src/iceberg.ts";
import { RestCatalogClient } from "../../src/rest.ts";
import { withFetch } from "../support/catalog.ts";
import { METRICS_SCHEMA, METRICS_SPEC, metricColumns, metrics } from "../support/rows.ts";

const keyFor = (u: string) => u.replace("s3://wh/", "");
const bodyText = (b: unknown) => (typeof b === "string" ? b : new TextDecoder().decode(b as Uint8Array));
class Clock {
  t = 1_800_000_000_000;
  now = () => this.t;
}

function setup(o: { store?: ObjectStoreShape; clock?: Clock; opts?: HandlerOptions; fetchHook?: (url: string, init?: RequestInit) => Effect.Effect<void> } = {}) {
  return Effect.gen(function* () {
    const clock = o.clock ?? new Clock();
    const mem = memStore(clock.now);
    const store = o.store ?? mem;
    const cat = new IcebergCatalog(store, { warehouse: "s3://wh", keyFor, now: clock.now, pointerRetainMs: 60_000, clockSkewMs: 100 });
    const fetcher = (async (url: string | URL, init?: RequestInit) => {
      if (o.fetchHook) await Effect.runPromise(o.fetchHook(String(url), init));
      return Effect.runPromise(handleCatalogRequest(cat, new Request(url, init), o.opts));
    }) as typeof fetch;
    const client = yield* RestCatalogClient.make("http://cat").pipe(withFetch(fetcher));
    return { clock, mem, store, cat, client };
  });
}

const table = (client: RestCatalogClient, name = "m") =>
  Effect.gen(function* () {
    yield* client.ensureNamespace("a");
    yield* client.createTable("a", { name, schema: METRICS_SCHEMA, "partition-spec": METRICS_SPEC });
  });
const rows = (from: number, n: number, seed: number) => metricColumns([...metrics(n, seed, 3)].map((r, i) => ({ ...r, _shard: 0, _seq: from + i })));
const snapIds = (client: RestCatalogClient) => client.loadTable("a", "m").pipe(Effect.map((t) => t!.metadata.snapshots.map((s: any) => String(s["snapshot-id"]))));

describe("pointer history reclamation (fenced floor)", () => {
  it.live("reclaims pointers below the head after the retention window; the table keeps working", () =>
    Effect.gen(function* () {
      const { clock, mem, cat, client } = yield* setup();
      yield* table(client);
      const app = new IcebergAppender(mem, keyFor, client, "a", "m");
      for (let i = 0; i < 6; i++) yield* app.append(rows(i * 10 + 1, 10, i));
      const ptrs = () => [...mem.objects.keys()].filter((k) => k.startsWith("catalog/t/a/m/v/"));
      expect(ptrs().length).toBe(7);
      expect((yield* cat.reclaimPointers("t", "a", "m")).skipped).toBe("history-too-young");
      clock.t += 120_000;
      const r = yield* cat.reclaimPointers("t", "a", "m");
      expect(r).toMatchObject({ floor: 7, deleted: 6 });
      expect(ptrs()).toEqual(["catalog/t/a/m/v/0000000000000007"]);
      // A fresh catalog instance (no caches) loads and commits normally.
      const fresh = new IcebergCatalog(mem, { warehouse: "s3://wh", keyFor, now: clock.now, pointerRetainMs: 60_000 });
      expect((yield* fresh.load("t", "a", "m")).metadata.snapshots.length).toBe(6);
      yield* app.append(rows(61, 10, 9));
      expect((yield* client.loadTable("a", "m"))!.metadata.snapshots.length).toBe(7);
    }),
  );

  it.live("a stalled publisher whose version was reclaimed is fenced (409), never a silent commit", () =>
    Effect.gen(function* () {
      const clock = new Clock();
      const mem = memStore(clock.now);
      const fs = faultStore(mem);
      const a = yield* setup({ store: fs, clock });
      const b = new IcebergCatalog(mem, { warehouse: "s3://wh", keyFor, now: clock.now, pointerRetainMs: 60_000, clockSkewMs: 100 });
      yield* table(a.client);
      const g = yield* Deferred.make<void>();
      const paused = yield* Deferred.make<void>();
      fs.add({ op: "putIfAbsent", keyIncludes: "catalog/t/a/m/v/0000000000000002", phase: "before", action: "pause", gate: g, onFire: () => Deferred.doneUnsafe(paused, Exit.void) });
      const snap = (id: number, parent: number | null) => ({
        requirements: [{ type: "assert-ref-snapshot-id", ref: "main", "snapshot-id": parent }],
        updates: [{ action: "add-snapshot", snapshot: { "snapshot-id": id, "sequence-number": id, ...(parent ? { "parent-snapshot-id": parent } : {}), "timestamp-ms": 1, "manifest-list": `s3://wh/x/${id}.avro`, summary: { operation: "append" }, "schema-id": 0 } }, { action: "set-snapshot-ref", "ref-name": "main", type: "branch", "snapshot-id": id }],
      });
      const stale = yield* Effect.forkChild(a.cat.commit("t", "a", "m", snap(1, null)));
      yield* Deferred.await(paused);
      // Meanwhile another catalog host commits v2..v4 and, much later, reclaims history below v4.
      yield* b.commit("t", "a", "m", snap(1, null));
      yield* b.commit("t", "a", "m", snap(2, 1));
      yield* b.commit("t", "a", "m", snap(3, 2));
      clock.t += 120_000;
      expect((yield* b.reclaimPointers("t", "a", "m")).floor).toBe(4);
      expect(yield* mem.head("catalog/t/a/m/v/0000000000000002")).toBeNull();
      yield* Deferred.succeed(g, undefined); // the stalled create now succeeds on the reclaimed slot...
      expect(yield* Effect.flip(Fiber.join(stale))).toMatchObject({ status: 409 }); // ...but the floor check refuses it
      expect(a.cat.stats.staleFenced).toBe(1);
      expect((yield* b.load("t", "a", "m")).metadata["current-snapshot-id"]).toBe(3);
      clock.t += 120_000;
      yield* b.commit("t", "a", "m", snap(4, 3));
      clock.t += 120_000;
      yield* b.reclaimPointers("t", "a", "m");
      expect(yield* mem.head("catalog/t/a/m/v/0000000000000002")).toBeNull(); // garbage slot reclaimed
    }),
  );

  it.live("never reclaims while a transaction is undecided or a rename is in flight", () =>
    Effect.gen(function* () {
      const { clock, mem, cat, client } = yield* setup();
      yield* table(client);
      const app = new IcebergAppender(mem, keyFor, client, "a", "m");
      yield* app.append(rows(1, 10, 1));
      yield* app.append(rows(11, 10, 2));
      clock.t += 120_000;
      yield* mem.putIfAbsent("catalog/rename/t/a/m.json", new TextEncoder().encode(JSON.stringify({ id: "x", from: { ns: "a", name: "z", v: 1 }, to: { ns: "a", name: "m" }, metadataLocation: "s3://wh/none", ts: clock.t })));
      expect((yield* cat.reclaimPointers("t", "a", "m")).skipped).toBe("rename-intent");
    }),
  );
});

describe("snapshot expiry and file cleanup", () => {
  it.live("keeps refs, leased and young snapshots; deletes only files unreachable from every retained snapshot", () =>
    Effect.gen(function* () {
      const { clock, mem, cat, client } = yield* setup();
      yield* table(client);
      const app = new IcebergAppender(mem, keyFor, client, "a", "m");
      yield* app.append(rows(1, 300, 1)); // S1
      yield* app.append(rows(301, 300, 2)); // S2
      const [, s2] = yield* snapIds(client);
      yield* client.commitTable("a", "m", { requirements: [], updates: [{ action: "set-snapshot-ref", "ref-name": "audit", type: "tag", "snapshot-id": Number(s2) }] });
      yield* app.append(rows(601, 300, 3)); // S3
      // Compaction: replace every live file with clustered files (same rows).
      const md = (yield* client.loadTable("a", "m"))!.metadata;
      const live = yield* app.liveFiles(md);
      const all = rows(1, 900, 0); // placeholder shape
      void all;
      const merged = { ...rows(1, 300, 1) };
      for (const [k, v] of Object.entries(rows(301, 300, 2))) (merged as any)[k] = [...(merged as any)[k], ...v];
      for (const [k, v] of Object.entries(rows(601, 300, 3))) (merged as any)[k] = [...(merged as any)[k], ...v];
      const rw = yield* app.rewrite(live.map((f) => f.path), merged, { sortBy: ["tenant", "ts"], maxRowsPerFile: 1000 });
      expect(rw).toMatchObject({ status: "committed", rows: 900, removed: live.length });
      const s3Files = new Set(live.map((f) => keyFor(f.path)));
      // An orphan from a crashed writer (old) and an in-flight write (young).
      yield* mem.put("a/m/data/day=2026-09-21/orphan-old.parquet", new Uint8Array(10));
      clock.t += 3_600_000;
      yield* mem.put("a/m/data/day=2026-09-21/inflight-young.parquet", new Uint8Array(10));
      // A query pins the current snapshot.
      const lease = yield* cat.acquireQueryLease("a", "m", 600_000);
      yield* app.append(rows(901, 100, 4)); // S5 (concurrent write after the lease)
      clock.t += 1;
      const e1 = yield* cat.expireSnapshots("a", "m", { maxSnapshotAgeMs: 0, minSnapshotsToKeep: 1 });
      const kept = new Set(yield* snapIds(client));
      expect(kept.has(s2!)).toBe(true); // tag
      expect(kept.has(String(lease.snapshotId))).toBe(true); // query lease
      expect(e1.expired).toBe(2); // S1, S3
      const c1 = yield* cat.removeUnreachableFiles("a", "m", 30 * 60_000);
      expect(yield* mem.head("a/m/data/day=2026-09-21/orphan-old.parquet")).toBeNull();
      expect(yield* mem.head("a/m/data/day=2026-09-21/inflight-young.parquet")).not.toBeNull();
      // Files of S1/S2 are still reachable through the tag; S3's own files are not.
      const s2Live = yield* app.liveFiles({ ...(yield* client.loadTable("a", "m"))!.metadata, "current-snapshot-id": Number(s2) });
      for (const f of s2Live) expect(yield* mem.head(keyFor(f.path))).not.toBeNull();
      const s3Only = [...s3Files].filter((k) => !s2Live.some((f) => keyFor(f.path) === k));
      expect(s3Only.length).toBeGreaterThan(0);
      for (const k of s3Only) expect(yield* mem.head(k)).toBeNull();
      expect(c1.deleted).toBeGreaterThan(s3Only.length);
      // Every file of the current snapshot exists, and the row count is intact.
      const cur = (yield* client.loadTable("a", "m"))!.metadata;
      const curFiles = yield* app.liveFiles(cur);
      for (const f of curFiles) expect(yield* mem.head(keyFor(f.path))).not.toBeNull();
      expect(curFiles.reduce((a, f) => a + f.records, 0)).toBe(1000);
      // Drop the tag and the lease: the remaining old snapshots and their files go.
      yield* client.commitTable("a", "m", { requirements: [], updates: [{ action: "remove-snapshot-ref", "ref-name": "audit" }] });
      yield* cat.releaseQueryLease("a", "m", lease.id);
      clock.t += 1;
      expect((yield* cat.expireSnapshots("a", "m", { maxSnapshotAgeMs: 0, minSnapshotsToKeep: 1 })).expired).toBe(2);
      yield* cat.removeUnreachableFiles("a", "m", 30 * 60_000);
      for (const f of s2Live) expect(yield* mem.head(keyFor(f.path))).toBeNull();
      for (const f of yield* app.liveFiles((yield* client.loadTable("a", "m"))!.metadata)) expect(yield* mem.head(keyFor(f.path))).not.toBeNull();
    }),
  );

  it.live("an append in flight during cleanup keeps its files (grace) and commits intact", () =>
    Effect.gen(function* () {
      let hold: Deferred.Deferred<void> | null = null;
      const waiting = yield* Deferred.make<void>();
      const s = yield* setup({
        fetchHook: (url, init) => {
          const h = hold;
          return h && init?.method === "POST" && url.endsWith("/tables/m") ? Deferred.succeed(waiting, undefined).pipe(Effect.andThen(Deferred.await(h))) : Effect.void;
        },
      });
      yield* table(s.client);
      const app = new IcebergAppender(s.mem, keyFor, s.client, "a", "m");
      yield* app.append(rows(1, 200, 1));
      hold = yield* Deferred.make<void>();
      const p = yield* Effect.forkChild(app.append(rows(201, 200, 2)));
      yield* Deferred.await(waiting);
      s.clock.t += 60_000;
      yield* s.cat.expireSnapshots("a", "m", { maxSnapshotAgeMs: 0 });
      const r = yield* s.cat.removeUnreachableFiles("a", "m", 10 * 60_000);
      expect(r.deleted).toBe(0);
      const h = hold;
      hold = null;
      yield* Deferred.succeed(h, undefined);
      expect((yield* Fiber.join(p)).status).toBe("committed");
      const files = yield* app.liveFiles((yield* s.client.loadTable("a", "m"))!.metadata);
      for (const f of files) expect(yield* s.mem.head(keyFor(f.path))).not.toBeNull();
      expect(files.reduce((a, f) => a + f.records, 0)).toBe(400);
    }),
  );
});

describe("transactional create", () => {
  it.live("assert-create commit creates the table atomically with all updates; a second one conflicts", () =>
    Effect.gen(function* () {
      const { client } = yield* setup();
      yield* client.ensureNamespace("a");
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
      const r = yield* client.commitTable("a", "t2", body);
      expect(r.status).toBe(200);
      const t = (yield* client.loadTable("a", "t2"))!.metadata;
      expect(t["table-uuid"]).toBe("7f1c0a7e-0000-4000-8000-000000000001");
      expect(t.schemas[0].fields.length).toBe(7);
      expect(t["partition-specs"].find((s: any) => s["spec-id"] === t["default-spec-id"]).fields[0].transform).toBe("day");
      expect(t.properties.owner).toBe("test");
      expect((yield* client.commitTable("a", "t2", body)).status).toBe(409);
    }),
  );
});

describe("auth: revocation and namespace scope", () => {
  type Call = (m: string, p: string, b?: unknown, h?: Record<string, string>) => Effect.Effect<{ status: number; body: any }>;
  const tokenFor = (call: Call, id: string, secret: string) =>
    call("POST", "/oauth/tokens", new URLSearchParams({ grant_type: "client_credentials", client_id: id, client_secret: secret }).toString(), { "content-type": "application/x-www-form-urlencoded" }).pipe(Effect.map((r) => r.body.access_token as string));
  const authed = () =>
    Effect.gen(function* () {
      const clock = new Clock();
      const mem = memStore(clock.now);
      const opts = yield* catalogOptionsFromEnv({ CATALOG_AUTH_SECRET: "k", CATALOG_CLIENTS: "admin:a:admin,scoped:s:write:a|b,reader:r:read" }, mem, { prefixFor: () => "" }).pipe(Effect.provide(FetchHttpClient.layer));
      const cat = new IcebergCatalog(mem, { warehouse: "s3://wh", keyFor });
      const call: Call = (method, path, body, headers = {}) =>
        Effect.gen(function* () {
          const r = yield* handleCatalogRequest(cat, new Request(`http://c/v1${path}`, { method, headers: { "content-type": "application/json", ...headers }, body: body === undefined ? undefined : typeof body === "string" ? body : JSON.stringify(body) }), opts);
          return { status: r.status, body: r.status === 204 ? null : ((yield* Effect.promise(() => r.json())) as any) };
        });
      return { call, opts };
    });
  it.live("client revocation invalidates existing tokens (within the cache bound); token revocation; namespace scoping", () =>
    Effect.gen(function* () {
      const { call } = yield* authed();
      const admin = yield* tokenFor(call, "admin", "a");
      const scoped = yield* tokenFor(call, "scoped", "s");
      const reader = yield* tokenFor(call, "reader", "r");
      const H = (t: string) => ({ authorization: `Bearer ${t}` });
      expect((yield* call("POST", "/namespaces", { namespace: ["a"] }, H(scoped))).status).toBe(200);
      expect((yield* call("POST", "/namespaces", { namespace: ["c"] }, H(scoped))).status).toBe(403);
      expect((yield* call("POST", "/namespaces", { namespace: ["c"] }, H(admin))).status).toBe(200);
      expect((yield* call("GET", "/namespaces", undefined, H(scoped))).body.namespaces).toEqual([["a"]]);
      expect((yield* call("GET", "/namespaces/c", undefined, H(scoped))).status).toBe(403);
      expect((yield* call("POST", "/namespaces", { namespace: ["d"] }, H(reader))).status).toBe(403);
      // A reader may revoke its own token (logout), not someone else's.
      expect((yield* call("POST", "/slate/auth/revoke", { token: admin }, H(reader))).status).toBe(403);
      expect((yield* call("POST", "/slate/auth/revoke", {}, H(reader))).body.revoked).toBe(true);
      expect((yield* call("GET", "/namespaces", undefined, H(reader))).status).toBe(401);
      // Admin revokes the scoped client: every token issued before now stops working.
      expect((yield* call("POST", "/slate/auth/revoke", { client: "scoped" }, H(admin))).status).toBe(200);
      expect((yield* call("GET", "/namespaces", undefined, H(scoped))).status).toBe(401);
      yield* Effect.sleep(1100); // tokens are second-granular: new ones postdate notBefore
      const again = yield* tokenFor(call, "scoped", "s");
      expect((yield* call("GET", "/namespaces", undefined, H(again))).status).toBe(200);
    }),
  );
});

describe("credential vending", () => {
  const ACCOUNT = "0123456789abcdef0123456789abcdef";
  it.live("Cloudflare R2 temporary credentials: least-privilege, table-scoped request; parses the documented response", () =>
    Effect.gen(function* () {
      const seen: { url: string; init: RequestInit }[] = [];
      const fetchMock = (async (url: string, init: RequestInit) => {
        seen.push({ url: String(url), init });
        return Response.json({ success: true, errors: [], messages: [], result: { accessKeyId: "AK", secretAccessKey: "SK", sessionToken: "ST" } });
      }) as unknown as typeof fetch;
      const issuer = yield* CloudflareR2TempCredentialIssuer.make({ accountId: ACCOUNT, apiToken: "tok", bucket: "lake", parentAccessKeyId: "PARENT", ttlSeconds: 600, prefixFor: (l) => l.replace("s3://lake/", ""), now: () => 1000 }).pipe(withFetch(fetchMock));
      const r = yield* issuer.issue({ location: "s3://lake/analytics/events", role: "read", namespace: "analytics", table: "events" });
      expect(seen[0]!.url).toBe(`https://api.cloudflare.com/client/v4/accounts/${ACCOUNT}/r2/temp-access-credentials`);
      expect(new Headers(seen[0]!.init.headers).get("authorization")).toBe("Bearer tok");
      expect(JSON.parse(bodyText(seen[0]!.init.body))).toEqual({ bucket: "lake", parentAccessKeyId: "PARENT", permission: "object-read-only", ttlSeconds: 600, prefixes: ["analytics/events/"] });
      expect(r.config).toMatchObject({ "s3.access-key-id": "AK", "s3.secret-access-key": "SK", "s3.session-token": "ST", "s3.endpoint": `https://${ACCOUNT}.r2.cloudflarestorage.com`, "s3.region": "auto" });
      expect(r.expiresAtMs).toBe(1000 + 600_000);
      yield* issuer.issue({ location: "s3://lake/analytics/events", role: "write", namespace: "analytics", table: "events" });
      expect(JSON.parse(bodyText(seen[1]!.init.body)).permission).toBe("object-read-write");
    }),
  );

  it.live("fails closed: API errors, incomplete results, bad scope, misconfiguration and dev keys without opt-in", () =>
    Effect.gen(function* () {
      const respond = (status: number, body: unknown) => (async () => new Response(JSON.stringify(body), { status })) as unknown as typeof fetch;
      const req = { location: "s3://lake/ns/t", role: "read" as const, namespace: "ns", table: "t" };
      /** The VendingError issuing `r` fails with, using fetch `f`. */
      const refusal = (f: typeof fetch, r = req) =>
        CloudflareR2TempCredentialIssuer.make({ accountId: ACCOUNT, apiToken: "t", bucket: "lake", parentAccessKeyId: "P", prefixFor: (l) => (l.startsWith("s3://lake/") ? l.slice(10) : "") }).pipe(
          Effect.flatMap((i) => i.issue(r)),
          Effect.flip,
          Effect.map((e) => `${e._tag}: ${e.message}`),
          withFetch(f),
        );
      expect(yield* refusal(respond(403, { success: false, errors: [{ code: 10000, message: "Authentication error" }] }))).toMatch(/10000 Authentication error/);
      expect(yield* refusal(respond(200, { success: true, result: { accessKeyId: "AK" } }))).toMatch(/incomplete/);
      expect(yield* refusal((async () => { throw new Error("ECONNREFUSED"); }) as unknown as typeof fetch)).toMatch(/request failed/);
      expect(yield* refusal(respond(200, {}), { ...req, location: "s3://other/ns/t" })).toMatch(/^VendingError/);
      expect((yield* Effect.flip(CloudflareR2TempCredentialIssuer.make({ accountId: "nope", apiToken: "t", bucket: "b", parentAccessKeyId: "p", prefixFor: () => "x" }).pipe(withFetch(fetch)))).message).toMatch(/accountId/);
      expect((yield* Effect.flip(DevStaticIssuer.make({ endpoint: "e", accessKeyId: "a", secretAccessKey: "s", devOnly: true, production: true }))).message).toMatch(/production/);
      // Host configuration: no silent fallback to static keys.
      const mem = memStore();
      const misconfigured = yield* catalogOptionsFromEnv({ CATALOG_VEND_MODE: "cloudflare-r2-temp", CATALOG_R2_ACCOUNT_ID: ACCOUNT, CATALOG_VEND_S3_ENDPOINT: "http://x", CATALOG_VEND_ACCESS_KEY_ID: "k", CATALOG_VEND_SECRET_ACCESS_KEY: "s" }, mem, { prefixFor: () => "" }).pipe(withFetch(fetch));
      expect(misconfigured.vend).toBeUndefined();
      expect(misconfigured.vendUnavailable).toMatch(/apiToken is required/);
      const devNoOptIn = yield* catalogOptionsFromEnv({ CATALOG_VEND_MODE: "dev-static", CATALOG_VEND_S3_ENDPOINT: "http://x", CATALOG_VEND_ACCESS_KEY_ID: "k", CATALOG_VEND_SECRET_ACCESS_KEY: "s" }, mem, { prefixFor: () => "" }).pipe(withFetch(fetch));
      expect(devNoOptIn.vendUnavailable).toMatch(/CATALOG_DEV_ONLY=1/);
      // A load asking for vended credentials gets 503, never keys.
      const { client } = yield* setup({ opts: misconfigured });
      yield* table(client);
      const r = yield* handleCatalogRequest(new IcebergCatalog(mem, { warehouse: "s3://wh", keyFor }), new Request("http://c/v1/namespaces/a/tables/m", { headers: { "x-iceberg-access-delegation": "vended-credentials" } }), misconfigured);
      expect([404, 503]).toContain(r.status);
      const cat2 = yield* setup({ opts: misconfigured });
      yield* table(cat2.client);
      const r2 = yield* cat2.client.request("GET", "/namespaces/a/tables/m");
      expect(r2.status).toBe(200);
      const vendResp = yield* handleCatalogRequest(cat2.cat, new Request("http://c/v1/namespaces/a/tables/m", { headers: { "x-iceberg-access-delegation": "vended-credentials" } }), misconfigured);
      expect(vendResp.status).toBe(503);
      expect(JSON.stringify(yield* Effect.promise(() => vendResp.json()))).not.toMatch(/"s3\.access-key-id"/);
    }),
  );
});
