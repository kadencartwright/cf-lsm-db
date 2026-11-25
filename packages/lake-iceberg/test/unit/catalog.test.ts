/**
 * Hand-rolled Iceberg REST catalog: protocol tests through the HTTP handler,
 * plus crash-recovery tests that kill a catalog instance at a storage step
 * (FaultStore "crash" = the process dies there) and recover with a fresh one.
 */
import { describe, expect, it } from "vitest";
import { type HandlerOptions, handleCatalogRequest, IcebergCatalog, TXN_TIMEOUT_MS } from "../../src/catalog/core.ts";
import { MemStore, type ObjectStore } from "@slate/lsm-r2-db";
import { CrashFault, FaultStore, type StoreOp } from "@slate/lsm-r2-db/testing";

const schema = { type: "struct", "schema-id": 0, fields: [{ id: 1, name: "a", required: true, type: "long" }, { id: 2, name: "ts", required: true, type: "timestamptz" }] };
const snapshot = (id: number, seq: number, parent: number | null, summary: Record<string, string> = {}) => ({ "snapshot-id": id, "sequence-number": seq, ...(parent ? { "parent-snapshot-id": parent } : {}), "timestamp-ms": 1, "manifest-list": `s3://wh/x/${id}.avro`, summary: { operation: "append", ...summary }, "schema-id": 0 });
const append = (id: number, seq: number, parent: number | null, summary?: Record<string, string>) => ({
  requirements: [{ type: "assert-ref-snapshot-id", ref: "main", "snapshot-id": parent }],
  updates: [{ action: "add-snapshot", snapshot: snapshot(id, seq, parent, summary) }, { action: "set-snapshot-ref", "ref-name": "main", type: "branch", "snapshot-id": id }],
});

class Clock {
  t = Date.now();
  now = () => this.t;
}
function setup(store: ObjectStore = new MemStore(), clock = new Clock(), opts: HandlerOptions = {}) {
  const mk = () => new IcebergCatalog(store, { warehouse: "s3://wh", keyFor: (u) => u.replace("s3://wh/", ""), now: clock.now });
  let cat = mk();
  const call = async (method: string, path: string, body?: unknown, headers: Record<string, string> = {}) => {
    const r = await handleCatalogRequest(cat, new Request(`http://c/v1${path}`, { method, headers: { "content-type": "application/json", ...headers }, body: body === undefined ? undefined : typeof body === "string" ? body : JSON.stringify(body) }), opts);
    return { status: r.status, body: r.status === 204 ? null : ((await r.json()) as any) };
  };
  return { store, clock, call, cat: () => cat, restart: () => (cat = mk()) };
}
const id = (ns: string, name: string) => ({ namespace: [ns], name });
const memOf = (s: ObjectStore) => (s instanceof FaultStore ? (s.inner as MemStore) : (s as MemStore));

describe("catalog protocol", () => {
  it("tables: create/load/commit/list/drop with versioned metadata", async () => {
    const { call } = setup();
    expect((await call("POST", "/namespaces", { namespace: ["ns"] })).status).toBe(200);
    expect((await call("POST", "/namespaces", { namespace: ["ns"] })).status).toBe(409);
    const t = await call("POST", "/namespaces/ns/tables", { name: "t", schema, "partition-spec": { fields: [{ "source-id": 2, transform: "day", name: "day" }] } });
    expect(t.body.metadata["partition-specs"][0].fields[0]["field-id"]).toBe(1000);
    expect((await call("POST", "/namespaces/ns/tables/t", append(11, 1, null))).body.metadata["current-snapshot-id"]).toBe(11);
    expect((await call("POST", "/namespaces/ns/tables/t", append(12, 2, null))).status).toBe(409); // stale parent
    expect((await call("GET", "/namespaces/ns/tables")).body.identifiers).toEqual([id("ns", "t")]);
    expect((await call("DELETE", "/namespaces/ns/tables/t")).status).toBe(204);
    expect((await call("GET", "/namespaces/ns/tables/t")).status).toBe(404);
    const again = await call("POST", "/namespaces/ns/tables", { name: "t", schema });
    expect(again.body["metadata-location"]).toMatch(/\/00004-/); // versions never reused
  });

  it("two catalog instances over one store: exactly one commit wins", async () => {
    const store = new MemStore();
    const a = setup(store);
    const b = setup(store);
    await a.call("POST", "/namespaces", { namespace: ["ns"] });
    await a.call("POST", "/namespaces/ns/tables", { name: "t", schema });
    const rs = await Promise.all([a.call("POST", "/namespaces/ns/tables/t", append(5, 1, null)), b.call("POST", "/namespaces/ns/tables/t", append(6, 1, null))]);
    expect(rs.map((r) => r.status).sort()).toEqual([200, 409]);
    expect((await a.call("GET", "/namespaces/ns/tables/t")).body.metadata.snapshots.length).toBe(1);
  });

  it("export guard rejects duplicates/gaps and protects its watermark", async () => {
    const { call } = setup();
    await call("POST", "/namespaces", { namespace: ["ns"] });
    await call("POST", "/namespaces/ns/tables", { name: "t", schema });
    const r = (s: Record<string, string>) => ({ "slate.shard": "0", ...s });
    expect((await call("POST", "/namespaces/ns/tables/t", append(1, 1, null, r({ "slate.seq_from": "1", "slate.seq_to": "50" })))).status).toBe(200);
    const dup = await call("POST", "/namespaces/ns/tables/t", append(2, 2, 1, r({ "slate.seq_from": "1", "slate.seq_to": "50" })));
    expect(dup.status).toBe(409);
    expect(dup.body.error.message).toMatch(/already committed/);
    expect((await call("POST", "/namespaces/ns/tables/t", append(3, 2, 1, r({ "slate.seq_from": "60", "slate.seq_to": "70" })))).status).toBe(409);
    expect((await call("POST", "/namespaces/ns/tables/t", { updates: [{ action: "set-properties", updates: { "slate.export.shard.0": "999" } }] })).status).toBe(400);
    expect((await call("POST", "/namespaces/ns/tables/t", { updates: [{ action: "remove-properties", removals: ["slate.export.shard.0"] }] })).status).toBe(400);
  });

  it("metadata GC: previous-versions-max + delete-after-commit; failed commits leave no files", async () => {
    const { call, store } = setup();
    await call("POST", "/namespaces", { namespace: ["ns"] });
    await call("POST", "/namespaces/ns/tables", { name: "t", schema, properties: { "write.metadata.delete-after-commit.enabled": "true", "write.metadata.previous-versions-max": "3" } });
    let parent: number | null = null;
    for (let i = 1; i <= 10; i++) {
      expect((await call("POST", "/namespaces/ns/tables/t", append(i, i, parent))).status).toBe(200);
      parent = i;
    }
    const files = () => [...memOf(store).objects.keys()].filter((k) => k.startsWith("ns/t/metadata/"));
    const md = (await call("GET", "/namespaces/ns/tables/t")).body;
    expect(md.metadata["metadata-log"].length).toBe(3);
    expect(files().sort()).toEqual([md["metadata-location"], ...md.metadata["metadata-log"].map((e: any) => e["metadata-file"])].map((l: string) => l.replace("s3://wh/", "")).sort());
    const before = files().length;
    expect((await call("POST", "/namespaces/ns/tables/t", append(99, 11, 1))).status).toBe(409);
    expect(files().length).toBe(before);
  });

  it("views: create/replace/list/rename/drop; tables and views share a name space", async () => {
    const { call } = setup();
    await call("POST", "/namespaces", { namespace: ["ns"] });
    const vv = (sql: string) => ({ "version-id": 1, "timestamp-ms": 1, "schema-id": 0, summary: { "engine-name": "duckdb" }, representations: [{ type: "sql", sql, dialect: "duckdb" }], "default-namespace": ["ns"] });
    const v = await call("POST", "/namespaces/ns/views", { name: "daily", schema, "view-version": vv("select 1") });
    expect(v.status).toBe(200);
    expect((await call("POST", "/namespaces/ns/tables", { name: "daily", schema })).status).toBe(409);
    const upd = await call("POST", "/namespaces/ns/views/daily", {
      requirements: [{ type: "assert-view-uuid", uuid: v.body.metadata["view-uuid"] }],
      updates: [{ action: "add-view-version", "view-version": vv("select 2") }, { action: "set-current-view-version", "view-version-id": -1 }],
    });
    expect(upd.body.metadata["current-version-id"]).toBe(2);
    expect(upd.body.metadata.versions.at(-1).representations[0].sql).toBe("select 2");
    expect((await call("POST", "/namespaces/ns/views/daily", { requirements: [{ type: "assert-view-uuid", uuid: "nope" }], updates: [] })).status).toBe(409);
    expect((await call("GET", "/namespaces/ns/views")).body.identifiers).toEqual([id("ns", "daily")]);
    expect((await call("POST", "/views/rename", { source: id("ns", "daily"), destination: id("ns", "daily2") })).status).toBe(204);
    expect((await call("GET", "/namespaces/ns/views/daily")).status).toBe(404);
    expect((await call("GET", "/namespaces/ns/views/daily2")).body.metadata["current-version-id"]).toBe(2);
    expect((await call("DELETE", "/namespaces/ns/views/daily2")).status).toBe(204);
  });

  it("table rename keeps history; busy targets refused; the old name can be re-created", async () => {
    const { call } = setup();
    await call("POST", "/namespaces", { namespace: ["a"] });
    await call("POST", "/namespaces", { namespace: ["b"] });
    await call("POST", "/namespaces/a/tables", { name: "t", schema });
    await call("POST", "/namespaces/a/tables/t", append(1, 1, null));
    await call("POST", "/namespaces/b/tables", { name: "busy", schema });
    expect((await call("POST", "/tables/rename", { source: id("a", "t"), destination: id("b", "busy") })).status).toBe(409);
    expect((await call("POST", "/tables/rename", { source: id("a", "t"), destination: id("b", "t2") })).status).toBe(204);
    expect((await call("GET", "/namespaces/b/tables/t2")).body.metadata["current-snapshot-id"]).toBe(1);
    expect((await call("GET", "/namespaces/a/tables/t")).status).toBe(404);
    expect((await call("POST", "/namespaces/a/tables", { name: "t", schema })).status).toBe(200);
  });

  it("multi-table transactions are atomic", async () => {
    const { call } = setup();
    await call("POST", "/namespaces", { namespace: ["ns"] });
    await call("POST", "/namespaces/ns/tables", { name: "x", schema });
    await call("POST", "/namespaces/ns/tables", { name: "y", schema });
    const ok = await call("POST", "/transactions/commit", { "table-changes": [{ identifier: id("ns", "x"), ...append(1, 1, null) }, { identifier: id("ns", "y"), ...append(2, 1, null) }] });
    expect(ok.status).toBe(204);
    expect((await call("GET", "/namespaces/ns/tables/x")).body.metadata["current-snapshot-id"]).toBe(1);
    expect((await call("GET", "/namespaces/ns/tables/y")).body.metadata["current-snapshot-id"]).toBe(2);
    const bad = await call("POST", "/transactions/commit", { "table-changes": [{ identifier: id("ns", "x"), ...append(3, 2, 1) }, { identifier: id("ns", "y"), ...append(4, 2, 999) }] });
    expect(bad.status).toBe(409);
    expect((await call("GET", "/namespaces/ns/tables/x")).body.metadata["current-snapshot-id"]).toBe(1);
  });

  it("register adopts an existing metadata file", async () => {
    const { call } = setup();
    await call("POST", "/namespaces", { namespace: ["ns"] });
    const t = await call("POST", "/namespaces/ns/tables", { name: "t", schema });
    expect((await call("POST", "/namespaces/ns/register", { name: "copy", "metadata-location": t.body["metadata-location"] })).status).toBe(200);
    expect((await call("GET", "/namespaces/ns/tables/copy")).body.metadata["table-uuid"]).toBe(t.body.metadata["table-uuid"]);
  });

  it("auth: OAuth2 client credentials, bearer tokens, roles; vended credentials", async () => {
    const opts: HandlerOptions = {
      auth: { secret: "k", clients: { reader: { secret: "r", role: "read" }, writer: { secret: "w", role: "write" } } },
      vend: { issuer: { kind: "test", productionGrade: false, issue: async (q) => ({ config: { "s3.access-key-id": `key-for-${q.role}`, "s3.prefix": q.location }, expiresAtMs: null, scope: null }) } },
    };
    const { call } = setup(new MemStore(), new Clock(), opts);
    expect((await call("GET", "/namespaces")).status).toBe(401);
    const tok = async (cid: string, s: string) => (await call("POST", "/oauth/tokens", `grant_type=client_credentials&client_id=${cid}&client_secret=${s}&scope=catalog`, { "content-type": "application/x-www-form-urlencoded" })).body;
    expect((await tok("writer", "nope")).error).toBe("invalid_client");
    const w = { authorization: `Bearer ${(await tok("writer", "w")).access_token}` };
    const r = { authorization: `Bearer ${(await tok("reader", "r")).access_token}` };
    expect((await call("POST", "/namespaces", { namespace: ["ns"] }, w)).status).toBe(200);
    expect((await call("POST", "/namespaces", { namespace: ["ro"] }, r)).status).toBe(403);
    expect((await call("POST", "/namespaces/ns/tables", { name: "t", schema }, w)).status).toBe(200);
    expect((await call("GET", "/namespaces/ns/tables/t", undefined, r)).body.config).toEqual({});
    const vended = await call("GET", "/namespaces/ns/tables/t", undefined, { ...r, "x-iceberg-access-delegation": "vended-credentials" });
    expect(vended.body.config).toEqual({ "s3.access-key-id": "key-for-read", "s3.prefix": "s3://wh/ns/t" });
    expect(vended.body["storage-credentials"][0].prefix).toBe("s3://wh/ns/t");
    expect((await call("POST", "/slate/maintenance", { namespace: "ns", table: "t" }, w)).status).toBe(403); // admin only
    expect((await call("GET", "/namespaces", undefined, { authorization: "Bearer forged.sig" })).status).toBe(401);
  });
});

describe("catalog crash recovery (fault injection at storage steps)", () => {
  async function seeded() {
    const fs = new FaultStore(new MemStore());
    const s = setup(fs);
    await s.call("POST", "/namespaces", { namespace: ["ns"] });
    await s.call("POST", "/namespaces/ns/tables", { name: "x", schema });
    await s.call("POST", "/namespaces/ns/tables", { name: "y", schema });
    await s.call("POST", "/namespaces/ns/tables/x", append(1, 1, null));
    return { fs, ...s };
  }
  /** Crash on the (skip+1)-th matching call. */
  const crashAt = (fs: FaultStore, op: StoreOp, keyIncludes: string, phase: "before" | "after", skip = 0) => {
    let n = 0;
    fs.add({ op, keyIncludes, phase, action: "delay", delayMs: 0, times: 1000, onFire: () => {
      if (n++ === skip) throw new CrashFault(`crash ${phase} ${op} ${keyIncludes}`);
    } });
  };
  const leftovers = (s: { store: ObjectStore }, prefix: string) => [...memOf(s.store).objects.keys()].filter((k) => k.startsWith(prefix));

  it("commit: crash after the metadata file, before the pointer → invisible; orphan swept after grace", async () => {
    const s = await seeded();
    crashAt(s.fs, "putIfAbsent", "catalog/t/ns/x/v/", "before");
    expect((await s.call("POST", "/namespaces/ns/tables/x", append(2, 2, 1))).status).toBe(500);
    s.fs.clear();
    s.restart();
    expect((await s.call("GET", "/namespaces/ns/tables/x")).body.metadata["current-snapshot-id"]).toBe(1);
    expect((await s.call("POST", "/slate/maintenance", { namespace: "ns", table: "x", graceMs: 60_000 })).body.deleted).toBe(0); // within grace
    s.clock.t += 120_000;
    expect((await s.call("POST", "/slate/maintenance", { namespace: "ns", table: "x", graceMs: 60_000 })).body.deleted).toBe(1);
    expect((await s.call("POST", "/namespaces/ns/tables/x", append(2, 2, 1))).status).toBe(200);
  });

  it("commit: crash after the pointer (response lost) → committed; a blind retry is rejected", async () => {
    const s = await seeded();
    crashAt(s.fs, "putIfAbsent", "catalog/t/ns/x/v/", "after");
    expect((await s.call("POST", "/namespaces/ns/tables/x", append(2, 2, 1))).status).toBe(500);
    s.fs.clear();
    s.restart();
    expect((await s.call("GET", "/namespaces/ns/tables/x")).body.metadata["current-snapshot-id"]).toBe(2);
    expect((await s.call("POST", "/namespaces/ns/tables/x", append(2, 2, 1))).status).toBe(409);
  });

  for (const [label, op, key, phase] of [
    ["after the intent, before the tombstone", "putIfAbsent", "catalog/t/ns/x/v/", "before"],
    ["after the tombstone, before the destination pointer", "putIfAbsent", "catalog/t/ns/z/v/", "before"],
    ["after the destination pointer, before releasing the intent", "delete", "catalog/rename/", "before"],
  ] as const) {
    it(`rename: crash ${label} → completed on next access (exactly one name exists)`, async () => {
      const s = await seeded();
      crashAt(s.fs, op, key, phase);
      expect((await s.call("POST", "/tables/rename", { source: id("ns", "x"), destination: id("ns", "z") })).status).toBe(500);
      s.fs.clear();
      s.restart();
      expect((await s.call("GET", "/namespaces/ns/tables")).body.identifiers.map((i: any) => i.name)).toEqual(["y", "z"]);
      expect((await s.call("GET", "/namespaces/ns/tables/z")).body.metadata["current-snapshot-id"]).toBe(1);
      expect((await s.call("GET", "/namespaces/ns/tables/x")).status).toBe(404);
      expect(leftovers(s, "catalog/rename/")).toEqual([]);
    });
  }

  it("rename: aborted when the source moved on before the tombstone was placed", async () => {
    const s = await seeded();
    // Intent written, crash before the tombstone…
    crashAt(s.fs, "putIfAbsent", "catalog/t/ns/x/v/", "before");
    expect((await s.call("POST", "/tables/rename", { source: id("ns", "x"), destination: id("ns", "z") })).status).toBe(500);
    s.fs.clear();
    // …then the tombstone slot is taken by an ordinary commit from a process that never read the intent.
    const raw = memOf(s.store);
    const slot = [...raw.objects.keys()].filter((k) => k.startsWith("catalog/t/ns/x/v/")).sort().at(-1)!;
    const next = slot.slice(0, -16) + String(Number(slot.slice(-16)) + 1).padStart(16, "0");
    const head = JSON.parse(new TextDecoder().decode(raw.objects.get(slot)!.data));
    await raw.putIfAbsent(next, new TextEncoder().encode(JSON.stringify({ ...head, v: head.v + 1 })));
    s.restart();
    expect((await s.call("GET", "/namespaces/ns/tables/x")).status).toBe(200);
    expect((await s.call("GET", "/namespaces/ns/tables/z")).status).toBe(404);
    expect(leftovers(s, "catalog/rename/")).toEqual([]);
  });

  // Storage steps of a 2-table transaction: put txn record → putIfAbsent pointer x → pointer y → decision.
  for (const [label, op, key, phase, outcome] of [
    ["before the txn record", "put", "catalog/txn/", "before", "none"],
    ["after the first pending pointer", "putIfAbsent", "catalog/t/ns/y/v/", "before", "none"],
    ["after all pending pointers, before the decision", "putIfAbsent", "catalog/txn/", "before", "none"],
    ["after the decision (response lost)", "putIfAbsent", "catalog/txn/", "after", "all"],
  ] as const) {
    it(`transaction: crash ${label} → ${outcome === "all" ? "fully committed" : "never partially visible; stale txn aborted after timeout"}`, async () => {
      const s = await seeded();
      crashAt(s.fs, op, key, phase);
      const r = await s.call("POST", "/transactions/commit", { "table-changes": [{ identifier: id("ns", "x"), ...append(2, 2, 1) }, { identifier: id("ns", "y"), ...append(3, 1, null) }] });
      expect(r.status).toBe(500);
      s.fs.clear();
      s.restart();
      const cur = async () => [(await s.call("GET", "/namespaces/ns/tables/x")).body.metadata["current-snapshot-id"], (await s.call("GET", "/namespaces/ns/tables/y")).body.metadata["current-snapshot-id"]];
      if (outcome === "all") return expect(await cur()).toEqual([2, 3]);
      expect(await cur()).toEqual([1, null]);
      const first = await s.call("POST", "/namespaces/ns/tables/x", append(4, 2, 1));
      if (first.status === 409) {
        expect(first.body.error.message).toMatch(/locked by transaction/);
        s.clock.t += TXN_TIMEOUT_MS + 1;
        expect((await s.call("POST", "/namespaces/ns/tables/x", append(4, 2, 1))).status).toBe(200);
      } else expect(first.status).toBe(200); // crashed before any pending pointer existed
      expect((await s.call("POST", "/namespaces/ns/tables/y", append(5, 1, null))).status).toBe(200);
      expect(await cur()).toEqual([4, 5]);
    });
  }

  it("an in-flight transaction that outlives the timeout cannot commit after being aborted", async () => {
    const s = await seeded();
    // Pause the coordinator just before its decision; meanwhile a writer times it out.
    let release!: () => void;
    const gate = new Promise<void>((r) => (release = r));
    let reached!: () => void;
    const at = new Promise<void>((r) => (reached = r));
    s.fs.add({ op: "putIfAbsent", keyIncludes: "catalog/txn/", phase: "before", action: "pause", gate, onFire: () => reached() });
    const txn = s.call("POST", "/transactions/commit", { "table-changes": [{ identifier: id("ns", "x"), ...append(2, 2, 1) }, { identifier: id("ns", "y"), ...append(3, 1, null) }] });
    await at;
    const other = setup(s.fs, s.clock);
    s.clock.t += TXN_TIMEOUT_MS + 1;
    expect((await other.call("POST", "/namespaces/ns/tables/x", append(4, 2, 1))).status).toBe(200);
    release();
    expect((await txn).status).toBe(409);
    expect((await other.call("GET", "/namespaces/ns/tables/y")).body.metadata["current-snapshot-id"]).toBe(null);
  });
});
