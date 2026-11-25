/**
 * Hand-rolled Iceberg REST catalog: protocol tests through the HTTP handler,
 * plus crash-recovery tests that kill a catalog instance at a storage step
 * (FaultStore "crash" = the process dies there) and recover with a fresh one.
 */
import { describe, expect, it } from "@effect/vitest";
import { Deferred, Effect, Exit, Fiber } from "effect";
import { type HandlerOptions, handleCatalogRequest, IcebergCatalog, TXN_TIMEOUT_MS } from "../../src/catalog/core.ts";
import { type MemStore, memStore, type ObjectStoreShape } from "@slate/lsm-r2-db";
import { type FaultStore, faultStore, type StoreOp } from "@slate/lsm-r2-db/testing";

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
function setup(store: ObjectStoreShape = memStore(), clock = new Clock(), opts: HandlerOptions = {}) {
  const mk = () => new IcebergCatalog(store, { warehouse: "s3://wh", keyFor: (u) => u.replace("s3://wh/", ""), now: clock.now });
  let cat = mk();
  const call = (method: string, path: string, body?: unknown, headers: Record<string, string> = {}) =>
    Effect.gen(function* () {
      const r = yield* handleCatalogRequest(cat, new Request(`http://c/v1${path}`, { method, headers: { "content-type": "application/json", ...headers }, body: body === undefined ? undefined : typeof body === "string" ? body : JSON.stringify(body) }), opts);
      return { status: r.status, body: r.status === 204 ? null : ((yield* Effect.promise(() => r.json())) as any) };
    });
  return { store, clock, call, cat: () => cat, restart: () => (cat = mk()) };
}
const id = (ns: string, name: string) => ({ namespace: [ns], name });
/** Fault-wrapped stores keep their in-memory base reachable for assertions. */
const bases = new WeakMap<object, MemStore>();
const faulty = (base: MemStore = memStore()) => {
  const fs = faultStore(base);
  bases.set(fs, base);
  return fs;
};
const memOf = (s: ObjectStoreShape) => bases.get(s) ?? (s as MemStore);

describe("catalog protocol", () => {
  it.live("tables: create/load/commit/list/drop with versioned metadata", () =>
    Effect.gen(function* () {
      const { call } = setup();
      expect((yield* call("POST", "/namespaces", { namespace: ["ns"] })).status).toBe(200);
      expect((yield* call("POST", "/namespaces", { namespace: ["ns"] })).status).toBe(409);
      const t = yield* call("POST", "/namespaces/ns/tables", { name: "t", schema, "partition-spec": { fields: [{ "source-id": 2, transform: "day", name: "day" }] } });
      expect(t.body.metadata["partition-specs"][0].fields[0]["field-id"]).toBe(1000);
      expect((yield* call("POST", "/namespaces/ns/tables/t", append(11, 1, null))).body.metadata["current-snapshot-id"]).toBe(11);
      expect((yield* call("POST", "/namespaces/ns/tables/t", append(12, 2, null))).status).toBe(409); // stale parent
      expect((yield* call("GET", "/namespaces/ns/tables")).body.identifiers).toEqual([id("ns", "t")]);
      expect((yield* call("DELETE", "/namespaces/ns/tables/t")).status).toBe(204);
      expect((yield* call("GET", "/namespaces/ns/tables/t")).status).toBe(404);
      const again = yield* call("POST", "/namespaces/ns/tables", { name: "t", schema });
      expect(again.body["metadata-location"]).toMatch(/\/00004-/); // versions never reused
    }),
  );

  it.live("two catalog instances over one store: exactly one commit wins", () =>
    Effect.gen(function* () {
      const store = memStore();
      const a = setup(store);
      const b = setup(store);
      yield* a.call("POST", "/namespaces", { namespace: ["ns"] });
      yield* a.call("POST", "/namespaces/ns/tables", { name: "t", schema });
      const rs = yield* Effect.all([a.call("POST", "/namespaces/ns/tables/t", append(5, 1, null)), b.call("POST", "/namespaces/ns/tables/t", append(6, 1, null))], { concurrency: "unbounded" });
      expect(rs.map((r) => r.status).sort()).toEqual([200, 409]);
      expect((yield* a.call("GET", "/namespaces/ns/tables/t")).body.metadata.snapshots.length).toBe(1);
    }),
  );

  it.live("export guard rejects duplicates/gaps and protects its watermark", () =>
    Effect.gen(function* () {
      const { call } = setup();
      yield* call("POST", "/namespaces", { namespace: ["ns"] });
      yield* call("POST", "/namespaces/ns/tables", { name: "t", schema });
      const r = (s: Record<string, string>) => ({ "slate.shard": "0", ...s });
      expect((yield* call("POST", "/namespaces/ns/tables/t", append(1, 1, null, r({ "slate.seq_from": "1", "slate.seq_to": "50" })))).status).toBe(200);
      const dup = yield* call("POST", "/namespaces/ns/tables/t", append(2, 2, 1, r({ "slate.seq_from": "1", "slate.seq_to": "50" })));
      expect(dup.status).toBe(409);
      expect(dup.body.error.message).toMatch(/already committed/);
      expect((yield* call("POST", "/namespaces/ns/tables/t", append(3, 2, 1, r({ "slate.seq_from": "60", "slate.seq_to": "70" })))).status).toBe(409);
      expect((yield* call("POST", "/namespaces/ns/tables/t", { updates: [{ action: "set-properties", updates: { "slate.export.shard.0": "999" } }] })).status).toBe(400);
      expect((yield* call("POST", "/namespaces/ns/tables/t", { updates: [{ action: "remove-properties", removals: ["slate.export.shard.0"] }] })).status).toBe(400);
    }),
  );

  it.live("metadata GC: previous-versions-max + delete-after-commit; failed commits leave no files", () =>
    Effect.gen(function* () {
      const { call, store } = setup();
      yield* call("POST", "/namespaces", { namespace: ["ns"] });
      yield* call("POST", "/namespaces/ns/tables", { name: "t", schema, properties: { "write.metadata.delete-after-commit.enabled": "true", "write.metadata.previous-versions-max": "3" } });
      let parent: number | null = null;
      for (let i = 1; i <= 10; i++) {
        expect((yield* call("POST", "/namespaces/ns/tables/t", append(i, i, parent))).status).toBe(200);
        parent = i;
      }
      const files = () => [...memOf(store).objects.keys()].filter((k) => k.startsWith("ns/t/metadata/"));
      const md = (yield* call("GET", "/namespaces/ns/tables/t")).body;
      expect(md.metadata["metadata-log"].length).toBe(3);
      expect(files().sort()).toEqual([md["metadata-location"], ...md.metadata["metadata-log"].map((e: any) => e["metadata-file"])].map((l: string) => l.replace("s3://wh/", "")).sort());
      const before = files().length;
      expect((yield* call("POST", "/namespaces/ns/tables/t", append(99, 11, 1))).status).toBe(409);
      expect(files().length).toBe(before);
    }),
  );

  it.live("views: create/replace/list/rename/drop; tables and views share a name space", () =>
    Effect.gen(function* () {
      const { call } = setup();
      yield* call("POST", "/namespaces", { namespace: ["ns"] });
      const vv = (sql: string) => ({ "version-id": 1, "timestamp-ms": 1, "schema-id": 0, summary: { "engine-name": "duckdb" }, representations: [{ type: "sql", sql, dialect: "duckdb" }], "default-namespace": ["ns"] });
      const v = yield* call("POST", "/namespaces/ns/views", { name: "daily", schema, "view-version": vv("select 1") });
      expect(v.status).toBe(200);
      expect((yield* call("POST", "/namespaces/ns/tables", { name: "daily", schema })).status).toBe(409);
      const upd = yield* call("POST", "/namespaces/ns/views/daily", {
        requirements: [{ type: "assert-view-uuid", uuid: v.body.metadata["view-uuid"] }],
        updates: [{ action: "add-view-version", "view-version": vv("select 2") }, { action: "set-current-view-version", "view-version-id": -1 }],
      });
      expect(upd.body.metadata["current-version-id"]).toBe(2);
      expect(upd.body.metadata.versions.at(-1).representations[0].sql).toBe("select 2");
      expect((yield* call("POST", "/namespaces/ns/views/daily", { requirements: [{ type: "assert-view-uuid", uuid: "nope" }], updates: [] })).status).toBe(409);
      expect((yield* call("GET", "/namespaces/ns/views")).body.identifiers).toEqual([id("ns", "daily")]);
      expect((yield* call("POST", "/views/rename", { source: id("ns", "daily"), destination: id("ns", "daily2") })).status).toBe(204);
      expect((yield* call("GET", "/namespaces/ns/views/daily")).status).toBe(404);
      expect((yield* call("GET", "/namespaces/ns/views/daily2")).body.metadata["current-version-id"]).toBe(2);
      expect((yield* call("DELETE", "/namespaces/ns/views/daily2")).status).toBe(204);
    }),
  );

  it.live("table rename keeps history; busy targets refused; the old name can be re-created", () =>
    Effect.gen(function* () {
      const { call } = setup();
      yield* call("POST", "/namespaces", { namespace: ["a"] });
      yield* call("POST", "/namespaces", { namespace: ["b"] });
      yield* call("POST", "/namespaces/a/tables", { name: "t", schema });
      yield* call("POST", "/namespaces/a/tables/t", append(1, 1, null));
      yield* call("POST", "/namespaces/b/tables", { name: "busy", schema });
      expect((yield* call("POST", "/tables/rename", { source: id("a", "t"), destination: id("b", "busy") })).status).toBe(409);
      expect((yield* call("POST", "/tables/rename", { source: id("a", "t"), destination: id("b", "t2") })).status).toBe(204);
      expect((yield* call("GET", "/namespaces/b/tables/t2")).body.metadata["current-snapshot-id"]).toBe(1);
      expect((yield* call("GET", "/namespaces/a/tables/t")).status).toBe(404);
      expect((yield* call("POST", "/namespaces/a/tables", { name: "t", schema })).status).toBe(200);
    }),
  );

  it.live("multi-table transactions are atomic", () =>
    Effect.gen(function* () {
      const { call } = setup();
      yield* call("POST", "/namespaces", { namespace: ["ns"] });
      yield* call("POST", "/namespaces/ns/tables", { name: "x", schema });
      yield* call("POST", "/namespaces/ns/tables", { name: "y", schema });
      const ok = yield* call("POST", "/transactions/commit", { "table-changes": [{ identifier: id("ns", "x"), ...append(1, 1, null) }, { identifier: id("ns", "y"), ...append(2, 1, null) }] });
      expect(ok.status).toBe(204);
      expect((yield* call("GET", "/namespaces/ns/tables/x")).body.metadata["current-snapshot-id"]).toBe(1);
      expect((yield* call("GET", "/namespaces/ns/tables/y")).body.metadata["current-snapshot-id"]).toBe(2);
      const bad = yield* call("POST", "/transactions/commit", { "table-changes": [{ identifier: id("ns", "x"), ...append(3, 2, 1) }, { identifier: id("ns", "y"), ...append(4, 2, 999) }] });
      expect(bad.status).toBe(409);
      expect((yield* call("GET", "/namespaces/ns/tables/x")).body.metadata["current-snapshot-id"]).toBe(1);
    }),
  );

  it.live("register adopts an existing metadata file", () =>
    Effect.gen(function* () {
      const { call } = setup();
      yield* call("POST", "/namespaces", { namespace: ["ns"] });
      const t = yield* call("POST", "/namespaces/ns/tables", { name: "t", schema });
      expect((yield* call("POST", "/namespaces/ns/register", { name: "copy", "metadata-location": t.body["metadata-location"] })).status).toBe(200);
      expect((yield* call("GET", "/namespaces/ns/tables/copy")).body.metadata["table-uuid"]).toBe(t.body.metadata["table-uuid"]);
    }),
  );

  it.live("auth: OAuth2 client credentials, bearer tokens, roles; vended credentials", () =>
    Effect.gen(function* () {
      const opts: HandlerOptions = {
        auth: { secret: "k", clients: { reader: { secret: "r", role: "read" }, writer: { secret: "w", role: "write" } } },
        vend: { issuer: { kind: "test", productionGrade: false, issue: (q) => Effect.succeed({ config: { "s3.access-key-id": `key-for-${q.role}`, "s3.prefix": q.location }, expiresAtMs: null, scope: null }) } },
      };
      const { call } = setup(memStore(), new Clock(), opts);
      expect((yield* call("GET", "/namespaces")).status).toBe(401);
      const tok = (cid: string, s: string) => Effect.map(call("POST", "/oauth/tokens", `grant_type=client_credentials&client_id=${cid}&client_secret=${s}&scope=catalog`, { "content-type": "application/x-www-form-urlencoded" }), (x) => x.body);
      expect((yield* tok("writer", "nope")).error).toBe("invalid_client");
      const w = { authorization: `Bearer ${(yield* tok("writer", "w")).access_token}` };
      const r = { authorization: `Bearer ${(yield* tok("reader", "r")).access_token}` };
      expect((yield* call("POST", "/namespaces", { namespace: ["ns"] }, w)).status).toBe(200);
      expect((yield* call("POST", "/namespaces", { namespace: ["ro"] }, r)).status).toBe(403);
      expect((yield* call("POST", "/namespaces/ns/tables", { name: "t", schema }, w)).status).toBe(200);
      expect((yield* call("GET", "/namespaces/ns/tables/t", undefined, r)).body.config).toEqual({});
      const vended = yield* call("GET", "/namespaces/ns/tables/t", undefined, { ...r, "x-iceberg-access-delegation": "vended-credentials" });
      expect(vended.body.config).toEqual({ "s3.access-key-id": "key-for-read", "s3.prefix": "s3://wh/ns/t" });
      expect(vended.body["storage-credentials"][0].prefix).toBe("s3://wh/ns/t");
      expect((yield* call("POST", "/slate/maintenance", { namespace: "ns", table: "t" }, w)).status).toBe(403); // admin only
      expect((yield* call("GET", "/namespaces", undefined, { authorization: "Bearer forged.sig" })).status).toBe(401);
    }),
  );
});

describe("catalog crash recovery (fault injection at storage steps)", () => {
  const seeded = () =>
    Effect.gen(function* () {
      const fs = faulty();
      const s = setup(fs);
      yield* s.call("POST", "/namespaces", { namespace: ["ns"] });
      yield* s.call("POST", "/namespaces/ns/tables", { name: "x", schema });
      yield* s.call("POST", "/namespaces/ns/tables", { name: "y", schema });
      yield* s.call("POST", "/namespaces/ns/tables/x", append(1, 1, null));
      return { fs, ...s };
    });
  /** Crash (the catalog process "dies") on the (skip+1)-th matching call. */
  const crashAt = (fs: FaultStore, op: StoreOp, keyIncludes: string, phase: "before" | "after", skip = 0) => void fs.add({ op, keyIncludes, phase, action: "crash", skip });
  const leftovers = (s: { store: ObjectStoreShape }, prefix: string) => [...memOf(s.store).objects.keys()].filter((k) => k.startsWith(prefix));

  it.live("commit: crash after the metadata file, before the pointer → invisible; orphan swept after grace", () =>
    Effect.gen(function* () {
      const s = yield* seeded();
      crashAt(s.fs, "putIfAbsent", "catalog/t/ns/x/v/", "before");
      expect((yield* s.call("POST", "/namespaces/ns/tables/x", append(2, 2, 1))).status).toBe(500);
      s.fs.clear();
      s.restart();
      expect((yield* s.call("GET", "/namespaces/ns/tables/x")).body.metadata["current-snapshot-id"]).toBe(1);
      expect((yield* s.call("POST", "/slate/maintenance", { namespace: "ns", table: "x", graceMs: 60_000 })).body.deleted).toBe(0); // within grace
      s.clock.t += 120_000;
      expect((yield* s.call("POST", "/slate/maintenance", { namespace: "ns", table: "x", graceMs: 60_000 })).body.deleted).toBe(1);
      expect((yield* s.call("POST", "/namespaces/ns/tables/x", append(2, 2, 1))).status).toBe(200);
    }),
  );

  it.live("commit: crash after the pointer (response lost) → committed; a blind retry is rejected", () =>
    Effect.gen(function* () {
      const s = yield* seeded();
      crashAt(s.fs, "putIfAbsent", "catalog/t/ns/x/v/", "after");
      expect((yield* s.call("POST", "/namespaces/ns/tables/x", append(2, 2, 1))).status).toBe(500);
      s.fs.clear();
      s.restart();
      expect((yield* s.call("GET", "/namespaces/ns/tables/x")).body.metadata["current-snapshot-id"]).toBe(2);
      expect((yield* s.call("POST", "/namespaces/ns/tables/x", append(2, 2, 1))).status).toBe(409);
    }),
  );

  for (const [label, op, key, phase] of [
    ["after the intent, before the tombstone", "putIfAbsent", "catalog/t/ns/x/v/", "before"],
    ["after the tombstone, before the destination pointer", "putIfAbsent", "catalog/t/ns/z/v/", "before"],
    ["after the destination pointer, before releasing the intent", "delete", "catalog/rename/", "before"],
  ] as const) {
    it.live(`rename: crash ${label} → completed on next access (exactly one name exists)`, () =>
      Effect.gen(function* () {
        const s = yield* seeded();
        crashAt(s.fs, op, key, phase);
        expect((yield* s.call("POST", "/tables/rename", { source: id("ns", "x"), destination: id("ns", "z") })).status).toBe(500);
        s.fs.clear();
        s.restart();
        expect((yield* s.call("GET", "/namespaces/ns/tables")).body.identifiers.map((i: any) => i.name)).toEqual(["y", "z"]);
        expect((yield* s.call("GET", "/namespaces/ns/tables/z")).body.metadata["current-snapshot-id"]).toBe(1);
        expect((yield* s.call("GET", "/namespaces/ns/tables/x")).status).toBe(404);
        expect(leftovers(s, "catalog/rename/")).toEqual([]);
      }),
    );
  }

  it.live("rename: aborted when the source moved on before the tombstone was placed", () =>
    Effect.gen(function* () {
      const s = yield* seeded();
      // Intent written, crash before the tombstone…
      crashAt(s.fs, "putIfAbsent", "catalog/t/ns/x/v/", "before");
      expect((yield* s.call("POST", "/tables/rename", { source: id("ns", "x"), destination: id("ns", "z") })).status).toBe(500);
      s.fs.clear();
      // …then the tombstone slot is taken by an ordinary commit from a process that never read the intent.
      const raw = memOf(s.store);
      const slot = [...raw.objects.keys()].filter((k) => k.startsWith("catalog/t/ns/x/v/")).sort().at(-1)!;
      const next = slot.slice(0, -16) + String(Number(slot.slice(-16)) + 1).padStart(16, "0");
      const head = JSON.parse(new TextDecoder().decode(raw.objects.get(slot)!.data));
      yield* raw.putIfAbsent(next, new TextEncoder().encode(JSON.stringify({ ...head, v: head.v + 1 })));
      s.restart();
      expect((yield* s.call("GET", "/namespaces/ns/tables/x")).status).toBe(200);
      expect((yield* s.call("GET", "/namespaces/ns/tables/z")).status).toBe(404);
      expect(leftovers(s, "catalog/rename/")).toEqual([]);
    }),
  );

  // Storage steps of a 2-table transaction: put txn record → putIfAbsent pointer x → pointer y → decision.
  for (const [label, op, key, phase, outcome] of [
    ["before the txn record", "put", "catalog/txn/", "before", "none"],
    ["after the first pending pointer", "putIfAbsent", "catalog/t/ns/y/v/", "before", "none"],
    ["after all pending pointers, before the decision", "putIfAbsent", "catalog/txn/", "before", "none"],
    ["after the decision (response lost)", "putIfAbsent", "catalog/txn/", "after", "all"],
  ] as const) {
    it.live(`transaction: crash ${label} → ${outcome === "all" ? "fully committed" : "never partially visible; stale txn aborted after timeout"}`, () =>
      Effect.gen(function* () {
        const s = yield* seeded();
        crashAt(s.fs, op, key, phase);
        const r = yield* s.call("POST", "/transactions/commit", { "table-changes": [{ identifier: id("ns", "x"), ...append(2, 2, 1) }, { identifier: id("ns", "y"), ...append(3, 1, null) }] });
        expect(r.status).toBe(500);
        s.fs.clear();
        s.restart();
        const cur = () => Effect.all([s.call("GET", "/namespaces/ns/tables/x"), s.call("GET", "/namespaces/ns/tables/y")]).pipe(Effect.map((rs) => rs.map((r) => r.body.metadata["current-snapshot-id"])));
        if (outcome === "all") return expect(yield* cur()).toEqual([2, 3]);
        expect(yield* cur()).toEqual([1, null]);
        const first = yield* s.call("POST", "/namespaces/ns/tables/x", append(4, 2, 1));
        if (first.status === 409) {
          expect(first.body.error.message).toMatch(/locked by transaction/);
          s.clock.t += TXN_TIMEOUT_MS + 1;
          expect((yield* s.call("POST", "/namespaces/ns/tables/x", append(4, 2, 1))).status).toBe(200);
        } else expect(first.status).toBe(200); // crashed before any pending pointer existed
        expect((yield* s.call("POST", "/namespaces/ns/tables/y", append(5, 1, null))).status).toBe(200);
        expect(yield* cur()).toEqual([4, 5]);
      }),
    );
  }

  it.live("an in-flight transaction that outlives the timeout cannot commit after being aborted", () =>
    Effect.gen(function* () {
      const s = yield* seeded();
      // Pause the coordinator just before its decision; meanwhile a writer times it out.
      const gate = yield* Deferred.make<void>();
      const at = yield* Deferred.make<void>();
      s.fs.add({ op: "putIfAbsent", keyIncludes: "catalog/txn/", phase: "before", action: "pause", gate, onFire: () => Deferred.doneUnsafe(at, Exit.void) });
      const txn = yield* Effect.forkChild(s.call("POST", "/transactions/commit", { "table-changes": [{ identifier: id("ns", "x"), ...append(2, 2, 1) }, { identifier: id("ns", "y"), ...append(3, 1, null) }] }));
      yield* Deferred.await(at);
      const other = setup(s.fs, s.clock);
      s.clock.t += TXN_TIMEOUT_MS + 1;
      expect((yield* other.call("POST", "/namespaces/ns/tables/x", append(4, 2, 1))).status).toBe(200);
      yield* Deferred.succeed(gate, undefined);
      expect((yield* Fiber.join(txn)).status).toBe(409);
      expect((yield* other.call("GET", "/namespaces/ns/tables/y")).body.metadata["current-snapshot-id"]).toBe(null);
    }),
  );
});
