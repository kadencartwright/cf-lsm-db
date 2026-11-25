/**
 * A small Apache Iceberg REST catalog built on the engine's primitives.
 *
 * Durability/atomicity: each table's history is a chain of numbered pointer
 * records `catalog/t/<ns>/<table>/v/<N:16>` created with If-None-Match:* —
 * the same fencing pattern as the shard commit chain. A commit (1) loads the
 * current version N, (2) checks the client's requirements against it, (3)
 * applies the updates, (4) writes a uniquely named metadata JSON file under the
 * table location, then (5) conditionally creates pointer N+1. Losing step 5 to a
 * concurrent writer is a 409 CommitFailed; nothing is ever overwritten.
 * Callers may serialize commits per table (the Durable Object host does) but
 * correctness does not depend on it.
 *
 * Exactly-once export guard: a snapshot whose summary carries `slate.shard`,
 * `slate.seq_from`, `slate.seq_to` must start exactly at the shard's committed
 * watermark + 1 (kept in table property `slate.export.shard.<n>`). Anything
 * else — a duplicate, an overlap, a gap — is rejected with 409 regardless of
 * client-side retry/rebase behavior.
 *
 * Implemented REST subset (what PyIceberg 0.12 and DuckDB 1.5 use): config,
 * namespaces (list/create/load/exists/drop/update properties), tables
 * (list/create/load/exists/commit/drop), and the Iceberg v2 metadata updates
 * listed in `applyUpdate`. Views, rename, register, multi-table transactions,
 * credential vending and auth are not implemented.
 */
import { fromUtf8, randomId, utf8 } from "../core/bytes.ts";
import type { ObjectStore } from "../core/store.ts";

export class CatalogError extends Error {
  constructor(
    readonly status: number,
    readonly type: string,
    message: string,
  ) {
    super(message);
  }
  toJSON() {
    return { error: { message: this.message, type: this.type, code: this.status } };
  }
}
const notFound = (type: string, m: string) => new CatalogError(404, type, m);
const conflict = (m: string, type = "CommitFailedException") => new CatalogError(409, type, m);
const bad = (m: string) => new CatalogError(400, "BadRequestException", m);

type Json = any;
const pad = (n: number) => String(n).padStart(16, "0");
const enc = (s: string) => encodeURIComponent(s);

export interface CatalogOptions {
  /** Where table locations are created, e.g. "s3://warehouse". */
  warehouse: string;
  /** Translate a table location URI to an object key in `store` (e.g. strip "s3://warehouse/"). */
  keyFor: (uri: string) => string;
  /** Object-store properties handed to clients in GET /v1/config overrides. */
  clientProperties?: Record<string, string>;
  now?: () => number;
}

interface Pointer {
  v: number;
  metadataLocation: string;
  ts: number;
}

export class IcebergCatalog {
  private locks = new Map<string, Promise<unknown>>();
  stats = { commits: 0, conflicts: 0, exportRejects: 0 };
  constructor(
    private readonly store: ObjectStore,
    private readonly o: CatalogOptions,
  ) {}
  private now() {
    return (this.o.now ?? Date.now)();
  }

  // ---------------- keys ----------------
  private nsKey = (ns: string) => `catalog/ns/${enc(ns)}.json`;
  private ptrPrefix = (ns: string, t: string) => `catalog/t/${enc(ns)}/${enc(t)}/v/`;
  private tablesPrefix = (ns: string) => `catalog/t/${enc(ns)}/`;

  /** Serialize work per key within this process (the DO gives the same per table). */
  private async locked<T>(key: string, f: () => Promise<T>): Promise<T> {
    const prev = this.locks.get(key) ?? Promise.resolve();
    const p = prev.then(f, f);
    this.locks.set(key, p.catch(() => undefined));
    return p;
  }

  // ---------------- namespaces ----------------
  async listNamespaces(): Promise<string[][]> {
    const out: string[][] = [];
    let cursor: string | undefined;
    do {
      const p = await this.store.list("catalog/ns/", { cursor });
      for (const o of p.objects) {
        const b = await this.store.get(o.key);
        if (b && !JSON.parse(fromUtf8(b)).dropped) out.push([decodeURIComponent(o.key.slice(11, -5))]);
      }
      cursor = p.cursor;
    } while (cursor);
    return out;
  }
  async loadNamespace(ns: string): Promise<Record<string, string>> {
    const b = await this.store.get(this.nsKey(ns));
    const j = b ? JSON.parse(fromUtf8(b)) : null;
    if (!j || j.dropped) throw notFound("NoSuchNamespaceException", `Namespace does not exist: ${ns}`);
    return j.properties ?? {};
  }
  async createNamespace(ns: string, properties: Record<string, string> = {}) {
    // Namespace records are tiny; a re-create after drop overwrites the tombstone conditionally.
    if (!(await this.store.putIfAbsent(this.nsKey(ns), utf8(JSON.stringify({ properties }))))) {
      const b = await this.store.get(this.nsKey(ns));
      if (b && !JSON.parse(fromUtf8(b)).dropped) throw conflict(`Namespace already exists: ${ns}`, "AlreadyExistsException");
      await this.store.put(this.nsKey(ns), utf8(JSON.stringify({ properties })));
    }
    return { namespace: [ns], properties };
  }
  async updateNamespaceProperties(ns: string, removals: string[] = [], updates: Record<string, string> = {}) {
    return this.locked(`ns:${ns}`, async () => {
      const props = { ...(await this.loadNamespace(ns)) };
      const removed = removals.filter((k) => k in props);
      for (const k of removals) delete props[k];
      Object.assign(props, updates);
      await this.store.put(this.nsKey(ns), utf8(JSON.stringify({ properties: props })));
      return { updated: Object.keys(updates), removed, missing: removals.filter((k) => !removed.includes(k)) };
    });
  }
  async dropNamespace(ns: string) {
    await this.loadNamespace(ns);
    if ((await this.listTables(ns)).length) throw conflict(`Namespace not empty: ${ns}`, "NamespaceNotEmptyException");
    await this.store.put(this.nsKey(ns), utf8(JSON.stringify({ dropped: true })));
  }

  // ---------------- table pointer chain ----------------
  /** Last known pointer per table. Only an accelerator: we always probe forward for newer versions. */
  private heads = new Map<string, Pointer & { dropped?: boolean }>();

  private async head(ns: string, t: string): Promise<Pointer | null> {
    const ck = `${ns}\u0000${t}`;
    const cached = this.heads.get(ck);
    if (cached) {
      let ptr = cached;
      for (;;) {
        const nb = await this.store.get(this.ptrPrefix(ns, t) + pad(ptr.v + 1)); // Class B probe, no LIST
        if (!nb) break;
        ptr = JSON.parse(fromUtf8(nb));
      }
      this.heads.set(ck, ptr);
      return ptr.dropped ? null : ptr;
    }
    let last: string | undefined;
    let cursor: string | undefined;
    do {
      const p = await this.store.list(this.ptrPrefix(ns, t), { cursor });
      if (p.objects.length) last = p.objects[p.objects.length - 1]!.key;
      cursor = p.cursor;
    } while (cursor);
    if (!last) return null;
    // Probe forward in case a newer pointer was created after the listing.
    let ptr = JSON.parse(fromUtf8((await this.store.get(last))!)) as Pointer & { dropped?: boolean };
    for (;;) {
      const nb = await this.store.get(this.ptrPrefix(ns, t) + pad(ptr.v + 1));
      if (!nb) break;
      ptr = JSON.parse(fromUtf8(nb));
    }
    this.heads.set(ck, ptr);
    return (ptr as { dropped?: boolean }).dropped ? null : ptr;
  }
  private async readMetadata(loc: string): Promise<Json> {
    const b = await this.store.get(this.o.keyFor(loc));
    if (!b) throw new CatalogError(500, "ServiceFailureException", `metadata file missing: ${loc}`);
    return JSON.parse(fromUtf8(b));
  }
  private async publish(ns: string, t: string, v: number, metadata: Json, extra: Partial<Pointer> & { dropped?: boolean } = {}) {
    let loc = "";
    if (metadata) {
      loc = `${metadata.location}/metadata/${String(v).padStart(5, "0")}-${crypto.randomUUID()}.metadata.json`;
      await this.store.put(this.o.keyFor(loc), utf8(JSON.stringify(metadata))); // unique name: artifact first
    }
    const ok = await this.store.putIfAbsent(this.ptrPrefix(ns, t) + pad(v), utf8(JSON.stringify({ v, metadataLocation: loc, ts: this.now(), ...extra })));
    if (ok) this.heads.set(`${ns}\u0000${t}`, { v, metadataLocation: loc, ts: this.now(), ...extra });
    if (!ok) {
      this.stats.conflicts++;
      throw conflict(`Commit failed: table ${ns}.${t} was concurrently updated (version ${v} taken)`);
    }
    return loc;
  }

  async listTables(ns: string): Promise<{ namespace: string[]; name: string }[]> {
    await this.loadNamespace(ns);
    const names = new Set<string>();
    let cursor: string | undefined;
    do {
      const p = await this.store.list(this.tablesPrefix(ns), { cursor });
      for (const o of p.objects) names.add(decodeURIComponent(o.key.slice(this.tablesPrefix(ns).length).split("/")[0]!));
      cursor = p.cursor;
    } while (cursor);
    const out = [];
    for (const n of names) if (await this.head(ns, n)) out.push({ namespace: [ns], name: n });
    return out;
  }

  async loadTable(ns: string, t: string) {
    const ptr = await this.head(ns, t);
    if (!ptr) throw notFound("NoSuchTableException", `Table does not exist: ${ns}.${t}`);
    return { "metadata-location": ptr.metadataLocation, metadata: await this.readMetadata(ptr.metadataLocation), config: {} };
  }

  async createTable(ns: string, req: Json) {
    await this.loadNamespace(ns);
    const name = req.name;
    if (!name || !req.schema) throw bad("name and schema are required");
    return this.locked(`t:${ns}.${name}`, async () => {
      const prev = await this.head(ns, name);
      if (prev) throw conflict(`Table already exists: ${ns}.${name}`, "AlreadyExistsException");
      const now = this.now();
      const schema = { ...req.schema, "schema-id": req.schema["schema-id"] ?? 0 };
      const spec = req["partition-spec"] ?? { fields: [] };
      let pid = 999;
      const specFields = (spec.fields ?? []).map((f: Json) => ({ ...f, "field-id": f["field-id"] ?? ++pid }));
      const order = req["write-order"] && (req["write-order"].fields ?? []).length ? { ...req["write-order"], "order-id": req["write-order"]["order-id"] || 1 } : { "order-id": 0, fields: [] };
      const location = req.location ?? `${this.o.warehouse}/${ns}/${name}`;
      const metadata = {
        "format-version": 2,
        "table-uuid": crypto.randomUUID(),
        location,
        "last-sequence-number": 0,
        "last-updated-ms": now,
        "last-column-id": maxFieldId(schema),
        "current-schema-id": schema["schema-id"],
        schemas: [schema],
        "default-spec-id": 0,
        "partition-specs": [{ "spec-id": 0, fields: specFields }],
        "last-partition-id": Math.max(999, ...specFields.map((f: Json) => f["field-id"])),
        "default-sort-order-id": order["order-id"],
        "sort-orders": order["order-id"] === 0 ? [order] : [{ "order-id": 0, fields: [] }, order],
        properties: req.properties ?? {},
        "current-snapshot-id": null,
        refs: {},
        snapshots: [],
        statistics: [],
        "partition-statistics": [],
        "snapshot-log": [],
        "metadata-log": [],
      };
      if (req["stage-create"]) return { "metadata-location": null, metadata, config: {} };
      const v = await this.nextVersionAfterDrop(ns, name);
      const loc = await this.publish(ns, name, v, metadata);
      return { "metadata-location": loc, metadata, config: {} };
    });
  }
  /** Version numbers are never reused, even across drop/re-create (fencing). */
  private async nextVersionAfterDrop(ns: string, t: string) {
    let last = 0;
    let cursor: string | undefined;
    do {
      const p = await this.store.list(this.ptrPrefix(ns, t), { cursor });
      for (const o of p.objects) last = Math.max(last, Number(o.key.slice(-16)));
      cursor = p.cursor;
    } while (cursor);
    return last + 1;
  }

  async dropTable(ns: string, t: string) {
    return this.locked(`t:${ns}.${t}`, async () => {
      const ptr = await this.head(ns, t);
      if (!ptr) throw notFound("NoSuchTableException", `Table does not exist: ${ns}.${t}`);
      await this.publish(ns, t, ptr.v + 1, null, { dropped: true });
    });
  }

  /** POST /v1/namespaces/{ns}/tables/{t}: requirements + updates → new metadata version. */
  async commitTable(ns: string, t: string, req: Json) {
    return this.locked(`t:${ns}.${t}`, async () => {
      const ptr = await this.head(ns, t);
      const creating = (req.requirements ?? []).some((r: Json) => r.type === "assert-create");
      if (!ptr && !creating) throw notFound("NoSuchTableException", `Table does not exist: ${ns}.${t}`);
      if (ptr && creating) throw conflict(`Table already exists: ${ns}.${t}`);
      const base = ptr ? await this.readMetadata(ptr.metadataLocation) : null;
      for (const r of req.requirements ?? []) checkRequirement(r, base);
      let md: Json = base ? structuredClone(base) : null;
      if (!md) throw bad("staged create via commit is not supported; create the table first");
      const now = this.now();
      for (const u of req.updates ?? []) md = applyUpdate(md, u, now, this);
      md["last-updated-ms"] = now;
      md["metadata-log"] = [...(md["metadata-log"] ?? []), { "timestamp-ms": base["last-updated-ms"], "metadata-file": ptr!.metadataLocation }].slice(-100);
      cleanMetadata(md);
      const loc = await this.publish(ns, t, ptr!.v + 1, md);
      this.stats.commits++;
      return { "metadata-location": loc, metadata: md };
    });
  }

  /** Called by applyUpdate for each added snapshot: the server-side exactly-once export guard. */
  guardExport(md: Json, snapshot: Json) {
    const s = snapshot.summary ?? {};
    if (s["slate.shard"] === undefined) return;
    const shard = s["slate.shard"];
    const from = Number(s["slate.seq_from"]);
    const to = Number(s["slate.seq_to"]);
    const key = `slate.export.shard.${shard}`;
    const last = Number(md.properties?.[key] ?? 0);
    if (!(to >= from) || from !== last + 1) {
      this.stats.exportRejects++;
      throw conflict(`slate export guard: shard ${shard} range [${from}, ${to}] does not continue committed watermark ${last}${to <= last ? " (already committed)" : ""}`);
    }
    md.properties = { ...(md.properties ?? {}), [key]: String(to) };
  }
}

function maxFieldId(t: Json): number {
  let m = 0;
  const walk = (x: Json) => {
    if (!x || typeof x !== "object") return;
    if (typeof x.id === "number") m = Math.max(m, x.id);
    for (const k of ["fields"]) if (Array.isArray(x[k])) x[k].forEach((f: Json) => (m = Math.max(m, f.id ?? 0), walk(f.type)));
    if (x.type === "list") (m = Math.max(m, x["element-id"] ?? 0)), walk(x.element);
    if (x.type === "map") (m = Math.max(m, x["key-id"] ?? 0, x["value-id"] ?? 0)), walk(x.key), walk(x.value);
  };
  walk(t);
  return m;
}

function checkRequirement(r: Json, md: Json | null) {
  const fail = (m: string) => {
    throw conflict(`Requirement failed: ${m}`);
  };
  switch (r.type) {
    case "assert-create":
      if (md) fail("table already exists");
      return;
    case "assert-table-uuid":
      if (md["table-uuid"] !== r.uuid) fail("table UUID does not match");
      return;
    case "assert-ref-snapshot-id": {
      const cur = md.refs?.[r.ref]?.["snapshot-id"] ?? null;
      if ((r["snapshot-id"] ?? null) !== cur) fail(`branch ${r.ref} has changed: expected id ${r["snapshot-id"]} != ${cur}`);
      return;
    }
    case "assert-last-assigned-field-id":
      if (md["last-column-id"] !== r["last-assigned-field-id"]) fail("last assigned field id changed");
      return;
    case "assert-current-schema-id":
      if (md["current-schema-id"] !== r["current-schema-id"]) fail("current schema changed");
      return;
    case "assert-last-assigned-partition-id":
      if (md["last-partition-id"] !== r["last-assigned-partition-id"]) fail("last assigned partition id changed");
      return;
    case "assert-default-spec-id":
      if (md["default-spec-id"] !== r["default-spec-id"]) fail("default spec changed");
      return;
    case "assert-default-sort-order-id":
      if (md["default-sort-order-id"] !== r["default-sort-order-id"]) fail("default sort order changed");
      return;
    default:
      throw bad(`unsupported requirement ${r.type}`);
  }
}

function applyUpdate(md: Json, u: Json, now: number, cat: IcebergCatalog): Json {
  switch (u.action) {
    case "assign-uuid":
      md["table-uuid"] = u.uuid;
      break;
    case "upgrade-format-version":
      md["format-version"] = Math.max(md["format-version"], u["format-version"]);
      break;
    case "add-schema": {
      const id = u.schema["schema-id"] ?? Math.max(-1, ...md.schemas.map((s: Json) => s["schema-id"])) + 1;
      md.schemas = [...md.schemas.filter((s: Json) => s["schema-id"] !== id), { ...u.schema, "schema-id": id }];
      md["last-column-id"] = Math.max(md["last-column-id"], u["last-column-id"] ?? maxFieldId(u.schema));
      md._lastAddedSchema = id;
      break;
    }
    case "set-current-schema":
      md["current-schema-id"] = u["schema-id"] === -1 ? md._lastAddedSchema : u["schema-id"];
      break;
    case "add-spec": {
      const id = u.spec["spec-id"] ?? Math.max(-1, ...md["partition-specs"].map((s: Json) => s["spec-id"])) + 1;
      md["partition-specs"] = [...md["partition-specs"], { ...u.spec, "spec-id": id }];
      md["last-partition-id"] = Math.max(md["last-partition-id"], ...(u.spec.fields ?? []).map((f: Json) => f["field-id"] ?? 0));
      md._lastAddedSpec = id;
      break;
    }
    case "set-default-spec":
      md["default-spec-id"] = u["spec-id"] === -1 ? md._lastAddedSpec : u["spec-id"];
      break;
    case "add-sort-order": {
      const id = u["sort-order"]["order-id"] ?? Math.max(0, ...md["sort-orders"].map((s: Json) => s["order-id"])) + 1;
      md["sort-orders"] = [...md["sort-orders"].filter((s: Json) => s["order-id"] !== id), { ...u["sort-order"], "order-id": id }];
      md._lastAddedOrder = id;
      break;
    }
    case "set-default-sort-order":
      md["default-sort-order-id"] = u["sort-order-id"] === -1 ? md._lastAddedOrder : u["sort-order-id"];
      break;
    case "add-snapshot": {
      const s = u.snapshot;
      if (md.snapshots.some((x: Json) => x["snapshot-id"] === s["snapshot-id"])) throw conflict(`snapshot ${s["snapshot-id"]} already exists`);
      if (md["format-version"] >= 2 && s["sequence-number"] !== undefined && s["sequence-number"] <= md["last-sequence-number"])
        throw conflict(`snapshot sequence number ${s["sequence-number"]} is not newer than ${md["last-sequence-number"]}`);
      cat.guardExport(md, s);
      md.snapshots = [...md.snapshots, s];
      md["last-sequence-number"] = Math.max(md["last-sequence-number"], s["sequence-number"] ?? 0);
      break;
    }
    case "set-snapshot-ref": {
      const { action: _a, "ref-name": name, ...ref } = u;
      if (!md.snapshots.some((x: Json) => x["snapshot-id"] === ref["snapshot-id"])) throw bad(`unknown snapshot ${ref["snapshot-id"]}`);
      md.refs = { ...md.refs, [name]: ref };
      if (name === "main") {
        md["current-snapshot-id"] = ref["snapshot-id"];
        md["snapshot-log"] = [...md["snapshot-log"], { "timestamp-ms": now, "snapshot-id": ref["snapshot-id"] }];
      }
      break;
    }
    case "remove-snapshot-ref": {
      const { [u["ref-name"]]: _r, ...rest } = md.refs;
      md.refs = rest;
      if (u["ref-name"] === "main") md["current-snapshot-id"] = null;
      break;
    }
    case "remove-snapshots": {
      const ids = new Set(u["snapshot-ids"]);
      md.snapshots = md.snapshots.filter((s: Json) => !ids.has(s["snapshot-id"]));
      md["snapshot-log"] = md["snapshot-log"].filter((s: Json) => !ids.has(s["snapshot-id"]));
      break;
    }
    case "set-location":
      md.location = u.location;
      break;
    case "set-properties":
      for (const k of Object.keys(u.updates ?? {})) if (k.startsWith("slate.export.")) throw bad(`${k} is managed by the catalog`);
      md.properties = { ...md.properties, ...u.updates };
      break;
    case "remove-properties":
      md.properties = Object.fromEntries(Object.entries(md.properties ?? {}).filter(([k]) => !u.removals.includes(k) || k.startsWith("slate.export.")));
      break;
    case "set-statistics":
      md.statistics = [...(md.statistics ?? []).filter((s: Json) => s["snapshot-id"] !== u.statistics["snapshot-id"]), u.statistics];
      break;
    case "remove-statistics":
      md.statistics = (md.statistics ?? []).filter((s: Json) => s["snapshot-id"] !== u["snapshot-id"]);
      break;
    default:
      throw bad(`unsupported update ${u.action}`);
  }
  return md;
}

/** Strip transient bookkeeping fields before a metadata document is persisted/returned. */
export function cleanMetadata(md: Json) {
  delete md._lastAddedSchema;
  delete md._lastAddedSpec;
  delete md._lastAddedOrder;
  return md;
}

// ---------------- HTTP routing (shared by the Node server and the Worker/DO host) ----------------

export async function handleCatalogRequest(cat: IcebergCatalog, req: Request, opts: { clientProperties?: Record<string, string> } = {}): Promise<Response> {
  const json = (v: unknown, status = 200) => new Response(v === null ? null : JSON.stringify(v), { status, headers: { "content-type": "application/json" } });
  try {
    const u = new URL(req.url);
    const parts = u.pathname.split("/").filter(Boolean).map(decodeURIComponent);
    if (parts[0] !== "v1") return json(new CatalogError(404, "NotFoundException", "not found").toJSON(), 404);
    // Optional {prefix} segment is ignored.
    const p = parts[1] === "config" || parts[1] === "namespaces" ? parts.slice(1) : parts.slice(2);
    const m = req.method;
    const body = async () => (m === "GET" || m === "HEAD" || m === "DELETE" ? {} : ((await req.json().catch(() => ({}))) as Json));
    if (p[0] === "config") return json({ defaults: {}, overrides: opts.clientProperties ?? {}, endpoints: ENDPOINTS });
    if (p[0] !== "namespaces") return json(new CatalogError(404, "NotFoundException", "unsupported endpoint").toJSON(), 404);
    if (p.length === 1) {
      if (m === "GET") return json({ namespaces: await cat.listNamespaces() });
      if (m === "POST") {
        const b = await body();
        return json(await cat.createNamespace((b.namespace ?? []).join("\u001f"), b.properties));
      }
    }
    const ns = (p[1] ?? "").split("\u001f").join("\u001f");
    if (p.length === 2) {
      if (m === "GET") return json({ namespace: [ns], properties: await cat.loadNamespace(ns) });
      if (m === "HEAD") return (await cat.loadNamespace(ns), new Response(null, { status: 204 }));
      if (m === "DELETE") return (await cat.dropNamespace(ns), new Response(null, { status: 204 }));
    }
    if (p[2] === "properties" && m === "POST") {
      const b = await body();
      return json(await cat.updateNamespaceProperties(ns, b.removals, b.updates));
    }
    if (p[2] === "tables") {
      if (p.length === 3 && m === "GET") return json({ identifiers: await cat.listTables(ns) });
      if (p.length === 3 && m === "POST") {
        const r = await cat.createTable(ns, await body());
        return json({ ...r, metadata: cleanMetadata(r.metadata) });
      }
      const t = p[3]!;
      if (m === "GET") {
        const r = await cat.loadTable(ns, t);
        return json({ ...r, metadata: cleanMetadata(r.metadata) });
      }
      if (m === "HEAD") return (await cat.loadTable(ns, t), new Response(null, { status: 204 }));
      if (m === "DELETE") return (await cat.dropTable(ns, t), new Response(null, { status: 204 }));
      if (m === "POST" && p.length === 4) {
        const r = await cat.commitTable(ns, t, await body());
        return json({ ...r, metadata: cleanMetadata(r.metadata) });
      }
      if (m === "POST" && p[4] === "metrics") return new Response(null, { status: 204 });
    }
    return json(new CatalogError(404, "NotFoundException", `unsupported ${m} ${u.pathname}`).toJSON(), 404);
  } catch (x) {
    if (x instanceof CatalogError) return json(x.toJSON(), x.status);
    return json({ error: { message: String((x as Error)?.stack ?? x), type: "ServiceFailureException", code: 500 } }, 500);
  }
}

const ENDPOINTS = [
  "GET /v1/{prefix}/namespaces",
  "POST /v1/{prefix}/namespaces",
  "HEAD /v1/{prefix}/namespaces/{namespace}",
  "GET /v1/{prefix}/namespaces/{namespace}",
  "DELETE /v1/{prefix}/namespaces/{namespace}",
  "POST /v1/{prefix}/namespaces/{namespace}/properties",
  "GET /v1/{prefix}/namespaces/{namespace}/tables",
  "POST /v1/{prefix}/namespaces/{namespace}/tables",
  "HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}",
  "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
  "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}",
  "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}",
  "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/metrics",
];

export { randomId };
