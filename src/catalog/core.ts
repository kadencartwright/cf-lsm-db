/**
 * A small Apache Iceberg REST catalog built on the engine's primitives.
 *
 * Storage layout (all in one ObjectStore; nothing else is authoritative):
 *   catalog/ns/<ns>.json                       namespace record (properties / dropped)
 *   catalog/<t|v>/<ns>/<name>/v/<N:16>         pointer chain for a table (t) or view (v),
 *                                              each record created with If-None-Match:*
 *   catalog/rename/<t|v>/<ns>/<name>.json      rename intent, keyed by DESTINATION
 *   catalog/txn/<id>.json                      multi-table transaction record
 *   catalog/txn/<id>.decision                  its decision (committed|aborted), create-if-absent
 *   <location>/metadata/NNNNN-<uuid>.metadata.json   table/view metadata documents
 *
 * Single-object commit: load head N → check requirements → apply updates →
 * write a uniquely named metadata file → conditionally create pointer N+1.
 * Losing step 4 is a 409 CommitFailed; the loser's metadata file is deleted.
 *
 * Multi-table transaction: write every metadata file → write the txn record →
 * create a *pending* pointer (txn=id) in every table → create the decision
 * record "committed". The decision record is the atomic commit point: readers
 * treat a pending pointer as visible only once its decision is "committed";
 * an aborted one is skipped forever; an undecided one blocks commits on that
 * table (409) until decided, and anyone may decide "aborted" after
 * TXN_TIMEOUT_MS. Create-if-absent on the decision makes the outcome unique.
 *
 * Rename (tables and views): (1) create the destination-keyed intent, (2)
 * create a "movedTo" tombstone at source N+1, (3) create the destination
 * pointer, (4) delete the intent. An interrupted rename is completed or
 * aborted by whoever next touches the source or destination: if our source
 * tombstone exists the rename rolls forward; if the source moved on instead,
 * it is aborted.
 *
 * Version numbers are never reused (drop/re-create/rename continue the chain),
 * which keeps create-if-absent fencing sound. Pointer records are never deleted.
 *
 * Exactly-once export guard: a snapshot whose summary carries `slate.shard`,
 * `slate.seq_from`, `slate.seq_to` must start exactly at the shard's committed
 * watermark + 1 (table property `slate.export.shard.<n>`, which clients cannot
 * modify). Duplicates, overlaps and gaps are 409 regardless of client retries.
 */
import { fromUtf8, randomId, toBase64, utf8 } from "../core/bytes.ts";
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
export type Kind = "t" | "v";
const pad = (n: number) => String(n).padStart(16, "0");
const enc = (s: string) => encodeURIComponent(s);
const kindName = (k: Kind) => (k === "t" ? "Table" : "View");
const missing = (k: Kind, ns: string, n: string) => notFound(k === "t" ? "NoSuchTableException" : "NoSuchViewException", `${kindName(k)} does not exist: ${ns}.${n}`);

export const TXN_TIMEOUT_MS = 30_000;
export const ORPHAN_GRACE_MS = 60 * 60 * 1000;

export interface CatalogOptions {
  /** Where table locations are created, e.g. "s3://warehouse". */
  warehouse: string;
  /** Translate a location URI into an object key in `store`. */
  keyFor: (uri: string) => string;
  now?: () => number;
}

interface Pointer {
  v: number;
  metadataLocation: string | null;
  ts: number;
  dropped?: boolean;
  movedTo?: { ns: string; name: string };
  txn?: string;
}
interface Head {
  /** The effective (visible) pointer, or null if the object does not exist. */
  ptr: Pointer | null;
  /** Highest slot used; the next commit targets top+1. */
  top: number;
  /** An undecided transaction holds a pending pointer above `ptr`. */
  pendingTxn?: { id: string; ts: number };
}
interface RenameIntent {
  id: string;
  from: { ns: string; name: string; v: number };
  to: { ns: string; name: string };
  metadataLocation: string;
  ts: number;
}

export class IcebergCatalog {
  private locks = new Map<string, Promise<unknown>>();
  /** Pointer records by key: an accelerator only (records are immutable once created). */
  private ptrCache = new Map<string, Pointer>();
  private topCache = new Map<string, number>();
  stats = { commits: 0, conflicts: 0, exportRejects: 0, txnCommits: 0, txnAborts: 0, renames: 0, metadataFilesDeleted: 0 };
  constructor(
    readonly store: ObjectStore,
    private readonly o: CatalogOptions,
  ) {}
  private now() {
    return (this.o.now ?? Date.now)();
  }

  // ---------------- keys ----------------
  private nsKey = (ns: string) => `catalog/ns/${enc(ns)}.json`;
  private chain = (k: Kind, ns: string, n: string) => `catalog/${k}/${enc(ns)}/${enc(n)}/v/`;
  private renameKey = (k: Kind, ns: string, n: string) => `catalog/rename/${k}/${enc(ns)}/${enc(n)}.json`;
  private txnKey = (id: string) => `catalog/txn/${id}.json`;
  private decisionKey = (id: string) => `catalog/txn/${id}.decision`;

  private async locked<T>(key: string, f: () => Promise<T>): Promise<T> {
    const prev = this.locks.get(key) ?? Promise.resolve();
    const p = prev.then(f, f);
    this.locks.set(key, p.catch(() => undefined));
    return p;
  }
  private async getJson<T>(key: string): Promise<T | null> {
    const b = await this.store.get(key);
    return b ? (JSON.parse(fromUtf8(b)) as T) : null;
  }

  // ---------------- namespaces ----------------
  async listNamespaces(): Promise<string[][]> {
    const out: string[][] = [];
    let cursor: string | undefined;
    do {
      const p = await this.store.list("catalog/ns/", { cursor });
      for (const o of p.objects) {
        const j = await this.getJson<{ dropped?: boolean }>(o.key);
        if (j && !j.dropped) out.push([decodeURIComponent(o.key.slice(11, -5))]);
      }
      cursor = p.cursor;
    } while (cursor);
    return out;
  }
  async loadNamespace(ns: string): Promise<Record<string, string>> {
    const j = await this.getJson<{ properties?: Record<string, string>; dropped?: boolean }>(this.nsKey(ns));
    if (!j || j.dropped) throw notFound("NoSuchNamespaceException", `Namespace does not exist: ${ns}`);
    return j.properties ?? {};
  }
  async createNamespace(ns: string, properties: Record<string, string> = {}) {
    return this.locked(`ns:${ns}`, async () => {
      if (!(await this.store.putIfAbsent(this.nsKey(ns), utf8(JSON.stringify({ properties }))))) {
        const j = await this.getJson<{ dropped?: boolean }>(this.nsKey(ns));
        if (j && !j.dropped) throw conflict(`Namespace already exists: ${ns}`, "AlreadyExistsException");
        await this.store.put(this.nsKey(ns), utf8(JSON.stringify({ properties })));
      }
      return { namespace: [ns], properties };
    });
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
    return this.locked(`ns:${ns}`, async () => {
      await this.loadNamespace(ns);
      if ((await this.list("t", ns)).length || (await this.list("v", ns)).length) throw conflict(`Namespace not empty: ${ns}`, "NamespaceNotEmptyException");
      await this.store.put(this.nsKey(ns), utf8(JSON.stringify({ dropped: true })));
    });
  }

  // ---------------- pointer chains ----------------
  private async pointer(k: Kind, ns: string, n: string, v: number): Promise<Pointer | null> {
    const key = this.chain(k, ns, n) + pad(v);
    const c = this.ptrCache.get(key);
    if (c) return c;
    const p = await this.getJson<Pointer>(key);
    if (p) this.ptrCache.set(key, p);
    return p;
  }
  private async findTop(k: Kind, ns: string, n: string): Promise<number> {
    const ck = this.chain(k, ns, n);
    let top = this.topCache.get(ck);
    if (top === undefined) {
      top = 0;
      let cursor: string | undefined;
      do {
        const p = await this.store.list(ck, { cursor });
        for (const o of p.objects) top = Math.max(top, Number(o.key.slice(-16)));
        cursor = p.cursor;
      } while (cursor);
    }
    // Probe forward (GET, no LIST) for records created since.
    while (await this.pointer(k, ns, n, top + 1)) top++;
    this.topCache.set(ck, top);
    return top;
  }
  private async decision(id: string): Promise<"committed" | "aborted" | null> {
    const d = await this.getJson<{ state: "committed" | "aborted" }>(this.decisionKey(id));
    return d?.state ?? null;
  }
  /** Decide a transaction (create-if-absent: the first decision wins). Returns the final decision. */
  private async decide(id: string, state: "committed" | "aborted") {
    if (!(await this.store.putIfAbsent(this.decisionKey(id), utf8(JSON.stringify({ state, ts: this.now() }))))) return (await this.decision(id))!;
    if (state === "aborted") this.stats.txnAborts++;
    return state;
  }

  private async head(k: Kind, ns: string, n: string): Promise<Head> {
    const top = await this.findTop(k, ns, n);
    let pendingTxn: Head["pendingTxn"];
    for (let v = top; v >= 1; v--) {
      const p = await this.pointer(k, ns, n, v);
      if (!p) continue;
      if (p.txn) {
        const d = await this.decision(p.txn);
        if (d === "aborted") continue;
        if (d === null) {
          pendingTxn ??= { id: p.txn, ts: p.ts };
          continue;
        }
      }
      return { ptr: p.dropped || p.movedTo ? null : p, top, pendingTxn };
    }
    return { ptr: null, top, pendingTxn };
  }

  /** Before writing to an object: settle a stale undecided transaction, or refuse while one is live. */
  private async writableHead(k: Kind, ns: string, n: string): Promise<Head> {
    let h = await this.head(k, ns, n);
    if (h.pendingTxn) {
      if (this.now() - h.pendingTxn.ts < TXN_TIMEOUT_MS) throw conflict(`${kindName(k)} ${ns}.${n} is locked by transaction ${h.pendingTxn.id}`);
      await this.decide(h.pendingTxn.id, "aborted");
      h = await this.head(k, ns, n);
    }
    return h;
  }

  private async readMetadata(loc: string): Promise<Json> {
    const b = await this.store.get(this.o.keyFor(loc));
    if (!b) throw new CatalogError(500, "ServiceFailureException", `metadata file missing: ${loc}`);
    return JSON.parse(fromUtf8(b));
  }
  private async writeMetadata(md: Json, v: number) {
    const loc = `${md.location}/metadata/${String(v).padStart(5, "0")}-${crypto.randomUUID()}.metadata.json`;
    await this.store.put(this.o.keyFor(loc), utf8(JSON.stringify(md))); // unique name: artifact first
    return loc;
  }
  private async createPointer(k: Kind, ns: string, n: string, p: Pointer) {
    const key = this.chain(k, ns, n) + pad(p.v);
    const ok = await this.store.putIfAbsent(key, utf8(JSON.stringify(p)));
    if (ok) {
      this.ptrCache.set(key, p);
      this.topCache.set(this.chain(k, ns, n), Math.max(this.topCache.get(this.chain(k, ns, n)) ?? 0, p.v));
    }
    return ok;
  }
  /** Publish a new metadata document as version v; on a lost race delete our (never visible) file. */
  private async publish(k: Kind, ns: string, n: string, v: number, md: Json) {
    const loc = await this.writeMetadata(md, v);
    if (!(await this.createPointer(k, ns, n, { v, metadataLocation: loc, ts: this.now() }))) {
      this.stats.conflicts++;
      await this.deleteMetadata([loc]);
      throw conflict(`Commit failed: ${kindName(k).toLowerCase()} ${ns}.${n} was concurrently updated (version ${v} taken)`);
    }
    return loc;
  }
  private async deleteMetadata(locs: string[]) {
    if (!locs.length) return;
    try {
      await this.store.delete(locs.map((l) => this.o.keyFor(l)));
      this.stats.metadataFilesDeleted += locs.length;
    } catch {
      /* best effort: the orphan sweep finds anything left behind */
    }
  }

  // ---------------- listing / loading ----------------
  async list(k: Kind, ns: string): Promise<{ namespace: string[]; name: string }[]> {
    await this.loadNamespace(ns);
    const names = async (prefix: string) => {
      const out = new Set<string>();
      let cursor: string | undefined;
      do {
        const p = await this.store.list(prefix, { cursor });
        for (const o of p.objects) out.add(decodeURIComponent(o.key.slice(prefix.length).split("/")[0]!.replace(/\.json$/, "")));
        cursor = p.cursor;
      } while (cursor);
      return out;
    };
    // Settle every in-progress rename of this kind first (normally none: one LIST), including
    // cross-namespace ones, so a listing never shows both the old and the new name.
    let cursor: string | undefined;
    do {
      const p = await this.store.list(`catalog/rename/${k}/`, { cursor });
      for (const o of p.objects) {
        const it = await this.getJson<RenameIntent>(o.key);
        if (it) await this.settleRename(k, it);
      }
      cursor = p.cursor;
    } while (cursor);
    const out = [];
    for (const n of [...(await names(`catalog/${k}/${enc(ns)}/`))].sort()) if ((await this.resolve(k, ns, n)).ptr) out.push({ namespace: [ns], name: n });
    return out;
  }

  /** Head after settling any interrupted rename that involves this name. */
  private async resolve(k: Kind, ns: string, n: string): Promise<Head> {
    const intent = await this.getJson<RenameIntent>(this.renameKey(k, ns, n));
    if (intent) await this.settleRename(k, intent);
    const h = await this.head(k, ns, n);
    if (!h.ptr && h.top > 0) {
      // A source tombstone whose destination intent still exists → finish that rename.
      const p = await this.pointer(k, ns, n, h.top);
      if (p?.movedTo) {
        const di = await this.getJson<RenameIntent>(this.renameKey(k, p.movedTo.ns, p.movedTo.name));
        if (di) await this.settleRename(k, di);
      }
    }
    return h;
  }

  async load(k: Kind, ns: string, n: string) {
    const h = await this.resolve(k, ns, n);
    if (!h.ptr) throw missing(k, ns, n);
    return { "metadata-location": h.ptr.metadataLocation!, metadata: await this.readMetadata(h.ptr.metadataLocation!) };
  }
  private async assertNameFree(ns: string, n: string, what: string) {
    for (const k of ["t", "v"] as const) if ((await this.resolve(k, ns, n)).ptr) throw conflict(`${what}: ${kindName(k)} already exists: ${ns}.${n}`, "AlreadyExistsException");
  }

  // ---------------- tables ----------------
  async createTable(ns: string, req: Json) {
    await this.loadNamespace(ns);
    const name = req.name;
    if (!name || !req.schema) throw bad("name and schema are required");
    return this.locked(`t:${ns}.${name}`, async () => {
      await this.assertNameFree(ns, name, "Cannot create table");
      const metadata = newTableMetadata(req, `${this.o.warehouse}/${ns}/${name}`, this.now());
      if (req["stage-create"]) return { "metadata-location": null, metadata };
      const h = await this.writableHead("t", ns, name);
      const loc = await this.publish("t", ns, name, h.top + 1, metadata);
      return { "metadata-location": loc, metadata };
    });
  }

  async registerTable(ns: string, req: Json) {
    await this.loadNamespace(ns);
    if (!req.name || !req["metadata-location"]) throw bad("name and metadata-location are required");
    return this.locked(`t:${ns}.${req.name}`, async () => {
      await this.assertNameFree(ns, req.name, "Cannot register table");
      const md = await this.readMetadata(req["metadata-location"]);
      const h = await this.writableHead("t", ns, req.name);
      if (!(await this.createPointer("t", ns, req.name, { v: h.top + 1, metadataLocation: req["metadata-location"], ts: this.now() }))) throw conflict("concurrent register");
      return { "metadata-location": req["metadata-location"], metadata: md };
    });
  }

  async drop(k: Kind, ns: string, n: string) {
    return this.locked(`${k}:${ns}.${n}`, async () => {
      await this.resolve(k, ns, n);
      const h = await this.writableHead(k, ns, n);
      if (!h.ptr) throw missing(k, ns, n);
      if (!(await this.createPointer(k, ns, n, { v: h.top + 1, metadataLocation: null, ts: this.now(), dropped: true }))) throw conflict(`concurrent update while dropping ${ns}.${n}`);
    });
  }

  /** Build the next metadata for one object from (requirements, updates). */
  private async prepare(k: Kind, ns: string, n: string, req: Json) {
    await this.resolve(k, ns, n);
    const h = await this.writableHead(k, ns, n);
    if (!h.ptr) throw missing(k, ns, n);
    const base = await this.readMetadata(h.ptr.metadataLocation!);
    for (const r of req.requirements ?? []) (k === "t" ? checkRequirement : checkViewRequirement)(r, base);
    let md: Json = structuredClone(base);
    const now = this.now();
    for (const u of req.updates ?? []) md = k === "t" ? applyUpdate(md, u, now, this) : applyViewUpdate(md, u, now);
    let expired: string[] = [];
    if (k === "t") {
      md["last-updated-ms"] = now;
      const keep = Math.max(1, Number(md.properties?.["write.metadata.previous-versions-max"] ?? 100));
      const log = [...(md["metadata-log"] ?? []), { "timestamp-ms": base["last-updated-ms"], "metadata-file": h.ptr.metadataLocation }];
      md["metadata-log"] = log.slice(-keep);
      if (md.properties?.["write.metadata.delete-after-commit.enabled"] === "true") expired = log.slice(0, Math.max(0, log.length - keep)).map((e: Json) => e["metadata-file"]);
    }
    cleanMetadata(md);
    return { h, md, expired };
  }

  async commit(k: Kind, ns: string, n: string, req: Json) {
    if ((req.requirements ?? []).some((r: Json) => r.type === "assert-create")) throw bad("create-via-commit is not supported; use POST /namespaces/{ns}/tables");
    return this.locked(`${k}:${ns}.${n}`, async () => {
      const { h, md, expired } = await this.prepare(k, ns, n, req);
      const loc = await this.publish(k, ns, n, h.top + 1, md);
      this.stats.commits++;
      await this.deleteMetadata(expired);
      return { "metadata-location": loc, metadata: md };
    });
  }

  /** POST /v1/transactions/commit: all table changes become visible atomically, or none do. */
  async commitTransaction(req: Json) {
    const changes: Json[] = req["table-changes"] ?? [];
    if (!changes.length) throw bad("table-changes is required");
    const ids = changes.map((c) => ({ ns: (c.identifier?.namespace ?? []).join("\u001f"), name: c.identifier?.name as string }));
    if (ids.some((i) => !i.name)) throw bad("every table change needs an identifier");
    if (new Set(ids.map((i) => `${i.ns}.${i.name}`)).size !== ids.length) throw bad("duplicate table in transaction");
    // In-process locks in a canonical order; cross-process safety comes from the pointer CAS + decision record.
    const order = [...ids].sort((a, b) => `${a.ns}.${a.name}`.localeCompare(`${b.ns}.${b.name}`));
    const run = async () => {
      const id = `${this.now().toString(36)}-${randomId(6)}`;
      const prepared = [];
      for (let i = 0; i < changes.length; i++) prepared.push({ ...ids[i]!, ...(await this.prepare("t", ids[i]!.ns, ids[i]!.name, changes[i])) });
      const entries: { ns: string; name: string; v: number; metadataLocation: string }[] = [];
      for (const p of prepared) entries.push({ ns: p.ns, name: p.name, v: p.h.top + 1, metadataLocation: await this.writeMetadata(p.md, p.h.top + 1) });
      await this.store.put(this.txnKey(id), utf8(JSON.stringify({ id, ts: this.now(), tables: entries })));
      for (const e of entries) {
        if (!(await this.createPointer("t", e.ns, e.name, { v: e.v, metadataLocation: e.metadataLocation, ts: this.now(), txn: id }))) {
          await this.decide(id, "aborted");
          await this.deleteMetadata(entries.map((x) => x.metadataLocation));
          this.stats.conflicts++;
          throw conflict(`Transaction ${id} failed: ${e.ns}.${e.name} was concurrently updated`);
        }
      }
      // The commit point. If someone aborted us meanwhile (timeout), the decision says so.
      if ((await this.decide(id, "committed")) !== "committed") throw conflict(`Transaction ${id} was aborted before it could commit`);
      this.stats.txnCommits++;
      for (const p of prepared) await this.deleteMetadata(p.expired);
      return null;
    };
    const lockAll = order.reduceRight<() => Promise<null>>((next, t) => () => this.locked(`t:${t.ns}.${t.name}`, next), run);
    return lockAll();
  }

  // ---------------- views ----------------
  async createView(ns: string, req: Json) {
    await this.loadNamespace(ns);
    const name = req.name;
    if (!name || !req.schema || !req["view-version"]) throw bad("name, schema and view-version are required");
    return this.locked(`v:${ns}.${name}`, async () => {
      await this.assertNameFree(ns, name, "Cannot create view");
      const now = this.now();
      const schema = { ...req.schema, "schema-id": req.schema["schema-id"] ?? 0 };
      const version = { ...req["view-version"], "version-id": 1, "schema-id": schema["schema-id"], "timestamp-ms": req["view-version"]["timestamp-ms"] ?? now };
      const metadata = {
        "view-uuid": crypto.randomUUID(),
        "format-version": 1,
        location: req.location ?? `${this.o.warehouse}/${ns}/${name}`,
        "current-version-id": 1,
        versions: [version],
        "version-log": [{ "version-id": 1, "timestamp-ms": version["timestamp-ms"] }],
        schemas: [schema],
        properties: req.properties ?? {},
      };
      const h = await this.writableHead("v", ns, name);
      const loc = await this.publish("v", ns, name, h.top + 1, metadata);
      return { "metadata-location": loc, metadata };
    });
  }

  // ---------------- rename ----------------
  async rename(k: Kind, req: Json) {
    const src = { ns: (req.source?.namespace ?? []).join("\u001f"), name: req.source?.name as string };
    const dst = { ns: (req.destination?.namespace ?? []).join("\u001f"), name: req.destination?.name as string };
    if (!src.name || !dst.name) throw bad("source and destination are required");
    await this.loadNamespace(dst.ns);
    return this.locked(`${k}:${src.ns}.${src.name}`, () =>
      this.locked(`${k}:${dst.ns}.${dst.name}`, async () => {
        await this.resolve(k, src.ns, src.name);
        const sh = await this.writableHead(k, src.ns, src.name);
        if (!sh.ptr) throw missing(k, src.ns, src.name);
        await this.assertNameFree(dst.ns, dst.name, "Cannot rename");
        const intent: RenameIntent = { id: randomId(6), from: { ...src, v: sh.top }, to: dst, metadataLocation: sh.ptr.metadataLocation!, ts: this.now() };
        // (1) reserve the destination
        if (!(await this.store.putIfAbsent(this.renameKey(k, dst.ns, dst.name), utf8(JSON.stringify(intent))))) throw conflict(`rename target ${dst.ns}.${dst.name} is busy`, "AlreadyExistsException");
        // (2..4) shared with crash recovery
        if ((await this.settleRename(k, intent)) !== "completed") throw conflict(`rename aborted: ${src.ns}.${src.name} changed concurrently`);
        this.stats.renames++;
      }),
    );
  }

  /** Complete or abort a rename from its intent. Idempotent; safe to run concurrently or after a crash. */
  private async settleRename(k: Kind, it: RenameIntent): Promise<"completed" | "aborted"> {
    const tombV = it.from.v + 1;
    let tomb = await this.pointer(k, it.from.ns, it.from.name, tombV);
    if (!tomb) {
      // (2) place the source tombstone (same record whoever writes it)
      await this.createPointer(k, it.from.ns, it.from.name, { v: tombV, metadataLocation: null, ts: it.ts, movedTo: it.to });
      tomb = await this.pointer(k, it.from.ns, it.from.name, tombV);
    }
    const ours = !!tomb?.movedTo && tomb.movedTo.ns === it.to.ns && tomb.movedTo.name === it.to.name;
    if (ours) {
      // (3) materialize the destination (continue its chain; never reuse a version)
      const dh = await this.head(k, it.to.ns, it.to.name);
      if (!dh.ptr || dh.ptr.metadataLocation !== it.metadataLocation) await this.createPointer(k, it.to.ns, it.to.name, { v: dh.top + 1, metadataLocation: it.metadataLocation, ts: it.ts });
    }
    // (4) release the reservation (only the intent with this id)
    const cur = await this.getJson<RenameIntent>(this.renameKey(k, it.to.ns, it.to.name));
    if (cur?.id === it.id) await this.store.delete([this.renameKey(k, it.to.ns, it.to.name)]);
    return ours ? "completed" : "aborted";
  }

  // ---------------- maintenance ----------------
  /**
   * Delete metadata files under a table's location that no pointer, live
   * transaction or metadata-log entry references and that are older than the
   * grace period (leftovers from a crash between "write file" and "create pointer").
   */
  async sweepOrphanMetadata(ns: string, n: string, graceMs = ORPHAN_GRACE_MS) {
    const { metadata } = await this.load("t", ns, n);
    const keep = new Set<string>((metadata["metadata-log"] ?? []).map((e: Json) => this.o.keyFor(e["metadata-file"])));
    const h = await this.head("t", ns, n);
    for (let v = h.top; v >= 1; v--) {
      const p = await this.pointer("t", ns, n, v);
      if (p?.metadataLocation && !(p.txn && (await this.decision(p.txn)) === "aborted")) keep.add(this.o.keyFor(p.metadataLocation));
    }
    const prefix = this.o.keyFor(`${metadata.location}/metadata/`);
    const dead: string[] = [];
    let cursor: string | undefined;
    do {
      const p = await this.store.list(prefix, { cursor });
      for (const o of p.objects) if (o.key.endsWith(".metadata.json") && !keep.has(o.key) && o.uploaded + graceMs <= this.now()) dead.push(o.key);
      cursor = p.cursor;
    } while (cursor);
    if (dead.length) await this.store.delete(dead);
    this.stats.metadataFilesDeleted += dead.length;
    return { deleted: dead.length, kept: keep.size };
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

function newTableMetadata(req: Json, defaultLocation: string, now: number) {
  const schema = { ...req.schema, "schema-id": req.schema["schema-id"] ?? 0 };
  const spec = req["partition-spec"] ?? { fields: [] };
  let pid = 999;
  const specFields = (spec.fields ?? []).map((f: Json) => ({ ...f, "field-id": f["field-id"] ?? ++pid }));
  const order = req["write-order"] && (req["write-order"].fields ?? []).length ? { ...req["write-order"], "order-id": req["write-order"]["order-id"] || 1 } : { "order-id": 0, fields: [] };
  return {
    "format-version": 2,
    "table-uuid": crypto.randomUUID(),
    location: req.location ?? defaultLocation,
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
}

function maxFieldId(t: Json): number {
  let m = 0;
  const walk = (x: Json) => {
    if (!x || typeof x !== "object") return;
    if (typeof x.id === "number") m = Math.max(m, x.id);
    if (Array.isArray(x.fields)) x.fields.forEach((f: Json) => ((m = Math.max(m, f.id ?? 0)), walk(f.type)));
    if (x.type === "list") (m = Math.max(m, x["element-id"] ?? 0)), walk(x.element);
    if (x.type === "map") (m = Math.max(m, x["key-id"] ?? 0, x["value-id"] ?? 0)), walk(x.key), walk(x.value);
  };
  walk(t);
  return m;
}

function checkRequirement(r: Json, md: Json) {
  const fail = (m: string) => {
    throw conflict(`Requirement failed: ${m}`);
  };
  switch (r.type) {
    case "assert-create":
      return fail("table already exists");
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

function checkViewRequirement(r: Json, md: Json) {
  if (r.type === "assert-view-uuid") {
    if (md["view-uuid"] !== r.uuid) throw conflict("Requirement failed: view UUID does not match");
    return;
  }
  throw bad(`unsupported view requirement ${r.type}`);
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
      for (const k of u.removals ?? []) if (String(k).startsWith("slate.export.")) throw bad(`${k} is managed by the catalog`);
      md.properties = Object.fromEntries(Object.entries(md.properties ?? {}).filter(([k]) => !u.removals.includes(k)));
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

function applyViewUpdate(md: Json, u: Json, now: number): Json {
  switch (u.action) {
    case "assign-uuid":
      md["view-uuid"] = u.uuid;
      break;
    case "upgrade-format-version":
      md["format-version"] = Math.max(md["format-version"], u["format-version"]);
      break;
    case "add-schema": {
      const id = u.schema["schema-id"] ?? Math.max(-1, ...md.schemas.map((s: Json) => s["schema-id"])) + 1;
      md.schemas = [...md.schemas.filter((s: Json) => s["schema-id"] !== id), { ...u.schema, "schema-id": id }];
      md._lastAddedSchema = id;
      break;
    }
    case "set-location":
      md.location = u.location;
      break;
    case "set-properties":
      md.properties = { ...md.properties, ...u.updates };
      break;
    case "remove-properties":
      md.properties = Object.fromEntries(Object.entries(md.properties ?? {}).filter(([k]) => !u.removals.includes(k)));
      break;
    case "add-view-version": {
      const id = Math.max(0, ...md.versions.map((v: Json) => v["version-id"])) + 1;
      const schemaId = u["view-version"]["schema-id"] === -1 ? md._lastAddedSchema : u["view-version"]["schema-id"];
      const keepN = Number(md.properties?.["version.history.num-entries"] ?? 10);
      md.versions = [...md.versions, { ...u["view-version"], "version-id": id, "schema-id": schemaId, "timestamp-ms": u["view-version"]["timestamp-ms"] ?? now }].slice(-keepN);
      md._lastAddedVersion = id;
      break;
    }
    case "set-current-view-version": {
      const id = u["view-version-id"] === -1 ? md._lastAddedVersion : u["view-version-id"];
      if (!md.versions.some((v: Json) => v["version-id"] === id)) throw bad(`unknown view version ${id}`);
      md["current-version-id"] = id;
      md["version-log"] = [...md["version-log"], { "version-id": id, "timestamp-ms": now }];
      break;
    }
    default:
      throw bad(`unsupported view update ${u.action}`);
  }
  return md;
}

/** Strip transient bookkeeping fields before a metadata document is persisted/returned. */
export function cleanMetadata(md: Json) {
  delete md._lastAddedSchema;
  delete md._lastAddedSpec;
  delete md._lastAddedOrder;
  delete md._lastAddedVersion;
  return md;
}

// =================== auth + credential vending ===================

export type Role = "read" | "write" | "admin";
export interface AuthOptions {
  /** HMAC key for issued bearer tokens. */
  secret: string;
  clients: Record<string, { secret: string; role: Role }>;
  tokenTtlSeconds?: number;
}
export interface VendOptions {
  /** Storage properties for a table, e.g. S3 endpoint + (temporary) keys scoped to its location. */
  credentialsFor: (location: string, role: Role) => Promise<Record<string, string>> | Record<string, string>;
}

const b64url = (b: Uint8Array) => toBase64(b).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
async function hmac(secret: string, msg: string) {
  const k = await crypto.subtle.importKey("raw", utf8(secret) as Uint8Array<ArrayBuffer>, { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
  return b64url(new Uint8Array(await crypto.subtle.sign("HMAC", k, utf8(msg) as Uint8Array<ArrayBuffer>)));
}
export async function issueToken(a: AuthOptions, sub: string, role: Role, now = Date.now()) {
  const body = b64url(utf8(JSON.stringify({ sub, role, exp: Math.floor(now / 1000) + (a.tokenTtlSeconds ?? 3600) })));
  return `${body}.${await hmac(a.secret, body)}`;
}
async function verifyToken(a: AuthOptions, token: string, now = Date.now()): Promise<{ sub: string; role: Role } | null> {
  const [body, sig] = token.split(".");
  if (!body || !sig || (await hmac(a.secret, body)) !== sig) return null;
  try {
    const j = JSON.parse(atob(body.replace(/-/g, "+").replace(/_/g, "/")));
    return j.exp * 1000 > now ? { sub: j.sub, role: j.role } : null;
  } catch {
    return null;
  }
}
const ROLE_RANK: Record<Role, number> = { read: 0, write: 1, admin: 2 };

// =================== HTTP routing (shared by the Node server and the Worker/DO host) ===================

export interface HandlerOptions {
  clientProperties?: Record<string, string>;
  auth?: AuthOptions;
  vend?: VendOptions;
}

export async function handleCatalogRequest(cat: IcebergCatalog, req: Request, opts: HandlerOptions = {}): Promise<Response> {
  const json = (v: unknown, status = 200) => new Response(JSON.stringify(v), { status, headers: { "content-type": "application/json" } });
  const empty = () => new Response(null, { status: 204 });
  try {
    const u = new URL(req.url);
    const parts = u.pathname.split("/").filter(Boolean).map(decodeURIComponent);
    if (parts[0] !== "v1") throw notFound("NotFoundException", "not found");
    const m = req.method;
    // OAuth2 client-credentials token endpoint (the spec's token endpoint PyIceberg/DuckDB use).
    if (parts[1] === "oauth" && parts[2] === "tokens" && m === "POST") {
      if (!opts.auth) throw bad("authentication is not enabled on this catalog");
      const form = new URLSearchParams(await req.text());
      let id = form.get("client_id");
      let secret = form.get("client_secret");
      const basic = req.headers.get("authorization");
      if ((!id || !secret) && basic?.startsWith("Basic ")) [id, secret] = atob(basic.slice(6)).split(":") as [string, string];
      const c = id ? opts.auth.clients[id] : undefined;
      if (form.get("grant_type") !== "client_credentials" || !c || c.secret !== secret) return json({ error: "invalid_client", error_description: "unknown client or bad secret" }, 401);
      return json({ access_token: await issueToken(opts.auth, id!, c.role), token_type: "bearer", expires_in: opts.auth.tokenTtlSeconds ?? 3600, issued_token_type: "urn:ietf:params:oauth:token-type:access_token" });
    }
    let role: Role = "admin";
    if (opts.auth) {
      const h = req.headers.get("authorization") ?? "";
      const who = h.startsWith("Bearer ") ? await verifyToken(opts.auth, h.slice(7)) : null;
      if (!who) throw new CatalogError(401, "NotAuthorizedException", "missing or invalid bearer token");
      role = who.role;
    }
    const need = (r: Role) => {
      if (ROLE_RANK[role] < ROLE_RANK[r]) throw new CatalogError(403, "ForbiddenException", `requires ${r} role`);
    };
    const top = new Set(["config", "namespaces", "tables", "views", "transactions", "slate"]);
    const p = top.has(parts[1] ?? "") ? parts.slice(1) : parts.slice(2); // optional {prefix}
    const isMetrics = m === "POST" && p[4] === "metrics";
    if (m !== "GET" && m !== "HEAD" && !isMetrics) need("write");
    const body = async () => (m === "GET" || m === "HEAD" || m === "DELETE" ? {} : ((await req.json().catch(() => ({}))) as Json));
    const withVending = async (r: { "metadata-location": string | null; metadata: Json }) => {
      const out: Json = { ...r, metadata: cleanMetadata(r.metadata), config: {} };
      if (opts.vend && (req.headers.get("x-iceberg-access-delegation") ?? "").includes("vended-credentials")) {
        const cfg = await opts.vend.credentialsFor(r.metadata.location, role);
        out.config = cfg;
        out["storage-credentials"] = [{ prefix: r.metadata.location, config: cfg }];
      }
      return out;
    };

    if (p[0] === "config") return json({ defaults: {}, overrides: opts.clientProperties ?? {}, endpoints: ENDPOINTS });
    if (p[0] === "tables" && p[1] === "rename" && m === "POST") return (await cat.rename("t", await body()), empty());
    if (p[0] === "views" && p[1] === "rename" && m === "POST") return (await cat.rename("v", await body()), empty());
    if (p[0] === "transactions" && p[1] === "commit" && m === "POST") return (await cat.commitTransaction(await body()), empty());
    if (p[0] === "slate" && p[1] === "maintenance" && m === "POST") {
      need("admin");
      const b = await body();
      return json(await cat.sweepOrphanMetadata(b.namespace, b.table, b.graceMs));
    }
    if (p[0] !== "namespaces") throw notFound("NotFoundException", "unsupported endpoint");
    if (p.length === 1) {
      if (m === "GET") return json({ namespaces: await cat.listNamespaces() });
      if (m === "POST") {
        const b = await body();
        return json(await cat.createNamespace((b.namespace ?? []).join("\u001f"), b.properties));
      }
    }
    const ns = p[1] ?? "";
    if (p.length === 2) {
      if (m === "GET") return json({ namespace: [ns], properties: await cat.loadNamespace(ns) });
      if (m === "HEAD") return (await cat.loadNamespace(ns), empty());
      if (m === "DELETE") return (await cat.dropNamespace(ns), empty());
    }
    if (p[2] === "properties" && m === "POST") {
      const b = await body();
      return json(await cat.updateNamespaceProperties(ns, b.removals, b.updates));
    }
    if (p[2] === "register" && m === "POST") return json(await withVending(await cat.registerTable(ns, await body())));
    if (p[2] === "tables" || p[2] === "views") {
      const k: Kind = p[2] === "tables" ? "t" : "v";
      if (p.length === 3 && m === "GET") return json({ identifiers: await cat.list(k, ns) });
      if (p.length === 3 && m === "POST") {
        const b = await body();
        return json(await withVending(k === "t" ? await cat.createTable(ns, b) : await cat.createView(ns, b)));
      }
      const name = p[3]!;
      if (m === "GET") return json(await withVending(await cat.load(k, ns, name)));
      if (m === "HEAD") return (await cat.load(k, ns, name), empty());
      if (m === "DELETE") return (await cat.drop(k, ns, name), empty());
      if (m === "POST" && p.length === 4) return json(await withVending(await cat.commit(k, ns, name, await body())));
      if (isMetrics) return empty();
    }
    throw notFound("NotFoundException", `unsupported ${m} ${u.pathname}`);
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
  "POST /v1/{prefix}/namespaces/{namespace}/register",
  "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/metrics",
  "POST /v1/{prefix}/tables/rename",
  "POST /v1/{prefix}/transactions/commit",
  "GET /v1/{prefix}/namespaces/{namespace}/views",
  "POST /v1/{prefix}/namespaces/{namespace}/views",
  "HEAD /v1/{prefix}/namespaces/{namespace}/views/{view}",
  "GET /v1/{prefix}/namespaces/{namespace}/views/{view}",
  "POST /v1/{prefix}/namespaces/{namespace}/views/{view}",
  "DELETE /v1/{prefix}/namespaces/{namespace}/views/{view}",
  "POST /v1/{prefix}/views/rename",
];
