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
 * which keeps create-if-absent fencing sound.
 *
 * Pointer-history reclamation (reclaimPointers): pointers below the effective
 * head that are older than pointerRetainMs are deleted behind a per-object
 * create-if-absent floor marker `catalog/<t|v>/<ns>/<name>/f/<F>`, never while a
 * transaction is undecided or a rename intent exists. A publisher that observed
 * the chain head longer than pointerRetainMs - 2·skew ago re-checks the floor
 * after a successful create; a marker above its version means its create landed
 * in reclaimed history: it reports a conflict instead of a commit.
 *
 * Snapshot expiry and file cleanup (expireSnapshots / removeUnreachableFiles)
 * are separate from metadata-file cleanup: they keep refs, the newest
 * min-snapshots-to-keep, young snapshots, snapshots pinned by query leases and
 * snapshots of undecided transactions, and delete only files unreachable from
 * EVERY retained snapshot and older than a grace period.
 *
 * Exactly-once export guard: a snapshot whose summary carries `slate.shard`,
 * `slate.seq_from`, `slate.seq_to` must start exactly at the shard's committed
 * watermark + 1 (table property `slate.export.shard.<n>`, which clients cannot
 * modify). Duplicates, overlaps and gaps are 409 regardless of client retries.
 */
import { fromUtf8, type ObjectStoreShape, randomId, type StorageError, toBase64, utf8 } from "@slate/lsm-r2-db";
import { Effect, Schema, Semaphore } from "effect";
import { readAvroFile } from "../avro.ts";
import type { AvroError } from "../errors.ts";
import type { CredentialIssuer, VendingError } from "./credentials.ts";

/** An Iceberg REST error: HTTP status + Iceberg error type (e.g. CommitFailedException). */
export class CatalogError extends Schema.TaggedError<CatalogError>()("CatalogError", { status: Schema.Number, type: Schema.String, message: Schema.String }) {
  /** The Iceberg REST error body. */
  body() {
    return { error: { message: this.message, type: this.type, code: this.status } };
  }
}
const cerr = (status: number, type: string, message: string) => new CatalogError({ status, type, message });
const notFound = (type: string, m: string) => cerr(404, type, m);
const conflict = (m: string, type = "CommitFailedException") => cerr(409, type, m);
const bad = (m: string) => cerr(400, "BadRequestException", m);
/** Everything a catalog operation can fail with. */
export type CatalogFailure = CatalogError | StorageError | AvroError;
/** Run a pure step that reports invalid input by throwing a CatalogError. */
const check = <A>(f: () => A) => Effect.try({ try: f, catch: (e) => (e instanceof CatalogError ? e : cerr(500, "ServiceFailureException", String((e as Error)?.message ?? e))) });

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
  /** Pointer history younger than this is never reclaimed (default 1h). */
  pointerRetainMs?: number;
  /** Clock-skew bound between catalog hosts (default 2s). */
  clockSkewMs?: number;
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
  /** Version of the effective record (including drop/move tombstones), 0 if none. */
  effV: number;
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
  private locks = new Map<string, Semaphore.Semaphore>();
  /** Pointer records by key: an accelerator only (records are immutable once created). */
  private ptrCache = new Map<string, Pointer>();
  private topCache = new Map<string, number>();
  stats = { commits: 0, conflicts: 0, exportRejects: 0, txnCommits: 0, txnAborts: 0, renames: 0, metadataFilesDeleted: 0, pointersReclaimed: 0, floorChecks: 0, staleFenced: 0, snapshotsExpired: 0, filesDeleted: 0 };
  /** When each chain's head was last confirmed (stale-publisher fencing). */
  private observed = new Map<string, number>();
  constructor(
    readonly store: ObjectStoreShape,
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
  private floorPrefix = (k: Kind, ns: string, n: string) => `catalog/${k}/${enc(ns)}/${enc(n)}/f/`;
  private leasePrefix = (ns: string, n: string) => `catalog/leases/t/${enc(ns)}/${enc(n)}/`;
  private get retainMs() {
    return this.o.pointerRetainMs ?? 60 * 60 * 1000;
  }
  private get skewMs() {
    return this.o.clockSkewMs ?? 2000;
  }

  /** Serialize operations on one key within this catalog instance. */
  private locked<A, E>(key: string, f: Effect.Effect<A, E>): Effect.Effect<A, E> {
    let sem = this.locks.get(key);
    if (!sem) this.locks.set(key, (sem = Semaphore.makeUnsafe(1)));
    return sem.withPermits(1)(f);
  }
  private getJson<T>(key: string): Effect.Effect<T | null, CatalogFailure> {
    return Effect.gen({ self: this }, function* () {
      const b = yield* this.store.get(key);
      return b ? (JSON.parse(fromUtf8(b)) as T) : null;
    });
  }

  // ---------------- namespaces ----------------
  listNamespaces(): Effect.Effect<string[][], CatalogFailure> {
    return Effect.gen({ self: this }, function* () {
      const out: string[][] = [];
      let cursor: string | undefined;
      do {
        const p = yield* this.store.list("catalog/ns/", { cursor });
        for (const o of p.objects) {
          const j = yield* this.getJson<{ dropped?: boolean }>(o.key);
          if (j && !j.dropped) out.push([decodeURIComponent(o.key.slice(11, -5))]);
        }
        cursor = p.cursor;
      } while (cursor);
      return out;
    });
  }
  loadNamespace(ns: string): Effect.Effect<Record<string, string>, CatalogFailure> {
    return Effect.gen({ self: this }, function* () {
      const j = yield* this.getJson<{ properties?: Record<string, string>; dropped?: boolean }>(this.nsKey(ns));
      if (!j || j.dropped) return yield* notFound("NoSuchNamespaceException", `Namespace does not exist: ${ns}`);
      return j.properties ?? {};
    });
  }
  createNamespace(ns: string, properties: Record<string, string> = {}) {
    return Effect.gen({ self: this }, function* () {
      return yield* this.locked(`ns:${ns}`, Effect.gen({ self: this }, function* () {
        if (!(yield* this.store.putIfAbsent(this.nsKey(ns), utf8(JSON.stringify({ properties }))))) {
          const j = yield* this.getJson<{ dropped?: boolean }>(this.nsKey(ns));
          if (j && !j.dropped) return yield* conflict(`Namespace already exists: ${ns}`, "AlreadyExistsException");
          yield* this.store.put(this.nsKey(ns), utf8(JSON.stringify({ properties })));
        }
        return { namespace: [ns], properties };
      }));
    });
  }
  updateNamespaceProperties(ns: string, removals: string[] = [], updates: Record<string, string> = {}) {
    return Effect.gen({ self: this }, function* () {
      return yield* this.locked(`ns:${ns}`, Effect.gen({ self: this }, function* () {
        const props = { ...(yield* this.loadNamespace(ns)) };
        const removed = removals.filter((k) => k in props);
        for (const k of removals) delete props[k];
        Object.assign(props, updates);
        yield* this.store.put(this.nsKey(ns), utf8(JSON.stringify({ properties: props })));
        return { updated: Object.keys(updates), removed, missing: removals.filter((k) => !removed.includes(k)) };
      }));
    });
  }
  dropNamespace(ns: string) {
    return Effect.gen({ self: this }, function* () {
      return yield* this.locked(`ns:${ns}`, Effect.gen({ self: this }, function* () {
        yield* this.loadNamespace(ns);
        if ((yield* this.list("t", ns)).length || (yield* this.list("v", ns)).length) return yield* conflict(`Namespace not empty: ${ns}`, "NamespaceNotEmptyException");
        yield* this.store.put(this.nsKey(ns), utf8(JSON.stringify({ dropped: true })));
      }));
    });
  }

  // ---------------- pointer chains ----------------
  private pointer(k: Kind, ns: string, n: string, v: number): Effect.Effect<Pointer | null, CatalogFailure> {
    return Effect.gen({ self: this }, function* () {
      const key = this.chain(k, ns, n) + pad(v);
      const c = this.ptrCache.get(key);
      if (c) return c;
      const p = yield* this.getJson<Pointer>(key);
      if (p) this.ptrCache.set(key, p);
      return p;
    });
  }
  private findTop(k: Kind, ns: string, n: string): Effect.Effect<number, CatalogFailure> {
    return Effect.gen({ self: this }, function* () {
      const ck = this.chain(k, ns, n);
      let top = this.topCache.get(ck);
      if (top === undefined) {
        top = 0;
        let cursor: string | undefined;
        do {
          const p = yield* this.store.list(ck, { cursor });
          for (const o of p.objects) top = Math.max(top, Number(o.key.slice(-16)));
          cursor = p.cursor;
        } while (cursor);
      }
      // Probe forward (GET, no LIST) for records created since.
      const at = this.now();
      while (yield* this.pointer(k, ns, n, top + 1)) top++;
      this.topCache.set(ck, top);
      this.observed.set(ck, at); // slot top+1 was empty at (or after) `at`
      return top;
    });
  }
  private decision(id: string): Effect.Effect<"committed" | "aborted" | null, CatalogFailure> {
    return Effect.gen({ self: this }, function* () {
      const d = yield* this.getJson<{ state: "committed" | "aborted" }>(this.decisionKey(id));
      return d?.state ?? null;
    });
  }
  /** Decide a transaction (create-if-absent: the first decision wins). Returns the final decision. */
  private decide(id: string, state: "committed" | "aborted") {
    return Effect.gen({ self: this }, function* () {
      if (!(yield* this.store.putIfAbsent(this.decisionKey(id), utf8(JSON.stringify({ state, ts: this.now() }))))) return (yield* this.decision(id))!;
      if (state === "aborted") this.stats.txnAborts++;
      return state;
    });
  }

  private head(k: Kind, ns: string, n: string): Effect.Effect<Head, CatalogFailure> {
    return Effect.gen({ self: this }, function* () {
      const top = yield* this.findTop(k, ns, n);
      let pendingTxn: Head["pendingTxn"];
      for (let v = top; v >= 1; v--) {
        const p = yield* this.pointer(k, ns, n, v);
        if (!p) continue;
        if (p.txn) {
          const d = yield* this.decision(p.txn);
          if (d === "aborted") continue;
          if (d === null) {
            pendingTxn ??= { id: p.txn, ts: p.ts };
            continue;
          }
        }
        return { ptr: p.dropped || p.movedTo ? null : p, effV: v, top, pendingTxn };
      }
      return { ptr: null, effV: 0, top, pendingTxn };
    });
  }

  /** Before writing to an object: settle a stale undecided transaction, or refuse while one is live. */
  private writableHead(k: Kind, ns: string, n: string): Effect.Effect<Head, CatalogFailure> {
    return Effect.gen({ self: this }, function* () {
      let h = yield* this.head(k, ns, n);
      if (h.pendingTxn) {
        if (this.now() - h.pendingTxn.ts < TXN_TIMEOUT_MS) return yield* conflict(`${kindName(k)} ${ns}.${n} is locked by transaction ${h.pendingTxn.id}`);
        yield* this.decide(h.pendingTxn.id, "aborted");
        h = yield* this.head(k, ns, n);
      }
      return h;
    });
  }

  private readMetadata(loc: string): Effect.Effect<Json, CatalogFailure> {
    return Effect.gen({ self: this }, function* () {
      const b = yield* this.store.get(this.o.keyFor(loc));
      if (!b) return yield* cerr(500, "ServiceFailureException", `metadata file missing: ${loc}`);
      return JSON.parse(fromUtf8(b));
    });
  }
  private writeMetadata(md: Json, v: number) {
    return Effect.gen({ self: this }, function* () {
      const loc = `${md.location}/metadata/${String(v).padStart(5, "0")}-${crypto.randomUUID()}.metadata.json`;
      yield* this.store.put(this.o.keyFor(loc), utf8(JSON.stringify(md))); // unique name: artifact first
      return loc;
    });
  }
  private createPointer(k: Kind, ns: string, n: string, p: Pointer) {
    return Effect.gen({ self: this }, function* () {
      const key = this.chain(k, ns, n) + pad(p.v);
      const ck = this.chain(k, ns, n);
      let ok = yield* this.store.putIfAbsent(key, utf8(JSON.stringify(p)));
      if (ok && this.now() - (this.observed.get(ck) ?? 0) >= this.retainMs - 2 * this.skewMs) {
        // Long since we confirmed the head: the slot may be reclaimed history.
        this.stats.floorChecks++;
        const above = yield* this.store.list(this.floorPrefix(k, ns, n), { startAfter: this.floorPrefix(k, ns, n) + pad(p.v), limit: 1 });
        if (above.objects.length) {
          this.stats.staleFenced++;
          ok = false; // garbage below the floor; reclaimed on the next pass
        }
      }
      if (ok) {
        this.ptrCache.set(key, p);
        this.topCache.set(this.chain(k, ns, n), Math.max(this.topCache.get(this.chain(k, ns, n)) ?? 0, p.v));
      }
      return ok;
    });
  }
  /** Publish a new metadata document as version v; on a lost race delete our (never visible) file. */
  private publish(k: Kind, ns: string, n: string, v: number, md: Json) {
    return Effect.gen({ self: this }, function* () {
      const loc = yield* this.writeMetadata(md, v);
      if (!(yield* this.createPointer(k, ns, n, { v, metadataLocation: loc, ts: this.now() }))) {
        this.stats.conflicts++;
        yield* this.deleteMetadata([loc]);
        return yield* conflict(`Commit failed: ${kindName(k).toLowerCase()} ${ns}.${n} was concurrently updated (version ${v} taken)`);
      }
      return loc;
    });
  }
  private deleteMetadata(locs: string[]) {
    return Effect.gen({ self: this }, function* () {
      if (!locs.length) return;
      // best effort: the orphan sweep finds anything left behind
      const r = yield* Effect.result(this.store.delete(locs.map((l) => this.o.keyFor(l))));
      if (r._tag === "Success") this.stats.metadataFilesDeleted += locs.length;
    });
  }

  // ---------------- listing / loading ----------------
  list(k: Kind, ns: string): Effect.Effect<{ namespace: string[]; name: string }[], CatalogFailure> {
    return Effect.gen({ self: this }, function* () {
      yield* this.loadNamespace(ns);
      const names = (prefix: string) => Effect.gen({ self: this }, function* () {
        const out = new Set<string>();
        let cursor: string | undefined;
        do {
          const p = yield* this.store.list(prefix, { cursor });
          for (const o of p.objects) out.add(decodeURIComponent(o.key.slice(prefix.length).split("/")[0]!.replace(/\.json$/, "")));
          cursor = p.cursor;
        } while (cursor);
        return out;
      });
      // Settle every in-progress rename of this kind first (normally none: one LIST), including
      // cross-namespace ones, so a listing never shows both the old and the new name.
      let cursor: string | undefined;
      do {
        const p = yield* this.store.list(`catalog/rename/${k}/`, { cursor });
        for (const o of p.objects) {
          const it = yield* this.getJson<RenameIntent>(o.key);
          if (it) yield* this.settleRename(k, it);
        }
        cursor = p.cursor;
      } while (cursor);
      const out = [];
      for (const n of [...(yield* names(`catalog/${k}/${enc(ns)}/`))].sort()) if ((yield* this.resolve(k, ns, n)).ptr) out.push({ namespace: [ns], name: n });
      return out;
    });
  }

  /** Head after settling any interrupted rename that involves this name. */
  private resolve(k: Kind, ns: string, n: string): Effect.Effect<Head, CatalogFailure> {
    return Effect.gen({ self: this }, function* () {
      const intent = yield* this.getJson<RenameIntent>(this.renameKey(k, ns, n));
      if (intent) yield* this.settleRename(k, intent);
      const h = yield* this.head(k, ns, n);
      if (!h.ptr && h.top > 0) {
        // A source tombstone whose destination intent still exists → finish that rename.
        const p = yield* this.pointer(k, ns, n, h.top);
        if (p?.movedTo) {
          const di = yield* this.getJson<RenameIntent>(this.renameKey(k, p.movedTo.ns, p.movedTo.name));
          if (di) yield* this.settleRename(k, di);
        }
      }
      return h;
    });
  }

  load(k: Kind, ns: string, n: string) {
    return Effect.gen({ self: this }, function* () {
      const h = yield* this.resolve(k, ns, n);
      if (!h.ptr) return yield* missing(k, ns, n);
      return { "metadata-location": h.ptr.metadataLocation!, metadata: yield* this.readMetadata(h.ptr.metadataLocation!) };
    });
  }
  private assertNameFree(ns: string, n: string, what: string) {
    return Effect.gen({ self: this }, function* () {
      for (const k of ["t", "v"] as const) if ((yield* this.resolve(k, ns, n)).ptr) return yield* conflict(`${what}: ${kindName(k)} already exists: ${ns}.${n}`, "AlreadyExistsException");
    });
  }

  // ---------------- tables ----------------
  createTable(ns: string, req: Json) {
    return Effect.gen({ self: this }, function* () {
      yield* this.loadNamespace(ns);
      const name = req.name;
      if (!name || !req.schema) return yield* bad("name and schema are required");
      return yield* this.locked(`t:${ns}.${name}`, Effect.gen({ self: this }, function* () {
        yield* this.assertNameFree(ns, name, "Cannot create table");
        const metadata = yield* check(() => newTableMetadata(req, `${this.o.warehouse}/${ns}/${name}`, this.now()));
        if (req["stage-create"]) return { "metadata-location": null, metadata };
        const h = yield* this.writableHead("t", ns, name);
        const loc = yield* this.publish("t", ns, name, h.top + 1, metadata);
        return { "metadata-location": loc, metadata };
      }));
    });
  }

  registerTable(ns: string, req: Json) {
    return Effect.gen({ self: this }, function* () {
      yield* this.loadNamespace(ns);
      if (!req.name || !req["metadata-location"]) return yield* bad("name and metadata-location are required");
      return yield* this.locked(`t:${ns}.${req.name}`, Effect.gen({ self: this }, function* () {
        yield* this.assertNameFree(ns, req.name, "Cannot register table");
        const md = yield* this.readMetadata(req["metadata-location"]);
        const h = yield* this.writableHead("t", ns, req.name);
        if (!(yield* this.createPointer("t", ns, req.name, { v: h.top + 1, metadataLocation: req["metadata-location"], ts: this.now() }))) return yield* conflict("concurrent register");
        return { "metadata-location": req["metadata-location"], metadata: md };
      }));
    });
  }

  drop(k: Kind, ns: string, n: string) {
    return Effect.gen({ self: this }, function* () {
      return yield* this.locked(`${k}:${ns}.${n}`, Effect.gen({ self: this }, function* () {
        yield* this.resolve(k, ns, n);
        const h = yield* this.writableHead(k, ns, n);
        if (!h.ptr) return yield* missing(k, ns, n);
        if (!(yield* this.createPointer(k, ns, n, { v: h.top + 1, metadataLocation: null, ts: this.now(), dropped: true }))) return yield* conflict(`concurrent update while dropping ${ns}.${n}`);
      }));
    });
  }

  /** Build the next metadata for one object from (requirements, updates). */
  private prepare(k: Kind, ns: string, n: string, req: Json) {
    return Effect.gen({ self: this }, function* () {
      yield* this.resolve(k, ns, n);
      const h = yield* this.writableHead(k, ns, n);
      if (!h.ptr) return yield* missing(k, ns, n);
      const base = yield* this.readMetadata(h.ptr.metadataLocation!);
      for (const r of req.requirements ?? []) yield* check(() => (k === "t" ? checkRequirement : checkViewRequirement)(r, base));
      let md: Json = structuredClone(base);
      const now = this.now();
      for (const u of req.updates ?? []) md = yield* check(() => (k === "t" ? applyUpdate(md, u, now, this) : applyViewUpdate(md, u, now)));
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
    });
  }

  commit(k: Kind, ns: string, n: string, req: Json) {
    return Effect.gen({ self: this }, function* () {
      if ((req.requirements ?? []).some((r: Json) => r.type === "assert-create")) {
        if (k !== "t") return yield* bad("assert-create is only supported for tables");
        return yield* this.createViaCommit(ns, n, req);
      }
      return yield* this.locked(`${k}:${ns}.${n}`, Effect.gen({ self: this }, function* () {
        const { h, md, expired } = yield* this.prepare(k, ns, n, req);
        const loc = yield* this.publish(k, ns, n, h.top + 1, md);
        this.stats.commits++;
        yield* this.deleteMetadata(expired);
        return { "metadata-location": loc, metadata: md };
      }));
    });
  }

  /** POST /v1/transactions/commit: all table changes become visible atomically, or none do. */
  commitTransaction(req: Json) {
    return Effect.gen({ self: this }, function* () {
      const changes: Json[] = req["table-changes"] ?? [];
      if (!changes.length) return yield* bad("table-changes is required");
      const ids = changes.map((c) => ({ ns: (c.identifier?.namespace ?? []).join("\u001f"), name: c.identifier?.name as string }));
      if (ids.some((i) => !i.name)) return yield* bad("every table change needs an identifier");
      if (new Set(ids.map((i) => `${i.ns}.${i.name}`)).size !== ids.length) return yield* bad("duplicate table in transaction");
      // In-process locks in a canonical order; cross-process safety comes from the pointer CAS + decision record.
      const order = [...ids].sort((a, b) => `${a.ns}.${a.name}`.localeCompare(`${b.ns}.${b.name}`));
      const run = () => Effect.gen({ self: this }, function* () {
        const id = `${this.now().toString(36)}-${randomId(6)}`;
        const prepared = [];
        for (let i = 0; i < changes.length; i++) prepared.push({ ...ids[i]!, ...(yield* this.prepare("t", ids[i]!.ns, ids[i]!.name, changes[i])) });
        const entries: { ns: string; name: string; v: number; metadataLocation: string }[] = [];
        for (const p of prepared) entries.push({ ns: p.ns, name: p.name, v: p.h.top + 1, metadataLocation: yield* this.writeMetadata(p.md, p.h.top + 1) });
        yield* this.store.put(this.txnKey(id), utf8(JSON.stringify({ id, ts: this.now(), tables: entries })));
        for (const e of entries) {
          if (!(yield* this.createPointer("t", e.ns, e.name, { v: e.v, metadataLocation: e.metadataLocation, ts: this.now(), txn: id }))) {
            yield* this.decide(id, "aborted");
            yield* this.deleteMetadata(entries.map((x) => x.metadataLocation));
            this.stats.conflicts++;
            return yield* conflict(`Transaction ${id} failed: ${e.ns}.${e.name} was concurrently updated`);
          }
        }
        // The commit point. If someone aborted us meanwhile (timeout), the decision says so.
        if ((yield* this.decide(id, "committed")) !== "committed") return yield* conflict(`Transaction ${id} was aborted before it could commit`);
        this.stats.txnCommits++;
        for (const p of prepared) yield* this.deleteMetadata(p.expired);
        return null;
      });
      // Lock every table in a fixed order (no deadlock between overlapping transactions).
      const lockAll = order.reduceRight((next: Effect.Effect<null, CatalogFailure>, t) => this.locked(`t:${t.ns}.${t.name}`, next), run());
      return yield* lockAll;
    });
  }

  /**
   * Transactional create (create_table_transaction / staged create): the table
   * does not exist until this single pointer create succeeds, and the first
   * metadata already contains every update (schema, spec, properties, snapshots).
   */
  private createViaCommit(ns: string, name: string, req: Json) {
    return Effect.gen({ self: this }, function* () {
      yield* this.loadNamespace(ns);
      return yield* this.locked(`t:${ns}.${name}`, Effect.gen({ self: this }, function* () {
        yield* this.assertNameFree(ns, name, "Cannot create table");
        for (const r of req.requirements ?? []) if (r.type !== "assert-create") return yield* bad(`unsupported requirement with assert-create: ${r.type}`);
        const now = this.now();
        let md: Json = {
          "format-version": 2, "table-uuid": crypto.randomUUID(), location: `${this.o.warehouse}/${ns}/${name}`, "last-sequence-number": 0,
          "last-updated-ms": now, "last-column-id": 0, "current-schema-id": -1, schemas: [], "default-spec-id": 0,
          "partition-specs": [{ "spec-id": 0, fields: [] }], "last-partition-id": 999, "default-sort-order-id": 0,
          "sort-orders": [{ "order-id": 0, fields: [] }], properties: {}, "current-snapshot-id": null, refs: {}, snapshots: [],
          statistics: [], "partition-statistics": [], "snapshot-log": [], "metadata-log": [],
        };
        for (const u of req.updates ?? []) md = yield* check(() => applyUpdate(md, u, now, this));
        if (!md.schemas.length || md["current-schema-id"] < 0) return yield* bad("assert-create commit must add and set a schema");
        md["partition-specs"] = md["partition-specs"].filter((s: Json, i: number, a: Json[]) => !(s["spec-id"] === 0 && s.fields.length === 0 && a.some((x: Json) => x !== s && x["spec-id"] === 0)));
        cleanMetadata(md);
        const h = yield* this.writableHead("t", ns, name);
        const loc = yield* this.publish("t", ns, name, h.top + 1, md);
        this.stats.commits++;
        return { "metadata-location": loc, metadata: md };
      }));
    });
  }

  // ---------------- views ----------------
  createView(ns: string, req: Json) {
    return Effect.gen({ self: this }, function* () {
      yield* this.loadNamespace(ns);
      const name = req.name;
      if (!name || !req.schema || !req["view-version"]) return yield* bad("name, schema and view-version are required");
      return yield* this.locked(`v:${ns}.${name}`, Effect.gen({ self: this }, function* () {
        yield* this.assertNameFree(ns, name, "Cannot create view");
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
        const h = yield* this.writableHead("v", ns, name);
        const loc = yield* this.publish("v", ns, name, h.top + 1, metadata);
        return { "metadata-location": loc, metadata };
      }));
    });
  }

  // ---------------- rename ----------------
  rename(k: Kind, req: Json) {
    return Effect.gen({ self: this }, function* () {
      const src = { ns: (req.source?.namespace ?? []).join("\u001f"), name: req.source?.name as string };
      const dst = { ns: (req.destination?.namespace ?? []).join("\u001f"), name: req.destination?.name as string };
      if (!src.name || !dst.name) return yield* bad("source and destination are required");
      yield* this.loadNamespace(dst.ns);
      return yield* this.locked(
        `${k}:${src.ns}.${src.name}`,
        this.locked(`${k}:${dst.ns}.${dst.name}`, Effect.gen({ self: this }, function* () {
          yield* this.resolve(k, src.ns, src.name);
          const sh = yield* this.writableHead(k, src.ns, src.name);
          if (!sh.ptr) return yield* missing(k, src.ns, src.name);
          yield* this.assertNameFree(dst.ns, dst.name, "Cannot rename");
          const intent: RenameIntent = { id: randomId(6), from: { ...src, v: sh.top }, to: dst, metadataLocation: sh.ptr.metadataLocation!, ts: this.now() };
          // (1) reserve the destination
          if (!(yield* this.store.putIfAbsent(this.renameKey(k, dst.ns, dst.name), utf8(JSON.stringify(intent))))) return yield* conflict(`rename target ${dst.ns}.${dst.name} is busy`, "AlreadyExistsException");
          // (2..4) shared with crash recovery
          if ((yield* this.settleRename(k, intent)) !== "completed") return yield* conflict(`rename aborted: ${src.ns}.${src.name} changed concurrently`);
          this.stats.renames++;
        })),
      );
    });
  }

  /** Complete or abort a rename from its intent. Idempotent; safe to run concurrently or after a crash. */
  private settleRename(k: Kind, it: RenameIntent): Effect.Effect<"completed" | "aborted", CatalogFailure> {
    return Effect.gen({ self: this }, function* () {
      const tombV = it.from.v + 1;
      let tomb = yield* this.pointer(k, it.from.ns, it.from.name, tombV);
      if (!tomb) {
        // (2) place the source tombstone (same record whoever writes it)
        yield* this.createPointer(k, it.from.ns, it.from.name, { v: tombV, metadataLocation: null, ts: it.ts, movedTo: it.to });
        tomb = yield* this.pointer(k, it.from.ns, it.from.name, tombV);
      }
      const ours = !!tomb?.movedTo && tomb.movedTo.ns === it.to.ns && tomb.movedTo.name === it.to.name;
      if (ours) {
        // (3) materialize the destination (continue its chain; never reuse a version)
        const dh = yield* this.head(k, it.to.ns, it.to.name);
        if (!dh.ptr || dh.ptr.metadataLocation !== it.metadataLocation) yield* this.createPointer(k, it.to.ns, it.to.name, { v: dh.top + 1, metadataLocation: it.metadataLocation, ts: it.ts });
      }
      // (4) release the reservation (only the intent with this id)
      const cur = yield* this.getJson<RenameIntent>(this.renameKey(k, it.to.ns, it.to.name));
      if (cur?.id === it.id) yield* this.store.delete([this.renameKey(k, it.to.ns, it.to.name)]);
      return ours ? "completed" : "aborted";
    });
  }

  // ---------------- maintenance ----------------

  /** Reclaim pointer history below the effective head (see file header). */
  reclaimPointers(k: Kind, ns: string, n: string) {
    return Effect.gen({ self: this }, function* () {
      return yield* this.locked(`${k}:${ns}.${n}`, Effect.gen({ self: this }, function* () {
        if (yield* this.getJson(this.renameKey(k, ns, n))) return { floor: 0, deleted: 0, skipped: "rename-intent" };
        const h = yield* this.head(k, ns, n);
        if (h.pendingTxn) return { floor: 0, deleted: 0, skipped: "pending-transaction" };
        const F = h.effV;
        if (F <= 1) return { floor: 0, deleted: 0 };
        const below = yield* this.pointer(k, ns, n, F - 1);
        if (below && below.ts + this.retainMs + this.skewMs > this.now()) return { floor: 0, deleted: 0, skipped: "history-too-young" };
        const fp = this.floorPrefix(k, ns, n);
        yield* this.store.putIfAbsent(fp + pad(F), utf8(JSON.stringify({ floor: F, ts: this.now() })));
        let deleted = 0;
        for (const [prefix, stop] of [[this.chain(k, ns, n), this.chain(k, ns, n) + pad(F)], [fp, fp + pad(F)]] as const) {
          let cursor: string | undefined;
          do {
            const p = yield* this.store.list(prefix, { cursor });
            const ks = p.objects.map((o) => o.key).filter((x) => x < stop);
            if (ks.length) {
              yield* this.store.delete(ks);
              deleted += ks.length;
              for (const x of ks) this.ptrCache.delete(x);
            }
            cursor = p.objects.length && p.objects[p.objects.length - 1]!.key < stop ? p.cursor : undefined;
          } while (cursor);
        }
        this.stats.pointersReclaimed += deleted;
        return { floor: F, deleted };
      }));
    });
  }

  private floorOf(k: Kind, ns: string, n: string) {
    return Effect.gen({ self: this }, function* () {
      let f = 0;
      let cursor: string | undefined;
      do {
        const p = yield* this.store.list(this.floorPrefix(k, ns, n), { cursor });
        for (const o of p.objects) f = Math.max(f, Number(o.key.slice(-16)));
        cursor = p.cursor;
      } while (cursor);
      return f;
    });
  }

  // ---- query leases: pin a snapshot against expiry while a query runs ----
  acquireQueryLease(ns: string, n: string, ttlMs = 10 * 60_000) {
    return Effect.gen({ self: this }, function* () {
      if (!(ttlMs > 0 && ttlMs <= 24 * 3600_000)) return yield* bad("ttlMs out of range");
      for (let i = 0; i < 5; i++) {
        const { metadata } = yield* this.load("t", ns, n);
        const snapshotId = metadata["current-snapshot-id"] ?? null;
        const id = `${this.now().toString(36)}-${randomId(6)}`;
        const lease = { id, snapshotId, expiresAt: this.now() + ttlMs };
        yield* this.store.putIfAbsent(this.leasePrefix(ns, n) + id, utf8(JSON.stringify(lease)));
        // Expiry only removes non-current snapshots and validates "main unchanged" at commit, so a
        // lease on the snapshot that is still current after the lease exists is safe.
        const again = yield* this.load("t", ns, n);
        if ((again.metadata["current-snapshot-id"] ?? null) === snapshotId) return { ...lease, metadataLocation: again["metadata-location"] };
        yield* this.store.delete([this.leasePrefix(ns, n) + id]);
      }
      return yield* conflict("table is changing too fast to pin a snapshot; retry");
    });
  }
  releaseQueryLease(ns: string, n: string, id: string) {
    return Effect.gen({ self: this }, function* () {
      yield* this.store.delete([this.leasePrefix(ns, n) + id]);
    });
  }
  private liveLeases(ns: string, n: string) {
    return Effect.gen({ self: this }, function* () {
      const live: { id: string; snapshotId: number | null; expiresAt: number }[] = [];
      const dead: string[] = [];
      let cursor: string | undefined;
      do {
        const p = yield* this.store.list(this.leasePrefix(ns, n), { cursor });
        for (const o of p.objects) {
          const l = yield* this.getJson<{ id: string; snapshotId: number | null; expiresAt: number }>(o.key);
          if (l && l.expiresAt + this.skewMs > this.now()) live.push(l);
          else dead.push(o.key);
        }
        cursor = p.cursor;
      } while (cursor);
      if (dead.length) yield* this.store.delete(dead);
      return live;
    });
  }

  /**
   * Expire snapshots: keep every ref target, the newest `history.expire.min-snapshots-to-keep`
   * ancestors of main, snapshots newer than `history.expire.max-snapshot-age-ms`, and any
   * snapshot pinned by a live query lease. Commits remove-snapshots guarded by
   * assert-ref-snapshot-id(main), so a concurrent append makes it retry, never lose data.
   */
  expireSnapshots(ns: string, n: string, o: { maxSnapshotAgeMs?: number; minSnapshotsToKeep?: number } = {}) {
    return Effect.gen({ self: this }, function* () {
      for (let attempt = 0; attempt < 5; attempt++) {
        const { metadata: md } = yield* this.load("t", ns, n);
        const now = this.now();
        const maxAge = o.maxSnapshotAgeMs ?? Number(md.properties?.["history.expire.max-snapshot-age-ms"] ?? 5 * 86_400_000);
        const minKeep = o.minSnapshotsToKeep ?? Number(md.properties?.["history.expire.min-snapshots-to-keep"] ?? 1);
        const keep = new Set<number>();
        for (const r of Object.values(md.refs ?? {}) as Json[]) keep.add(r["snapshot-id"]);
        const byId = new Map<number, Json>(md.snapshots.map((x: Json) => [x["snapshot-id"], x]));
        let cur = md["current-snapshot-id"];
        for (let i = 0; i < minKeep && cur !== null && cur !== undefined; i++) {
          keep.add(cur);
          cur = byId.get(cur)?.["parent-snapshot-id"];
        }
        for (const x of md.snapshots) if (x["timestamp-ms"] > now - maxAge) keep.add(x["snapshot-id"]);
        const leases = yield* this.liveLeases(ns, n);
        for (const l of leases) if (l.snapshotId !== null) keep.add(l.snapshotId);
        const remove = md.snapshots.map((x: Json) => x["snapshot-id"]).filter((id: number) => !keep.has(id));
        if (!remove.length) return { expired: 0, kept: keep.size, leases: leases.length };
        const r = yield* Effect.result(this.commit("t", ns, n, { requirements: [{ type: "assert-ref-snapshot-id", ref: "main", "snapshot-id": md["current-snapshot-id"] ?? null }], updates: [{ action: "remove-snapshots", "snapshot-ids": remove }] }));
        if (r._tag === "Success") {
          this.stats.snapshotsExpired += remove.length;
          return { expired: remove.length, kept: keep.size, leases: leases.length };
        }
        if (!(r.failure._tag === "CatalogError" && r.failure.status === 409)) return yield* Effect.fail(r.failure);
      }
      return yield* conflict("snapshot expiry kept losing to concurrent commits");
    });
  }

  /** Every data/delete file, manifest and manifest list reachable from the given snapshots. */
  reachableFiles(snapshots: Json[]): Effect.Effect<Set<string>, CatalogFailure> {
    return Effect.gen({ self: this }, function* () {
      const out = new Set<string>();
      const seenManifests = new Set<string>();
      for (const snap of snapshots) {
        const ml = snap["manifest-list"];
        if (!ml) continue;
        out.add(this.o.keyFor(ml));
        const b = yield* this.store.get(this.o.keyFor(ml));
        if (!b) return yield* cerr(500, "ServiceFailureException", `manifest list missing: ${ml} (refusing to clean up)`);
        const list = yield* readAvroFile(b);
        const mpName = yield* check(() => fieldName(list.schema, 500));
        for (const r of list.records) {
          const path = String((r as Json)[mpName]);
          out.add(this.o.keyFor(path));
          if (seenManifests.has(path)) continue;
          seenManifests.add(path);
          const mb = yield* this.store.get(this.o.keyFor(path));
          if (!mb) return yield* cerr(500, "ServiceFailureException", `manifest missing: ${path} (refusing to clean up)`);
          const mf = yield* readAvroFile(mb);
          const stName = yield* check(() => fieldName(mf.schema, 0));
          const dfName = yield* check(() => fieldName(mf.schema, 2));
          const dfType = (mf.schema as Json).fields.find((f: Json) => f["field-id"] === 2).type;
          const fpName = yield* check(() => fieldName(dfType, 100));
          // status 2 = DELETED in that snapshot (the file may still be live in an older retained one).
          for (const e of mf.records as Json[]) if (e[stName] !== 2) out.add(this.o.keyFor(String(e[dfName][fpName])));
        }
      }
      return out;
    });
  }

  /**
   * Delete data files, manifests and manifest lists under the table location
   * that are unreachable from every retained snapshot (current metadata, plus
   * undecided transactions) and older than `graceMs`. Never deletes a file merely
   * because the latest snapshot does not reference it; metadata JSON files are
   * handled by sweepOrphanMetadata.
   */
  removeUnreachableFiles(ns: string, n: string, graceMs = ORPHAN_GRACE_MS) {
    return Effect.gen({ self: this }, function* () {
      const collect = () => Effect.gen({ self: this }, function* () {
        const h = yield* this.head("t", ns, n);
        if (!h.ptr) return yield* missing("t", ns, n);
        const md = yield* this.readMetadata(h.ptr.metadataLocation!);
        const snaps: Json[] = [...md.snapshots];
        for (let v = h.top; v > h.effV; v--) {
          const p = yield* this.pointer("t", ns, n, v);
          if (p?.txn && p.metadataLocation && (yield* this.decision(p.txn)) !== "aborted") snaps.push(...(yield* this.readMetadata(p.metadataLocation)).snapshots);
        }
        const keep = yield* this.reachableFiles(snaps);
        for (const st of [...(md.statistics ?? []), ...(md["partition-statistics"] ?? [])]) if (st["statistics-path"]) keep.add(this.o.keyFor(st["statistics-path"]));
        return { md, keep, ptrV: h.effV };
      });
      const first = yield* collect();
      const prefix = this.o.keyFor(`${first.md.location}/`);
      const cand: { key: string; size: number }[] = [];
      let cursor: string | undefined;
      do {
        const p = yield* this.store.list(prefix, { cursor });
        for (const o of p.objects) if (!o.key.endsWith(".metadata.json") && !first.keep.has(o.key) && o.uploaded + graceMs <= this.now()) cand.push({ key: o.key, size: o.size });
        cursor = p.cursor;
      } while (cursor);
      // Re-check against the head after listing: a commit that landed meanwhile may reference more files.
      const second = yield* collect();
      const dead = cand.filter((c) => !second.keep.has(c.key));
      for (let i = 0; i < dead.length; i += 1000) yield* this.store.delete(dead.slice(i, i + 1000).map((d) => d.key));
      this.stats.filesDeleted += dead.length;
      return { deleted: dead.length, bytes: dead.reduce((a, d) => a + d.size, 0), reachable: second.keep.size };
    });
  }
  /**
   * Delete metadata files under a table's location that no pointer, live
   * transaction or metadata-log entry references and that are older than the
   * grace period (leftovers from a crash between "write file" and "create pointer").
   */
  sweepOrphanMetadata(ns: string, n: string, graceMs = ORPHAN_GRACE_MS) {
    return Effect.gen({ self: this }, function* () {
      const { metadata } = yield* this.load("t", ns, n);
      const keep = new Set<string>((metadata["metadata-log"] ?? []).map((e: Json) => this.o.keyFor(e["metadata-file"])));
      const h = yield* this.head("t", ns, n);
      const floor = Math.max(1, yield* this.floorOf("t", ns, n));
      for (let v = h.top; v >= floor; v--) {
        const p = yield* this.pointer("t", ns, n, v);
        if (p?.metadataLocation && !(p.txn && (yield* this.decision(p.txn)) === "aborted")) keep.add(this.o.keyFor(p.metadataLocation));
      }
      const prefix = this.o.keyFor(`${metadata.location}/metadata/`);
      const dead: string[] = [];
      let cursor: string | undefined;
      do {
        const p = yield* this.store.list(prefix, { cursor });
        for (const o of p.objects) if (o.key.endsWith(".metadata.json") && !keep.has(o.key) && o.uploaded + graceMs <= this.now()) dead.push(o.key);
        cursor = p.cursor;
      } while (cursor);
      if (dead.length) yield* this.store.delete(dead);
      this.stats.metadataFilesDeleted += dead.length;
      return { deleted: dead.length, kept: keep.size };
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
function fieldName(schema: Json, id: number): string {
  const f = (schema?.fields ?? []).find((x: Json) => x["field-id"] === id);
  if (!f) throw cerr(500, "ServiceFailureException", `avro schema lacks field-id ${id}`);
  return f.name;
}

export function cleanMetadata(md: Json) {
  delete md._lastAddedSchema;
  delete md._lastAddedSpec;
  delete md._lastAddedOrder;
  delete md._lastAddedVersion;
  return md;
}

// =================== auth + credential vending ===================

export type Role = "read" | "write" | "admin";
export interface ClientConfig {
  secret: string;
  role: Role;
  /** Restrict the client to these namespaces (default: all). */
  namespaces?: string[];
}
export interface AuthOptions {
  /** HMAC key for issued bearer tokens. */
  secret: string;
  clients: Record<string, ClientConfig>;
  tokenTtlSeconds?: number;
  /** How long a host may cache the revocation state (default 5 s): the revocation delay bound. */
  revocationCacheMs?: number;
}
export interface VendOptions {
  issuer: CredentialIssuer;
}
interface TokenClaims {
  sub: string;
  role: Role;
  ns?: string[];
  iat: number;
  exp: number;
  jti: string;
}

const b64url = (b: Uint8Array) => toBase64(b).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
const hmac = (secret: string, msg: string) =>
  Effect.promise(async () => {
    const k = await crypto.subtle.importKey("raw", utf8(secret) as Uint8Array<ArrayBuffer>, { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
    return b64url(new Uint8Array(await crypto.subtle.sign("HMAC", k, utf8(msg) as Uint8Array<ArrayBuffer>)));
  });
export function issueToken(a: AuthOptions, sub: string, role: Role, now = Date.now(), ns?: string[]) {
  return Effect.gen(function* () {
    const claims: TokenClaims = { sub, role, ...(ns ? { ns } : {}), iat: Math.floor(now / 1000), exp: Math.floor(now / 1000) + (a.tokenTtlSeconds ?? 3600), jti: randomId(8) };
    const body = b64url(utf8(JSON.stringify(claims)));
    return `${body}.${yield* hmac(a.secret, body)}`;
  });
}
function verifyToken(a: AuthOptions, token: string, now = Date.now()): Effect.Effect<TokenClaims | null> {
  return Effect.gen(function* () {
    const [body, sig] = token.split(".");
    if (!body || !sig || (yield* hmac(a.secret, body)) !== sig) return null;
    const j = yield* Effect.try(() => JSON.parse(atob(body.replace(/-/g, "+").replace(/_/g, "/"))) as TokenClaims).pipe(Effect.orElseSucceed(() => null));
    return j && j.exp * 1000 > now ? j : null;
  });
}
const ROLE_RANK: Record<Role, number> = { read: 0, write: 1, admin: 2 };

/**
 * Revocation state lives in the catalog's object store:
 *   catalog/auth/revoked/client/<id>  {notBefore}  — every token of that client issued before notBefore
 *   catalog/auth/revoked/token/<jti>  {exp}        — one token
 * Hosts cache it for revocationCacheMs, so a revocation takes effect everywhere within that bound.
 * Already-vended storage credentials are NOT revoked: they stay valid until their own expiry
 * (R2 temporary credentials: ttlSeconds, default 15 min; dev-static keys: until rotated).
 */
export class Revocations {
  private cache = new Map<string, { at: number; v: number | null }>();
  constructor(
    private readonly store: ObjectStoreShape,
    private readonly cacheMs = 5000,
  ) {}
  private read(key: string, now: number): Effect.Effect<number | null, CatalogFailure> {
    return Effect.gen({ self: this }, function* () {
      const c = this.cache.get(key);
      if (c && now - c.at < this.cacheMs) return c.v;
      const b = yield* this.store.get(key);
      const v = b ? Number((JSON.parse(fromUtf8(b)) as { notBefore?: number; exp?: number }).notBefore ?? 1) : null;
      this.cache.set(key, { at: now, v });
      return v;
    });
  }
  revoked(t: TokenClaims, now: number) {
    return Effect.gen({ self: this }, function* () {
      const nb = yield* this.read(`catalog/auth/revoked/client/${enc(t.sub)}`, now);
      if (nb !== null && t.iat < nb) return true;
      return (yield* this.read(`catalog/auth/revoked/token/${t.jti}`, now)) !== null;
    });
  }
  revokeClient(id: string, now: number) {
    return Effect.gen({ self: this }, function* () {
      const notBefore = Math.floor(now / 1000) + 1;
      yield* this.store.put(`catalog/auth/revoked/client/${enc(id)}`, utf8(JSON.stringify({ notBefore })));
      this.cache.delete(`catalog/auth/revoked/client/${enc(id)}`);
      return { client: id, notBefore };
    });
  }
  revokeToken(token: string, a: AuthOptions, now: number) {
    return Effect.gen({ self: this }, function* () {
      const t = yield* verifyToken(a, token, now);
      if (!t) return { revoked: false, reason: "invalid or already expired" };
      yield* this.store.put(`catalog/auth/revoked/token/${t.jti}`, utf8(JSON.stringify({ exp: t.exp })));
      this.cache.delete(`catalog/auth/revoked/token/${t.jti}`);
      return { revoked: true, jti: t.jti };
    });
  }
}

// =================== HTTP routing (shared by the Node server and the Worker/DO host) ===================

export interface HandlerOptions {
  clientProperties?: Record<string, string>;
  auth?: AuthOptions;
  vend?: VendOptions;
  /** Set when vending is configured but unusable: vended-credential requests then fail closed. */
  vendUnavailable?: string;
  revocations?: Revocations;
  /**
   * Capability negotiation: the endpoints advertised by GET /v1/config. Every
   * listed endpoint is implemented; stage-create + assert-create commits are
   * transactional (one pointer create).
   */
}

const json = (v: unknown, status = 200) => new Response(JSON.stringify(v), { status, headers: { "content-type": "application/json" } });
const empty = () => new Response(null, { status: 204 });

/**
 * Serve one Iceberg REST request. Never fails: catalog errors become their
 * Iceberg error bodies, anything else a 500 ServiceFailureException.
 */
export function handleCatalogRequest(cat: IcebergCatalog, req: Request, opts: HandlerOptions = {}): Effect.Effect<Response> {
  return Effect.gen(function* () {
    {
      const u = new URL(req.url);
      const parts = u.pathname.split("/").filter(Boolean).map(decodeURIComponent);
      if (parts[0] !== "v1") return yield* notFound("NotFoundException", "not found");
      const m = req.method;
      // OAuth2 client-credentials token endpoint (the spec's token endpoint PyIceberg/DuckDB use).
      if (parts[1] === "oauth" && parts[2] === "tokens" && m === "POST") {
        if (!opts.auth) return yield* bad("authentication is not enabled on this catalog");
        const form = new URLSearchParams(yield* Effect.promise(() => req.text()));
        let id = form.get("client_id");
        let secret = form.get("client_secret");
        const basic = req.headers.get("authorization");
        if ((!id || !secret) && basic?.startsWith("Basic ")) [id, secret] = atob(basic.slice(6)).split(":") as [string, string];
        const c = id ? opts.auth.clients[id] : undefined;
        if (form.get("grant_type") !== "client_credentials" || !c || c.secret !== secret) return json({ error: "invalid_client", error_description: "unknown client or bad secret" }, 401);
        return json({ access_token: yield* issueToken(opts.auth, id!, c.role, Date.now(), c.namespaces), token_type: "bearer", expires_in: opts.auth.tokenTtlSeconds ?? 3600, issued_token_type: "urn:ietf:params:oauth:token-type:access_token" });
      }
      let role: Role = "admin";
      let allowedNs: string[] | undefined;
      let bearer = "";
      if (opts.auth) {
        const h = req.headers.get("authorization") ?? "";
        bearer = h.startsWith("Bearer ") ? h.slice(7) : "";
        const who = bearer ? yield* verifyToken(opts.auth, bearer) : null;
        if (!who) return yield* cerr(401, "NotAuthorizedException", "missing or invalid bearer token");
        if (opts.revocations && (yield* opts.revocations.revoked(who, Date.now()))) return yield* cerr(401, "NotAuthorizedException", "token revoked");
        // Role and namespace scope come from the token; a client whose config was removed is refused.
        if (!opts.auth.clients[who.sub]) return yield* cerr(401, "NotAuthorizedException", "client no longer exists");
        role = ROLE_RANK[who.role] <= ROLE_RANK[opts.auth.clients[who.sub]!.role] ? who.role : opts.auth.clients[who.sub]!.role;
        allowedNs = who.ns;
      }
      const need = (r: Role) => (ROLE_RANK[role] < ROLE_RANK[r] ? Effect.fail(cerr(403, "ForbiddenException", `requires ${r} role`)) : Effect.void);
      const nsAllowed = (ns: string) => (allowedNs && !allowedNs.includes(ns) ? Effect.fail(cerr(403, "ForbiddenException", `client is not allowed to access namespace ${ns}`)) : Effect.void);
      const top = new Set(["config", "namespaces", "tables", "views", "transactions", "slate"]);
      const p = top.has(parts[1] ?? "") ? parts.slice(1) : parts.slice(2); // optional {prefix}
      const isMetrics = m === "POST" && p[4] === "metrics";
      // Reads, query leases and self-logout are read-level; everything else mutating needs write.
      const readLevelPost = p[0] === "slate" && (p[1] === "leases" || (p[1] === "auth" && p[2] === "revoke"));
      if (m !== "GET" && m !== "HEAD" && !isMetrics && !readLevelPost) yield* need("write");
      const body = (): Effect.Effect<Json> => (m === "GET" || m === "HEAD" || m === "DELETE" ? Effect.succeed({}) : Effect.promise(() => req.json().catch(() => ({}))));
      const withVending = (r: { "metadata-location": string | null; metadata: Json }, ns: string, table: string) => Effect.gen(function* () {
        const out: Json = { ...r, metadata: cleanMetadata(r.metadata), config: {} };
        if ((req.headers.get("x-iceberg-access-delegation") ?? "").includes("vended-credentials")) {
          if (opts.vendUnavailable) return yield* cerr(503, "ServiceUnavailableException", `credential vending unavailable: ${opts.vendUnavailable}`);
          if (!opts.vend) return yield* cerr(400, "BadRequestException", "this catalog does not vend credentials");
          const v = yield* opts.vend.issuer.issue({ location: r.metadata.location, role, namespace: ns, table }).pipe(
            Effect.mapError((x) => cerr(503, "ServiceUnavailableException", `credential vending failed closed: ${x.message}`)),
          );
          out.config = v.config;
          out["storage-credentials"] = [{ prefix: r.metadata.location, config: v.config }];
        }
        return out;
      });

      if (p[0] === "config") return json({ defaults: {}, overrides: opts.clientProperties ?? {}, endpoints: ENDPOINTS });
      const nsOf = (id: Json) => (id?.namespace ?? []).join("\u001f");
      if ((p[0] === "tables" || p[0] === "views") && p[1] === "rename" && m === "POST") {
        const b = yield* body();
        yield* nsAllowed(nsOf(b.source));
        yield* nsAllowed(nsOf(b.destination));
        return (yield* cat.rename(p[0] === "tables" ? "t" : "v", b), empty());
      }
      if (p[0] === "transactions" && p[1] === "commit" && m === "POST") {
        const b = yield* body();
        for (const c of b["table-changes"] ?? []) yield* nsAllowed(nsOf(c.identifier));
        return (yield* cat.commitTransaction(b), empty());
      }
      if (p[0] === "slate") {
        const b = yield* body();
        if (p[1] === "leases") {
          // Query leases pin a snapshot against expiry (read role is enough).
          yield* nsAllowed(b.namespace);
          if (m === "POST" && p.length === 2) return json(yield* cat.acquireQueryLease(b.namespace, b.table, b.ttlMs));
          if (m === "POST" && p[2] === "release") return (yield* cat.releaseQueryLease(b.namespace, b.table, b.id), empty());
        }
        if (p[1] === "auth" && p[2] === "revoke" && m === "POST") {
          if (!opts.auth || !opts.revocations) return yield* bad("authentication is not enabled on this catalog");
          if (b.client) {
            yield* need("admin");
            return json(yield* opts.revocations.revokeClient(String(b.client), Date.now()));
          }
          // Any client may revoke its own current token (logout); admins may revoke any token.
          const target = b.token ? String(b.token) : bearer;
          if (target !== bearer) yield* need("admin");
          return json(yield* opts.revocations.revokeToken(target, opts.auth, Date.now()));
        }
        if (p[1] === "maintenance" && m === "POST") {
          yield* need("admin");
          yield* nsAllowed(b.namespace);
          const op = b.op ?? "orphan-metadata";
          if (op === "orphan-metadata") return json(yield* cat.sweepOrphanMetadata(b.namespace, b.table, b.graceMs));
          if (op === "expire-snapshots") return json(yield* cat.expireSnapshots(b.namespace, b.table, { maxSnapshotAgeMs: b.maxSnapshotAgeMs, minSnapshotsToKeep: b.minSnapshotsToKeep }));
          if (op === "remove-files") return json(yield* cat.removeUnreachableFiles(b.namespace, b.table, b.graceMs));
          if (op === "reclaim-pointers") return json(yield* cat.reclaimPointers(b.kind === "v" ? "v" : "t", b.namespace, b.table));
          return yield* bad(`unknown maintenance op ${op}`);
        }
        return yield* notFound("NotFoundException", "unsupported slate endpoint");
      }
      if (p[0] !== "namespaces") return yield* notFound("NotFoundException", "unsupported endpoint");
      if (p.length === 1 && m === "POST") {
        const b = yield* body();
        yield* nsAllowed(nsOf(b));
        return json(yield* cat.createNamespace(nsOf(b), b.properties));
      }
      if (p.length === 1 && m === "GET" && allowedNs) return json({ namespaces: (yield* cat.listNamespaces()).filter((x) => allowedNs!.includes(x.join("\u001f"))) });
      if (p[1] !== undefined) yield* nsAllowed(p[1]);
      if (p.length === 1) {
        if (m === "GET") return json({ namespaces: yield* cat.listNamespaces() });
        if (m === "POST") {
          const b = yield* body();
          return json(yield* cat.createNamespace((b.namespace ?? []).join("\u001f"), b.properties));
        }
      }
      const ns = p[1] ?? "";
      if (p.length === 2) {
        if (m === "GET") return json({ namespace: [ns], properties: yield* cat.loadNamespace(ns) });
        if (m === "HEAD") return (yield* cat.loadNamespace(ns), empty());
        if (m === "DELETE") return (yield* cat.dropNamespace(ns), empty());
      }
      if (p[2] === "properties" && m === "POST") {
        const b = yield* body();
        return json(yield* cat.updateNamespaceProperties(ns, b.removals, b.updates));
      }
      if (p[2] === "register" && m === "POST") {
        const b = yield* body();
        return json(yield* withVending(yield* cat.registerTable(ns, b), ns, b.name));
      }
      if (p[2] === "tables" || p[2] === "views") {
        const k: Kind = p[2] === "tables" ? "t" : "v";
        if (p.length === 3 && m === "GET") return json({ identifiers: yield* cat.list(k, ns) });
        if (p.length === 3 && m === "POST") {
          const b = yield* body();
          return json(yield* withVending(yield* (k === "t" ? cat.createTable(ns, b) : cat.createView(ns, b)), ns, b.name));
        }
        const name = p[3]!;
        if (m === "GET") return json(yield* withVending(yield* cat.load(k, ns, name), ns, name));
        if (m === "HEAD") return (yield* cat.load(k, ns, name), empty());
        if (m === "DELETE") return (yield* cat.drop(k, ns, name), empty());
        if (m === "POST" && p.length === 4) return json(yield* withVending(yield* cat.commit(k, ns, name, yield* body()), ns, name));
        if (isMetrics) return empty();
      }
      return yield* notFound("NotFoundException", `unsupported ${m} ${u.pathname}`);
    }
  }).pipe(
    Effect.catch((x: CatalogFailure | VendingError) => Effect.succeed(x._tag === "CatalogError" ? json(x.body(), x.status) : json({ error: { message: `${x._tag}: ${x.message}`, type: "ServiceFailureException", code: 500 } }, 500))),
    Effect.catchDefect((d) => Effect.succeed(json({ error: { message: String((d as Error)?.stack ?? d), type: "ServiceFailureException", code: 500 } }, 500))),
  );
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
