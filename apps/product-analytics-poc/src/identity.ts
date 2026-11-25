/**
 * Person identity for the analytics POC (application-owned; uses only the DB's
 * public write/read/scan/cursor APIs). Design: docs/identity-design.md, option B.
 *
 * FACTS (append-only: every key is written exactly once and never deleted):
 *   pid:<team>/edge/<min>\0<max>\0<gen>   {"op": "link"|"unlink"|"force", "p": primary, "f": force?}
 *        the pair's operations, numbered per pair (gen 000001, 000002, ...):
 *        link = merge the pair's persons; unlink = retract it (unmerge);
 *        force = apply a parked link despite the identified-persons guard
 *   pid:<team>/idf/<d>             "1"     d is an identified (login) id
 * Because no fact is ever overwritten or deleted, compaction can never collapse
 * a fact the materializer has not read (the newest version of a key is always
 * kept), so the identity cursor does NOT pin the shard's change history and
 * never holds back other consumers or retention. It also means the full fact
 * history survives: rebuilding from the facts reproduces the live state exactly.
 *
 * DERIVED STATE (written only by the shard's IdentityMaterializer, rebuildable):
 *   pid:<team>/~ov/<d>             <gid>        person of every member of a linked group (person id = "person:"+gid)
 *   pid:<team>/~grp/<gid>          {"f": founding seq, "n": size, "i": identified members}
 *   pid:<team>/~mem/<gid>\0<d>     ""           group membership
 *   pid:<team>/~adj/<x>\0<y>       {"s": seq, "p": primary, "a": applied}   processed edge (both directions)
 *   pid:<team>/~idf/<d>            <seq>        processed identified marker
 *   pid:<team>/~park/<min>\0<max>  {"s": seq, "r": reason}               link held back by a guard
 *   pid:<team>/~wm                 <seq>        highest fact seq applied (written in the same batch:
 *                                               replaying an applied range is an exact no-op)
 *
 * RULE (option B: stable ids decided by the ordered log). Facts are applied in
 * shard commit order (seq). When a link joins two groups, the OLDER group
 * (lower founding seq) keeps its id; an id never linked before adopts the
 * group's id; two never-linked ids form a group named after the link's primary
 * side (identify: the anonymous id). A surviving person's id never changes; a
 * younger person's id is retired when it merges into an older one; an unmerge
 * splits a group and the side without the founder is renamed.
 * Guards (two identified groups without force; group larger than the cap; junk
 * ids) PARK a link: recorded, reported, not applied, until a `force` fact for
 * the pair is written.
 */
import { type Database, fromUtf8, type SlateError, utf8 } from "@slate/lsm-r2-db";
import { Effect, Schema } from "effect";

export const IDENTITY_CURSOR = "identity";
export const DEFAULT_MAX_GROUP = 1000;
const JUNK = new Set(["", "null", "undefined", "none", "nil", "anonymous", "anon", "guest", "0", "-1", "[object object]", "nan", "distinct_id", "id", "email", "true", "false"]);

export const factPrefix = (team: number) => `pid:${team}/`;
/** Prefix of a pair's operation facts (append gen to get a fact key). */
export const pairPrefix = (team: number, a: string, b: string) => {
  const [x, y] = a < b ? [a, b] : [b, a];
  return `pid:${team}/edge/${x}\0${y}\0`;
};
export const pairFactKey = (team: number, a: string, b: string, gen: number) => `${pairPrefix(team, a, b)}${String(gen).padStart(6, "0")}`;
export type PairOp = "link" | "unlink" | "force";
export const idfKey = (team: number, d: string) => `pid:${team}/idf/${d}`;
const K = {
  ov: (t: number, d: string) => `pid:${t}/~ov/${d}`,
  ovPrefix: (t: number) => `pid:${t}/~ov/`,
  grp: (t: number, g: string) => `pid:${t}/~grp/${g}`,
  mem: (t: number, g: string, d: string) => `pid:${t}/~mem/${g}\0${d}`,
  memPrefix: (t: number, g: string) => `pid:${t}/~mem/${g}\0`,
  adj: (t: number, x: string, y: string) => `pid:${t}/~adj/${x}\0${y}`,
  adjPrefix: (t: number, x: string) => `pid:${t}/~adj/${x}\0`,
  idf: (t: number, d: string) => `pid:${t}/~idf/${d}`,
  park: (t: number, a: string, b: string) => `pid:${t}/~park/${a < b ? `${a}\0${b}` : `${b}\0${a}`}`,
  parkPrefix: (t: number) => `pid:${t}/~park/`,
  wm: (t: number) => `pid:${t}/~wm`,
};
/** Highest fact seq the materializer has applied for the team (0 = none). */
export const appliedThrough = (store: IdentityStore, team: number) => store.get(K.wm(team)).pipe(Effect.map((v) => Number(v ?? 0)));
export const overridesPrefix = K.ovPrefix;
export const parkedPrefix = K.parkPrefix;

/** Junk ids are refused outright (they would collapse unrelated users). */
export function checkDistinctId(d: unknown): Effect.Effect<string, IdentityError> {
  if (typeof d !== "string") return Effect.fail(idErr(400, "distinct_id must be a string"));
  if (d.length > 200 || d.includes("\0")) return Effect.fail(idErr(400, "distinct_id too long or contains NUL"));
  if (JUNK.has(d.trim().toLowerCase())) return Effect.fail(idErr(400, `refusing to merge junk distinct_id ${JSON.stringify(d)}`));
  return Effect.succeed(d);
}

/** A link request the identity rules refuse (400 invalid, 409 conflict). */
export class IdentityError extends Schema.TaggedError<IdentityError>()("IdentityError", { status: Schema.Number, message: Schema.String }) {}
const idErr = (status: number, message: string) => new IdentityError({ status, message });
/** Everything identity reads and rules can fail with. */
export type IdentityFailure = IdentityError | SlateError;

// ---------------- state access ----------------

/** Read access to one shard's identity keys (latest values). */
export interface IdentityStore {
  get(key: string): Effect.Effect<string | null, SlateError>;
  /** All keys with the prefix, in key order. */
  scan(prefix: string): Effect.Effect<{ key: string; value: string }[], SlateError>;
}

/** Reads through pending writes (puts and deletes) on top of a store. */
class Overlay implements IdentityStore {
  readonly writes = new Map<string, string | null>();
  constructor(private readonly base: IdentityStore) {}
  get(key: string): Effect.Effect<string | null, SlateError> {
    return this.writes.has(key) ? Effect.succeed(this.writes.get(key)!) : this.base.get(key);
  }
  scan(prefix: string): Effect.Effect<{ key: string; value: string }[], SlateError> {
    return Effect.gen({ self: this }, function* () {
      const m = new Map((yield* this.base.scan(prefix)).map((x) => [x.key, x.value] as const));
      for (const [k, v] of this.writes) if (k.startsWith(prefix)) v === null ? m.delete(k) : m.set(k, v);
      return [...m].sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0)).map(([key, value]) => ({ key, value }));
    });
  }
  put(key: string, value: string) {
    this.writes.set(key, value);
  }
  del(key: string) {
    this.writes.set(key, null);
  }
}

interface Group {
  f: number; // founding seq
  n: number; // size
  i: number; // identified members
}
interface Adj {
  s: number;
  p: string;
  a: boolean;
}

/** A fact version from the change feed. */
export interface FactVersion {
  key: string;
  value: string | null;
  seq: number;
}

export interface ApplyResult {
  writes: Map<string, string | null>;
  applied: number;
  parked: number;
  recomputed: number;
  skipped: number;
}

/** Person id of a distinct_id (point read of the derived state). */
export function personOf(store: IdentityStore, team: number, d: string): Effect.Effect<string, IdentityFailure> {
  return Effect.gen(function* () {
    return `person:${(yield* store.get(K.ov(team, d))) ?? d}`;
  });
}

/** Guard pre-check in the Worker (best effort; the materializer re-checks and parks). */
export function precheckLink(store: IdentityStore, team: number, a: string, b: string, o: { force?: boolean; maxGroup?: number; identifying?: string } = {}) {
  return Effect.gen(function* () {
    const ga = yield* groupOf(store, team, a);
    const gb = yield* groupOf(store, team, b);
    if (ga.gid === gb.gid) return { sameGroup: true };
    const identified = (g: { gid: string; group: Group | null }, d: string) => (g.group ? Effect.succeed(g.group.i) : store.get(K.idf(team, d)).pipe(Effect.map((v) => (v !== null || o.identifying === d ? 1 : 0))));
    if (!o.force && (yield* identified(ga, a)) > 0 && (yield* identified(gb, b)) > 0) return yield* idErr(409, "both sides already belong to identified persons; pass force to merge them");
    const size = (ga.group?.n ?? 1) + (gb.group?.n ?? 1);
    if (size > (o.maxGroup ?? DEFAULT_MAX_GROUP)) return yield* idErr(409, `merged person would have ${size} distinct_ids (cap ${o.maxGroup ?? DEFAULT_MAX_GROUP})`);
    return { sameGroup: false };
  });
}

function groupOf(store: IdentityStore, team: number, d: string): Effect.Effect<{ gid: string; group: Group | null }, IdentityFailure> {
  return Effect.gen(function* () {
    const gid = yield* store.get(K.ov(team, d));
    if (gid === null) return { gid: `\0single:${d}`, group: null };
    return { gid, group: JSON.parse((yield* store.get(K.grp(team, gid)))!) as Group };
  });
}

/** Parse a fact key into its team and kind, or null for derived/foreign keys. */
export function parseFact(key: string): { team: number; kind: "edge"; a: string; b: string; gen: number } | { team: number; kind: "idf"; d: string } | null {
  const m = key.match(/^pid:(\d+)\/(edge|idf)\/(.*)$/s);
  if (!m) return null;
  const team = Number(m[1]);
  if (m[2] === "idf") return { team, kind: "idf", d: m[3]! };
  const parts = m[3]!.split("\0");
  if (parts.length !== 3) return null;
  return { team, kind: "edge", a: parts[0]!, b: parts[1]!, gen: Number(parts[2]) };
}

/** The pair's latest operation (Worker side: decides whether a new fact is needed). */
export function latestPairOp(store: IdentityStore, team: number, a: string, b: string): Effect.Effect<{ gen: number; op: PairOp | null }, IdentityFailure> {
  return Effect.gen(function* () {
    const facts = yield* store.scan(pairPrefix(team, a, b));
    const last = facts[facts.length - 1];
    if (!last) return { gen: 0, op: null };
    return { gen: Number(last.key.slice(pairPrefix(team, a, b).length)), op: (JSON.parse(last.value) as { op: PairOp }).op };
  });
}

/**
 * Apply fact versions (any order in; applied in seq order) to the derived state.
 * Pure with respect to `store`: returns the writes to commit as ONE batch.
 * Re-applying versions that were already applied is a no-op (each processed
 * edge version is recorded with its seq).
 */
export function applyFacts(base: IdentityStore, facts: FactVersion[], o: { maxGroup?: number } = {}): Effect.Effect<ApplyResult, IdentityFailure> {
  return Effect.gen(function* () {
    const st = new Overlay(base);
    const res: ApplyResult = { writes: st.writes, applied: 0, parked: 0, recomputed: 0, skipped: 0 };
    const maxGroup = o.maxGroup ?? DEFAULT_MAX_GROUP;
    // Replay guard: compare with the watermark as committed BEFORE this application
    // (several facts share one seq when they were written in one batch).
    const committed = new Map<number, number>();
    for (const f of [...facts].sort((x, y) => x.seq - y.seq)) {
      const p = parseFact(f.key);
      if (!p) continue;
      const t = p.team;
      if (!committed.has(t)) committed.set(t, yield* appliedThrough(base, t));
      if (f.seq <= committed.get(t)!) {
        res.skipped++; // already applied (replay after a crash)
        continue;
      }
      st.put(K.wm(t), String(f.seq));
      if (p.kind === "idf") {
        if (f.value === null || (yield* st.get(K.idf(t, p.d))) !== null) {
          res.skipped++;
          continue;
        }
        st.put(K.idf(t, p.d), String(f.seq));
        const g = yield* groupOf(st, t, p.d);
        if (g.group) st.put(K.grp(t, g.gid), JSON.stringify({ ...g.group, i: g.group.i + 1 }));
        continue;
      }
      if (f.value === null) {
        res.skipped++; // facts are never deleted
        continue;
      }
      const { a, b } = p;
      const prev = yield* st.get(K.adj(t, a, b));
      const parked = yield* st.get(K.park(t, a, b));
      const fact = JSON.parse(f.value) as { op?: PairOp; p?: string; f?: boolean };
      const op = fact.op ?? "link";
      if (op === "force") {
        // Retry a parked link without the identified-persons guard (the size cap still holds).
        if (parked === null) {
          res.skipped++;
          continue;
        }
        const pk = JSON.parse(parked) as { s: number; r: string; p: string };
        const outcome = yield* link(st, t, a, b, pk.s, pk.p, true, maxGroup);
        if (outcome === "applied") {
          st.del(K.park(t, a, b));
          res.applied++;
        } else st.put(K.park(t, a, b), JSON.stringify({ ...pk, r: outcome }));
        continue;
      }
      if (op === "unlink") {
        // Unmerge (retraction).
        if (parked !== null) st.del(K.park(t, a, b));
        if (prev === null) {
          if (parked === null) res.skipped++;
          continue;
        }
        st.del(K.adj(t, a, b));
        st.del(K.adj(t, b, a));
        yield* recompute(st, t, a, maxGroup);
        res.recomputed++;
        continue;
      }
      if (prev !== null || parked !== null) {
        res.skipped++; // the pair is already linked (or parked): a duplicate link keeps the original position
        continue;
      }
      const primary = fact.p === b ? b : a;
      const outcome = yield* link(st, t, a, b, f.seq, primary, Boolean(fact.f), maxGroup);
      if (outcome === "applied") res.applied++;
      else {
        st.put(K.park(t, a, b), JSON.stringify({ s: f.seq, r: outcome, p: primary }));
        res.parked++;
      }
    }
    return res;
  });
}

/** Merge the groups of a and b (rule B), or report the guard that refuses it. */
function link(st: Overlay, t: number, a: string, b: string, seq: number, primary: string, force: boolean, maxGroup: number, guards = true): Effect.Effect<"applied" | "identified" | "size" | "junk", IdentityFailure> {
  return Effect.gen(function* () {
    for (const d of [a, b]) if (JUNK.has(d.trim().toLowerCase())) return "junk";
    const ga = yield* groupOf(st, t, a);
    const gb = yield* groupOf(st, t, b);
    const adj = JSON.stringify({ s: seq, p: primary, a: true } satisfies Adj);
    if (ga.gid === gb.gid) {
      st.put(K.adj(t, a, b), adj);
      st.put(K.adj(t, b, a), adj);
      return "applied";
    }
    const ident = (g: { group: Group | null }, d: string) => (g.group ? Effect.succeed(g.group.i) : st.get(K.idf(t, d)).pipe(Effect.map((v) => (v !== null ? 1 : 0))));
    const ia = yield* ident(ga, a);
    const ib = yield* ident(gb, b);
    const na = ga.group?.n ?? 1;
    const nb = gb.group?.n ?? 1;
    if (guards) {
      if (!force && ia > 0 && ib > 0) return "identified";
      if (na + nb > maxGroup) return "size";
    }
    st.put(K.adj(t, a, b), adj);
    st.put(K.adj(t, b, a), adj);
    // Winner: the older existing group; an existing group beats a never-linked id;
    // two never-linked ids form a group named after the primary side.
    let win: { gid: string; group: Group; d: string };
    let lose: { gid: string; group: Group | null; d: string };
    if (ga.group && gb.group) [win, lose] = ga.group.f <= gb.group.f ? [{ ...ga, group: ga.group, d: a }, { ...gb, d: b }] : [{ ...gb, group: gb.group, d: b }, { ...ga, d: a }];
    else if (ga.group) [win, lose] = [{ ...ga, group: ga.group, d: a }, { ...gb, d: b }];
    else if (gb.group) [win, lose] = [{ ...gb, group: gb.group, d: b }, { ...ga, d: a }];
    else {
      const other = primary === a ? b : a;
      const group: Group = { f: seq, n: 1, i: (yield* st.get(K.idf(t, primary))) !== null ? 1 : 0 };
      st.put(K.ov(t, primary), primary);
      st.put(K.mem(t, primary, primary), "");
      win = { gid: primary, group, d: primary };
      lose = { gid: `\0single:${other}`, group: null, d: other };
    }
    const moving = lose.group ? (yield* st.scan(K.memPrefix(t, lose.gid))).map((x) => x.key.slice(K.memPrefix(t, lose.gid).length)) : [lose.d];
    for (const d of moving) {
      st.put(K.ov(t, d), win.gid);
      st.put(K.mem(t, win.gid, d), "");
      if (lose.group) st.del(K.mem(t, lose.gid, d));
    }
    if (lose.group) st.del(K.grp(t, lose.gid));
    const li = lose.group ? lose.group.i : (yield* st.get(K.idf(t, lose.d))) !== null ? 1 : 0;
    st.put(K.grp(t, win.gid), JSON.stringify({ f: win.group.f, n: win.group.n + moving.length, i: win.group.i + li } satisfies Group));
    return "applied";
  });
}

/**
 * Rebuild the group containing `d` from its applied edges, in seq order, from
 * singletons (after an unmerge or a moved link). Edges that were applied stay
 * applied (guards are not re-evaluated); parked links stay parked.
 */
function recompute(st: Overlay, t: number, d: string, maxGroup: number) {
  return Effect.gen(function* () {
    const gid = yield* st.get(K.ov(t, d));
    if (gid === null) return;
    const members = (yield* st.scan(K.memPrefix(t, gid))).map((x) => x.key.slice(K.memPrefix(t, gid).length));
    const edges = new Map<string, { x: string; y: string } & Adj>();
    for (const m of members)
      for (const r of yield* st.scan(K.adjPrefix(t, m))) {
        const y = r.key.slice(K.adjPrefix(t, m).length);
        const e = JSON.parse(r.value) as Adj;
        if (e.a) edges.set(m < y ? `${m}\0${y}` : `${y}\0${m}`, { x: m < y ? m : y, y: m < y ? y : m, ...e });
      }
    for (const m of members) {
      st.del(K.ov(t, m));
      st.del(K.mem(t, gid, m));
    }
    st.del(K.grp(t, gid));
    for (const e of [...edges.values()].sort((p, q) => p.s - q.s)) yield* link(st, t, e.x, e.y, e.s, e.p, true, maxGroup, false);
  });
}

/** IdentityStore over the DB facade's get + prefix scan (latest committed values). */
export function identityStore(db: Pick<Database, "get" | "scanPrefix">): IdentityStore {
  return {
    get: (k) => db.get(utf8(k)).pipe(Effect.map((r) => (r.value ? fromUtf8(r.value) : null))),
    scan: (p) =>
      Effect.gen(function* () {
        const out: { key: string; value: string }[] = [];
        let after: Uint8Array | undefined;
        for (;;) {
          const page = yield* db.scanPrefix(utf8(p), { limit: 1000, ...(after ? { after } : {}) });
          for (const it of page.items) out.push({ key: fromUtf8(it.key), value: fromUtf8(it.value) });
          if (!page.more || !page.items.length) return out;
          after = page.items[page.items.length - 1]!.key;
        }
      }),
  };
}
