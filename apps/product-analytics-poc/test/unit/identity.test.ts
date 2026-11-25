/**
 * Identity, option B (docs/identity-design.md): facts applied in seq order; the
 * older group keeps its id; guards park links; unmerge recomputes the group.
 * Pure tests over an in-memory store, plus property tests on random histories.
 */
import { describe, expect, it } from "@effect/vitest";
import { Effect } from "effect";
import { applyFacts, checkDistinctId, type FactVersion, idfKey, type PairOp, pairFactKey, type IdentityStore, overridesPrefix, parkedPrefix, personOf, precheckLink } from "../../src/identity.ts";

class Mem implements IdentityStore {
  m = new Map<string, string>();
  get(k: string) {
    return Effect.sync(() => this.m.get(k) ?? null);
  }
  scan(p: string) {
    return Effect.sync(() => [...this.m].filter(([k]) => k.startsWith(p)).sort((a, b) => (a[0] < b[0] ? -1 : 1)).map(([key, value]) => ({ key, value })));
  }
  commit(w: Map<string, string | null>) {
    for (const [k, v] of w) v === null ? this.m.delete(k) : this.m.set(k, v);
  }
  persons(team: number) {
    const out: Record<string, string> = {};
    for (const [k, v] of this.m) if (k.startsWith(overridesPrefix(team))) out[k.slice(overridesPrefix(team).length)] = v;
    return out;
  }
  parked(team: number) {
    return [...this.m.keys()].filter((k) => k.startsWith(parkedPrefix(team))).sort();
  }
}

/** A fact log with seqs, as the shard would commit it. */
class Log {
  seq = 0;
  /** Write several facts in one batch (they share one seq), like identify does. */
  batch(fn: () => void) {
    const s0 = this.seq;
    const n0 = this.versions.length;
    fn();
    for (const v of this.versions.slice(n0)) v.seq = s0 + 1;
    this.seq = s0 + 1;
  }
  versions: FactVersion[] = [];
  current = new Map<string, FactVersion>();
  private gens = new Map<string, number>();
  private add(key: string, value: string) {
    const v = { key, value, seq: ++this.seq };
    this.versions.push(v);
    this.current.set(key, v);
    return v;
  }
  private pair(t: number, a: string, b: string, op: PairOp, primary = a, force = false) {
    const k = `${t}/${a < b ? `${a}\0${b}` : `${b}\0${a}`}`;
    const gen = (this.gens.get(k) ?? 0) + 1;
    this.gens.set(k, gen);
    return this.add(pairFactKey(t, a, b, gen), JSON.stringify({ op, p: primary, ...(force ? { f: true } : {}) }));
  }
  link(t: number, a: string, b: string, primary = a, force = false) {
    return this.pair(t, a, b, "link", primary, force);
  }
  force(t: number, a: string, b: string) {
    return this.pair(t, a, b, "force");
  }
  unlink(t: number, a: string, b: string) {
    return this.pair(t, a, b, "unlink");
  }
  identified(t: number, d: string) {
    return this.add(idfKey(t, d), "1");
  }
}

const apply = (s: Mem, f: FactVersion[], maxGroup?: number) =>
  applyFacts(s, f, maxGroup === undefined ? {} : { maxGroup }).pipe(Effect.tap((r) => Effect.sync(() => s.commit(r.writes))));
/** The message an effect fails with. */
const failure = <A, E extends { message: string }>(e: Effect.Effect<A, E>) => Effect.flip(e).pipe(Effect.map((x) => x.message));

describe("identity option B: stable ids from the ordered log", () => {
  it.effect("identify: the anonymous id names a new person; later devices and the login keep that id", () =>
    Effect.gen(function* () {
      const s = new Mem();
      const L = new Log();
      L.identified(1, "user@x");
      L.link(1, "anon-1", "user@x", "anon-1");
      yield* apply(s, L.versions);
      expect(yield* personOf(s, 1, "user@x")).toBe("person:anon-1");
      L.link(1, "anon-2", "user@x", "anon-2"); // a second device later: joins the existing person
      L.link(1, "aaa-smallest", "anon-2", "aaa-smallest");
      yield* apply(s, L.versions.slice(2));
      for (const d of ["anon-1", "anon-2", "user@x", "aaa-smallest"]) expect(yield* personOf(s, 1, d)).toBe("person:anon-1");
      expect(yield* personOf(s, 1, "stranger")).toBe("person:stranger");
      expect(yield* personOf(s, 2, "user@x")).toBe("person:user@x"); // team-scoped
    }),
  );

  it.effect("identify writes the link and the identified marker in one batch (same seq): both are applied", () =>
    Effect.gen(function* () {
      const s = new Mem();
      const L = new Log();
      L.batch(() => {
        L.link(1, "d1", "u1", "d1");
        L.identified(1, "u1");
      });
      L.batch(() => {
        L.link(1, "d2", "u2", "d2");
        L.identified(1, "u2");
      });
      L.link(1, "d1", "d2", "d1");
      yield* apply(s, L.versions);
      expect(s.parked(1).length).toBe(1); // two identified persons: parked
      expect(yield* personOf(s, 1, "u2")).toBe("person:d2");
      expect(yield* failure(precheckLink(s, 1, "d1", "d2"))).toMatch(/identified/);
    }),
  );

  it.effect("merging two existing groups: the older group keeps its id, the younger one's members move", () =>
    Effect.gen(function* () {
      const s = new Mem();
      const L = new Log();
      L.link(1, "b1", "b2", "b1"); // group b (older)
      L.link(1, "a1", "a2", "a1"); // group a (younger, though "a" sorts first)
      L.link(1, "a2", "b2", "a2");
      yield* apply(s, L.versions);
      expect(s.persons(1)).toEqual({ a1: "b1", a2: "b1", b1: "b1", b2: "b1" });
    }),
  );

  it.effect("guards: two identified persons are not merged without force; the size cap parks; force applies", () =>
    Effect.gen(function* () {
      const s = new Mem();
      const L = new Log();
      L.identified(1, "u1");
      L.identified(1, "u2");
      L.link(1, "d1", "u1", "d1");
      L.link(1, "d2", "u2", "d2");
      L.link(1, "d1", "d2", "d1"); // would merge two identified persons
      yield* apply(s, L.versions);
      expect(yield* personOf(s, 1, "u2")).toBe("person:d2");
      expect(s.parked(1)).toEqual([`pid:1/~park/d1\0d2`]);
      L.force(1, "d1", "d2"); // force fact: retry the parked link without the identified guard
      yield* apply(s, L.versions.slice(-1));
      expect(yield* personOf(s, 1, "u2")).toBe("person:d1");
      expect(s.parked(1)).toEqual([]);
      // size cap
      const s2 = new Mem();
      const L2 = new Log();
      for (let i = 1; i < 5; i++) L2.link(1, "root", `m${i}`, "root");
      yield* apply(s2, L2.versions, 4);
      expect(Object.keys(s2.persons(1)).length).toBe(4);
      expect(s2.parked(1).length).toBe(1);
    }),
  );

  it.effect("junk ids are refused by the Worker check and parked by the materializer", () =>
    Effect.gen(function* () {
      for (const j of ["null", "Undefined", " anonymous ", "0", "", "[object Object]"]) expect((yield* Effect.flip(checkDistinctId(j)))._tag).toBe("IdentityError");
      expect(yield* checkDistinctId("user@x")).toBe("user@x");
      const s = new Mem();
      const L = new Log();
      L.link(1, "null", "u", "u");
      yield* apply(s, L.versions);
      expect(s.parked(1).length).toBe(1);
      expect(s.persons(1)).toEqual({});
    }),
  );

  it.effect("precheck refuses identified+identified and oversized merges before writing facts", () =>
    Effect.gen(function* () {
      const s = new Mem();
      const L = new Log();
      L.identified(1, "u1");
      L.link(1, "d1", "u1", "d1");
      yield* apply(s, L.versions);
      expect(yield* failure(precheckLink(s, 1, "d1", "u9", { identifying: "u9" }))).toMatch(/identified/);
      expect(yield* precheckLink(s, 1, "d1", "u9", { identifying: "u9", force: true })).toEqual({ sameGroup: false });
      expect(yield* failure(precheckLink(s, 1, "d1", "x", { maxGroup: 2 }))).toMatch(/cap/);
      expect(yield* precheckLink(s, 1, "d1", "u1")).toEqual({ sameGroup: true });
    }),
  );

  it.effect("unmerge splits the group; the side with the founder keeps the id; re-link merges again", () =>
    Effect.gen(function* () {
      const s = new Mem();
      const L = new Log();
      L.link(1, "f", "x", "f");
      L.link(1, "x", "y", "x");
      L.link(1, "y", "z", "y");
      yield* apply(s, L.versions);
      expect(new Set(Object.values(s.persons(1)))).toEqual(new Set(["f"]));
      L.unlink(1, "x", "y");
      yield* apply(s, L.versions.slice(-1));
      expect(s.persons(1)).toEqual({ f: "f", x: "f", y: "y", z: "y" });
      L.link(1, "z", "f", "z");
      yield* apply(s, L.versions.slice(-1));
      expect(new Set(Object.values(s.persons(1)))).toEqual(new Set(["f"])); // the older group (f) wins
    }),
  );

  it.effect("re-applying an already applied range is a no-op (crash between write and cursor advance)", () =>
    Effect.gen(function* () {
      const s = new Mem();
      const L = new Log();
      L.identified(1, "u");
      L.link(1, "a", "u", "a");
      L.link(1, "b", "a", "b");
      L.unlink(1, "a", "b");
      yield* apply(s, L.versions);
      const snap = JSON.stringify([...s.m].sort());
      const r = yield* apply(s, L.versions);
      expect(JSON.stringify([...s.m].sort())).toBe(snap);
      expect(r.applied + r.parked + r.recomputed).toBe(0);
      expect(r.skipped).toBe(L.versions.length);
    }),
  );
});

// ---------------- property tests ----------------
function rng(seed: number) {
  let x = seed >>> 0 || 1;
  return () => ((x = (x * 1664525 + 1013904223) >>> 0) / 2 ** 32);
}
function randomHistory(seed: number, n: number, o: { unlinks: boolean }) {
  const r = rng(seed);
  const ids = Array.from({ length: 14 }, (_, i) => (i < 3 ? `user${i}` : `dev${i}`));
  const L = new Log();
  const identified = new Set<string>();
  const present = new Map<string, [number, string, string]>(); // edge key -> [team, a, b] (facts are write-once)
  for (let i = 0; i < n; i++) {
    const x = r();
    const pick = () => ids[Math.floor(r() * ids.length)]!;
    if (x < 0.1) {
      const team = 1 + Math.floor(r() * 2);
      const d = ids[Math.floor(r() * 3)]!;
      if (!identified.has(`${team}/${d}`)) {
        identified.add(`${team}/${d}`);
        L.identified(team, d);
      }
    } else if (o.unlinks && x < 0.22 && present.size) {
      const k = [...present.keys()][Math.floor(r() * present.size)]!;
      const [team, a, b] = present.get(k)!;
      present.delete(k);
      L.unlink(team, a, b);
    } else if (x < 0.3 && present.size) {
      const [team, a, b] = [...present.values()][Math.floor(r() * present.size)]!;
      L.force(team, a, b);
    } else {
      const a = pick();
      const b = pick();
      const team = r() < 0.85 ? 1 : 2;
      const pk = `${team}/${a < b ? `${a}\0${b}` : `${b}\0${a}`}`;
      if (a === b || present.has(pk)) continue;
      present.set(pk, [team, a, b]);
      L.link(team, a, b, r() < 0.5 ? a : b, r() < 0.1);
    }
  }
  return L;
}
const state = (s: Mem) => JSON.stringify([...s.m].sort());

describe("identity option B: properties over random histories", () => {
  it.effect("applying in arbitrary chunks (with replays) equals one pass over the same log", () =>
    Effect.gen(function* () {
      for (let seed = 1; seed <= 60; seed++) {
        const L = randomHistory(seed, 80, { unlinks: true });
        const one = new Mem();
        yield* apply(one, L.versions, 6);
        const chunked = new Mem();
        const r = rng(seed * 7);
        for (let i = 0; i < L.versions.length; ) {
          const n = 1 + Math.floor(r() * 9);
          const chunk = L.versions.slice(i, i + n);
          yield* apply(chunked, chunk, 6);
          if (r() < 0.3) yield* apply(chunked, chunk, 6); // crash before the cursor advanced: replay
          i += n;
        }
        expect(state(chunked), `seed ${seed}`).toBe(state(one));
      }
    }),
  );

  it.effect("rebuilding from the stored facts (unmerges included) reproduces every person id", () =>
    Effect.gen(function* () {
      for (let seed = 100; seed <= 160; seed++) {
        const L = randomHistory(seed, 80, { unlinks: true });
        const live = new Mem();
        yield* apply(live, L.versions, 6);
        const rebuilt = new Mem();
        yield* apply(rebuilt, [...L.current.values()], 6);
        expect(rebuilt.persons(1), `seed ${seed}`).toEqual(live.persons(1));
        expect(rebuilt.persons(2), `seed ${seed}`).toEqual(live.persons(2));
      }
    }),
  );

  it.effect("a surviving person's id never changes; a person id only disappears by merging into an older one", () =>
    Effect.gen(function* () {
      for (let seed = 200; seed <= 240; seed++) {
        const L = randomHistory(seed, 80, { unlinks: false });
        const s = new Mem();
        const founded = new Map<string, number>();
        for (const v of L.versions) {
          const before = s.persons(1);
          yield* apply(s, [v], 6);
          const after = s.persons(1);
          for (const [d, g] of Object.entries(after)) if (!founded.has(g)) founded.set(g, v.seq);
          for (const [d, g] of Object.entries(before)) {
            const now = after[d]!;
            expect(now, `seed ${seed}: ${d} lost its person`).toBeDefined();
            if (now !== g) expect(founded.get(now)!, `seed ${seed}: ${d} moved to a younger person`).toBeLessThanOrEqual(founded.get(g)!);
          }
        }
      }
    }),
  );
});
