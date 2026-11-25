/**
 * Crash / lost-ack / fencing scenarios. Each scenario runs ShardEngine
 * instances inside workerd against the REAL emulated R2 binding, wrapped in an
 * explicit fault store. "Crash" = the store fails with CrashFault at a precise
 * point and the incarnation is abandoned (its memory is lost); recovery opens a
 * new incarnation from R2 only. This is a model of process death, not a proof of
 * distributed behavior.
 */
import { describe, expect, it } from "@effect/vitest";
import { Deferred, Effect, Exit, Fiber } from "effect";
import { utf8 } from "../../src/core/bytes.ts";
import { keys, shardPrefix } from "../../src/core/manifest.ts";
import { code, commitKeysE, del, harness, listKeysE, put, str } from "./helpers.ts";

describe("crash points (fault-injected around the real R2 binding)", () => {
  it.live("before WAL completion: write is not acknowledged and not recovered", () =>
    Effect.gen(function* () {
      const h = harness();
      const fs = h.faults();
      const a = yield* h.open(fs);
      yield* a.write([put("a", "1")], "r0");
      fs.add({ op: "put", keyIncludes: "/wal/", phase: "before", action: "crash" });
      expect(yield* code(a.write([put("b", "2"), put("c", "3")], "r1"))).toBe("Crashed");
      const b = yield* h.open();
      expect(str((yield* b.get(utf8("a"))).value)).toBe("1");
      expect((yield* b.get(utf8("b"))).value).toBeNull();
      expect(b.state.lastSeq).toBe(1);
      // the client may retry the same request; it applies exactly once
      const r = yield* b.write([put("b", "2"), put("c", "3")], "r1");
      expect(r.deduplicated).toBe(false);
      expect((yield* b.write([put("b", "2"), put("c", "3")], "r1")).deduplicated).toBe(true);
    }),
  );

  it.live("after WAL upload, before publication: WAL is an orphan, never live; GC removes it after grace", () =>
    Effect.gen(function* () {
      const h = harness();
      const fs = h.faults();
      const a = yield* h.open(fs);
      fs.add({ op: "putIfAbsent", keyIncludes: "/commit/", phase: "before", action: "crash" });
      expect(yield* code(a.write([put("x", "1")], "rx"))).toBe("Crashed");
      const wals = yield* listKeysE(shardPrefix(h.shard) + "wal/");
      expect(wals.length).toBe(1); // the object exists...
      const b = yield* h.open();
      expect((yield* b.get(utf8("x"))).value).toBeNull(); // ...but existence does not make it live
      expect(b.state.wals.length).toBe(0);
      expect((yield* b.gc()).orphansDeleted).toBe(0); // within orphan grace
      h.clock.advance(h.cfg.orphanGraceMs + 60_000);
      expect((yield* b.gc()).orphansDeleted).toBe(1);
      expect(yield* listKeysE(shardPrefix(h.shard) + "wal/")).toEqual([]);
    }),
  );

  it.live("after publication, before local state update: recovered forward from R2; retry is deduplicated", () =>
    Effect.gen(function* () {
      const h = harness();
      const fs = h.faults();
      const a = yield* h.open(fs);
      fs.add({ op: "putIfAbsent", keyIncludes: "/commit/", phase: "after", action: "crash" });
      expect(yield* code(a.write([put("p", "1"), del("q")], "rp"))).toBe("Crashed");
      const b = yield* h.open();
      expect(str((yield* b.get(utf8("p"))).value)).toBe("1");
      const retry = yield* b.write([put("p", "1"), del("q")], "rp");
      expect(retry).toMatchObject({ deduplicated: true, seq: 1 });
    }),
  );

  it.live("after commit, before client receipt: lost response + repeated retries are deduplicated across restarts", () =>
    Effect.gen(function* () {
      const h = harness();
      const a = yield* h.open();
      const first = yield* a.write([put("k", "v")], "lost-ack"); // pretend the response was lost
      const b = yield* h.open(); // and the owner restarted
      for (let i = 0; i < 3; i++) expect(yield* b.write([put("k", "v")], "lost-ack")).toMatchObject({ seq: first.seq, deduplicated: true });
      expect(yield* code(b.write([put("k", "other")], "lost-ack"))).toBe("IdempotencyKeyReused");
      expect(b.state.lastSeq).toBe(1);
    }),
  );

  it.live("ambiguous commit outcome (create succeeded, response lost) resolves to exactly one commit", () =>
    Effect.gen(function* () {
      const h = harness();
      const fs = h.faults();
      const a = yield* h.open(fs);
      const before = (yield* commitKeysE(h.shard)).length;
      fs.add({ op: "putIfAbsent", keyIncludes: "/commit/", phase: "after", action: "error" });
      const r = yield* a.write([put("amb", "1")]);
      expect(r.seq).toBe(1);
      expect((yield* commitKeysE(h.shard)).length).toBe(before + 1);
      expect(a.metrics.ambiguousRetries).toBeGreaterThan(0);
      expect(a.metrics.commitConflicts).toBe(0);
      // ambiguous WAL upload (lost response) is retried with the same immutable key
      fs.add({ op: "put", keyIncludes: "/wal/", phase: "after", action: "error", times: 2 });
      const r2 = yield* a.write([put("amb2", "2")]);
      expect(r2.seq).toBe(2);
      const b = yield* h.open();
      expect(str((yield* b.get(utf8("amb2"))).value)).toBe("2");
    }),
  );

  it.live("transient failures before the request reaches storage are retried (a negative outcome is never assumed)", () =>
    Effect.gen(function* () {
      const h = harness();
      const fs = h.faults();
      const a = yield* h.open(fs);
      fs.add({ op: "putIfAbsent", keyIncludes: "/commit/", phase: "before", action: "error", times: 3 });
      expect((yield* a.write([put("t", "1")])).seq).toBe(1);
      fs.add({ op: "putIfAbsent", keyIncludes: "/commit/", phase: "before", action: "error", times: 100 });
      expect(yield* code(a.write([put("t", "2")]))).toBe("Ambiguous");
      // the poisoned incarnation refuses further work; a new one resolves from R2
      expect(yield* code(a.write([put("t", "3")]))).toBe("Ambiguous");
      const b = yield* h.open();
      expect(str((yield* b.get(utf8("t"))).value)).toBe("1");
    }),
  );
});

describe("fencing", () => {
  it.live("a paused old writer resuming after replacement cannot publish", () =>
    Effect.gen(function* () {
      const h = harness();
      const fsA = h.faults();
      const a = yield* h.open(fsA);
      yield* a.write([put("f", "a1")]);
      const g = yield* Deferred.make<void>();
      const reachedPause = yield* Deferred.make<void>();
      fsA.add({ op: "putIfAbsent", keyIncludes: "/commit/", phase: "before", action: "pause", gate: g, onFire: () => Deferred.doneUnsafe(reachedPause, Exit.void) });
      const stalled = yield* Effect.forkChild(code(a.write([put("f", "a2"), put("only-a", "x")], "from-a")));
      yield* Deferred.await(reachedPause); // A has uploaded its WAL and is about to publish
      const b = yield* h.open(); // replacement claims a new epoch through the chain
      expect(b.state.epoch).toBe(a.state.epoch + 1);
      yield* b.write([put("f", "b1")]);
      yield* Deferred.succeed(g, undefined);
      expect(yield* Fiber.join(stalled)).toBe("Fenced");
      expect(a.dead?._tag).toBe("Fenced");
      expect(yield* code(a.write([put("f", "a3")]))).toBe("Fenced");
      const c = yield* h.open();
      expect(str((yield* c.get(utf8("f"))).value)).toBe("b1");
      expect((yield* c.get(utf8("only-a"))).value).toBeNull();
      // the stale writer's WAL exists in R2 but is an orphan, never adopted
      const allWals = yield* listKeysE(shardPrefix(h.shard) + "wal/");
      const live = new Set(c.state.wals.map((w) => w.key));
      expect(allWals.filter((k) => !live.has(k)).length).toBe(1);
    }),
  );

  it.live("racing claims resolve through create-if-absent; the loser reloads and the chain stays linear", () =>
    Effect.gen(function* () {
      const h = harness();
      const [x, y] = yield* Effect.all([h.open(), h.open()], { concurrency: "unbounded" });
      expect(new Set([x.state.epoch, y.state.epoch]).size).toBe(2);
      const older = x.state.epoch < y.state.epoch ? x : y;
      const newer = older === x ? y : x;
      expect(yield* code(older.write([put("r", "old")]))).toBe("Fenced");
      expect((yield* newer.write([put("r", "new")])).epoch).toBe(newer.state.epoch);
      const ks = yield* commitKeysE(h.shard);
      expect(ks).toEqual(ks.map((_, i) => keys.commit(h.shard, i + 1)));
    }),
  );

  it.live("concurrent writes are group-committed with contiguous per-shard sequences", () =>
    Effect.gen(function* () {
      const h = harness({ groupDelayMs: 2, pipelineDepth: 2 });
      const a = yield* h.open();
      const rs = yield* Effect.all(Array.from({ length: 200 }, (_, i) => a.write([put(`c/${i % 37}`, String(i))], `c-${i}`)), { concurrency: "unbounded" });
      const seqs = rs.map((r) => r.seq).sort((p, q) => p - q);
      expect(seqs).toEqual(Array.from({ length: 200 }, (_, i) => i + 1));
      expect(a.metrics.groups).toBeLessThan(200); // batching actually happened
      // read-your-writes: the latest write per key wins by seq
      const last = new Map<string, { seq: number; v: string }>();
      rs.forEach((r, i) => {
        const k = `c/${i % 37}`;
        if (!last.get(k) || last.get(k)!.seq < r.seq) last.set(k, { seq: r.seq, v: String(i) });
      });
      const b = yield* h.open();
      for (const [k, { v }] of last) expect(str((yield* b.get(utf8(k))).value)).toBe(v);
    }),
  );
});
