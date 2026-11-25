import { describe, expect, it } from "@effect/vitest";
import { Effect } from "effect";
import { CorruptionError, sha256Hex, utf8 } from "../../src/core/bytes.ts";
import { applyRecord, type CommitRecord, emptyState, encodeRecord, keys, loadChain } from "../../src/core/manifest.ts";
import { retainVersions } from "../../src/core/merge.ts";
import { memStore } from "../../src/core/store.ts";
import type { Version } from "../../src/core/types.ts";

const base = (over: Partial<CommitRecord>): CommitRecord => ({ v: 1, shard: 0, gen: 1, parent: "0".repeat(64), epoch: 1, owner: "a", ts: 1, ...over });

describe("commit chain fold", () => {
  it("requires claims to increment epoch and rejects non-owner records", () => {
    const s0 = emptyState(0);
    const s1 = applyRecord(s0, base({ claim: { previousEpoch: 0 } }), "h1");
    expect(s1.epoch).toBe(1);
    expect(() => applyRecord(s1, base({ gen: 2, parent: "h1", epoch: 1, owner: "b" }), "h2")).toThrow(CorruptionError);
    expect(() => applyRecord(s1, base({ gen: 3, parent: "h1" }), "h3")).toThrow(/does not follow/);
    expect(() => applyRecord(s1, base({ gen: 2, parent: "nope" }), "h2")).toThrow(/parent/);
    expect(() => applyRecord(s1, base({ gen: 2, parent: "h1", epoch: 3, owner: "c", claim: { previousEpoch: 2 } }), "h2")).toThrow(/claim/);
    const wal = { key: "w", sha256: "x", bytes: 1, first: 1, last: 3, count: 3, maxTs: 1 };
    const s2 = applyRecord(s1, base({ gen: 2, parent: "h1", wal }), "h2");
    expect(s2.lastSeq).toBe(3);
    expect(() => applyRecord(s2, base({ gen: 3, parent: "h2", wal: { ...wal, first: 5, last: 5 } }), "h3")).toThrow(/gap/);
  });
  it("consumer cursors must be registered, contiguous and within flushed data", () => {
    let s = applyRecord(emptyState(0), base({ claim: { previousEpoch: 0 } }), "h1");
    s = { ...s, flushedSeq: 10, lastSeq: 12 };
    expect(() => applyRecord(s, base({ gen: 2, parent: "h1", cursorAdvance: { name: "c", from: 1, upTo: 5, ref: "x" } }), "h2")).toThrow(/unknown cursor/);
    s = applyRecord(s, base({ gen: 2, parent: "h1", cursorRegister: { name: "c", seq: 0, pinsChanges: true } }), "h2");
    expect(() => applyRecord(s, base({ gen: 3, parent: "h2", cursorAdvance: { name: "c", from: 2, upTo: 5, ref: "x" } }), "h3")).toThrow(/continue/);
    expect(() => applyRecord(s, base({ gen: 3, parent: "h2", cursorAdvance: { name: "c", from: 1, upTo: 11, ref: "x" } }), "h3")).toThrow(/flushed/);
    s = applyRecord(s, base({ gen: 3, parent: "h2", cursorAdvance: { name: "c", from: 1, upTo: 6, ref: "snap1" } }), "h3");
    expect(s.cursors.c).toMatchObject({ seq: 6, ref: "snap1", pinsChanges: true });
    // Policies need a cursor, and a cursor in use by a policy cannot be dropped.
    expect(() => applyRecord(s, base({ gen: 4, parent: "h3", policySet: [{ id: "p", prefix: "6576", cursor: "nope" }] }), "h4")).toThrow(/unknown cursor/);
    s = applyRecord(s, base({ gen: 4, parent: "h3", policySet: [{ id: "p", prefix: "6576", cursor: "c" }] }), "h4");
    expect(() => applyRecord(s, base({ gen: 5, parent: "h4", cursorDrop: ["c"] }), "h5")).toThrow(/retention policy/);
  });
  it("reader leases bind to their generation and expire by commit time", () => {
    let s = applyRecord(emptyState(0), base({ claim: { previousEpoch: 0 } }), "h1");
    s = applyRecord(s, base({ gen: 2, parent: "h1", ts: 10, leaseAdd: [{ id: "r", expiresAt: 100 }] }), "h2");
    expect(s.readers).toEqual([{ id: "r", gen: 2, seq: 0, expiresAt: 100 }]);
    s = applyRecord(s, base({ gen: 3, parent: "h2", ts: 50, leaseRenew: [{ id: "r", expiresAt: 200 }] }), "h3");
    s = applyRecord(s, base({ gen: 4, parent: "h3", ts: 150 }), "h4");
    expect(s.readers.length).toBe(1);
    s = applyRecord(s, base({ gen: 5, parent: "h4", ts: 200 }), "h5");
    expect(s.readers.length).toBe(0);
  });
  it("snapshots expire deterministically by commit time", () => {
    let s = applyRecord(emptyState(0), base({ claim: { previousEpoch: 0 } }), "h1");
    s = applyRecord(s, base({ gen: 2, parent: "h1", ts: 10, snapCreate: [{ id: "s", expiresAt: 100 }] }), "h2");
    expect(s.snapshots.length).toBe(1);
    s = applyRecord(s, base({ gen: 3, parent: "h2", ts: 100 }), "h3");
    expect(s.snapshots.length).toBe(0);
  });
  it.live("discovery validates checkpoints and never trusts the largest filename", () =>
    Effect.gen(function* () {
      const store = memStore();
      let s = emptyState(0);
      const recs: CommitRecord[] = [];
      for (let g = 1; g <= 5; g++) {
        const r = base({ gen: g, parent: s.hash, ...(g === 1 ? { claim: { previousEpoch: 0 } } : {}) });
        const b = encodeRecord(r);
        yield* store.putIfAbsent(keys.commit(0, g), b);
        s = applyRecord(s, r, yield* sha256Hex(b));
        recs.push(r);
      }
      // A forged checkpoint with a big number and a bogus hash must be ignored.
      yield* store.put(keys.ckpt(0, 99), utf8(JSON.stringify({ v: 1, shard: 0, gen: 99, commitHash: "f".repeat(64), state: { ...s, gen: 99, hash: "f".repeat(64) } })));
      yield* store.put(keys.head(0), utf8(JSON.stringify({ checkpointGen: 99 })));
      const l = yield* loadChain(store, 0);
      expect(l.state.gen).toBe(5);
      expect(l.checkpointGen).toBe(0);
      // A gap in the chain is corruption, not "end of history".
      yield* store.put(keys.commit(0, 7), encodeRecord(base({ gen: 7, parent: s.hash })));
      const e = yield* Effect.flip(loadChain(store, 0));
      expect(e._tag).toBe("Corruption");
      expect(e.message).toMatch(/gap/);
    }),
  );
});

const V = (seq: number, value: string | null): Version => ({ key: utf8("k"), seq, value: value === null ? null : utf8(value) });
describe("snapshot-aware retention", () => {
  const seqs = (vs: Version[]) => vs.map((v) => v.seq);
  it("keeps newest plus newest-at-or-below each snapshot", () => {
    const vs = [V(9, "c"), V(7, "b"), V(4, "a"), V(2, "z")];
    expect(seqs(retainVersions(vs, [], true))).toEqual([9]);
    expect(seqs(retainVersions(vs, [8], true))).toEqual([9, 7]);
    expect(seqs(retainVersions(vs, [8, 5, 3], true))).toEqual([9, 7, 4, 2]);
    expect(seqs(retainVersions(vs, [1], true))).toEqual([9]);
  });
  it("never resurrects: tombstones are kept while an older retained value sits below", () => {
    const vs = [V(9, null), V(5, "old")];
    expect(seqs(retainVersions(vs, [6], true))).toEqual([9, 5]);
    expect(seqs(retainVersions(vs, [], true))).toEqual([]); // nothing older retained → safe to drop
    expect(seqs(retainVersions(vs, [], false))).toEqual([9]); // not bottommost → must keep
    expect(seqs(retainVersions([V(9, "new"), V(5, null), V(3, "x")], [6, 4], true))).toEqual([9, 5, 3]);
    expect(seqs(retainVersions([V(9, "new"), V(5, null), V(3, "x")], [6], true))).toEqual([9]);
  });
});
