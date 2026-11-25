/** The sorted-run change validator (pure): every rule that protects recency, non-overlap and object identity. */
import { describe, expect, it } from "vitest";
import { applyRunChange, type RunChange, RunChangeError, type SortedRun } from "../../src/core/runs.ts";
import type { SstRef } from "../../src/core/sst.ts";

let n = 0;
const t = (lo: string, hi: string, seq = 1): SstRef => {
  const id = `t${n++}`;
  return { id, key: `s/sst/${id}.sst`, bytes: 100, tailOffset: 50, footerCrc: 1, count: 1, minKey: lo, maxKey: hi, minSeq: seq, maxSeq: seq };
};
const run = (id: string, level: number, tables: SstRef[]): SortedRun => ({ id, level, tables });
const refuse = (f: () => unknown, m: RegExp) => expect(f).toThrowError(m);

describe("applyRunChange", () => {
  const l0 = [t("10", "40", 9), t("00", "90", 8), t("20", "30", 7)]; // newest first
  const a = t("00", "30");
  const b = t("40", "60");
  const c = t("00", "50");
  const runs = [run("L1", 1, [a, b]), run("r2", 2, [c])];

  it("compaction: oldest L0 + overlapping L1 into L1; inputs retired", () => {
    const out1 = t("00", "35");
    const ch: RunChange = { removeL0: [l0[2]!.id], runs: [{ id: "L1", level: 1, remove: [a.id], add: [out1] }] };
    const r = applyRunChange(l0, runs, ch);
    expect(r.l0.map((x) => x.id)).toEqual([l0[0]!.id, l0[1]!.id]);
    expect(r.runs[0]!.tables.map((x) => x.id)).toEqual([out1.id, b.id]);
    expect(r.retired.sort()).toEqual([l0[2]!.key, a.key].sort());
  });

  it("L0 inputs must be the oldest tables", () => {
    refuse(() => applyRunChange(l0, runs, { removeL0: [l0[0]!.id], runs: [{ id: "L1", level: 1, remove: [a.id], add: [t("00", "40")] }] }), /oldest L0/);
  });

  it("outputs must not overlap the rest of their run", () => {
    refuse(() => applyRunChange(l0, runs, { removeL0: [l0[2]!.id], runs: [{ id: "L1", level: 1, remove: [], add: [t("20", "45")] }] }), /overlap/);
  });

  it("trivial moves keep identity, go only deeper, and retire nothing", () => {
    const r = applyRunChange(l0, [run("L1", 1, [b]), run("r2", 2, [a])], { removeL0: [], runs: [{ id: "L1", level: 1, remove: [b.id], add: [] }, { id: "r2", level: 2, remove: [], add: [b] }] });
    expect(r.retired).toEqual([]);
    expect(r.runs.map((x) => x.level)).toEqual([2]);
    refuse(() => applyRunChange(l0, runs, { removeL0: [], runs: [{ id: "r2", level: 2, remove: [c.id], add: [] }, { id: "L1", level: 1, remove: [], add: [c] }] }), /only move to a deeper level/);
    refuse(() => applyRunChange(l0, [run("L1", 1, [b]), run("r2", 2, [a])], { removeL0: [], runs: [{ id: "L1", level: 1, remove: [b.id], add: [] }, { id: "r2", level: 2, remove: [], add: [{ ...b, bytes: 1 }] }] }), /changed identity/);
  });

  it("recency: data may not be placed below a run holding newer versions of its keys", () => {
    // Moving L1's [0,30] to level 3 would pass r2's [0,50] (older than L1 but newer than level 3).
    refuse(() => applyRunChange(l0, runs, { removeL0: [], runs: [{ id: "L1", level: 1, remove: [a.id], add: [] }, { id: "r3", level: 3, remove: [], add: [a] }] }), /below run r2/);
    // An L0 table jumping straight to level 2 past L1 tables with the same keys: refused too.
    refuse(() => applyRunChange(l0, runs, { removeL0: [l0[2]!.id], runs: [{ id: "r2", level: 2, remove: [c.id], add: [t("00", "50")] }] }), /below run L1/);
    // Non-overlapping: fine.
    const far = t("70", "80");
    expect(() => applyRunChange([], [run("L1", 1, [far]), run("r2", 2, [c])], { removeL0: [], runs: [{ id: "L1", level: 1, remove: [far.id], add: [] }, { id: "r3", level: 3, remove: [], add: [far] }] })).not.toThrow();
  });

  it("structure: unique levels, known tables, no double add or removal", () => {
    refuse(() => applyRunChange(l0, runs, { removeL0: [], runs: [{ id: "x", level: 2, remove: [], add: [t("95", "99")] }] }), /level 2 already has a run/);
    refuse(() => applyRunChange(l0, runs, { removeL0: [], runs: [{ id: "L1", level: 1, remove: ["nope"], add: [] }] }), /not in run/);
    const o = t("00", "30");
    refuse(() => applyRunChange(l0, runs, { removeL0: [], runs: [{ id: "L1", level: 1, remove: [a.id], add: [o, o] }] }), /added twice/);
    refuse(() => applyRunChange(l0, runs, { removeL0: [], runs: [{ id: "L1", level: 1, remove: [], add: [c] }] }), /already live/);
    expect(new RunChangeError("x")).toBeInstanceOf(Error);
  });
});
