/**
 * In-memory sorted multi-version table for the committed-but-unflushed hot tail.
 * Copy-on-write key array and version lists make in-progress iterators stable
 * while new commits are applied. Memtables are frozen (never mutated again) when
 * a flush starts and dropped whole once the flush is published.
 */
import { fromHex, toHex } from "./bytes.ts";
import type { Op, Version } from "./types.ts";

interface Entry {
  key: Uint8Array;
  /** Newest first. */
  versions: { seq: number; value: Uint8Array | null }[];
}

export class Memtable {
  private map = new Map<string, Entry>();
  private sorted: string[] = [];
  bytes = 0;
  versions = 0;
  maxSeq = 0;

  /** New keys since the last sort; merged lazily so writes stay O(1) per new key. */
  private added: string[] = [];

  private insertKey(hex: string) {
    this.added.push(hex);
  }

  /** Current sorted key array. Never mutated in place, so iterators may keep a reference. */
  private sortedKeys(): string[] {
    if (this.added.length === 0) return this.sorted;
    const add = this.added.sort();
    const old = this.sorted;
    const out: string[] = new Array(old.length + add.length);
    let i = 0, j = 0, k = 0;
    while (i < old.length && j < add.length) out[k++] = old[i]! < add[j]! ? old[i++]! : add[j++]!;
    while (i < old.length) out[k++] = old[i++]!;
    while (j < add.length) out[k++] = add[j++]!;
    this.sorted = out;
    this.added = [];
    return out;
  }

  apply(seq: number, ops: readonly Op[]) {
    for (const op of ops) {
      const hex = toHex(op.key);
      let e = this.map.get(hex);
      if (!e) {
        e = { key: op.key, versions: [] };
        this.map.set(hex, e);
        this.insertKey(hex);
      }
      const value = op.kind === "put" ? op.value : null;
      if (e.versions.length && e.versions[0]!.seq >= seq) throw new Error("memtable: out-of-order apply");
      e.versions = [{ seq, value }, ...e.versions];
      this.maxSeq = seq;
      this.bytes += op.key.length + (value?.length ?? 0) + 16;
      this.versions++;
    }
  }

  get(key: Uint8Array, atSeq: number): Version | undefined {
    const e = this.map.get(toHex(key));
    if (!e) return undefined;
    for (const v of e.versions) if (v.seq <= atSeq) return { key: e.key, seq: v.seq, value: v.value };
    return undefined;
  }

  private lowerBound(sorted: string[], hex: string) {
    let lo = 0;
    let hi = sorted.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if (sorted[mid]! < hex) lo = mid + 1;
      else hi = mid;
    }
    return lo;
  }

  /** All versions with minSeq < seq <= maxSeq in composite order for keys in [start, end). */
  *range(start: Uint8Array | undefined, end: Uint8Array | undefined, maxSeq = Infinity, minSeq = 0): Generator<Version> {
    const endHex = end ? toHex(end) : undefined;
    const sorted = this.sortedKeys(); // stable snapshot (copy-on-write)
    for (let i = start ? this.lowerBound(sorted, toHex(start)) : 0; i < sorted.length; i++) {
      const hex = sorted[i]!;
      if (endHex !== undefined && hex >= endHex) return;
      const e = this.map.get(hex)!;
      const versions = e.versions;
      for (const v of versions) if (v.seq <= maxSeq && v.seq > minSeq) yield { key: e.key, seq: v.seq, value: v.value };
    }
  }

  get keyCount() {
    return this.map.size;
  }
  static keyFromHex = fromHex;
}
