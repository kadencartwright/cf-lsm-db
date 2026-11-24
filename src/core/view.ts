/** Read views shared by the owner (current reads) and the independent snapshot reader. */
import type { Memtable } from "./memtable.ts";
import { mergeSources, visible, type VersionSource } from "./merge.ts";
import type { SstRef } from "./sst.ts";
import { iterateRun, pointTables, type TableReader } from "./tables.ts";
import type { Version } from "./types.ts";

export interface ReadView {
  /** Newest first. Versions with seq > atSeq are ignored. */
  mem: Memtable[];
  l0: SstRef[];
  l1: SstRef[];
  atSeq: number;
}

export async function viewGet(reader: TableReader, view: ReadView, key: Uint8Array): Promise<Version | undefined> {
  for (const m of view.mem) {
    const v = m.get(key, view.atSeq);
    if (v) return v;
  }
  // Sources hold disjoint, decreasing seq ranges, so the first hit is the newest visible version.
  for (const t of pointTables(view.l0, view.l1, key)) {
    if (t.minSeq > view.atSeq) continue;
    const v = await reader.get(t, key, view.atSeq);
    if (v) return v;
  }
  return undefined;
}

export interface ScanOptions {
  start?: Uint8Array;
  end?: Uint8Array;
  limit: number;
}

export interface ScanResult {
  items: { key: Uint8Array; value: Uint8Array; seq: number }[];
  /** Exclusive-resume key: pass as `start` (with `after: true`) to continue. */
  more: boolean;
}

export async function viewScan(reader: TableReader, view: ReadView, o: ScanOptions): Promise<ScanResult> {
  const sources: VersionSource[] = [
    ...view.mem.map((m) => m.range(o.start, o.end, view.atSeq)),
    ...view.l0.filter((t) => t.minSeq <= view.atSeq).map((t) => reader.iterate(t, o.start, o.end)),
    iterateRun(reader, view.l1, o.start, o.end),
  ];
  const items: ScanResult["items"] = [];
  for await (const kv of visible(mergeSources(sources), view.atSeq)) {
    if (items.length === o.limit) return { items, more: true };
    items.push(kv);
  }
  return { items, more: false };
}
