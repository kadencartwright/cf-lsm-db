/**
 * Offloaded compaction: a bounded, idempotent job that merges the job's input
 * tables into uniquely named candidate outputs and asks the owner to install
 * them. Runs in a Queue consumer (or anywhere with store access). Memory is
 * bounded by one block per input plus one output table being built.
 */
import { compareBytes, fromHex, randomId } from "./bytes.ts";
import type { CompactionMessage, InstallResult } from "./engine.ts";
import { keys } from "./manifest.ts";
import { hasPrefix, mergeSources, retain } from "./merge.ts";
import { SstBuilder, type SstRef } from "./sst.ts";
import type { ObjectStore } from "./store.ts";
import { RangeCache, TableReader, iterateRun } from "./tables.ts";

export interface OwnerPort {
  register(jobId: string, token: string, attempt: string): Promise<{ ok: true } | { ok: false; reason: string }>;
  install(jobId: string, token: string, attempt: string, outputs: SstRef[]): Promise<InstallResult>;
}

export interface CompactionOutcome {
  attempt: string;
  result: InstallResult | { status: "rejected-before-start"; reason: string };
  outputs: SstRef[];
  inputRecords: number;
  outputRecords: number;
  bytesWritten: number;
}

export async function runCompaction(store: ObjectStore, msg: CompactionMessage, owner: OwnerPort, attempt = randomId(4)): Promise<CompactionOutcome> {
  const reg = await owner.register(msg.jobId, msg.token, attempt);
  if (!reg.ok) return { attempt, result: { status: "rejected-before-start", reason: reg.reason }, outputs: [], inputRecords: 0, outputRecords: 0, bytesWritten: 0 };
  // Streaming merge: no shared cache (each byte is read once), 1 MiB read-ahead per source.
  const reader = new TableReader(store, new RangeCache(0));
  const ra = msg.readaheadBytes ?? 1 << 20;
  const sources = [...msg.l0.map((t) => reader.iterate(t, undefined, undefined, ra)), iterateRun(reader, msg.l1, undefined, undefined, ra)];
  let inputRecords = 0;
  async function* counted() {
    for await (const v of mergeSources(sources)) {
      inputRecords++;
      yield v;
    }
  }
  const outputs: SstRef[] = [];
  let outputRecords = 0;
  let bytesWritten = 0;
  let b = new SstBuilder(msg.blockBytes, msg.bloomBitsPerKey);
  const finishTable = async () => {
    if (b.entries === 0) return;
    const f = b.finish();
    const key = keys.compactSst(msg.shard, msg.jobId, attempt, outputs.length);
    await store.put(key, f.bytes);
    bytesWritten += f.bytes.length;
    outputRecords += f.meta.count;
    const ref: SstRef = { id: key.slice(key.lastIndexOf("/") + 1), key, bytes: f.bytes.length, tailOffset: f.tailOffset, footerCrc: f.footerCrc, count: f.meta.count, minKey: f.meta.minKey, maxKey: f.meta.maxKey, minSeq: f.meta.minSeq, maxSeq: f.meta.maxSeq };
    if (evictedThrough !== undefined) ref.evictedThrough = evictedThrough;
    outputs.push(ref);
    b = new SstBuilder(msg.blockBytes, msg.bloomBitsPerKey);
  };
  const evict = (msg.evict ?? []).map((e) => ({ prefix: fromHex(e.prefix), cutoff: e.cutoff }));
  const evictedThrough = evict.length ? Math.min(...evict.map((e) => e.cutoff)) : undefined;
  const evictFor = evict.length
    ? (key: Uint8Array) => {
        let c: number | undefined;
        for (const e of evict) if (hasPrefix(key, e.prefix)) c = c === undefined ? e.cutoff : Math.max(c, e.cutoff);
        return c;
      }
    : undefined;
  // L1 is the bottom level, so trailing tombstones with nothing older retained are dropped.
  const pins = (msg.keepAboveFor ?? []).map((p) => ({ prefix: fromHex(p.prefix), seq: p.seq }));
  const keepAboveFor = pins.length
    ? (key: Uint8Array) => {
        let m: number | undefined;
        for (const p of pins) if (hasPrefix(key, p.prefix)) m = m === undefined ? p.seq : Math.min(m, p.seq);
        return m;
      }
    : undefined;
  for await (const v of retain(counted(), msg.retention, true, { keepAbove: msg.keepAbove, keepAboveFor, maxSnapshotSeq: msg.maxSnapshotSeq, evictFor })) {
    // Never split one key's versions across tables (keeps L1 non-overlapping).
    if (b.approxBytes >= msg.tableBytes && b.lastKey && compareBytes(b.lastKey, v.key) !== 0) await finishTable();
    b.add(v);
  }
  await finishTable();
  const result = await owner.install(msg.jobId, msg.token, attempt, outputs);
  return { attempt, result, outputs, inputRecords, outputRecords, bytesWritten };
}
