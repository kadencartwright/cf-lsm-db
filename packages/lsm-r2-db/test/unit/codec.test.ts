import { describe, expect, it } from "@effect/vitest";
import { Effect } from "effect";
import { ByteReader, ByteWriter, CorruptionError, compareBytes, crc32, prefixEnd, utf8 } from "../../src/core/bytes.ts";
import { decodeReceipts, decodeWal, encodeReceipts, encodeWal, payloadHash } from "../../src/core/log.ts";
import { Bloom, compareVersion, decodeSst, SstBuilder, type SstRef } from "../../src/core/sst.ts";
import { collect } from "../../src/core/pull.ts";
import { countingStore, memStore } from "../../src/core/store.ts";
import { RangeCache, TableReader } from "../../src/core/tables.ts";
import type { Version } from "../../src/core/types.ts";
import { rng } from "../support/model.ts";

function buildVersions(seed: number, n: number): Version[] {
  const r = rng(seed);
  const out: Version[] = [];
  for (let i = 0; i < n; i++) {
    const key = utf8(`key-${String(r.int(n)).padStart(6, "0")}`);
    out.push({ key, seq: 1 + r.int(1e6), value: r.next() < 0.2 ? null : utf8("x".repeat(r.int(200))) });
  }
  out.sort((a, b) => compareVersion(a.key, a.seq, b.key, b.seq));
  return out.filter((v, i) => i === 0 || compareVersion(out[i - 1]!.key, out[i - 1]!.seq, v.key, v.seq) !== 0);
}

describe("bytes", () => {
  it("varint/u64 roundtrip and truncation detection", () => {
    const w = new ByteWriter(4);
    const vals = [0, 1, 127, 128, 300, 2 ** 31, 2 ** 40 + 7, Number.MAX_SAFE_INTEGER];
    for (const v of vals) {
      w.varint(v);
      w.u64(v);
    }
    const r = new ByteReader(w.finish());
    for (const v of vals) {
      expect(r.varint()).toBe(v);
      expect(r.u64()).toBe(v);
    }
    expect(() => new ByteReader(new Uint8Array([0x80])).varint()).toThrow(CorruptionError);
  });
  it("crc32 matches the IEEE check value", () => {
    expect(crc32(utf8("123456789"))).toBe(0xcbf43926);
  });
  it("prefixEnd", () => {
    expect(prefixEnd(utf8("ab"))).toEqual(utf8("ac"));
    expect(prefixEnd(new Uint8Array([1, 0xff]))).toEqual(new Uint8Array([2]));
    expect(prefixEnd(new Uint8Array([0xff]))).toBeUndefined();
  });
});

describe("SST", () => {
  it("roundtrips sorted versions with checksums, index and bloom", () => {
    for (const blockBytes of [64, 512, 4096]) {
      const vs = buildVersions(blockBytes, 3000);
      const b = new SstBuilder(blockBytes, 10);
      for (const v of vs) b.add(v);
      const f = b.finish();
      const { tail, versions } = decodeSst(f.bytes);
      expect(versions.length).toBe(vs.length);
      versions.forEach((v, i) => {
        expect(compareBytes(v.key, vs[i]!.key)).toBe(0);
        expect(v.seq).toBe(vs[i]!.seq);
        expect(v.value === null).toBe(vs[i]!.value === null);
      });
      expect(tail.meta.count).toBe(vs.length);
      expect(tail.index.length).toBe(f.meta.blocks);
      if (blockBytes === 64) expect(tail.index.length).toBeGreaterThan(100);
    }
  });
  it("rejects out-of-order input and detects corruption", () => {
    const b = new SstBuilder(128, 10);
    b.add({ key: utf8("b"), seq: 1, value: null });
    expect(() => b.add({ key: utf8("a"), seq: 1, value: null })).toThrow();
    const b2 = new SstBuilder(128, 10);
    for (const v of buildVersions(1, 200)) b2.add(v);
    const f = b2.finish().bytes;
    const bad = f.slice();
    bad[10]! ^= 0xff;
    expect(() => decodeSst(bad)).toThrow(CorruptionError);
    const badFooter = f.slice();
    badFooter[badFooter.length - 10]! ^= 1;
    expect(() => decodeSst(badFooter)).toThrow(CorruptionError);
  });
  it("bloom false-positive rate is near the configured bits/key", () => {
    const keys = Array.from({ length: 5000 }, (_, i) => utf8(`present-${i}`));
    const bloom = Bloom.build(keys, keys.length, 10);
    for (const k of keys) expect(bloom.mayContain(k)).toBe(true);
    let fp = 0;
    for (let i = 0; i < 20000; i++) if (bloom.mayContain(utf8(`absent-${i}`))) fp++;
    expect(fp / 20000).toBeLessThan(0.03);
  });
  it.live("point reads use one tail GET + one block GET and the cache by immutable range", () =>
    Effect.gen(function* () {
      const vs = buildVersions(9, 4000);
      const b = new SstBuilder(512, 10);
      for (const v of vs) b.add(v);
      const f = b.finish();
      const mem = memStore();
      yield* mem.put("t.sst", f.bytes);
      const store = countingStore(mem);
      const ref: SstRef = { id: "t", key: "t.sst", bytes: f.bytes.length, tailOffset: f.tailOffset, footerCrc: f.footerCrc, count: f.meta.count, minKey: f.meta.minKey, maxKey: f.meta.maxKey, minSeq: f.meta.minSeq, maxSeq: f.meta.maxSeq };
      const reader = new TableReader(store, new RangeCache(1 << 20));
      const target = vs[1234]!;
      const got = yield* reader.get(ref, target.key, Number.MAX_SAFE_INTEGER);
      expect(got && compareBytes(got.key, target.key)).toBe(0);
      expect(store.counts.rangeGet).toBeGreaterThanOrEqual(2);
      expect(store.counts.get).toBe(0); // never a whole-object GET
      const before = store.counts.rangeGet;
      yield* reader.get(ref, target.key, Number.MAX_SAFE_INTEGER);
      expect(store.counts.rangeGet).toBe(before); // cached
      expect(store.counts.bytesRead).toBeLessThan(f.bytes.length / 2);
      // MVCC: an older seq bound returns an older version (or none)
      const versionsOfKey = vs.filter((v) => compareBytes(v.key, target.key) === 0);
      const oldest = versionsOfKey[versionsOfKey.length - 1]!;
      const atOld = yield* reader.get(ref, target.key, oldest.seq);
      expect(atOld?.seq).toBe(oldest.seq);
      expect(yield* reader.get(ref, target.key, oldest.seq - 1)).toBeUndefined();
      // range iteration returns exactly the in-range records
      const start = vs[1000]!.key;
      const end = vs[2000]!.key;
      const it = (yield* collect(reader.iterate(ref, start, end))).items;
      const exp = vs.filter((v) => compareBytes(v.key, start) >= 0 && compareBytes(v.key, end) < 0);
      expect(it.length).toBe(exp.length);
      // read-ahead streaming (compaction) returns identical records with far fewer GETs
      const plain = countingStore(mem);
      const ahead = countingStore(mem);
      const a = (yield* collect(new TableReader(plain, new RangeCache(0)).iterate(ref))).items;
      const b2 = (yield* collect(new TableReader(ahead, new RangeCache(0)).iterate(ref, undefined, undefined, 16 * 1024))).items;
      expect(b2.length).toBe(vs.length);
      expect(b2.map((v) => v.seq)).toEqual(a.map((v) => v.seq));
      expect(ahead.counts.rangeGet * 8).toBeLessThan(plain.counts.rangeGet);
    }),
  );
});

describe("WAL and receipts", () => {
  it.live("roundtrip and checksum", () =>
    Effect.gen(function* () {
    const ops = [{ kind: "put" as const, key: utf8("a"), value: utf8("1") }, { kind: "del" as const, key: utf8("b") }];
    const h = yield* payloadHash(ops);
    const wal = encodeWal([{ seq: 5, ts: 123.5, requestId: "r1", payloadHash: h, ops }]);
    const d = decodeWal(wal);
    expect(d[0]!.seq).toBe(5);
    expect(d[0]!.payloadHash).toBe(h);
    expect(d[0]!.ops.length).toBe(2);
    const bad = wal.slice();
    bad[12]! ^= 1;
    expect(() => decodeWal(bad)).toThrow(CorruptionError);
    const rc = decodeReceipts(encodeReceipts([{ requestId: "r1", payloadHash: h, seq: 5, gen: 9, ts: 1 }]));
    expect(rc[0]).toEqual({ requestId: "r1", payloadHash: h, seq: 5, gen: 9, ts: 1 });
    expect(yield* payloadHash([ops[1]!, ops[0]!])).not.toBe(h);
    }),
  );
});
