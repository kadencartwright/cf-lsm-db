/**
 * Sorted String Table format (v1). Immutable, versioned, checksummed.
 *
 *   [data block 0][crc32] ... [data block n-1][crc32]
 *   [bloom][crc32] [index][crc32] [meta JSON][crc32] [footer 56B]
 *
 * Records are sorted by (key asc, seq desc); every version (including
 * tombstones) is a separate record. The "tail" (bloom..footer) is contiguous so a
 * reader opens a table with ONE ranged GET when the manifest records `tailOffset`,
 * then fetches only the data blocks it needs with ranged GETs.
 */
import { ByteReader, ByteWriter, CorruptionError, compareBytes, crc32, fromUtf8, toHex, utf8 } from "./bytes.ts";
import type { Version } from "./types.ts";

export const SST_MAGIC = "SLSST001";
export const FOOTER_BYTES = 56;
const KIND_PUT = 0;
const KIND_DEL = 1;

/** Composite order: key ascending, then seq descending. */
export function compareVersion(aKey: Uint8Array, aSeq: number, bKey: Uint8Array, bSeq: number): number {
  const c = compareBytes(aKey, bKey);
  if (c !== 0) return c;
  return aSeq === bSeq ? 0 : aSeq > bSeq ? -1 : 1;
}

// ---------------- Bloom filter ----------------
function fnv1a(key: Uint8Array, seed: number): number {
  let h = (0x811c9dc5 ^ seed) >>> 0;
  for (let i = 0; i < key.length; i++) {
    h ^= key[i]!;
    h = Math.imul(h, 0x01000193) >>> 0;
  }
  // final avalanche (murmur3 fmix32)
  h ^= h >>> 16;
  h = Math.imul(h, 0x85ebca6b) >>> 0;
  h ^= h >>> 13;
  h = Math.imul(h, 0xc2b2ae35) >>> 0;
  h ^= h >>> 16;
  return h >>> 0;
}

export class Bloom {
  constructor(
    readonly bits: Uint8Array,
    readonly m: number,
    readonly k: number,
  ) {}
  static build(keys: Iterable<Uint8Array>, n: number, bitsPerKey: number): Bloom {
    const m = Math.max(64, Math.ceil(n * bitsPerKey));
    const k = Math.min(30, Math.max(1, Math.round(bitsPerKey * Math.LN2)));
    const bloom = new Bloom(new Uint8Array(Math.ceil(m / 8)), m, k);
    for (const key of keys) bloom.add(key);
    return bloom;
  }
  add(key: Uint8Array) {
    const h1 = fnv1a(key, 0);
    const h2 = fnv1a(key, 0x9e3779b9) | 1;
    for (let i = 0; i < this.k; i++) {
      const bit = (h1 + Math.imul(i, h2)) >>> 0;
      const b = bit % this.m;
      this.bits[b >>> 3]! |= 1 << (b & 7);
    }
  }
  mayContain(key: Uint8Array): boolean {
    const h1 = fnv1a(key, 0);
    const h2 = fnv1a(key, 0x9e3779b9) | 1;
    for (let i = 0; i < this.k; i++) {
      const b = ((h1 + Math.imul(i, h2)) >>> 0) % this.m;
      if ((this.bits[b >>> 3]! & (1 << (b & 7))) === 0) return false;
    }
    return true;
  }
  encode(w: ByteWriter) {
    w.u32(this.m);
    w.u8(this.k);
    w.bytes(this.bits);
  }
  static decode(b: Uint8Array): Bloom {
    const r = new ByteReader(b);
    const m = r.u32();
    const k = r.u8();
    return new Bloom(r.bytes(Math.ceil(m / 8)).slice(), m, k);
  }
}

// ---------------- metadata ----------------
export interface IndexEntry {
  firstKey: Uint8Array;
  firstSeq: number;
  lastKey: Uint8Array;
  lastSeq: number;
  offset: number;
  /** Length of block payload, excluding its 4-byte CRC. */
  length: number;
}

export interface SstMeta {
  format: 1;
  count: number;
  distinctKeys: number;
  tombstones: number;
  minKey: string; // hex
  maxKey: string; // hex
  minSeq: number;
  maxSeq: number;
  blocks: number;
  blockBytes: number;
}

/** What the manifest stores about a table. */
export interface SstRef {
  id: string;
  key: string;
  bytes: number;
  tailOffset: number;
  footerCrc: number;
  count: number;
  minKey: string;
  maxKey: string;
  minSeq: number;
  maxSeq: number;
  /** Retention eviction cutoff already applied to this table (opt-in policies only). */
  evictedThrough?: number;
}

// ---------------- builder ----------------
export class SstBuilder {
  private data = new ByteWriter(64 * 1024);
  private block = new ByteWriter(8 * 1024);
  private index: IndexEntry[] = [];
  private bloomKeys: Uint8Array[] = [];
  private blockFirst: { key: Uint8Array; seq: number } | null = null;
  private last: { key: Uint8Array; seq: number } | null = null;
  private count = 0;
  private tombstones = 0;
  private minSeq = Number.MAX_SAFE_INTEGER;
  private maxSeq = 0;
  private minKey: Uint8Array | null = null;

  constructor(
    private readonly blockBytes: number,
    private readonly bloomBitsPerKey: number,
  ) {}

  get approxBytes() {
    return this.data.length + this.block.length;
  }
  get entries() {
    return this.count;
  }
  get lastKey() {
    return this.last?.key;
  }

  add(v: Version) {
    if (this.last && compareVersion(this.last.key, this.last.seq, v.key, v.seq) >= 0)
      throw new Error("SstBuilder: records must be strictly increasing in (key asc, seq desc)");
    if (!this.last || compareBytes(this.last.key, v.key) !== 0) this.bloomKeys.push(v.key);
    if (!this.blockFirst) this.blockFirst = { key: v.key, seq: v.seq };
    this.block.lenBytes(v.key);
    this.block.u64(v.seq);
    if (v.value === null) {
      this.block.u8(KIND_DEL);
      this.tombstones++;
    } else {
      this.block.u8(KIND_PUT);
      this.block.lenBytes(v.value);
    }
    this.last = { key: v.key, seq: v.seq };
    this.minKey ??= v.key;
    this.count++;
    this.minSeq = Math.min(this.minSeq, v.seq);
    this.maxSeq = Math.max(this.maxSeq, v.seq);
    if (this.block.length >= this.blockBytes) this.flushBlock();
  }

  private flushBlock() {
    if (this.block.length === 0 || !this.blockFirst || !this.last) return;
    const payload = this.block.peek();
    this.index.push({
      firstKey: this.blockFirst.key,
      firstSeq: this.blockFirst.seq,
      lastKey: this.last.key,
      lastSeq: this.last.seq,
      offset: this.data.length,
      length: payload.length,
    });
    this.data.bytes(payload);
    this.data.u32(crc32(payload));
    this.block.reset();
    this.blockFirst = null;
  }

  finish(): { bytes: Uint8Array; meta: SstMeta; tailOffset: number; footerCrc: number } {
    if (this.count === 0) throw new Error("empty SST");
    this.flushBlock();
    const out = this.data;
    const section = (write: (w: ByteWriter) => void) => {
      const w = new ByteWriter(1024);
      write(w);
      const b = w.peek();
      const off = out.length;
      out.bytes(b);
      out.u32(crc32(b));
      return { off, len: b.length };
    };
    const bloom = section((w) => Bloom.build(this.bloomKeys, this.bloomKeys.length, this.bloomBitsPerKey).encode(w));
    const index = section((w) => {
      w.varint(this.index.length);
      for (const e of this.index) {
        w.lenBytes(e.firstKey);
        w.u64(e.firstSeq);
        w.lenBytes(e.lastKey);
        w.u64(e.lastSeq);
        w.u64(e.offset);
        w.u32(e.length);
      }
    });
    const meta: SstMeta = {
      format: 1,
      count: this.count,
      distinctKeys: this.bloomKeys.length,
      tombstones: this.tombstones,
      minKey: toHex(this.minKey!),
      maxKey: toHex(this.last!.key),
      minSeq: this.minSeq,
      maxSeq: this.maxSeq,
      blocks: this.index.length,
      blockBytes: this.blockBytes,
    };
    const metaSec = section((w) => w.bytes(utf8(JSON.stringify(meta))));
    const footer = new ByteWriter(FOOTER_BYTES);
    footer.bytes(utf8(SST_MAGIC));
    footer.u32(1);
    footer.u32(this.index.length);
    footer.u64(bloom.off);
    footer.u32(bloom.len);
    footer.u64(index.off);
    footer.u32(index.len);
    footer.u64(metaSec.off);
    footer.u32(metaSec.len);
    const footerCrc = crc32(footer.peek());
    footer.u32(footerCrc);
    out.bytes(footer.peek());
    return { bytes: out.finish(), meta, tailOffset: bloom.off, footerCrc };
  }
}

// ---------------- reader ----------------
export interface SstFooter {
  blocks: number;
  bloomOff: number;
  bloomLen: number;
  indexOff: number;
  indexLen: number;
  metaOff: number;
  metaLen: number;
  crc: number;
}

export function decodeFooter(b: Uint8Array): SstFooter {
  if (b.length !== FOOTER_BYTES) throw new CorruptionError("bad footer length");
  const magic = fromUtf8(b.subarray(0, 8));
  if (magic !== SST_MAGIC) throw new CorruptionError(`bad SST magic ${magic}`);
  const r = new ByteReader(b, 8);
  if (r.u32() !== 1) throw new CorruptionError("unsupported SST version");
  const f = {
    blocks: r.u32(),
    bloomOff: r.u64(),
    bloomLen: r.u32(),
    indexOff: r.u64(),
    indexLen: r.u32(),
    metaOff: r.u64(),
    metaLen: r.u32(),
    crc: r.u32(),
  };
  if (crc32(b, 0, FOOTER_BYTES - 4) !== f.crc) throw new CorruptionError("footer checksum mismatch");
  return f;
}

function checkedSection(buf: Uint8Array, start: number, len: number): Uint8Array {
  if (start < 0 || start + len + 4 > buf.length) throw new CorruptionError("section out of bounds");
  const body = buf.subarray(start, start + len);
  const crc = new DataView(buf.buffer, buf.byteOffset + start + len, 4).getUint32(0, true);
  if (crc32(body) !== crc) throw new CorruptionError("section checksum mismatch");
  return body;
}

/** Parsed tail of an SST: bloom + index + meta. Small and cacheable by object identity. */
export class SstTail {
  constructor(
    readonly footer: SstFooter,
    readonly bloom: Bloom,
    readonly index: IndexEntry[],
    readonly meta: SstMeta,
  ) {}

  /** `tail` is the byte range [tailOffset, fileSize). */
  static decode(tail: Uint8Array, tailOffset: number, expectedFooterCrc?: number): SstTail {
    const footer = decodeFooter(tail.subarray(tail.length - FOOTER_BYTES));
    if (expectedFooterCrc !== undefined && footer.crc !== expectedFooterCrc)
      throw new CorruptionError("footer does not match manifest reference");
    if (footer.bloomOff !== tailOffset) throw new CorruptionError("tail offset mismatch");
    const rel = (o: number) => o - tailOffset;
    const bloom = Bloom.decode(checkedSection(tail, rel(footer.bloomOff), footer.bloomLen));
    const ib = checkedSection(tail, rel(footer.indexOff), footer.indexLen);
    const r = new ByteReader(ib);
    const n = r.varint();
    const index: IndexEntry[] = [];
    for (let i = 0; i < n; i++) {
      index.push({
        firstKey: r.lenBytes().slice(),
        firstSeq: r.u64(),
        lastKey: r.lenBytes().slice(),
        lastSeq: r.u64(),
        offset: r.u64(),
        length: r.u32(),
      });
    }
    const meta = JSON.parse(fromUtf8(checkedSection(tail, rel(footer.metaOff), footer.metaLen))) as SstMeta;
    if (index.length !== footer.blocks || meta.blocks !== footer.blocks) throw new CorruptionError("block count mismatch");
    return new SstTail(footer, bloom, index, meta);
  }

  /** First block that may contain a record >= (key, seq) in composite order. */
  seekBlock(key: Uint8Array, seq: number): number {
    let lo = 0;
    let hi = this.index.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      const e = this.index[mid]!;
      if (compareVersion(e.lastKey, e.lastSeq, key, seq) < 0) lo = mid + 1;
      else hi = mid;
    }
    return lo;
  }
}

/** Decode one data block (payload + trailing CRC). */
export function decodeBlock(buf: Uint8Array): Version[] {
  const body = checkedSection(buf, 0, buf.length - 4);
  const r = new ByteReader(body);
  const out: Version[] = [];
  while (!r.done) {
    const key = r.lenBytes();
    const seq = r.u64();
    const kind = r.u8();
    if (kind === KIND_PUT) out.push({ key, seq, value: r.lenBytes() });
    else if (kind === KIND_DEL) out.push({ key, seq, value: null });
    else throw new CorruptionError(`bad record kind ${kind}`);
  }
  return out;
}

/** Full-file decode for tests and verification tools. */
export function decodeSst(file: Uint8Array): { tail: SstTail; versions: Version[] } {
  const footer = decodeFooter(file.subarray(file.length - FOOTER_BYTES));
  const tail = SstTail.decode(file.subarray(footer.bloomOff), footer.bloomOff);
  const versions: Version[] = [];
  for (const e of tail.index) versions.push(...decodeBlock(file.subarray(e.offset, e.offset + e.length + 4)));
  return { tail, versions };
}
