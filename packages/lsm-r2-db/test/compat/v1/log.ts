/** WAL objects, receipt segments and the canonical op encoding used for payload hashes. */
import { Effect } from "effect";
import { ByteReader, ByteWriter, CorruptionError, crc32, fromHex, fromUtf8, sha256Hex, toHex, utf8 } from "./bytes.ts";
import type { Op } from "./types.ts";

const WAL_MAGIC = utf8("SLWAL001");
const RCPT_MAGIC = utf8("SLRCP001");

export interface WalEntry {
  seq: number;
  ts: number;
  requestId: string; // "" when the client supplied none
  payloadHash: string; // hex sha256 of canonical ops
  ops: Op[];
}

function writeOps(w: ByteWriter, ops: readonly Op[]) {
  w.varint(ops.length);
  for (const op of ops) {
    w.u8(op.kind === "put" ? 0 : 1);
    w.lenBytes(op.key);
    if (op.kind === "put") w.lenBytes(op.value);
  }
}
function readOps(r: ByteReader): Op[] {
  const n = r.varint();
  const ops: Op[] = [];
  for (let i = 0; i < n; i++) {
    const kind = r.u8();
    const key = r.lenBytes().slice();
    if (kind === 0) ops.push({ kind: "put", key, value: r.lenBytes().slice() });
    else if (kind === 1) ops.push({ kind: "del", key });
    else throw new CorruptionError("bad op kind");
  }
  return ops;
}

/** Canonical payload hash: identifies "the same request contents" for idempotency checks. */
export const payloadHash = (ops: readonly Op[]): Effect.Effect<string> =>
  Effect.suspend(() => {
    const w = new ByteWriter(256);
    writeOps(w, ops);
    return sha256Hex(w.peek());
  });

export function opBytes(ops: readonly Op[]): number {
  let n = 0;
  for (const op of ops) n += op.key.length + (op.kind === "put" ? op.value.length : 0) + 8;
  return n;
}

function seal(w: ByteWriter): Uint8Array {
  w.u32(crc32(w.peek()));
  return w.finish();
}
function unseal(b: Uint8Array, magic: Uint8Array): ByteReader {
  if (b.length < magic.length + 8) throw new CorruptionError("object too short");
  for (let i = 0; i < magic.length; i++) if (b[i] !== magic[i]) throw new CorruptionError("bad magic");
  const crc = new DataView(b.buffer, b.byteOffset + b.length - 4, 4).getUint32(0, true);
  if (crc32(b, 0, b.length - 4) !== crc) throw new CorruptionError("object checksum mismatch");
  return new ByteReader(b, magic.length, b.length - 4);
}

export function encodeWal(entries: readonly WalEntry[]): Uint8Array {
  const w = new ByteWriter(4096);
  w.bytes(WAL_MAGIC);
  w.u32(entries.length);
  for (const e of entries) {
    w.u64(e.seq);
    w.f64(e.ts);
    w.lenBytes(utf8(e.requestId));
    w.bytes(fromHex(e.payloadHash));
    writeOps(w, e.ops);
  }
  return seal(w);
}

export function decodeWal(b: Uint8Array): WalEntry[] {
  const r = unseal(b, WAL_MAGIC);
  const n = r.u32();
  const out: WalEntry[] = [];
  for (let i = 0; i < n; i++) {
    const seq = r.u64();
    const ts = r.f64();
    const requestId = fromUtf8(r.lenBytes());
    const payloadHash = toHex(r.bytes(32));
    out.push({ seq, ts, requestId, payloadHash, ops: readOps(r) });
  }
  if (!r.done) throw new CorruptionError("trailing WAL bytes");
  return out;
}

export interface Receipt {
  requestId: string;
  payloadHash: string;
  seq: number;
  gen: number;
  ts: number;
}

export function encodeReceipts(rs: readonly Receipt[]): Uint8Array {
  const w = new ByteWriter(1024);
  w.bytes(RCPT_MAGIC);
  w.u32(rs.length);
  for (const r of rs) {
    w.lenBytes(utf8(r.requestId));
    w.bytes(fromHex(r.payloadHash));
    w.u64(r.seq);
    w.u64(r.gen);
    w.f64(r.ts);
  }
  return seal(w);
}

export function decodeReceipts(b: Uint8Array): Receipt[] {
  const r = unseal(b, RCPT_MAGIC);
  const n = r.u32();
  const out: Receipt[] = [];
  for (let i = 0; i < n; i++)
    out.push({ requestId: fromUtf8(r.lenBytes()), payloadHash: toHex(r.bytes(32)), seq: r.u64(), gen: r.u64(), ts: r.f64() });
  return out;
}
