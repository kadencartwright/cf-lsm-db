/**
 * Minimal Apache Parquet writer (format 2.x footer, data page v1), dependency
 * free and platform agnostic: runs in Node and Workers (compression uses the
 * standard CompressionStream("gzip")).
 *
 * Supported: flat schemas; INT32, INT64, BYTE_ARRAY (UTF-8 strings) and
 * TIMESTAMP(MICROS, UTC); REQUIRED/OPTIONAL fields (RLE definition levels);
 * PLAIN and RLE_DICTIONARY encodings (dictionary used for low-cardinality
 * strings); per-column min/max/null statistics; Iceberg field ids in the
 * schema; GZIP or uncompressed pages; multiple row groups per file.
 */
import { Effect } from "effect";
import { ParquetError } from "./errors.ts";

// ---------------- Thrift compact protocol (write side) ----------------
const CT = { BOOL_TRUE: 1, BOOL_FALSE: 2, I8: 3, I16: 4, I32: 5, I64: 6, BINARY: 8, LIST: 9, STRUCT: 12 } as const;

class Buf {
  b = new Uint8Array(256);
  n = 0;
  private ensure(k: number) {
    if (this.n + k <= this.b.length) return;
    let c = this.b.length * 2;
    while (c < this.n + k) c *= 2;
    const nb = new Uint8Array(c);
    nb.set(this.b.subarray(0, this.n));
    this.b = nb;
  }
  byte(x: number) {
    this.ensure(1);
    this.b[this.n++] = x & 0xff;
  }
  bytes(x: Uint8Array) {
    this.ensure(x.length);
    this.b.set(x, this.n);
    this.n += x.length;
  }
  uvarint(v: number | bigint) {
    if (typeof v === "number" && v >= 0 && v < 0x8000_0000) {
      while (v >= 0x80) {
        this.byte((v & 0x7f) | 0x80);
        v >>>= 7;
      }
      return this.byte(v);
    }
    let x = BigInt(v);
    while (x >= 0x80n) {
      this.byte(Number(x & 0x7fn) | 0x80);
      x >>= 7n;
    }
    this.byte(Number(x));
  }
  /** Write a 4-byte length prefix + UTF-8 bytes of s, encoding in place. */
  lenString(s: string) {
    this.ensure(4 + s.length * 3);
    const at = this.n;
    const { written } = te.encodeInto(s, this.b.subarray(at + 4));
    new DataView(this.b.buffer).setUint32(at, written, true);
    this.n = at + 4 + written;
  }
  u32le(v: number) {
    this.ensure(4);
    new DataView(this.b.buffer).setUint32(this.n, v >>> 0, true);
    this.n += 4;
  }
  out() {
    return this.b.slice(0, this.n);
  }
}
const zigzag = (v: number | bigint) => {
  const x = BigInt(v);
  return (x << 1n) ^ (x >> 63n);
};

type TV =
  | { t: "i32"; v: number }
  | { t: "i64"; v: number | bigint }
  | { t: "i16"; v: number }
  | { t: "i8"; v: number }
  | { t: "bool"; v: boolean }
  | { t: "bin"; v: Uint8Array | string }
  | { t: "list"; et: "i32" | "bin" | "struct"; v: TV[] }
  | { t: "struct"; v: TField[] };
type TField = [id: number, val: TV | undefined];

const te = new TextEncoder();
function writeStruct(w: Buf, fields: TField[]) {
  let last = 0;
  for (const [id, val] of fields) {
    if (val === undefined) continue;
    const type = val.t === "bool" ? (val.v ? CT.BOOL_TRUE : CT.BOOL_FALSE) : { i32: CT.I32, i64: CT.I64, i16: CT.I16, i8: CT.I8, bin: CT.BINARY, list: CT.LIST, struct: CT.STRUCT }[val.t];
    const d = id - last;
    if (d > 0 && d <= 15) w.byte((d << 4) | type);
    else {
      w.byte(type);
      w.uvarint(zigzag(id));
    }
    last = id;
    if (val.t !== "bool") writeValue(w, val);
  }
  w.byte(0); // STOP
}
function writeValue(w: Buf, v: TV) {
  switch (v.t) {
    case "i32":
    case "i64":
    case "i16":
      return w.uvarint(zigzag(v.v));
    case "i8":
      return w.byte(v.v);
    case "bool":
      return w.byte(v.v ? 1 : 2);
    case "bin": {
      const b = typeof v.v === "string" ? te.encode(v.v) : v.v;
      w.uvarint(b.length);
      return w.bytes(b);
    }
    case "list": {
      const et = { i32: CT.I32, bin: CT.BINARY, struct: CT.STRUCT }[v.et];
      if (v.v.length < 15) w.byte((v.v.length << 4) | et);
      else {
        w.byte(0xf0 | et);
        w.uvarint(v.v.length);
      }
      for (const x of v.v) writeValue(w, x);
      return;
    }
    case "struct":
      return writeStruct(w, v.v);
  }
}
const i32 = (v: number): TV => ({ t: "i32", v });
const i64 = (v: number | bigint): TV => ({ t: "i64", v });
const bin = (v: Uint8Array | string): TV => ({ t: "bin", v });
const struct = (v: TField[]): TV => ({ t: "struct", v });
const list = (et: "i32" | "bin" | "struct", v: TV[]): TV => ({ t: "list", et, v });

// ---------------- schema ----------------
export type ColumnType = "string" | "int32" | "int64" | "timestamptz";
export interface ColumnSpec {
  name: string;
  type: ColumnType;
  required: boolean;
  /** Iceberg field id (Iceberg readers resolve columns by id). */
  fieldId: number;
}
export type CellValue = string | number | bigint | null;

const PT = { INT32: 1, INT64: 2, BYTE_ARRAY: 6 } as const;
const ENC = { PLAIN: 0, RLE: 3, RLE_DICTIONARY: 8 } as const;
const physical = (t: ColumnType) => (t === "string" ? PT.BYTE_ARRAY : t === "int32" ? PT.INT32 : PT.INT64);

// ---------------- encoders ----------------
/** RLE runs only (valid RLE/bit-packed hybrid): sorted/low-cardinality data produces long runs. */
function rle(values: ArrayLike<number>, bitWidth: number, w: Buf) {
  const byteWidth = Math.ceil(bitWidth / 8);
  let i = 0;
  while (i < values.length) {
    const v = values[i]!;
    let j = i + 1;
    while (j < values.length && values[j] === v) j++;
    w.uvarint((j - i) << 1);
    for (let k = 0; k < byteWidth; k++) w.byte((v >>> (8 * k)) & 0xff);
    i = j;
  }
}

function plainValues(type: ColumnType, vals: CellValue[], w: Buf) {
  if (type === "string") {
    for (const v of vals) w.lenString(v as string);
  } else if (type === "int32") {
    const a = new Uint8Array(vals.length * 4);
    const dv = new DataView(a.buffer);
    vals.forEach((v, i) => dv.setInt32(i * 4, Number(v), true));
    w.bytes(a);
  } else {
    const a = new Uint8Array(vals.length * 8);
    const dv = new DataView(a.buffer);
    for (let i = 0; i < vals.length; i++) {
      const v = vals[i]!;
      if (typeof v === "number" && v >= 0) {
        dv.setUint32(i * 8, v % 0x1_0000_0000, true);
        dv.setUint32(i * 8 + 4, Math.floor(v / 0x1_0000_0000), true);
      } else dv.setBigInt64(i * 8, BigInt(v as number | bigint), true);
    }
    w.bytes(a);
  }
}

function statBytes(type: ColumnType, v: CellValue): Uint8Array {
  if (type === "string") return te.encode(v as string);
  const b = new DataView(new ArrayBuffer(type === "int32" ? 4 : 8));
  if (type === "int32") b.setInt32(0, Number(v), true);
  else b.setBigInt64(0, BigInt(v as number | bigint), true);
  return new Uint8Array(b.buffer);
}
const cmp = (type: ColumnType, a: CellValue, b: CellValue) => {
  if (type === "string" || (typeof a === "number" && typeof b === "number")) return (a as string) < (b as string) ? -1 : (a as string) > (b as string) ? 1 : 0; // UTF-16 order == byte order for BMP/ASCII data
  const x = BigInt(a as number | bigint);
  const y = BigInt(b as number | bigint);
  return x < y ? -1 : x > y ? 1 : 0;
};

export type Codec = "gzip" | "none";
/** Optional synchronous gzip (e.g. node:zlib gzipSync at level 1); defaults to CompressionStream("gzip"). */
export type GzipFn = (b: Uint8Array) => Uint8Array;
let gzipImpl: GzipFn | null = null;
export function setGzip(f: GzipFn | null) {
  gzipImpl = f;
}
function compress(codec: Codec, b: Uint8Array): Effect.Effect<Uint8Array> {
  if (codec === "none") return Effect.succeed(b);
  if (gzipImpl) return Effect.sync(() => gzipImpl!(b));
  return Effect.promise(async () => new Uint8Array(await new Response(new Blob([b as Uint8Array<ArrayBuffer>]).stream().pipeThrough(new CompressionStream("gzip"))).arrayBuffer()));
}

// ---------------- writer ----------------
export interface ColumnStats {
  fieldId: number;
  /** Encoded on-disk size of this column across the file (Iceberg column_sizes). */
  bytes: number;
  values: number;
  nulls: number;
  min: CellValue;
  max: CellValue;
}
export interface ParquetFileResult {
  bytes: Uint8Array;
  rows: number;
  rowGroups: number;
  /** Byte offset of each row group (Iceberg split_offsets). */
  splitOffsets: number[];
  columns: ColumnStats[];
}

export interface WriteOptions {
  rowGroupRows?: number;
  codec?: Codec;
  /** Use a dictionary when a string column chunk has at most this many distinct values. */
  maxDictionary?: number;
  keyValue?: Record<string, string>;
}

/** Write rows (column-major arrays) to a Parquet file. */
export function writeParquet(cols: ColumnSpec[], data: CellValue[][], o: WriteOptions = {}): Effect.Effect<ParquetFileResult, ParquetError> {
  return Effect.gen(function* () {
    const rows = data[0]?.length ?? 0;
    const rg = o.rowGroupRows ?? 16_384;
    const codec = o.codec ?? "gzip";
    const maxDict = o.maxDictionary ?? 4096;
    const file = new Buf();
    file.bytes(te.encode("PAR1"));
    const rowGroups: TV[] = [];
    const splitOffsets: number[] = [];
    const stats: ColumnStats[] = cols.map((c) => ({ fieldId: c.fieldId, bytes: 0, values: 0, nulls: 0, min: null, max: null }));

    for (let start = 0; start < rows || (rows === 0 && start === 0); start += rg) {
      if (rows === 0) break;
      const end = Math.min(rows, start + rg);
      const n = end - start;
      const rgOffset = file.n;
      splitOffsets.push(rgOffset);
      const chunks: TV[] = [];
      let rgBytes = 0;
      let rgCompressed = 0;
      for (let c = 0; c < cols.length; c++) {
        const spec = cols[c]!;
        const all = data[c]!;
        const vals: CellValue[] = [];
        const defs = new Uint8Array(n);
        let nulls = 0;
        let min: CellValue = null;
        let max: CellValue = null;
        for (let r = start; r < end; r++) {
          const v = all[r] ?? null;
          if (v === null) {
            if (spec.required) return yield* new ParquetError({ message: `column ${spec.name} is required but row ${r} is null` });
            nulls++;
            continue;
          }
          defs[r - start] = 1;
          vals.push(v);
          if (min === null || cmp(spec.type, v, min) < 0) min = v;
          if (max === null || cmp(spec.type, v, max) > 0) max = v;
        }
        const s = stats[c]!;
        s.values += n;
        s.nulls += nulls;
        if (min !== null && (s.min === null || cmp(spec.type, min, s.min) < 0)) s.min = min;
        if (max !== null && (s.max === null || cmp(spec.type, max, s.max) > 0)) s.max = max;

        const chunkStart = file.n;
        let dictOffset: number | undefined;
        let uncompressedTotal = 0;
        const encodings = new Set<number>([ENC.RLE]);
        // dictionary for low-cardinality strings
        let dict: Map<string, number> | null = null;
        if (spec.type === "string") {
          const m = new Map<string, number>();
          for (const v of vals) {
            if (!m.has(v as string)) m.set(v as string, m.size);
            if (m.size > maxDict) break;
          }
          if (m.size <= maxDict && m.size > 0) dict = m;
        }
        if (dict) {
          const body = new Buf();
          plainValues("string", [...dict.keys()], body);
          const raw = body.out();
          const comp = yield* compress(codec, raw);
          dictOffset = file.n;
          const ph = new Buf();
          writeStruct(ph, [
            [1, i32(2)], // DICTIONARY_PAGE
            [2, i32(raw.length)],
            [3, i32(comp.length)],
            [7, struct([[1, i32(dict.size)], [2, i32(ENC.PLAIN)]])],
          ]);
          file.bytes(ph.out());
          file.bytes(comp);
          uncompressedTotal += ph.n + raw.length;
          encodings.add(ENC.PLAIN);
        }
        // data page: [def levels (4-byte len + RLE)] + values
        const body = new Buf();
        if (!spec.required) {
          const lv = new Buf();
          rle(defs, 1, lv);
          body.u32le(lv.n);
          body.bytes(lv.out());
        }
        let valueEncoding: number = ENC.PLAIN;
        if (dict) {
          const idx = vals.map((v) => dict!.get(v as string)!);
          const bw = Math.max(1, Math.ceil(Math.log2(dict.size)));
          body.byte(bw);
          rle(idx, bw, body);
          valueEncoding = ENC.RLE_DICTIONARY;
        } else plainValues(spec.type, vals, body);
        encodings.add(valueEncoding);
        const raw = body.out();
        const comp = yield* compress(codec, raw);
        const dataOffset = file.n;
        const statsStruct = struct([
          [3, i64(nulls)],
          ...(min !== null ? ([[5, bin(statBytes(spec.type, max))], [6, bin(statBytes(spec.type, min))]] as TField[]) : []),
        ]);
        const ph = new Buf();
        writeStruct(ph, [
          [1, i32(0)], // DATA_PAGE
          [2, i32(raw.length)],
          [3, i32(comp.length)],
          [5, struct([[1, i32(n)], [2, i32(valueEncoding)], [3, i32(ENC.RLE)], [4, i32(ENC.RLE)]])],
        ]);
        file.bytes(ph.out());
        file.bytes(comp);
        uncompressedTotal += ph.n + raw.length;
        const compressedTotal = file.n - chunkStart;
        s.bytes += compressedTotal;
        rgBytes += uncompressedTotal;
        rgCompressed += compressedTotal;
        const meta: TField[] = [
          [1, i32(physical(spec.type))],
          [2, list("i32", [...encodings].map(i32))],
          [3, list("bin", [bin(spec.name)])],
          [4, i32(codec === "gzip" ? 2 : 0)],
          [5, i64(n)],
          [6, i64(uncompressedTotal)],
          [7, i64(compressedTotal)],
          [9, i64(dataOffset)],
          [11, dictOffset !== undefined ? i64(dictOffset) : undefined],
          [12, statsStruct],
        ];
        chunks.push(struct([[2, i64(chunkStart)], [3, struct(meta)]]));
      }
      rowGroups.push(struct([[1, list("struct", chunks)], [2, i64(rgBytes)], [3, i64(n)], [5, i64(rgOffset)], [6, i64(rgCompressed)], [7, { t: "i16", v: rowGroups.length }]]));
    }

    const schema: TV[] = [struct([[4, bin("schema")], [5, i32(cols.length)]])];
    for (const c of cols) {
      const logical: TV | undefined =
        c.type === "string" ? struct([[1, struct([])]]) : c.type === "timestamptz" ? struct([[8, struct([[1, { t: "bool", v: true }], [2, struct([[2, struct([])]])]])]]) : undefined;
      schema.push(
        struct([
          [1, i32(physical(c.type))],
          [3, i32(c.required ? 0 : 1)],
          [4, bin(c.name)],
          [6, c.type === "string" ? i32(0) : c.type === "timestamptz" ? i32(10) : undefined], // UTF8 / TIMESTAMP_MICROS
          [9, i32(c.fieldId)],
          [10, logical],
        ]),
      );
    }
    const kv = Object.entries(o.keyValue ?? {}).map(([k, v]) => struct([[1, bin(k)], [2, bin(v)]]));
    const fm = new Buf();
    writeStruct(fm, [
      [1, i32(2)],
      [2, list("struct", schema)],
      [3, i64(rows)],
      [4, list("struct", rowGroups)],
      [5, kv.length ? list("struct", kv) : undefined],
      [6, bin("cloudflare-slate parquet writer")],
      // TypeDefinedOrder for every column: min_value/max_value statistics are valid for all types.
      [7, list("struct", cols.map(() => struct([[1, struct([])]])))],
    ]);
    file.bytes(fm.out());
    file.u32le(fm.n);
    file.bytes(te.encode("PAR1"));
    return { bytes: file.out(), rows, rowGroups: rowGroups.length, splitOffsets, columns: stats };
  });
}

/** Iceberg-facing column statistics computed in one pass (used with writers that do not report them). */
export function columnStats(cols: ColumnSpec[], data: CellValue[][]): ColumnStats[] {
  return cols.map((spec, c) => {
    const s: ColumnStats = { fieldId: spec.fieldId, bytes: 0, values: data[c]!.length, nulls: 0, min: null, max: null };
    for (const v of data[c]!) {
      if (v === null || v === undefined) {
        s.nulls++;
        continue;
      }
      if (s.min === null || cmp(spec.type, v, s.min) < 0) s.min = v;
      if (s.max === null || cmp(spec.type, v, s.max) > 0) s.max = v;
    }
    return s;
  });
}

/** A Parquet file writer: the TypeScript one below by default, or the Rust→wasm one (parquet-wasm.ts). */
export type ParquetWriterFn = (cols: ColumnSpec[], data: CellValue[][], o: WriteOptions) => Effect.Effect<ParquetFileResult, ParquetError>;
