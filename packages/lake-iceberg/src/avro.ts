/**
 * Minimal Apache Avro object-container-file (OCF) writer and reader, enough
 * for Iceberg manifests and manifest lists: null codec on write; null and
 * deflate on read; records, unions, arrays, maps, enums, fixed and the
 * primitive types. Schemas are plain Avro JSON (extra attributes such as
 * Iceberg's "field-id" are preserved verbatim in the file header).
 */
import { Effect } from "effect";
import { AvroError } from "./errors.ts";
type Schema = any;
type Value = any;

const te = new TextEncoder();
const td = new TextDecoder();

class W {
  private b = new Uint8Array(1024);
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
    this.b[this.n++] = x;
  }
  raw(x: Uint8Array) {
    this.ensure(x.length);
    this.b.set(x, this.n);
    this.n += x.length;
  }
  long(v: number | bigint) {
    let z = BigInt.asUintN(64, (BigInt(v) << 1n) ^ (BigInt(v) >> 63n));
    while (z >= 0x80n) {
      this.byte(Number(z & 0x7fn) | 0x80);
      z >>= 7n;
    }
    this.byte(Number(z));
  }
  bytes(x: Uint8Array) {
    this.long(x.length);
    this.raw(x);
  }
  out() {
    return this.b.slice(0, this.n);
  }
}

class R {
  pos = 0;
  constructor(readonly b: Uint8Array) {}
  byte() {
    return this.b[this.pos++]!;
  }
  long(): bigint {
    let shift = 0n;
    let z = 0n;
    for (;;) {
      const x = this.byte();
      z |= BigInt(x & 0x7f) << shift;
      if (!(x & 0x80)) break;
      shift += 7n;
    }
    return (z >> 1n) ^ -(z & 1n);
  }
  int() {
    return Number(this.long());
  }
  raw(n: number) {
    const o = this.b.subarray(this.pos, this.pos + n);
    this.pos += n;
    return o;
  }
  bytes() {
    return this.raw(this.int());
  }
}

/** Named-type registry so references by name resolve. */
function collect(s: Schema, names = new Map<string, Schema>()) {
  if (Array.isArray(s)) s.forEach((x) => collect(x, names));
  else if (s && typeof s === "object") {
    if (s.name && (s.type === "record" || s.type === "enum" || s.type === "fixed")) names.set(s.name, s);
    if (s.type === "record") s.fields.forEach((f: Schema) => collect(f.type, names));
    if (s.type === "array") collect(s.items, names);
    if (s.type === "map") collect(s.values, names);
  }
  return names;
}

function enc(w: W, s: Schema, v: Value, names: Map<string, Schema>) {
  if (typeof s === "string" && names.has(s)) s = names.get(s);
  if (Array.isArray(s)) {
    // union: pick the first branch that accepts the value (null first for nulls)
    let i = s.findIndex((b) => (v === null || v === undefined ? b === "null" : b !== "null"));
    if (i < 0) throw new Error(`no union branch for ${String(v)}`);
    w.long(i);
    return enc(w, s[i], v, names);
  }
  const t = typeof s === "string" ? s : s.type;
  switch (t) {
    case "null":
      return;
    case "boolean":
      return w.byte(v ? 1 : 0);
    case "int":
    case "long":
      return w.long(v);
    case "string":
      return w.bytes(te.encode(v));
    case "bytes":
      return w.bytes(v);
    case "fixed":
      return w.raw(v);
    case "enum":
      return w.long(s.symbols.indexOf(v));
    case "record":
      for (const f of s.fields) enc(w, f.type, v[f.name] ?? null, names);
      return;
    case "array":
      if (v.length) {
        w.long(v.length);
        for (const x of v) enc(w, s.items, x, names);
      }
      return w.long(0);
    case "map": {
      const e = Object.entries(v);
      if (e.length) {
        w.long(e.length);
        for (const [k, x] of e) {
          w.bytes(te.encode(k));
          enc(w, s.values, x, names);
        }
      }
      return w.long(0);
    }
    default:
      throw new Error(`unsupported avro type ${t}`);
  }
}

function dec(r: R, s: Schema, names: Map<string, Schema>): Value {
  if (typeof s === "string" && names.has(s)) s = names.get(s);
  if (Array.isArray(s)) return dec(r, s[r.int()], names);
  const t = typeof s === "string" ? s : s.type;
  switch (t) {
    case "null":
      return null;
    case "boolean":
      return r.byte() !== 0;
    case "int":
      return r.int();
    case "long": {
      const x = r.long();
      return x >= BigInt(Number.MIN_SAFE_INTEGER) && x <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(x) : x;
    }
    case "float":
      return new DataView(r.raw(4).slice().buffer).getFloat32(0, true);
    case "double":
      return new DataView(r.raw(8).slice().buffer).getFloat64(0, true);
    case "string":
      return td.decode(r.bytes());
    case "bytes":
      return r.bytes().slice();
    case "fixed":
      return r.raw(s.size).slice();
    case "enum":
      return s.symbols[r.int()];
    case "record": {
      const o: Value = {};
      for (const f of s.fields) o[f.name] = dec(r, f.type, names);
      return o;
    }
    case "array": {
      const out: Value[] = [];
      for (;;) {
        let n = r.int();
        if (n === 0) return out;
        if (n < 0) {
          n = -n;
          r.long();
        }
        for (let i = 0; i < n; i++) out.push(dec(r, s.items, names));
      }
    }
    case "map": {
      const out: Record<string, Value> = {};
      for (;;) {
        let n = r.int();
        if (n === 0) return out;
        if (n < 0) {
          n = -n;
          r.long();
        }
        for (let i = 0; i < n; i++) {
          const k = td.decode(r.bytes());
          out[k] = dec(r, s.values, names);
        }
      }
    }
    default:
      throw new Error(`unsupported avro type ${t}`);
  }
}

const MAGIC = new Uint8Array([0x4f, 0x62, 0x6a, 0x01]);

export function writeAvroFile(schema: Schema, records: Value[], meta: Record<string, string> = {}): Uint8Array {
  const names = collect(schema);
  const w = new W();
  w.raw(MAGIC);
  const header: Record<string, Uint8Array> = { "avro.schema": te.encode(JSON.stringify(schema)), "avro.codec": te.encode("null") };
  for (const [k, v] of Object.entries(meta)) header[k] = te.encode(v);
  w.long(Object.keys(header).length);
  for (const [k, v] of Object.entries(header)) {
    w.bytes(te.encode(k));
    w.bytes(v);
  }
  w.long(0);
  const sync = new Uint8Array(16);
  crypto.getRandomValues(sync);
  w.raw(sync);
  if (records.length) {
    const block = new W();
    for (const rec of records) enc(block, schema, rec, names);
    w.long(records.length);
    w.bytes(block.out());
    w.raw(sync);
  }
  return w.out();
}

/** Decode an Avro object container file (null or deflate codec). */
export const readAvroFile = (b: Uint8Array): Effect.Effect<{ schema: Schema; meta: Record<string, string>; records: Value[] }, AvroError> =>
  Effect.gen(function* () {
    const parsed = yield* Effect.try({ try: () => parseHeader(b), catch: avroError });
    const { r, meta, sync, schema, codec, names } = parsed;
    const records: Value[] = [];
    while (r.pos < b.length) {
      const count = yield* Effect.try({ try: () => r.int(), catch: avroError });
      let data = yield* Effect.try({ try: () => r.bytes(), catch: avroError });
      if (codec === "deflate") data = yield* Effect.tryPromise({ try: () => inflateRaw(data), catch: avroError });
      else if (codec !== "null") return yield* new AvroError({ message: `unsupported avro codec ${codec}` });
      yield* Effect.try({
        try: () => {
          const br = new R(data);
          for (let i = 0; i < count; i++) records.push(dec(br, schema, names));
          const s = r.raw(16);
          for (let i = 0; i < 16; i++) if (s[i] !== sync[i]) throw new Error("avro sync marker mismatch");
        },
        catch: avroError,
      });
    }
    return { schema, meta, records };
  });

const avroError = (e: unknown) => (e instanceof AvroError ? e : new AvroError({ message: String((e as { message?: string })?.message ?? e) }));
const inflateRaw = async (data: Uint8Array) => new Uint8Array(await new Response(new Blob([data.slice() as Uint8Array<ArrayBuffer>]).stream().pipeThrough(new DecompressionStream("deflate-raw"))).arrayBuffer());

function parseHeader(b: Uint8Array) {
  const r = new R(b);
  for (let i = 0; i < 4; i++) if (r.byte() !== MAGIC[i]) throw new Error("not an avro object container file");
  const meta: Record<string, string> = {};
  for (;;) {
    let n = r.int();
    if (n === 0) break;
    if (n < 0) {
      n = -n;
      r.long();
    }
    for (let i = 0; i < n; i++) meta[td.decode(r.bytes())] = td.decode(r.bytes());
  }
  const sync = r.raw(16).slice();
  const schema = JSON.parse(meta["avro.schema"]!) as Schema;
  const codec = meta["avro.codec"] ?? "null";
  const names = collect(schema);
  return { r, meta, sync, schema, codec, names };
}
