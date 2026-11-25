/**
 * Parquet writer backed by Rust compiled to wasm (wasm/parquet-writer, `parquet`
 * crate). Same inputs as writeParquet; statistics are computed on the JS side
 * (one pass) so Iceberg bounds stay identical.
 */
import { Effect } from "effect";
import { ParquetError } from "./errors.ts";
import { type CellValue, type ColumnSpec, columnStats, type ParquetWriterFn } from "./parquet.ts";

interface Exports {
  memory: WebAssembly.Memory;
  alloc(n: number): number;
  dealloc(p: number, n: number): void;
  write_parquet(p: number, n: number): number;
}
const te = new TextEncoder();
export type WasmCodec = "none" | "gzip1" | "gzip6" | "snappy" | "zstd1" | "zstd3";
const CODEC: Record<WasmCodec, number> = { none: 0, gzip1: 1, gzip6: 2, snappy: 3, zstd1: 4, zstd3: 5 };

export class WasmParquet {
  private constructor(private readonly x: Exports) {}
  static load(module: WebAssembly.Module | BufferSource): Effect.Effect<WasmParquet, ParquetError> {
    return Effect.tryPromise({
      try: async () => {
        const inst = module instanceof WebAssembly.Module ? await WebAssembly.instantiate(module, {}) : ((await WebAssembly.instantiate(module, {})) as unknown as { instance: WebAssembly.Instance }).instance;
        return new WasmParquet(inst.exports as unknown as Exports);
      },
      catch: (e) => new ParquetError({ message: `wasm instantiate: ${String(e)}` }),
    });
  }
  /** Copy bytes into wasm memory. Never asks Rust for a zero-size allocation (UB → trap). */
  private put(b: Uint8Array) {
    const cap = Math.max(1, b.length);
    const p = this.x.alloc(cap);
    new Uint8Array(this.x.memory.buffer, p, b.length).set(b);
    return { p, n: b.length, cap };
  }
  /** A trapped instance must not be reused. */
  poisoned: Error | null = null;
  /** Encode one file. A wasm trap poisons the instance; later calls fail without touching it. */
  write(cols: ColumnSpec[], data: CellValue[][], o: { rowGroupRows?: number | undefined; codec?: WasmCodec } = {}): Effect.Effect<Uint8Array, ParquetError> {
    return Effect.suspend(() => {
      if (this.poisoned) return Effect.fail(new ParquetError({ message: `wasm parquet instance is poisoned by an earlier trap: ${this.poisoned.message}` }));
      return Effect.try({
        try: () => this.writeInner(cols, data, o),
        catch: (x) => {
          if (x instanceof WebAssembly.RuntimeError) this.poisoned = x;
          return new ParquetError({ message: String((x as { message?: string })?.message ?? x) });
        },
      });
    });
  }
  private writeInner(cols: ColumnSpec[], data: CellValue[][], o: { rowGroupRows?: number | undefined; codec?: WasmCodec }) {
    const rows = data[0]?.length ?? 0;
    const allocs: { p: number; cap: number }[] = [];
    const plan: number[] = [];
    const names: Uint8Array[] = [];
    const colPtrs: number[][] = [];
    for (let c = 0; c < cols.length; c++) {
      const spec = cols[c]!;
      const vals = data[c]!;
      let valid: Uint8Array | null = null;
      let buf: Uint8Array;
      if (!spec.required) {
        valid = new Uint8Array(rows);
        for (let i = 0; i < rows; i++) valid[i] = vals[i] === null || vals[i] === undefined ? 0 : 1;
      }
      if (spec.type === "string") {
        const parts: string[] = [];
        for (let i = 0; i < rows; i++) if (vals[i] !== null && vals[i] !== undefined) parts.push(vals[i] as string);
        buf = te.encode(parts.join("\u0000")); // one native encode; Rust splits on NUL
      } else if (spec.type === "int32") {
        const a = new Int32Array(rows);
        let k = 0;
        for (let i = 0; i < rows; i++) if (vals[i] !== null && vals[i] !== undefined) a[k++] = Number(vals[i]);
        buf = new Uint8Array(a.buffer, 0, k * 4);
      } else {
        const a = new Uint8Array(rows * 8);
        const dv = new DataView(a.buffer);
        let k = 0;
        for (let i = 0; i < rows; i++) {
          const v = vals[i];
          if (v === null || v === undefined) continue;
          if (typeof v === "number" && v >= 0) {
            dv.setUint32(k * 8, v % 0x1_0000_0000, true);
            dv.setUint32(k * 8 + 4, Math.floor(v / 0x1_0000_0000), true);
          } else dv.setBigInt64(k * 8, BigInt(v), true);
          k++;
        }
        buf = a.subarray(0, k * 8);
      }
      const v = this.put(buf);
      allocs.push(v);
      const m = valid ? this.put(valid) : { p: 0, n: 0, cap: 0 };
      if (valid) allocs.push(m);
      names.push(te.encode(spec.name));
      colPtrs.push([spec.type === "string" ? 0 : spec.type === "int32" ? 1 : spec.type === "int64" ? 2 : 3, spec.required ? 1 : 0, spec.fieldId, v.p, v.n, m.p, m.n]);
    }
    // plan encoding
    let len = 16;
    for (const n of names) len += 4 + n.length + 7 * 4;
    const pb = new Uint8Array(len);
    const dv = new DataView(pb.buffer);
    let at = 0;
    const u32 = (x: number) => (dv.setUint32(at, x >>> 0, true), (at += 4));
    u32(rows);
    u32(o.rowGroupRows ?? 16_384);
    u32(CODEC[o.codec ?? "gzip1"]);
    u32(cols.length);
    names.forEach((n, i) => {
      u32(n.length);
      pb.set(n, at);
      at += n.length;
      for (const x of colPtrs[i]!) u32(x);
    });
    const plan_ = this.put(pb);
    allocs.push(plan_);
    const res = this.x.write_parquet(plan_.p, plan_.n);
    const outLen = new DataView(this.x.memory.buffer).getUint32(res, true);
    const bytes = new Uint8Array(this.x.memory.buffer, res + 4, outLen).slice();
    this.x.dealloc(res, outLen + 4);
    for (const a of allocs) this.x.dealloc(a.p, a.cap);
    void plan;
    return bytes;
  }
}

/** Adapter for IcebergAppender: Rust→wasm encoding + JS statistics (column sizes/split offsets omitted; both optional in Iceberg). */
export function wasmWriter(wp: WasmParquet, codec: WasmCodec = "zstd1"): ParquetWriterFn {
  return (cols, data, o) =>
    wp.write(cols, data, { rowGroupRows: o.rowGroupRows, codec }).pipe(
      Effect.map((bytes) => ({ bytes, rows: data[0]?.length ?? 0, rowGroups: Math.ceil((data[0]?.length ?? 0) / (o.rowGroupRows ?? 16_384)), splitOffsets: [], columns: columnStats(cols, data) })),
    );
}
