/**
 * Parquet writer benchmark: baseline TS writer vs optimized TS writer vs Rust→wasm
 * (`parquet` crate), on the same 1M sorted synthetic events. Every output is read
 * back by DuckDB and must produce identical aggregates.
 *   pnpm parquet-bench [rows=1000000]
 */
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { cpus } from "node:os";
import { join } from "node:path";
import { gzipSync } from "node:zlib";
import { DuckDBInstance } from "@duckdb/node-api";
import { writeParquet as writeV0 } from "./bench/parquet-v0.ts"; // frozen copy of the original TS writer (variant A)
import { setGzip, writeParquet } from "@slate/lake-iceberg";
import { WasmParquet } from "@slate/lake-iceberg/parquet-wasm";
import { events, toColumns } from "../src/events.ts";
import { EVENTS_SCHEMA } from "../src/schema.ts";
import { repo as root } from "./paths.ts";

const N = Number(process.argv.find((a) => a.startsWith("rows="))?.split("=")[1] ?? 1_000_000);
const dir = join(root, ".local", "pqbench");
mkdirSync(dir, { recursive: true });
const rows: any[] = [];
for (const e of events(N, 42)) rows.push({ ...e, _shard: 0, _seq: rows.length + 1 });
const cols = toColumns(rows);
const idx = Array.from({ length: N }, (_, i) => i).sort((x, y) => (cols.team_id![x] as number) - (cols.team_id![y] as number) || (cols.timestamp![x] as number) - (cols.timestamp![y] as number));
const spec = EVENTS_SCHEMA.fields.map((f: any) => ({ name: f.name, type: f.type === "int" ? "int32" : f.type === "long" ? "int64" : f.type === "timestamptz" ? "timestamptz" : "string", required: f.required, fieldId: f.id })) as any;
const data = spec.map((c: any) => idx.map((i) => cols[c.name]![i]!));
const dataBig = data.map((col: any[], j: number) => (spec[j].type === "timestamptz" ? col.map((v) => BigInt(v)) : col)); // v0 expects BigInt timestamps
const wasm = await WasmParquet.load(readFileSync(join(root, "packages/lake-iceberg/src/parquet.wasm")));
const rawMiB = data.reduce((a: number, c: any[]) => a + c.reduce((s: number, v: any) => s + (typeof v === "string" ? v.length : v === null ? 0 : 8), 0), 0) / 2 ** 20;

const variants: [string, string, () => Promise<Uint8Array>][] = [
  ["A  TS baseline", "CompressionStream gzip (level 6)", async () => (await writeV0(spec, dataBig, { rowGroupRows: 16384 })).bytes],
  ["B1 TS optimized", "CompressionStream gzip (level 6) — portable (Workers)", async () => (setGzip(null), (await writeParquet(spec, data, { rowGroupRows: 16384 })).bytes)],
  ["B2 TS optimized", "zlib gzip level 1 (Node / Workers nodejs_compat)", async () => (setGzip((b) => gzipSync(b, { level: 1 })), (await writeParquet(spec, data, { rowGroupRows: 16384 })).bytes)],
  ["B3 TS optimized", "uncompressed", async () => (await writeParquet(spec, data, { rowGroupRows: 16384, codec: "none" })).bytes],
  ["C1 Rust→wasm", "uncompressed", async () => wasm.write(spec, data, { rowGroupRows: 16384, codec: "none" })],
  ["C2 Rust→wasm", "snappy", async () => wasm.write(spec, data, { rowGroupRows: 16384, codec: "snappy" })],
  ["C3 Rust→wasm", "gzip level 1 (miniz_oxide)", async () => wasm.write(spec, data, { rowGroupRows: 16384, codec: "gzip1" })],
  ["C4 Rust→wasm", "gzip level 6 (miniz_oxide)", async () => wasm.write(spec, data, { rowGroupRows: 16384, codec: "gzip6" })],
  ["C5 Rust→wasm", "zstd level 1 (libzstd compiled to wasm)", async () => wasm.write(spec, data, { rowGroupRows: 16384, codec: "zstd1" })],
  ["C6 Rust→wasm", "zstd level 3 (libzstd compiled to wasm)", async () => wasm.write(spec, data, { rowGroupRows: 16384, codec: "zstd3" })],
];
const db = await DuckDBInstance.create(":memory:");
const c = await db.connect();
const out: any[] = [];
let expected: string | null = null;
for (const [name, codec, run] of variants) {
  const times: number[] = [];
  let bytes: Uint8Array = new Uint8Array();
  for (let i = 0; i < 3; i++) {
    const t0 = performance.now();
    bytes = await run();
    times.push(performance.now() - t0);
  }
  const f = join(dir, `${name.split(" ")[0]}.parquet`);
  writeFileSync(f, bytes);
  const [r] = (await c.runAndReadAll(`SELECT count(*), sum(team_id), count(DISTINCT uuid), sum(length(properties)), count(session_id), sum(epoch_us(timestamp))::VARCHAR, sum(_seq) FROM '${f}'`)).getRows();
  const fp = JSON.stringify(r, (_, v) => (typeof v === "bigint" ? v.toString() : v));
  expected ??= fp;
  const ms = times.sort((a, b) => a - b)[1]!;
  const row = { writer: name, codec, msMedianOf3: Math.round(ms), rowsPerSec: Math.round(N / (ms / 1000)), MiB: +(bytes.length / 2 ** 20).toFixed(1), bytesPerRow: +(bytes.length / N).toFixed(1), duckdbIdentical: fp === expected };
  out.push(row);
  console.error(`${name.padEnd(16)} ${codec.padEnd(52)} ${String(row.msMedianOf3).padStart(6)} ms  ${String(row.rowsPerSec).padStart(8)} rows/s  ${String(row.MiB).padStart(6)} MiB  ${row.duckdbIdentical ? "identical" : "MISMATCH " + fp}`);
}
const env = { cpu: cpus()[0]?.model, node: process.version, rows: N, approxRawMiB: +rawMiB.toFixed(0), rowGroupRows: 16384, note: "single thread; median of 3 runs; same sorted input; DuckDB 1.5.6 verified each file" };
mkdirSync(join(root, "results"), { recursive: true });
writeFileSync(join(root, "results", "parquet-bench.json"), JSON.stringify({ env, results: out }, null, 2));
console.log(JSON.stringify({ env, results: out }, null, 2));
