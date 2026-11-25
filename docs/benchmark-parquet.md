# Parquet writer: TypeScript vs Rust→wasm

To reproduce, run `pnpm --filter @slate/product-analytics-poc parquet-bench` (it uses the POC's event generator; raw results are in `results/parquet-bench.json`). To rebuild the wasm module (it lives in the lake package), run `pnpm --filter @slate/lake-iceberg wasm:build`; it needs `rustup target add wasm32-unknown-unknown` and clang plus llvm-ar, which compile libzstd to wasm.

## Setup

- **Input.** 1,000,000 synthetic events with realistic properties and 13 columns, sorted by `(team_id, timestamp)`, written as one file with 16,384-row row groups. That is about 300 MiB of uncompressed Parquet.
- **Machine.** Ryzen 9 8945HS, one thread, Node 24.19.0. Each cell is the median of 3 runs.
- **Correctness.** Every output file was read back by DuckDB 1.5.6, and the aggregates (count, distinct uuids, length sums, timestamp sums) matched for all of them.

| writer | codec | time | rows/s | size | notes |
|---|---|---:|---:|---:|---|
| A: TS baseline | CompressionStream gzip (level 6) | 14.5 s | 69k | 72.1 MiB | the original writer |
| B1: TS optimized | CompressionStream gzip (level 6) | 11.6–11.9 s | 84–86k | 72.1 MiB | portable (Workers, no flags) |
| B2: TS optimized | zlib gzip level 1 | 5.5–8.7 s | 115–180k | 83.8 MiB | Node, or Workers with `nodejs_compat` |
| B3: TS optimized | uncompressed | 4.1–6.7 s | 148–242k | 318.5 MiB | |
| C1: Rust→wasm | uncompressed | 3.0–3.2 s | 311–330k | 309.5 MiB | |
| C2: Rust→wasm | snappy | 2.9–3.2 s | 312–347k | 131.1 MiB | |
| C3: Rust→wasm | gzip level 1 (miniz_oxide) | 3.7–4.0 s | 249–270k | 97.1 MiB | |
| C4: Rust→wasm | gzip level 6 (miniz_oxide) | 10.8–12.5 s | 80–92k | 81.4 MiB | |
| C5: Rust→wasm | zstd level 1 (libzstd in wasm) | 3.1–3.6 s | 274–324k | 82.6 MiB | |
| **C6: Rust→wasm** | **zstd level 3** | **3.8 s** | **266k** | **80.4 MiB** | **the default now** |

Ranges are the spread across two full benchmark runs. The TypeScript variants vary more between runs, mostly from GC pressure.

## Reference: pyarrow 26 (native C++), same 1M rows

The setup is the same: 16,384-row row groups and the same codecs. Each number is the best of 3, and the input was already an Arrow table, so it pays no conversion cost.

| codec | time | rows/s | size |
|---|---:|---:|---:|
| zstd 3 | 1.23 s | 814k | 80.6 MiB |
| zstd 1 | 0.95 s | 1.05M | 82.8 MiB |
| gzip 6 | 6.3 s | 159k | 81.5 MiB |
| snappy | 0.72 s | 1.39M | 130 MiB |
| uncompressed | 0.47 s | 2.1M | 309.7 MiB |

**Native pyarrow is ~3× faster than our wasm writer at the same output size.** Part of the gap is that our number includes copying JS values into wasm memory and computing Iceberg statistics in JS. The rest is native SIMD code against single-threaded wasm32. Wasm's advantage is that it runs inside Workers and Durable Objects, which Python cannot. For large backfills, a native writer in a container (Rust or pyarrow), or many wasm writers in parallel, is the fast path.

## What we learned

- **Where the time went.** In the original writer, roughly half the time was encoding (one `TextEncoder.encode` allocation per string, BigInt conversions for int64 and timestamp, buffer copies). The other half was gzip level 6. `CompressionStream` cannot change the gzip level.
- **Optimizing the TypeScript writer** with `encodeInto` straight into the output buffer, number fast paths for int64 and timestamps, and no BigInt in statistics saved about 20% at the same output size (B1). Switching to zlib level 1 roughly doubles speed again, but files grow about 16% (B2).
- **Rust→wasm with zstd wins.** At about the same file size as gzip, zstd level 3 in wasm is **~3.8× faster than the original** and **1.5–2.3× faster than the best TypeScript option**, and its files are 4% smaller than B2's. Encoding alone is 1.3–2× faster in wasm (C1 vs B3). zstd gives a better ratio than level-1 gzip at a similar cost.
- **How the boundary is kept cheap.** Strings cross into wasm as a single `TextEncoder.encode(values.join("\0"))` call, and Rust splits on NUL. Numbers cross as typed arrays. Statistics for Iceberg bounds are still computed in JS, in one pass.

## Decision and trade-offs

- **The default writer is Rust→wasm + zstd level 3** (`packages/lake-iceberg/src/parquet-wasm.ts`, `wasmWriter`). It is used by `pnpm lake` and by the POC's ExportCoordinator Durable Object, where workerd imports it as a compiled wasm module (workerd tests and the `alchemy dev` demo pass). A zero-length string-buffer trap (a single empty string in a file) was found by the coordinator tests and fixed in `lib.rs`; regression test in `test/unit/lake.test.ts`. The TypeScript writer stays as a dependency-free fallback (`--writer=ts`).
- **Size.** The wasm module is 1.36 MB (wasm-opt -O3), well within Workers' script limits.
- **Memory.** A Worker or DO has 128 MB. An export holds a file's rows in JS memory plus a copy in wasm memory, so exports inside a DO must stay bounded (`maxSeqs` / `maxRowsPerFile`, about 100k rows of this schema per file). Large backfills belong in Node or a container.
- **Lost metadata.** With the wasm writer, Iceberg `column_sizes` and `split_offsets` are omitted (both are optional) until the Rust side returns its footer metadata.
- **What wasm does not fix.** End-to-end bulk generation also pays for synthetic event generation and JSON building in JS. That cost doesn't change with the writer.
