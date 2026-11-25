/** TypeScript lake writers: Parquet verified by DuckDB (Node), Avro roundtrip, Iceberg append against the TS catalog. */
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DuckDBInstance } from "@duckdb/node-api";
import { describe, expect, it } from "@effect/vitest";
import { memStore } from "@slate/lsm-r2-db";
import { Effect } from "effect";
import { readAvroFile, writeAvroFile } from "../../src/avro.ts";
import { IcebergCatalog } from "../../src/catalog/core.ts";
import { IcebergAppender } from "../../src/iceberg.ts";
import { writeParquet } from "../../src/parquet.ts";
import { catalogClient } from "../support/catalog.ts";
import { METRICS_SCHEMA, METRICS_SPEC, metricColumns, metrics } from "../support/rows.ts";

const dir = mkdtempSync(join(tmpdir(), "slate-lake-"));
/** DuckDB (Node, the verification oracle): one query's rows. */
const duck = Effect.promise(async () => {
  const c = await (await DuckDBInstance.create(":memory:")).connect();
  return { rows: (sql: string) => Effect.promise(async () => (await c.runAndReadAll(sql)).getRows() as any[]) };
});

describe("Parquet writer (read back by DuckDB)", () => {
  it.live("types, nulls, dictionary + plain strings, multiple row groups, statistics and field ids", () =>
    Effect.gen(function* () {
    const n = 40_000;
    const cols = [
      { name: "s", type: "string", required: true, fieldId: 1 },
      { name: "i", type: "int32", required: true, fieldId: 2 },
      { name: "l", type: "int64", required: false, fieldId: 3 },
      { name: "t", type: "timestamptz", required: true, fieldId: 4 },
      { name: "d", type: "string", required: false, fieldId: 5 },
    ] as const;
    const data = [
      Array.from({ length: n }, (_, k) => `row-${k}-${"é".repeat(k % 3)}`),
      Array.from({ length: n }, (_, k) => k - 20_000),
      Array.from({ length: n }, (_, k) => (k % 4 ? BigInt(k) * 10_000_000_000n : null)),
      Array.from({ length: n }, (_, k) => 1_790_000_000_000_000n + BigInt(k)),
      Array.from({ length: n }, (_, k) => (k % 5 ? ["a", "b", "c"][k % 3]! : null)),
    ];
    const f = yield* writeParquet(cols as any, data, { rowGroupRows: 7_000 });
    expect(f.rowGroups).toBe(6);
    const p = join(dir, "t.parquet");
    writeFileSync(p, f.bytes);
    const c = yield* duck;
    const [r] = yield* c.rows(`SELECT count(*), sum(i), count(l), sum(l)::VARCHAR, min(t)::VARCHAR, count(d), count(DISTINCT s), max(length(s)) FROM '${p}'`);
    expect(r.map(String)).toEqual([String(n), String(data[1]!.reduce((a, b) => (a as number) + (b as number), 0)), "30000", String(data[2]!.reduce((a: bigint, b) => a + ((b as bigint | null) ?? 0n), 0n)), "2026-09-21 14:13:20+00", "32000", String(n), "12"]);
    const ids = (yield* c.rows(`SELECT name, field_id FROM parquet_schema('${p}') WHERE field_id IS NOT NULL ORDER BY field_id`)).map((x) => x[0]);
    expect(ids).toEqual(["s", "i", "l", "t", "d"]);
    const enc = yield* c.rows(`SELECT DISTINCT path_in_schema, encodings FROM parquet_metadata('${p}') WHERE path_in_schema IN ('d','s')`);
    expect(enc.find((x) => x[0] === "d")![1]).toContain("RLE_DICTIONARY");
    // statistics let DuckDB prune: a filter outside the first row group's range touches fewer row groups
    expect(f.columns[1]!.min).toBe(-20_000);
    expect(f.columns[2]!.nulls).toBe(10_000);
  }));
});

describe("Avro OCF", () => {
  it.effect("roundtrips records with unions, arrays, int-keyed maps and longs", () =>
    Effect.gen(function* () {
    const schema = { type: "record", name: "r", fields: [
      { name: "a", type: "long", "field-id": 1 },
      { name: "b", type: ["null", "string"], default: null, "field-id": 2 },
      { name: "m", type: ["null", { type: "array", logicalType: "map", items: { type: "record", name: "k1_v2", fields: [{ name: "key", type: "int" }, { name: "value", type: "bytes" }] } }], default: null },
      { name: "xs", type: { type: "array", items: "long" } },
      { name: "nested", type: { type: "record", name: "n", fields: [{ name: "flag", type: "boolean" }] } },
    ] };
    const recs = [
      { a: 2 ** 52 + 7, b: "hé", m: [{ key: 5, value: new Uint8Array([1, 2]) }], xs: [1, -2, 3], nested: { flag: true } },
      { a: -1, b: null, m: null, xs: [], nested: { flag: false } },
    ];
    const f = yield* readAvroFile(writeAvroFile(schema, recs, { custom: "x" }));
    expect(f.meta.custom).toBe("x");
    expect(f.records).toEqual(recs);
  }));
});

describe("Iceberg appender against the TypeScript catalog", () => {
  it.live("appends partitioned files, carries manifests forward, and is exactly-once per seq range", () =>
    Effect.gen(function* () {
    const store = memStore();
    const cat = new IcebergCatalog(store, { warehouse: "s3://wh", keyFor: (u) => u.replace("s3://wh/", "") });
    const client = yield* catalogClient(cat);
    yield* client.ensureNamespace("a");
    yield* client.createTable("a", { name: "ev", schema: METRICS_SCHEMA, "partition-spec": METRICS_SPEC });
    const app = new IcebergAppender(store, (u) => u.replace("s3://wh/", ""), client, "a", "ev");
    const batch = (from: number, n: number, seed: number) => metricColumns([...metrics(n, seed)].map((e, i) => ({ ...e, _shard: 3, _seq: from + i })));
    const r1 = yield* app.append(batch(1, 2000, 1), { snapshotProperties: { "slate.shard": "3", "slate.seq_from": "1", "slate.seq_to": "2000" }, sortBy: ["tenant", "ts"] });
    expect(r1).toMatchObject({ status: "committed", rows: 2000 });
    expect(r1.files).toBeGreaterThan(25); // one file per day partition
    const dup = yield* app.append(batch(1, 2000, 1), { snapshotProperties: { "slate.shard": "3", "slate.seq_from": "1", "slate.seq_to": "2000" } });
    expect(dup.status).toBe("already-committed");
    // two concurrent appenders for the NEXT range: exactly one commits
    const props = { "slate.shard": "3", "slate.seq_from": "2001", "slate.seq_to": "2500" };
    const [x, y] = yield* Effect.all([app.append(batch(2001, 500, 2), { snapshotProperties: props }), new IcebergAppender(store, (u) => u.replace("s3://wh/", ""), client, "a", "ev").append(batch(2001, 500, 2), { snapshotProperties: props })], { concurrency: 2 });
    expect([x.status, y.status].sort()).toEqual(["already-committed", "committed"]);
    const t = (yield* client.loadTable("a", "ev"))!.metadata;
    expect(t.snapshots.length).toBe(2);
    expect(t.properties["slate.export.shard.3"]).toBe("2500");
    const head = t.snapshots.at(-1);
    expect(head.summary["total-records"]).toBe("2500");
    const list = yield* readAvroFile((yield* store.get(head["manifest-list"].replace("s3://wh/", "")))!);
    expect(list.records.length).toBe(2);
    expect(list.records.map((m: any) => m.added_rows_count).sort((a: number, b: number) => a - b)).toEqual([500, 2000]);
    // the losing appender cleaned up: every parquet file in storage is referenced by a manifest
    const referenced = new Set<string>();
    for (const m of list.records) for (const e of (yield* readAvroFile((yield* store.get(m.manifest_path.replace("s3://wh/", "")))!)).records) referenced.add(e.data_file.file_path.replace("s3://wh/", ""));
    const onDisk = [...store.objects.keys()].filter((k) => k.endsWith(".parquet"));
    expect(onDisk.sort()).toEqual([...referenced].sort());
  }));
});

describe("Rust→wasm Parquet writer edge cases (regression: zero-length string buffers trapped)", () => {
  it.live("single empty strings, all-null and mixed optional string columns round-trip", () =>
    Effect.gen(function* () {
    const { readFileSync } = yield* Effect.promise(() => import("node:fs"));
    const { WasmParquet, wasmWriter } = yield* Effect.promise(() => import("../../src/parquet-wasm.ts"));
    const wp = yield* WasmParquet.load(readFileSync(join(import.meta.dirname, "../../src/parquet.wasm")));
    const w = wasmWriter(wp, "zstd3");
    const cols = [{ name: "s", type: "string", required: false, fieldId: 1 }, { name: "r", type: "string", required: true, fieldId: 2 }] as any;
    const c = yield* duck;
    const cases: [string, (string | null)[][]][] = [["one-empty", [[""], [""]]], ["all-null", [[null, null], ["a", "b"]]], ["mixed", [["", "x", null, ""], ["", "", "y", ""]]]];
    for (const [label, data] of cases) {
      const f = yield* w(cols, data, { rowGroupRows: 100 });
      const p = join(dir, `${label}.parquet`);
      writeFileSync(p, f.bytes);
      const got = yield* c.rows(`SELECT s, r FROM '${p}'`);
      expect(got).toEqual(data[0]!.map((s, i) => [s, data[1]![i]]));
    }
    expect(wp.poisoned).toBeNull();
  }));
});

describe("IcebergAppender.overwrite (projections rebuilt from a system of record)", () => {
  it.live("first commit on an empty table, shrinking a partition, removal-only, and a no-op", () =>
    Effect.gen(function* () {
      const store = memStore();
      const cat = new IcebergCatalog(store, { warehouse: "s3://wh", keyFor: (u) => u.replace("s3://wh/", "") });
      const client = yield* catalogClient(cat);
      yield* client.ensureNamespace("p");
      yield* client.createTable("p", { name: "t", schema: METRICS_SCHEMA, "partition-spec": METRICS_SPEC });
      const app = new IcebergAppender(store, (u) => u.replace("s3://wh/", ""), client, "p", "t");
      const rows = (n: number, seed: number) => metricColumns([...metrics(n, seed, 3)].map((e, i) => ({ ...e, _shard: 0, _seq: i + 1 })));
      const live = () => Effect.flatMap(app.catalogTable(), (t) => app.liveFiles(t!.metadata));
      const first = yield* app.overwrite([], rows(300, 1), { snapshotProperties: { "wh.as_of_seq": "1" } });
      expect(first).toMatchObject({ status: "committed", rows: 300, removed: 0 });
      const f1 = yield* live();
      // Replace everything with fewer rows (row count may change).
      const second = yield* app.overwrite(f1.map((f) => f.path), rows(120, 2));
      expect(second).toMatchObject({ status: "committed", rows: 120, removed: f1.length });
      const f2 = yield* live();
      expect(f2.reduce((a, f) => a + f.records, 0)).toBe(120);
      // Removal only: the table becomes empty.
      const third = yield* app.overwrite(f2.map((f) => f.path), rows(0, 3));
      expect(third).toMatchObject({ status: "committed", rows: 0, removed: f2.length });
      expect(yield* live()).toEqual([]);
      const md = (yield* app.catalogTable())!.metadata;
      expect(md.snapshots.at(-1).summary).toMatchObject({ operation: "overwrite", "total-records": "0" });
      expect(md.snapshots[0].summary["wh.as_of_seq"]).toBe("1");
      // Nothing to remove, nothing to add: no commit.
      expect((yield* app.overwrite([], rows(0, 4))).status).toBe("already-committed");
      expect((yield* app.catalogTable())!.metadata.snapshots.length).toBe(3);
      // No unreferenced manifests left behind by the empty overwrites.
      const manifests = [...store.objects.keys()].filter((k) => k.endsWith("-m0.avro"));
      expect(manifests.length).toBe(2); // the two non-empty overwrites' manifests
    }),
  );
});
