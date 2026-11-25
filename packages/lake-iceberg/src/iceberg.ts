/**
 * TypeScript Iceberg v2 appender: rows → partitioned Parquet data files →
 * Avro manifest → Avro manifest list (carrying the parent's manifests) →
 * `add-snapshot` commit through an Iceberg REST catalog. Platform agnostic:
 * object I/O through ObjectStore, catalog through fetch.
 *
 * Exactly-once (the export contract): commits carry `slate.shard`,
 * `slate.seq_from`, `slate.seq_to`. Before writing, the appender reads the
 * shard watermark (`slate.export.shard.<n>`) and returns already-committed
 * when the range is covered; the slate catalog's server-side guard rejects any
 * duplicate that races past that check. Retries after a conflicting commit
 * reuse the data files and manifest (entries inherit snapshot id/sequence
 * number from the manifest list) and only rebuild the manifest list.
 */
import { type ObjectStoreShape, randomId } from "@slate/lsm-r2-db";
import { Effect } from "effect";
import { LakeError, type LakeIoError } from "./errors.ts";
import { readAvroFile, writeAvroFile } from "./avro.ts";
import { type CellValue, type ColumnSpec, type ColumnType, type ParquetWriterFn, writeParquet } from "./parquet.ts";
import type { RestCatalogClient } from "./rest.ts";
import type { ComputeDataFile } from "./compute.ts";

type Json = any;

// ---- Iceberg v2 Avro schemas (field ids from the Iceberg spec) ----
const kv = (name: string, keyId: number, valueId: number, valueType: string, fieldId: number, field: string) => ({
  name: field,
  type: ["null", { type: "array", logicalType: "map", items: { type: "record", name, fields: [{ name: "key", type: "int", "field-id": keyId }, { name: "value", type: valueType, "field-id": valueId }] } }],
  default: null,
  "field-id": fieldId,
});
function manifestEntrySchema(partitionFields: { name: string; fieldId: number; type: string }[]) {
  return {
    type: "record",
    name: "manifest_entry",
    fields: [
      { name: "status", type: "int", "field-id": 0 },
      { name: "snapshot_id", type: ["null", "long"], default: null, "field-id": 1 },
      { name: "sequence_number", type: ["null", "long"], default: null, "field-id": 3 },
      { name: "file_sequence_number", type: ["null", "long"], default: null, "field-id": 4 },
      {
        name: "data_file",
        "field-id": 2,
        type: {
          type: "record",
          name: "r2",
          fields: [
            { name: "content", type: "int", "field-id": 134 },
            { name: "file_path", type: "string", "field-id": 100 },
            { name: "file_format", type: "string", "field-id": 101 },
            { name: "partition", "field-id": 102, type: { type: "record", name: "r102", fields: partitionFields.map((p) => ({ name: p.name, type: ["null", p.type], default: null, "field-id": p.fieldId })) } },
            { name: "record_count", type: "long", "field-id": 103 },
            { name: "file_size_in_bytes", type: "long", "field-id": 104 },
            kv("k117_v118", 117, 118, "long", 108, "column_sizes"),
            kv("k119_v120", 119, 120, "long", 109, "value_counts"),
            kv("k121_v122", 121, 122, "long", 110, "null_value_counts"),
            kv("k138_v139", 138, 139, "long", 137, "nan_value_counts"),
            kv("k126_v127", 126, 127, "bytes", 125, "lower_bounds"),
            kv("k129_v130", 129, 130, "bytes", 128, "upper_bounds"),
            { name: "key_metadata", type: ["null", "bytes"], default: null, "field-id": 131 },
            { name: "split_offsets", type: ["null", { type: "array", items: "long", "element-id": 133 }], default: null, "field-id": 132 },
            { name: "equality_ids", type: ["null", { type: "array", items: "int", "element-id": 136 }], default: null, "field-id": 135 },
            { name: "sort_order_id", type: ["null", "int"], default: null, "field-id": 140 },
          ],
        },
      },
    ],
  };
}
const MANIFEST_FILE_SCHEMA = {
  type: "record",
  name: "manifest_file",
  fields: [
    { name: "manifest_path", type: "string", "field-id": 500 },
    { name: "manifest_length", type: "long", "field-id": 501 },
    { name: "partition_spec_id", type: "int", "field-id": 502 },
    { name: "content", type: "int", "field-id": 517 },
    { name: "sequence_number", type: "long", "field-id": 515 },
    { name: "min_sequence_number", type: "long", "field-id": 516 },
    { name: "added_snapshot_id", type: "long", "field-id": 503 },
    { name: "added_files_count", type: "int", "field-id": 504 },
    { name: "existing_files_count", type: "int", "field-id": 505 },
    { name: "deleted_files_count", type: "int", "field-id": 506 },
    { name: "added_rows_count", type: "long", "field-id": 512 },
    { name: "existing_rows_count", type: "long", "field-id": 513 },
    { name: "deleted_rows_count", type: "long", "field-id": 514 },
    {
      name: "partitions",
      type: ["null", { type: "array", "element-id": 508, items: { type: "record", name: "r508", fields: [{ name: "contains_null", type: "boolean", "field-id": 509 }, { name: "contains_nan", type: ["null", "boolean"], default: null, "field-id": 518 }, { name: "lower_bound", type: ["null", "bytes"], default: null, "field-id": 510 }, { name: "upper_bound", type: ["null", "bytes"], default: null, "field-id": 511 }] } }],
      default: null,
      "field-id": 507,
    },
    { name: "key_metadata", type: ["null", "bytes"], default: null, "field-id": 519 },
  ],
};

/** Re-key a decoded record by the field ids of the schema it was written with (writers name fields differently). */
function byFieldId(schema: Json, rec: Json): Map<number, unknown> {
  const m = new Map<number, unknown>();
  for (const f of schema.fields) m.set(f["field-id"], rec[f.name]);
  return m;
}

// ---- type mapping ----
function columnType(t: Json): ColumnType {
  if (t === "string") return "string";
  if (t === "int") return "int32";
  if (t === "long") return "int64";
  if (t === "timestamptz") return "timestamptz";
  throw new Error(`unsupported Iceberg column type for the TS writer: ${JSON.stringify(t)}`);
}
const DAY_US = 86_400_000_000n;
/** The table's schema/spec as writer columns; unsupported types or transforms fail with LakeError. */
const layoutOf = (md: Json) => Effect.try({ try: () => tableLayout(md), catch: (e) => new LakeError({ message: String((e as Error).message ?? e) }) });
function boundBytes(t: ColumnType, v: CellValue): Uint8Array | null {
  if (v === null) return null;
  if (t === "string") {
    const b = new TextEncoder().encode(v as string);
    return b.length <= 16 ? b : null; // only exact (untruncated) string bounds
  }
  const dv = new DataView(new ArrayBuffer(t === "int32" ? 4 : 8));
  if (t === "int32") dv.setInt32(0, Number(v), true);
  else dv.setBigInt64(0, BigInt(v as number | bigint), true);
  return new Uint8Array(dv.buffer);
}
const int4 = (n: number) => {
  const dv = new DataView(new ArrayBuffer(4));
  dv.setInt32(0, n, true);
  return new Uint8Array(dv.buffer);
};

/** Schema, partition spec, writer columns and partition fields of the table's current layout. */
function tableLayout(md: Json) {
  const schema = md.schemas.find((s: Json) => s["schema-id"] === md["current-schema-id"]);
  const spec = md["partition-specs"].find((s: Json) => s["spec-id"] === md["default-spec-id"]);
  const cols: ColumnSpec[] = schema.fields.map((f: Json) => ({ name: f.name, type: columnType(f.type), required: !!f.required, fieldId: f.id }));
  const pfields = spec.fields.map((f: Json) => {
    const src = schema.fields.find((x: Json) => x.id === f["source-id"]);
    if (f.transform !== "day" && f.transform !== "identity") throw new Error(`unsupported partition transform ${f.transform}`);
    return { name: f.name, fieldId: f["field-id"], transform: f.transform, src: cols.find((c) => c.fieldId === src.id)!, type: f.transform === "day" ? "int" : src.type === "string" ? "string" : src.type === "long" ? "long" : "int" };
  });
  return { schema, spec, cols, pfields };
}

export interface AppendOptions {
  /** e.g. { "slate.shard": "0", "slate.seq_from": "1", "slate.seq_to": "50" } */
  snapshotProperties?: Record<string, string>;
  /** Sort rows within each partition by these column names before writing. */
  sortBy?: string[];
  rowGroupRows?: number;
  maxRowsPerFile?: number;
  maxAttempts?: number;
  /** Parquet writer (default: the TypeScript writer with gzip; see wasmWriter for Rust→wasm + zstd). */
  writer?: ParquetWriterFn;
  /** Abort (and delete written files) if the commit is not done within this (must stay below the file-cleanup grace). */
  maxCommitAgeMs?: number;
}
export interface AppendResult {
  status: "committed" | "already-committed";
  snapshotId: string | null;
  files: number;
  rows: number;
  bytes: number;
  attempts: number;
  ms: number;
}

export class IcebergAppender {
  constructor(
    private readonly store: ObjectStoreShape,
    /** Map a table location URI (s3://bucket/...) to an object key in `store`. */
    private readonly keyFor: (uri: string) => string,
    private readonly catalog: RestCatalogClient,
    readonly ns: string,
    readonly table: string,
  ) {}

  /** Current table (metadata-location + metadata), or null. */
  catalogTable() {
    return this.catalog.loadTable(this.ns, this.table);
  }

  private watermark(md: Json, shard: string | undefined) {
    if (shard === undefined) return null;
    const p = md.properties?.[`slate.export.shard.${shard}`];
    if (p !== undefined) return Number(p);
    let last = 0; // fallback for tables not managed by the slate catalog
    for (const s of md.snapshots ?? []) if (s.summary?.["slate.shard"] === shard) last = Math.max(last, Number(s.summary["slate.seq_to"]));
    return last;
  }

  /** columns: Iceberg column name → values (one entry per row). */
  append(columns: Record<string, CellValue[]>, o: AppendOptions = {}): Effect.Effect<AppendResult, LakeIoError> {
    return Effect.gen({ self: this }, function* () {
      const t0 = Date.now();
      const props = o.snapshotProperties ?? {};
      const shard = props["slate.shard"];
      const seqTo = props["slate.seq_to"] ? Number(props["slate.seq_to"]) : undefined;
      let loaded = yield* this.catalog.loadTable(this.ns, this.table);
      if (!loaded) return yield* new LakeError({ message: `table ${this.ns}.${this.table} does not exist` });
      let md = loaded.metadata;
      const already = (m: Json) => seqTo !== undefined && (this.watermark(m, shard) ?? 0) >= seqTo;
      if (already(md)) return { status: "already-committed", snapshotId: String(md["current-snapshot-id"]), files: 0, rows: 0, bytes: 0, attempts: 1, ms: Date.now() - t0 };

      const { entries, bytesTotal, groups, schema, spec, manifestPath, manifest, pSummary, rowsAdded } = yield* this.writeFiles(md, columns, o);
      // ---- manifest list + commit (retry on conflicts; rebuild only the list) ----
      const created: string[] = [manifestPath, ...entries.map((e) => e.data_file.file_path)];
      for (let attempt = 1; attempt <= (o.maxAttempts ?? 10); attempt++) {
        // Files older than the cleanup grace could be collected as orphans: never commit them.
        if (Date.now() - t0 > (o.maxCommitAgeMs ?? 30 * 60_000)) {
          yield* this.cleanup(created);
          return yield* new LakeError({ message: `append to ${this.ns}.${this.table} took longer than maxCommitAgeMs; files discarded (retry the export)` });
        }
        const parentId = md["current-snapshot-id"] ?? null;
        const parent = parentId === null ? null : md.snapshots.find((s: Json) => s["snapshot-id"] === parentId);
        const seq = md["last-sequence-number"] + 1;
        const snapshotId = Math.floor(Math.random() * 2 ** 52) + 1;
        const existing: Json[] = [];
        if (parent?.["manifest-list"]) {
          const b = yield* this.store.get(this.keyFor(parent["manifest-list"]));
          if (!b) return yield* new LakeError({ message: `parent manifest list missing: ${parent["manifest-list"]}` });
          const ml = yield* readAvroFile(b);
          for (const r of ml.records) {
            const m = byFieldId(ml.schema, r);
            existing.push({
              manifest_path: m.get(500), manifest_length: m.get(501), partition_spec_id: m.get(502), content: m.get(517) ?? 0,
              sequence_number: m.get(515) ?? 0, min_sequence_number: m.get(516) ?? 0, added_snapshot_id: m.get(503),
              added_files_count: m.get(504) ?? 0, existing_files_count: m.get(505) ?? 0, deleted_files_count: m.get(506) ?? 0,
              added_rows_count: m.get(512) ?? 0, existing_rows_count: m.get(513) ?? 0, deleted_rows_count: m.get(514) ?? 0,
              partitions: m.get(507) ?? null, key_metadata: m.get(519) ?? null,
            });
          }
        }
        const ours = {
          manifest_path: manifestPath, manifest_length: manifest.length, partition_spec_id: spec["spec-id"], content: 0,
          sequence_number: seq, min_sequence_number: seq, added_snapshot_id: snapshotId,
          added_files_count: entries.length, existing_files_count: 0, deleted_files_count: 0,
          added_rows_count: rowsAdded, existing_rows_count: 0, deleted_rows_count: 0, partitions: pSummary, key_metadata: null,
        };
        const listPath = `${md.location}/metadata/snap-${snapshotId}-${attempt}-${crypto.randomUUID()}.avro`;
        yield* this.store.put(this.keyFor(listPath), writeAvroFile(MANIFEST_FILE_SCHEMA, [ours, ...existing], { "snapshot-id": String(snapshotId), "parent-snapshot-id": String(parentId ?? "null"), "sequence-number": String(seq), "format-version": "2" }));
        created.push(listPath);
        const ps = parent?.summary ?? {};
        const tot = (k: string, add: number) => String(Number(ps[k] ?? 0) + add);
        const snapshot = {
          "snapshot-id": snapshotId,
          ...(parentId !== null ? { "parent-snapshot-id": parentId } : {}),
          "sequence-number": seq,
          "timestamp-ms": Date.now(),
          "manifest-list": listPath,
          "schema-id": schema["schema-id"],
          summary: {
            operation: "append", "added-data-files": String(entries.length), "added-records": String(rowsAdded), "added-files-size": String(bytesTotal),
            "changed-partition-count": String(groups.size), "total-data-files": tot("total-data-files", entries.length), "total-records": tot("total-records", rowsAdded),
            "total-files-size": tot("total-files-size", bytesTotal), "total-delete-files": "0", "total-position-deletes": "0", "total-equality-deletes": "0", ...props,
          },
        };
        const r = yield* this.catalog.commitTable(this.ns, this.table, {
          requirements: [{ type: "assert-ref-snapshot-id", ref: "main", "snapshot-id": parentId }],
          updates: [{ action: "add-snapshot", snapshot }, { action: "set-snapshot-ref", "ref-name": "main", type: "branch", "snapshot-id": snapshotId }],
        });
        if (r.status === 200) return { status: "committed", snapshotId: String(snapshotId), files: entries.length, rows: rowsAdded, bytes: bytesTotal, attempts: attempt, ms: Date.now() - t0 };
        const msg = String(r.json?.error?.message ?? "");
        if (r.status === 409 && msg.includes("already committed")) {
          yield* this.cleanup(created);
          return { status: "already-committed", snapshotId: null, files: 0, rows: 0, bytes: 0, attempts: attempt, ms: Date.now() - t0 };
        }
        if (r.status !== 409) return yield* new LakeError({ message: `commit failed: ${r.status} ${JSON.stringify(r.json)}` });
        // Lost a race: reload; if the range landed meanwhile we are done, else rebuild the list on the new head.
        yield* this.cleanup([listPath]);
        created.pop();
        loaded = (yield* this.catalog.loadTable(this.ns, this.table))!;
        md = loaded.metadata;
        if (already(md)) {
          yield* this.cleanup(created);
          return { status: "already-committed", snapshotId: String(md["current-snapshot-id"]), files: 0, rows: 0, bytes: 0, attempts: attempt, ms: Date.now() - t0 };
        }
        yield* Effect.sleep(20 * attempt);
      }
      return yield* new LakeError({ message: `append to ${this.ns}.${this.table} gave up after ${o.maxAttempts ?? 10} conflicting attempts` });
    });
  }


  /** Write partitioned, sorted Parquet data files and one ADDED manifest for them. */
  writeFiles(md: Json, columns: Record<string, CellValue[]>, o: Omit<AppendOptions, "snapshotProperties"> = {}) {
    return Effect.gen({ self: this }, function* () {
      const { schema, spec, cols, pfields } = yield* layoutOf(md);
      const rows = columns[cols[0]!.name]!.length;
      for (const c of cols) if ((columns[c.name] ?? []).length !== rows && !(columns[c.name] === undefined && !c.required)) return yield* new LakeError({ message: `column ${c.name} has ${columns[c.name]?.length} values, expected ${rows}` });
      const get = (c: ColumnSpec, i: number) => columns[c.name]?.[i] ?? null;

      // ---- partition (identity / day transforms) ----
      const partValue = (i: number) =>
        pfields.map((p: Json) => {
          const v = get(p.src, i);
          if (v === null) return null;
          return p.transform === "day" ? Number(BigInt(v as number | bigint) / DAY_US) : v;
        });
      const groups = new Map<string, number[]>();
      for (let i = 0; i < rows; i++) {
        const k = JSON.stringify(partValue(i));
        let g = groups.get(k);
        if (!g) groups.set(k, (g = []));
        g.push(i);
      }
      const sortCols = (o.sortBy ?? []).map((n) => cols.find((c) => c.name === n)!).filter(Boolean);

      // ---- data files ----
      const entries: Json[] = [];
      let bytesTotal = 0;
      const maxRows = o.maxRowsPerFile ?? 1_000_000;
      for (const [pk, idx] of groups) {
        if (sortCols.length)
          idx.sort((a, b) => {
            for (const c of sortCols) {
              const x = get(c, a);
              const y = get(c, b);
              if (x === y) continue;
              if (x === null) return -1;
              if (y === null) return 1;
              return x < y ? -1 : 1;
            }
            return a - b;
          });
        const pv = JSON.parse(pk);
        for (let s = 0; s < idx.length; s += maxRows) {
          const part = idx.slice(s, s + maxRows);
          const data = cols.map((c) => part.map((i) => get(c, i)));
          const f = yield* (o.writer ?? writeParquet)(cols, data, { rowGroupRows: o.rowGroupRows ?? 16_384, codec: "gzip" });
          const dir = pfields.map((p: Json, j: number) => `${p.name}=${p.transform === "day" && pv[j] !== null ? new Date(pv[j] * 86_400_000).toISOString().slice(0, 10) : pv[j]}`).join("/");
          const path = `${md.location}/data/${dir ? dir + "/" : ""}${crypto.randomUUID()}.parquet`;
          yield* this.store.put(this.keyFor(path), f.bytes);
          bytesTotal += f.bytes.length;
          const map = (pick: (c: (typeof f.columns)[number], spec: ColumnSpec) => unknown) =>
            f.columns.map((c, j) => ({ key: c.fieldId, value: pick(c, cols[j]!) })).filter((e) => e.value !== null && e.value !== undefined);
          entries.push({
            status: 1,
            snapshot_id: null,
            sequence_number: null,
            file_sequence_number: null,
            data_file: {
              content: 0,
              file_path: path,
              file_format: "PARQUET",
              partition: Object.fromEntries(pfields.map((p: Json, j: number) => [p.name, pv[j]])),
              record_count: f.rows,
              file_size_in_bytes: f.bytes.length,
              column_sizes: map((c) => (c.bytes > 0 ? c.bytes : null)),
              value_counts: map((c) => c.values),
              null_value_counts: map((c) => c.nulls),
              nan_value_counts: null,
              lower_bounds: map((c, sp) => boundBytes(sp.type, c.min)),
              upper_bounds: map((c, sp) => boundBytes(sp.type, c.max)),
              key_metadata: null,
              split_offsets: f.splitOffsets.length ? f.splitOffsets : null,
              equality_ids: null,
              sort_order_id: null,
            },
          });
        }
      }

      const m = yield* this.writeAddedManifest(md, entries);
      return { entries, bytesTotal, groups, schema, spec, pfields, ...m };
    });
  }

  /**
   * Data-file entries for files written elsewhere (e.g. by slate-lake-compute):
   * all files belong to one partition (`partition`, keyed by partition field name).
   */
  manifestForFiles(md: Json, files: ComputeDataFile[], partition: Record<string, unknown>) {
    return Effect.gen({ self: this }, function* () {
      const { schema, spec, pfields } = yield* layoutOf(md);
      const kv = (pick: (c: ComputeDataFile["columns"][number]) => unknown) => (f: ComputeDataFile) =>
        f.columns.map((c) => ({ key: c.fieldId, value: pick(c) })).filter((e) => e.value !== null && e.value !== undefined);
      for (const f of files) if (!f.path.startsWith(`${md.location}/data/`)) return yield* new LakeError({ message: `file ${f.path} is outside the table's data location` });
      const entries: Json[] = files.map((f) => ({
        status: 1, snapshot_id: null, sequence_number: null, file_sequence_number: null,
        data_file: {
          content: 0, file_path: f.path, file_format: "PARQUET",
          partition: Object.fromEntries(pfields.map((p: Json) => [p.name, partition[p.name] ?? null])),
          record_count: f.records, file_size_in_bytes: f.bytes,
          column_sizes: kv((c) => (c.size > 0 ? c.size : null))(f), value_counts: kv((c) => c.values)(f), null_value_counts: kv((c) => c.nulls)(f), nan_value_counts: null,
          lower_bounds: kv((c) => c.lower)(f), upper_bounds: kv((c) => c.upper)(f),
          key_metadata: null, split_offsets: f.splitOffsets.length ? f.splitOffsets : null, equality_ids: null, sort_order_id: null,
        },
      }));
      const m = yield* this.writeAddedManifest(md, entries);
      return { entries, bytesTotal: files.reduce((a, f) => a + f.bytes, 0), schema, spec, pfields, ...m };
    });
  }

  private writeAddedManifest(md: Json, entries: Json[]) {
    return Effect.gen({ self: this }, function* () {
      const { schema, spec, pfields } = yield* layoutOf(md);
      // ---- manifest (entries inherit snapshot id + sequence number) ----
      const manifestPath = `${md.location}/metadata/${crypto.randomUUID()}-m0.avro`;
      const partitionSchema = pfields.map((p: Json) => ({ name: p.name, fieldId: p.fieldId, type: p.type }));
      const manifest = writeAvroFile(manifestEntrySchema(partitionSchema), entries, {
        schema: JSON.stringify(schema),
        "schema-id": String(schema["schema-id"]),
        "partition-spec": JSON.stringify(spec.fields),
        "partition-spec-id": String(spec["spec-id"]),
        "format-version": "2",
        content: "data",
      });
      yield* this.store.put(this.keyFor(manifestPath), manifest);
      const pSummary = pfields.map((p: Json, j: number) => {
        const vals = entries.map((e) => e.data_file.partition[p.name] as number | null).filter((v): v is number => v !== null);
        const nulls = vals.length < entries.length;
        if (p.type !== "int" || !vals.length) return { contains_null: nulls, contains_nan: false, lower_bound: null, upper_bound: null };
        return { contains_null: nulls, contains_nan: false, lower_bound: int4(Math.min(...vals)), upper_bound: int4(Math.max(...vals)) };
      });
      const rowsAdded = entries.reduce((a, e) => a + e.data_file.record_count, 0);

      return { manifestPath, manifest, pSummary, rowsAdded };
    });
  }

  /** Live data files of the current snapshot (path, partition, counts), from its manifests. */
  liveFiles(md: Json): Effect.Effect<{ path: string; partition: Record<string, unknown>; records: number; bytes: number; lower: Map<number, Uint8Array>; upper: Map<number, Uint8Array> }[], LakeIoError> {
    return Effect.gen({ self: this }, function* () {
      const cur = md.snapshots?.find((s: Json) => s["snapshot-id"] === md["current-snapshot-id"]);
      if (!cur?.["manifest-list"]) return [];
      const ml = yield* readAvroFile((yield* this.store.get(this.keyFor(cur["manifest-list"])))!);
      const out = [];
      for (const r of ml.records) {
        const mp = String(byFieldId(ml.schema, r).get(500));
        const mf = yield* readAvroFile((yield* this.store.get(this.keyFor(mp)))!);
        const dfSchema = (mf.schema as Json).fields.find((f: Json) => f["field-id"] === 2).type;
        for (const e of mf.records) {
          const m = byFieldId(mf.schema, e);
          if (m.get(0) === 2) continue;
          const df = byFieldId(dfSchema, m.get(2));
          const kvMap = (x: unknown) => new Map(((x as { key: number; value: Uint8Array }[] | null) ?? []).map((y) => [y.key, y.value]));
          out.push({ path: String(df.get(100)), partition: df.get(102) as Record<string, unknown>, records: Number(df.get(103)), bytes: Number(df.get(104)), lower: kvMap(df.get(125)), upper: kvMap(df.get(128)) });
        }
      }
      return out;
    });
  }

  /**
   * Analytics compaction / clustering: atomically replace `removePaths` with the
   * rows in `columns` (written as new, sorted, right-sized files). Commits an
   * Iceberg `replace` snapshot: affected manifests are rewritten with the removed
   * files as DELETED and the rest as EXISTING (explicit snapshot ids and sequence
   * numbers); untouched manifests are carried over. Guarded by
   * assert-ref-snapshot-id(main): a concurrent append makes it rebuild the
   * manifest list and retry; a concurrent rewrite of the same files aborts.
   * Old files are NOT deleted here: snapshot expiry + removeUnreachableFiles do that.
   */
  rewrite(
    removePaths: string[],
    input: Record<string, CellValue[]> | { prebuilt: ComputeDataFile[]; partition: Record<string, unknown> },
    o: Omit<AppendOptions, "snapshotProperties"> & { mode?: "replace" | "overwrite"; snapshotProperties?: Record<string, string> } = {},
  ): Effect.Effect<AppendResult & { removed: number }, LakeIoError> {
    const overwrite = o.mode === "overwrite";
    return Effect.gen({ self: this }, function* () {
      const t0 = Date.now();
      let md = (yield* this.catalog.loadTable(this.ns, this.table))!.metadata;
      const w = "prebuilt" in input && Array.isArray(input.prebuilt) ? yield* this.manifestForFiles(md, input.prebuilt as ComputeDataFile[], input.partition as Record<string, unknown>) : yield* this.writeFiles(md, input as Record<string, CellValue[]>, o);
      const created: string[] = [w.manifestPath, ...w.entries.map((e) => e.data_file.file_path)];
      const remove = new Set(removePaths);
      for (let attempt = 1; attempt <= (o.maxAttempts ?? 10); attempt++) {
        const parentId = md["current-snapshot-id"] ?? null;
        const parent = parentId === null ? null : md.snapshots.find((x: Json) => x["snapshot-id"] === parentId);
        const seq = md["last-sequence-number"] + 1;
        const snapshotId = Math.floor(Math.random() * 2 ** 52) + 1;
        const ml = parent?.["manifest-list"] ? yield* readAvroFile((yield* this.store.get(this.keyFor(parent["manifest-list"])))!) : { schema: null, meta: {}, records: [] as Json[] };
        const listEntries: Json[] = [];
        let found = 0;
        let removedRows = 0;
        let removedBytes = 0;
        for (const r of ml.records) {
          const m = byFieldId(ml.schema, r);
          const mp = String(m.get(500));
          const mf = yield* readAvroFile((yield* this.store.get(this.keyFor(mp)))!);
          const names = new Map<number, string>((mf.schema as Json).fields.map((f: Json) => [f["field-id"], f.name]));
          const dfSchema = (mf.schema as Json).fields.find((f: Json) => f["field-id"] === 2).type;
          const pathName = dfSchema.fields.find((f: Json) => f["field-id"] === 100).name;
          const hits = mf.records.filter((e) => (e as Json)[names.get(0)!] !== 2 && remove.has(String((e as Json)[names.get(2)!][pathName])));
          const listEntry = {
            manifest_path: mp, manifest_length: m.get(501), partition_spec_id: m.get(502), content: m.get(517) ?? 0,
            sequence_number: m.get(515) ?? 0, min_sequence_number: m.get(516) ?? 0, added_snapshot_id: m.get(503),
            added_files_count: m.get(504) ?? 0, existing_files_count: m.get(505) ?? 0, deleted_files_count: m.get(506) ?? 0,
            added_rows_count: m.get(512) ?? 0, existing_rows_count: m.get(513) ?? 0, deleted_rows_count: m.get(514) ?? 0,
            partitions: m.get(507) ?? null, key_metadata: m.get(519) ?? null,
          };
          if (!hits.length) {
            listEntries.push(listEntry);
            continue;
          }
          // Rewrite this manifest: removed → DELETED, others → EXISTING, inherited fields made explicit.
          let existing = 0;
          let existingRows = 0;
          let deleted = 0;
          let deletedRows = 0;
          const recs = mf.records.flatMap((e0) => {
            const e = { ...(e0 as Json) };
            const st = e[names.get(0)!];
            if (st === 2) return []; // drop older DELETED markers
            const df = e[names.get(2)!];
            const rc = Number(df[dfSchema.fields.find((f: Json) => f["field-id"] === 103).name]);
            e[names.get(1)!] = e[names.get(1)!] ?? listEntry.added_snapshot_id;
            e[names.get(3)!] = e[names.get(3)!] ?? listEntry.sequence_number;
            if (names.has(4)) e[names.get(4)!] = e[names.get(4)!] ?? listEntry.sequence_number;
            if (remove.has(String(df[pathName]))) {
              found++;
              deleted++;
              deletedRows += rc;
              removedRows += rc;
              removedBytes += Number(df[dfSchema.fields.find((f: Json) => f["field-id"] === 104).name]);
              e[names.get(0)!] = 2;
              e[names.get(1)!] = snapshotId;
            } else {
              existing++;
              existingRows += rc;
              e[names.get(0)!] = 0;
            }
            return [e];
          });
          const newPath = `${md.location}/metadata/${crypto.randomUUID()}-r${attempt}.avro`;
          const bytes = writeAvroFile(mf.schema, recs, mf.meta);
          yield* this.store.put(this.keyFor(newPath), bytes);
          created.push(newPath);
          listEntries.push({
            ...listEntry, manifest_path: newPath, manifest_length: bytes.length, sequence_number: seq, added_snapshot_id: snapshotId,
            added_files_count: 0, existing_files_count: existing, deleted_files_count: deleted, added_rows_count: 0, existing_rows_count: existingRows, deleted_rows_count: deletedRows,
          });
        }
        if (found !== remove.size) {
          yield* this.cleanup(created);
          return yield* new LakeError({ message: `rewrite aborted: ${remove.size - found} of the files to replace are no longer live (concurrent rewrite?)` });
        }
        const ours = {
          manifest_path: w.manifestPath, manifest_length: w.manifest.length, partition_spec_id: w.spec["spec-id"], content: 0,
          sequence_number: seq, min_sequence_number: seq, added_snapshot_id: snapshotId,
          added_files_count: w.entries.length, existing_files_count: 0, deleted_files_count: 0,
          added_rows_count: w.rowsAdded, existing_rows_count: 0, deleted_rows_count: 0, partitions: w.pSummary, key_metadata: null,
        };
        if (overwrite && !w.entries.length && !remove.size) {
          yield* this.cleanup([w.manifestPath]); // the empty manifest is never referenced
          return { status: "already-committed", snapshotId: parentId === null ? null : String(parentId), files: 0, rows: 0, bytes: 0, attempts: attempt, ms: Date.now() - t0, removed: 0 } as const;
        }
        const listPath = `${md.location}/metadata/snap-${snapshotId}-r${attempt}-${crypto.randomUUID()}.avro`;
        // An overwrite that only removes files adds no manifest of its own.
        const list = w.entries.length ? [ours, ...listEntries] : listEntries;
        if (!w.entries.length && attempt === 1) yield* this.cleanup([w.manifestPath]);
        yield* this.store.put(this.keyFor(listPath), writeAvroFile(MANIFEST_FILE_SCHEMA, list, { "snapshot-id": String(snapshotId), "parent-snapshot-id": String(parentId ?? "null"), "sequence-number": String(seq), "format-version": "2" }));
        created.push(listPath);
        const ps = parent?.summary ?? {};
        const tot = (k: string, d: number) => String(Number(ps[k] ?? 0) + d);
        const snapshot = {
          "snapshot-id": snapshotId, ...(parentId !== null ? { "parent-snapshot-id": parentId } : {}), "sequence-number": seq, "timestamp-ms": Date.now(), "manifest-list": listPath, "schema-id": w.schema["schema-id"],
          summary: {
            ...(o.snapshotProperties ?? {}),
            operation: overwrite ? "overwrite" : "replace", "added-data-files": String(w.entries.length), "deleted-data-files": String(remove.size), "added-records": String(w.rowsAdded), "deleted-records": String(removedRows),
            "added-files-size": String(w.bytesTotal), "removed-files-size": String(removedBytes), "total-data-files": tot("total-data-files", w.entries.length - remove.size),
            "total-records": tot("total-records", w.rowsAdded - removedRows), "total-files-size": tot("total-files-size", w.bytesTotal - removedBytes),
            "total-delete-files": "0", "total-position-deletes": "0", "total-equality-deletes": "0",
          },
        };
        if (!overwrite && w.rowsAdded !== removedRows) {
          yield* this.cleanup(created);
          return yield* new LakeError({ message: `rewrite would change the row count (${removedRows} → ${w.rowsAdded}); refusing` });
        }
        const r = yield* this.catalog.commitTable(this.ns, this.table, {
          requirements: [{ type: "assert-ref-snapshot-id", ref: "main", "snapshot-id": parentId }],
          updates: [{ action: "add-snapshot", snapshot }, { action: "set-snapshot-ref", "ref-name": "main", type: "branch", "snapshot-id": snapshotId }],
        });
        if (r.status === 200) return { status: "committed", snapshotId: String(snapshotId), files: w.entries.length, rows: w.rowsAdded, bytes: w.bytesTotal, attempts: attempt, ms: Date.now() - t0, removed: remove.size };
        if (r.status !== 409) return yield* new LakeError({ message: `rewrite commit failed: ${r.status} ${JSON.stringify(r.json)}` });
        yield* this.cleanup(created.splice(1 + w.entries.length));
        md = (yield* this.catalog.loadTable(this.ns, this.table))!.metadata;
      }
      return yield* new LakeError({ message: "rewrite gave up after conflicting attempts" });
    });
  }

  /**
   * Atomically replace `removePaths` with `columns` (an Iceberg `overwrite`):
   * the row count may change, `columns` may be empty (removal only), and the
   * table may have no snapshot yet. Used for projections that rebuild a
   * partition from a system of record. Same fencing and retries as `rewrite`.
   */
  overwrite(removePaths: string[], columns: Record<string, CellValue[]>, o: Omit<AppendOptions, "snapshotProperties"> & { snapshotProperties?: Record<string, string> } = {}) {
    return this.rewrite(removePaths, columns, { ...o, mode: "overwrite" });
  }

  /** Files of a losing attempt were never referenced by a committed snapshot: delete them. */
  private cleanup(paths: string[]) {
    // best effort; unreferenced files are harmless
    return Effect.ignore(this.store.delete(paths.map((p) => this.keyFor(p))));
  }
}

export { randomId };
