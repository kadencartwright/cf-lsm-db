/**
 * Iceberg layout compaction, orchestrated from TypeScript (Worker/DO-safe):
 * plan which partitions have accumulated small files, have lake-compute (Rust)
 * read + sort + write their replacement, then commit an Iceberg `replace`
 * snapshot through the appender. Data never passes through this code.
 *
 * Only small files are rewritten (records < `smallFileRecords`): already
 * compacted files stay, so repeated runs on a partition that keeps receiving
 * exports cost only the new small files.
 */
import { Effect } from "effect";
import type { LakeCompute } from "./compute.ts";
import { LakeError, type LakeIoError } from "./errors.ts";
import type { IcebergAppender } from "./iceberg.ts";

export interface CompactionOptions {
  /** Sort keys inside each partition (clustering). */
  sortBy: string[];
  /** A partition qualifies once it has at least this many small files. Default 8. */
  minFiles?: number;
  /** Files with fewer records are "small". Default maxRowsPerFile / 2. */
  smallFileRecords?: number;
  maxRowsPerFile?: number;
  rowGroupRows?: number;
  zstdLevel?: number;
  /** At most this many partitions per run (bounds one DO invocation). Default 8. */
  maxPartitions?: number;
}

export interface PartitionPlan {
  partition: Record<string, unknown>;
  dir: string;
  paths: string[];
  sizes: number[];
  records: number;
}

export interface CompactionRun {
  planned: number;
  partitions: { dir: string; filesIn: number; filesOut: number; records: number; serviceMs: number; commit: string; error?: string }[];
  ms: number;
}

/** Partition directory under <table>/data for the identity/day transforms the appender writes. */
function partitionDir(spec: { fields: { name: string; transform: string }[] }, partition: Record<string, unknown>) {
  return spec.fields
    .map((f) => {
      const v = partition[f.name];
      return `${f.name}=${f.transform === "day" && v !== null && v !== undefined ? new Date(Number(v) * 86_400_000).toISOString().slice(0, 10) : String(v)}`;
    })
    .join("/");
}

export function planCompaction(appender: IcebergAppender, o: CompactionOptions): Effect.Effect<{ md: any; plans: PartitionPlan[] }, LakeIoError> {
  return Effect.gen(function* () {
    const loaded = yield* appender.catalogTable();
    if (!loaded) return { md: null, plans: [] };
    const md = loaded.metadata;
    const spec = md["partition-specs"].find((s: any) => s["spec-id"] === md["default-spec-id"]);
    const maxRows = o.maxRowsPerFile ?? 100_000;
    const small = o.smallFileRecords ?? Math.floor(maxRows / 2);
    const byPart = new Map<string, PartitionPlan>();
    for (const f of yield* appender.liveFiles(md)) {
      if (f.records >= small) continue;
      const k = JSON.stringify(f.partition);
      const p = byPart.get(k) ?? { partition: f.partition, dir: partitionDir(spec, f.partition), paths: [], sizes: [], records: 0 };
      p.paths.push(f.path);
      p.sizes.push(f.bytes);
      p.records += f.records;
      byPart.set(k, p);
    }
    const plans = [...byPart.values()].filter((p) => p.paths.length >= (o.minFiles ?? 8)).sort((a, b) => b.paths.length - a.paths.length);
    return { md, plans: plans.slice(0, o.maxPartitions ?? 8) };
  });
}

/** Plan, rewrite (lake-compute) and commit, one partition at a time. Failures are per partition. */
export function compactTable(appender: IcebergAppender, compute: LakeCompute, o: CompactionOptions): Effect.Effect<CompactionRun, LakeIoError> {
  return Effect.gen(function* () {
    const t0 = Date.now();
    const { md, plans } = yield* planCompaction(appender, o);
    const run: CompactionRun = { planned: plans.length, partitions: [], ms: 0 };
    if (!md) return run;
    const schema = md.schemas.find((s: any) => s["schema-id"] === md["current-schema-id"]);
    for (const p of plans) {
      const one = Effect.gen(function* () {
        const r = yield* compute.rewrite({
          inputPaths: p.paths,
          inputSizes: p.sizes,
          outputDir: `${md.location}/data/${p.dir}`,
          schema,
          sortBy: o.sortBy,
          rowGroupRows: o.rowGroupRows ?? 16_384,
          maxRowsPerFile: o.maxRowsPerFile ?? 100_000,
          zstdLevel: o.zstdLevel ?? 3,
        });
        if (r.rowsOut !== p.records) return yield* new LakeError({ message: `rewrite returned ${r.rowsOut} rows for ${p.records} input records` });
        const c = yield* appender.rewrite(p.paths, { prebuilt: r.files, partition: p.partition });
        return { dir: p.dir, filesIn: p.paths.length, filesOut: r.files.length, records: r.rowsOut, serviceMs: Math.round(r.ms), commit: c.status };
      });
      // A failed partition's written files (if any) are unreferenced: orphan cleanup removes them after its grace.
      const res = yield* Effect.result(one);
      run.partitions.push(res._tag === "Success" ? res.success : { dir: p.dir, filesIn: p.paths.length, filesOut: 0, records: 0, serviceMs: 0, commit: "failed", error: `${res.failure._tag}: ${res.failure.message}`.slice(0, 500) });
    }
    run.ms = Date.now() - t0;
    return run;
  });
}
