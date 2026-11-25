/**
 * Test-only stand-in for lake-compute's Query RPC: the same contract (named
 * sources = Parquet files ∪ JSON rows cast to an Iceberg schema, then setup
 * statements, then SQL) executed by DuckDB over an in-memory ObjectStore. Lets
 * the fresh-query orchestration be tested hermetically; the real service is
 * exercised end to end by `pnpm demo` and `pnpm lake compute-layout`.
 */
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DuckDBInstance } from "@duckdb/node-api";
import { ComputeError, type LakeCompute, type QueryResponse, type QuerySource } from "@slate/lake-iceberg";
import type { ObjectStoreShape } from "@slate/lsm-r2-db";
import { Effect } from "effect";

const duckType: Record<string, string> = { int: "INTEGER", long: "BIGINT", string: "VARCHAR", timestamptz: "TIMESTAMPTZ", timestamp: "TIMESTAMP", boolean: "BOOLEAN", double: "DOUBLE" };

export function duckCompute(store: ObjectStoreShape, keyFor: (uri: string) => string): LakeCompute & { calls: number } {
  const self = {
    calls: 0,
    rewrite: () => Effect.fail(new ComputeError({ grpcStatus: 12, message: "rewrite is not emulated" })),
    query: (sql: string, sources: QuerySource[], setup: string[] = []): Effect.Effect<QueryResponse, ComputeError> =>
      Effect.gen(function* () {
        // Fetch the Parquet inputs from the store first (Effect), then run DuckDB (Promise boundary).
        const files = new Map<string, Uint8Array>();
        for (const s of sources)
          for (const uri of s.parquetPaths ?? []) {
            const b = yield* store.get(keyFor(uri)).pipe(Effect.mapError((e) => new ComputeError({ grpcStatus: 5, message: e.message })));
            if (!b) return yield* new ComputeError({ grpcStatus: 5, message: `missing ${uri}` });
            files.set(uri, b);
          }
        return yield* Effect.promise(() => runDuck(sql, sources, setup, files));
      }),
  };
  const runDuck = async (sql: string, sources: QuerySource[], setup: string[], files: Map<string, Uint8Array>): Promise<QueryResponse> => {
      self.calls++;
      const t0 = performance.now();
      const dir = mkdtempSync(join(tmpdir(), "duckc-"));
      const c = await (await DuckDBInstance.create(":memory:")).connect();
      try {
        await c.run("SET TimeZone = 'UTC'");
        for (const s of sources) {
          const fields = (s.schema as { fields: { name: string; type: string }[] }).fields;
          const cast = (ts: boolean) => fields.map((f) => (f.type === "timestamptz" && ts ? `to_timestamp(${f.name} / 1000000.0) AS ${f.name}` : `CAST(${f.name} AS ${duckType[f.type]}) AS ${f.name}`)).join(", ");
          const parts: string[] = [];
          const paths: string[] = [];
          for (const [i, uri] of (s.parquetPaths ?? []).entries()) {
            const b = files.get(uri)!;
            const p = join(dir, `${s.name}-${i}.parquet`);
            writeFileSync(p, b);
            paths.push(`'${p}'`);
          }
          if (paths.length) parts.push(`SELECT ${cast(false)} FROM read_parquet([${paths.join(",")}])`);
          if (s.rows?.length) {
            const p = join(dir, `${s.name}.ndjson`);
            writeFileSync(p, s.rows.map((r) => JSON.stringify(r)).join("\n"));
            const cols = fields.map((f) => `${f.name}: '${f.type === "timestamptz" ? "BIGINT" : duckType[f.type]}'`).join(", ");
            parts.push(`SELECT ${cast(true)} FROM read_json('${p}', columns = {${cols}})`);
          }
          if (!parts.length) parts.push(`SELECT ${fields.map((f) => `NULL::${duckType[f.type]} AS ${f.name}`).join(", ")} WHERE false`);
          await c.run(`CREATE TABLE ${s.name} AS ${parts.join(" UNION ALL ")}`);
        }
        for (const st of setup) await c.run(st);
        const r = await c.runAndReadAll(sql);
        const columns = r.columnNames();
        const rows = r.getRows().map((row) => Object.fromEntries(row.map((v, i) => [columns[i], typeof v === "bigint" ? Number(v) : v])));
        const io = { getRequests: 0, getBytes: 0, putRequests: 0, putBytes: 0, listRequests: 0, headRequests: 0 };
        return { columns, rows, stats: { rows: rows.length, io, ms: performance.now() - t0, rowGroupsPruned: 0, rowGroupsMatched: 0 } };
      } finally {
        c.closeSync?.();
        rmSync(dir, { recursive: true, force: true });
      }
  };
  return self;
}
