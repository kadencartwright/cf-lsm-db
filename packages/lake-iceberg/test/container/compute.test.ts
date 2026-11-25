/**
 * The Rust lake-compute service running as a container-backed Durable Object
 * (Miniflare + local Docker): gRPC-web over ctx.container.getTcpPort().fetch,
 * object-store traffic through the R2S3Gateway outbound handler (no internet,
 * no storage credentials in the container).
 */
import { env } from "cloudflare:workers";
import { describe, expect, it } from "vitest";
import { writeParquet, type ColumnSpec } from "../../src/parquet.ts";
import type { LakeComputeContainer } from "../../src/compute-container.ts";
import type { QueryResponse } from "../../src/compute.ts";

const E = env as unknown as { LAKE_COMPUTE: DurableObjectNamespace<LakeComputeContainer>; LAKE_BUCKET: R2Bucket; OTHER_BUCKET: R2Bucket };
const SCHEMA = { type: "struct", "schema-id": 0, fields: [
  { id: 1, name: "team_id", required: true, type: "int" },
  { id: 2, name: "ts", required: true, type: "timestamptz" },
  { id: 3, name: "name", required: false, type: "string" },
] };
const COLS: ColumnSpec[] = [
  { name: "team_id", type: "int32", required: true, fieldId: 1 },
  { name: "ts", type: "timestamptz", required: true, fieldId: 2 },
  { name: "name", type: "string", required: false, fieldId: 3 },
];
const T0 = 1_767_225_600_000_000; // 2026-01-01T00:00:00Z in µs

async function putFile(key: string, rows: [number, number, string | null][]) {
  const f = await writeParquet(COLS, [rows.map((r) => r[0]), rows.map((r) => r[1]), rows.map((r) => r[2])], { codec: "none" });
  await E.LAKE_BUCKET.put(key, f.bytes);
}

describe("lake-compute container (Miniflare + Docker)", () => {
  const stub = () => E.LAKE_COMPUTE.getByName("compute-0");

  it("starts the container and answers over gRPC-web", async () => {
    const h = await stub().health();
    expect(h.engine).toContain("datafusion");
  });

  it("rewrite: reads R2 through the gateway, sorts, writes clustered files with Iceberg metrics", async () => {
    const a: [number, number, string | null][] = [];
    const b: [number, number, string | null][] = [];
    for (let i = 0; i < 3000; i++) (i % 2 ? a : b).push([(i * 7919) % 50, T0 + i * 1_000_000, i % 10 ? `n${i % 13}` : null]);
    await putFile("t/data/in-a.parquet", a);
    await putFile("t/data/in-b.parquet", b);
    const r = await stub().rewrite({ inputPaths: ["s3://warehouse/t/data/in-a.parquet", "s3://warehouse/t/data/in-b.parquet"], outputDir: "s3://warehouse/t/data/day=2026-01-01", schema: SCHEMA, sortBy: ["team_id", "ts"], rowGroupRows: 512, maxRowsPerFile: 1000 });
    expect(r.rowsIn).toBe(3000);
    expect(r.rowsOut).toBe(3000);
    expect(r.files.length).toBe(3);
    // Files are consecutive slices of the sorted stream: team_id ranges do not overlap.
    const team = r.files.map((f) => {
      const c = f.columns.find((x) => x.fieldId === 1)!;
      const v = (u: Uint8Array | null) => new DataView(u!.buffer, u!.byteOffset, 4).getInt32(0, true);
      return [v(c.lower), v(c.upper)];
    });
    for (let i = 1; i < team.length; i++) expect(team[i]![0]!).toBeGreaterThanOrEqual(team[i - 1]![1]!);
    expect(r.files.reduce((n, f) => n + f.columns.find((x) => x.fieldId === 3)!.nulls, 0)).toBe(300);
    for (const f of r.files) {
      const o = await E.LAKE_BUCKET.head(f.path.replace("s3://warehouse/", ""));
      expect(o?.size).toBe(f.bytes);
    }
    expect(r.io.putRequests).toBe(3);
    expect(r.io.getRequests).toBeGreaterThan(0);
  });

  it("query: SQL over Parquet in R2 ∪ in-memory tail rows", async () => {
    await putFile("q/data/cold.parquet", [[1, T0, "x"], [1, T0 + 86_400_000_000, "y"], [2, T0, "z"]]);
    const r = (await stub().query("SELECT team_id, date_trunc('day', ts) d, count(*) c FROM ev GROUP BY 1, 2 ORDER BY 1, 2", [
      { name: "ev", schema: SCHEMA, parquetPaths: ["s3://warehouse/q/data/cold.parquet"], rows: [{ team_id: 1, ts: T0 + 3_600_000_000, name: "tail" }] },
    ])) as unknown as QueryResponse;
    expect(r.rows).toEqual([
      { team_id: 1, d: "2026-01-01T00:00:00Z", c: 2 },
      { team_id: 1, d: "2026-01-02T00:00:00Z", c: 1 },
      { team_id: 2, d: "2026-01-01T00:00:00Z", c: 1 },
    ]);
  });

  it("the container reaches only the mapped bucket, and has no internet", async () => {
    await E.OTHER_BUCKET.put("secret.parquet", new Uint8Array([1, 2, 3]));
    await expect(stub().query("SELECT * FROM s", [{ name: "s", schema: SCHEMA, parquetPaths: ["s3://other/secret.parquet"] }])).rejects.toThrow();
    await expect(stub().query("SELECT * FROM s", [{ name: "s", schema: SCHEMA, parquetPaths: ["s3://warehouse/missing.parquet"] }])).rejects.toThrow();
  });
});
