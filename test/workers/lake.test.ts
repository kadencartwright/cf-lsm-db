/** Pure-TypeScript export: shard SSTs → Parquet + Iceberg manifests in R2 → commit via the catalog DOs, inside workerd. */
import { describe, expect, it } from "vitest";
import { readAvroFile } from "../../src/lake/avro.ts";
import { events } from "../../src/lake/events.ts";
import { call, E } from "./helpers.ts";

async function ingest(team: number, n: number, seed: number) {
  const rows = [...events(n, seed)].map((e) => ({ ...e, team_id: team }));
  for (let i = 0; i < rows.length; i += 50) {
    const ops = rows.slice(i, i + 50).map((e) => ({ op: "put", key: `t${team}/${String(e.timestamp).padStart(13, "0")}/${e.uuid}`, value: JSON.stringify(e) }));
    expect((await call("POST", "/v1/batch", { ops })).status).toBe(200);
  }
  return (await call("GET", `/v1/route?key=t${team}/x`)).body.shard as number;
}
const cat = async (path: string) => (await (await (await import("./helpers.ts")).SELF.fetch(`http://slate/iceberg/v1${path}`)).json()) as any;

describe("export to Iceberg inside the Durable Object (zero Python)", () => {
  it("exports contiguous ranges exactly once and produces readable manifests", async () => {
    const shard = await ingest(7, 400, 5);
    await call("POST", `/admin/${shard}/flush`);
    const x1 = await call("POST", `/admin/${shard}/export-iceberg?table=ev_do`);
    expect(x1.status).toBe(200);
    expect(x1.body).toMatchObject({ from: 1, rows: 400, append: { status: "committed" } });
    // nothing new → no-op
    expect((await call("POST", `/admin/${shard}/export-iceberg?table=ev_do`)).body).toBeNull();
    await ingest(7, 150, 6);
    await call("POST", `/admin/${shard}/flush`);
    const x2 = await call("POST", `/admin/${shard}/export-iceberg?table=ev_do`);
    expect(x2.body).toMatchObject({ from: x1.body.upTo + 1, rows: 150, append: { status: "committed" } });
    const t = await cat("/namespaces/analytics/tables/ev_do");
    expect(t.metadata.snapshots.length).toBe(2);
    expect(t.metadata.properties[`slate.export.shard.${shard}`]).toBe(String(x2.body.upTo));
    expect(t.metadata.snapshots.at(-1).summary["total-records"]).toBe("550");
    // read the current manifest list + manifests back from R2 with our Avro reader
    const key = (u: string) => u.replace(/^s3:\/\/[^/]+\//, "");
    const list = await readAvroFile(new Uint8Array(await (await E.SLATE_BUCKET.get(key(t.metadata.snapshots.at(-1)["manifest-list"])))!.arrayBuffer()));
    expect(list.records.length).toBe(2); // ours + the parent's manifest
    let records = 0;
    for (const m of list.records) {
      const mf = await readAvroFile(new Uint8Array(await (await E.SLATE_BUCKET.get(key(m.manifest_path)))!.arrayBuffer()));
      for (const e of mf.records) {
        records += e.data_file.record_count;
        expect(await E.SLATE_BUCKET.head(key(e.data_file.file_path))).not.toBeNull();
        expect(e.data_file.file_format).toBe("PARQUET");
      }
    }
    expect(records).toBe(550);
    const status = (await call("GET", `/admin/${shard}/status`)).body;
    expect(status.lastSeq).toBeGreaterThan(0);
  });
});
