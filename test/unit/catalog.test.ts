import { describe, expect, it } from "vitest";
import { IcebergCatalog } from "../../src/catalog/core.ts";
import { MemStore } from "../../src/core/store.ts";

const mk = () => new IcebergCatalog(new MemStore(), { warehouse: "s3://wh", keyFor: (u) => u.replace("s3://wh/", "") });
const schema = { type: "struct", "schema-id": 0, fields: [{ id: 1, name: "a", required: true, type: "long" }, { id: 2, name: "ts", required: true, type: "timestamptz" }] };
const snap = (id: number, seq: number, parent: number | null, summary: Record<string, string> = {}) => ({ "snapshot-id": id, "sequence-number": seq, "parent-snapshot-id": parent ?? undefined, "timestamp-ms": 1, "manifest-list": `s3://wh/x/${id}.avro`, summary: { operation: "append", ...summary }, "schema-id": 0 });
const append = (id: number, seq: number, parent: number | null, summary?: Record<string, string>) => ({
  requirements: [{ type: "assert-ref-snapshot-id", ref: "main", "snapshot-id": parent }],
  updates: [{ action: "add-snapshot", snapshot: snap(id, seq, parent, summary) }, { action: "set-snapshot-ref", "ref-name": "main", type: "branch", "snapshot-id": id }],
});

describe("hand-rolled Iceberg REST catalog core", () => {
  it("creates, loads and commits with metadata versioning", async () => {
    const c = mk();
    await c.createNamespace("ns");
    await expect(c.createNamespace("ns")).rejects.toMatchObject({ status: 409 });
    const t = await c.createTable("ns", { name: "t", schema, "partition-spec": { fields: [{ "source-id": 2, transform: "day", name: "day" }] } });
    expect((t!.metadata as any)["partition-specs"][0].fields[0]["field-id"]).toBe(1000);
    expect(t!.metadata["last-column-id"]).toBe(2);
    const r = await c.commitTable("ns", "t", append(11, 1, null));
    expect(r.metadata["current-snapshot-id"]).toBe(11);
    expect(r.metadata["metadata-log"].length).toBe(1);
    const l = await c.loadTable("ns", "t");
    expect(l["metadata-location"]).toBe(r["metadata-location"]);
    expect((await c.listTables("ns")).map((x) => x.name)).toEqual(["t"]);
  });

  it("stale assert-ref-snapshot-id and concurrent commits fail with 409 (exactly one winner)", async () => {
    const c = mk();
    await c.createNamespace("ns");
    await c.createTable("ns", { name: "t", schema });
    await c.commitTable("ns", "t", append(1, 1, null));
    await expect(c.commitTable("ns", "t", append(2, 2, null))).rejects.toMatchObject({ status: 409 });
    // two catalog instances over the same store race: the pointer chain's create-if-absent picks one
    const store = new MemStore();
    const a = new IcebergCatalog(store, { warehouse: "s3://wh", keyFor: (u) => u.replace("s3://wh/", "") });
    const b = new IcebergCatalog(store, { warehouse: "s3://wh", keyFor: (u) => u.replace("s3://wh/", "") });
    await a.createNamespace("ns");
    await a.createTable("ns", { name: "t", schema });
    const rs = await Promise.allSettled([a.commitTable("ns", "t", append(5, 1, null)), b.commitTable("ns", "t", append(6, 1, null))]);
    expect(rs.filter((r) => r.status === "fulfilled").length).toBe(1);
    expect((await a.loadTable("ns", "t")).metadata.snapshots.length).toBe(1);
  });

  it("server-side export guard: contiguous ranges only, duplicates rejected even if the client rebases", async () => {
    const c = mk();
    await c.createNamespace("ns");
    await c.createTable("ns", { name: "t", schema });
    await c.commitTable("ns", "t", append(1, 1, null, { "slate.shard": "0", "slate.seq_from": "1", "slate.seq_to": "50" }));
    // a duplicate exporter that rebased onto the new head still carries the same range
    await expect(c.commitTable("ns", "t", append(2, 2, 1, { "slate.shard": "0", "slate.seq_from": "1", "slate.seq_to": "50" }))).rejects.toThrow(/already committed/);
    await expect(c.commitTable("ns", "t", append(3, 2, 1, { "slate.shard": "0", "slate.seq_from": "60", "slate.seq_to": "70" }))).rejects.toThrow(/watermark 50/);
    await c.commitTable("ns", "t", append(4, 2, 1, { "slate.shard": "1", "slate.seq_from": "1", "slate.seq_to": "9" }));
    const r = await c.commitTable("ns", "t", append(5, 3, 4, { "slate.shard": "0", "slate.seq_from": "51", "slate.seq_to": "80" }));
    expect(r.metadata.properties).toMatchObject({ "slate.export.shard.0": "80", "slate.export.shard.1": "9" });
    await expect(c.commitTable("ns", "t", { requirements: [], updates: [{ action: "set-properties", updates: { "slate.export.shard.0": "999" } }] })).rejects.toMatchObject({ status: 400 });
  });

  it("drop + re-create never reuses pointer versions", async () => {
    const c = mk();
    await c.createNamespace("ns");
    await c.createTable("ns", { name: "t", schema });
    await c.dropTable("ns", "t");
    await expect(c.loadTable("ns", "t")).rejects.toMatchObject({ status: 404 });
    const t2 = await c.createTable("ns", { name: "t", schema });
    expect(t2["metadata-location"]).toMatch(/\/00003-/);
  });
});
