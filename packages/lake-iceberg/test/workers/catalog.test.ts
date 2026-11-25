/** The hand-rolled Iceberg REST catalog hosted in Durable Objects over emulated R2. */
import { describe, expect, it } from "@effect/vitest";
import { Effect } from "effect";
import { E, SELF } from "./helpers.ts";

const api = (method: string, path: string, body?: unknown) =>
  Effect.promise(async () => {
    const r = await SELF.fetch(`http://slate/iceberg/v1${path}`, { method, body: body === undefined ? undefined : JSON.stringify(body), headers: { "content-type": "application/json" } });
    return { status: r.status, body: r.status === 204 ? null : ((await r.json()) as any) };
  });
const schema = { type: "struct", "schema-id": 0, fields: [{ id: 1, name: "a", required: true, type: "long" }] };
const commit = (id: number, seq: number, parent: number | null, summary: Record<string, string> = {}) => ({
  requirements: [{ type: "assert-ref-snapshot-id", ref: "main", "snapshot-id": parent }],
  updates: [
    { action: "add-snapshot", snapshot: { "snapshot-id": id, "sequence-number": seq, ...(parent ? { "parent-snapshot-id": parent } : {}), "timestamp-ms": 1, "manifest-list": `s3://x/${id}.avro`, summary: { operation: "append", ...summary }, "schema-id": 0 } },
    { action: "set-snapshot-ref", "ref-name": "main", type: "branch", "snapshot-id": id },
  ],
});

describe("Iceberg REST catalog on Durable Objects + R2 (emulated)", () => {
  it.live("namespace/table lifecycle, commits, conflicts and the export guard", () =>
    Effect.gen(function* () {
      expect((yield* api("GET", "/config")).status).toBe(200);
      expect((yield* api("POST", "/namespaces", { namespace: ["an"] })).status).toBe(200);
      expect((yield* api("POST", "/namespaces", { namespace: ["an"] })).status).toBe(409);
      const ct = yield* api("POST", "/namespaces/an/tables", { name: "ev", schema });
      expect(ct.status).toBe(200);
      expect(ct.body["metadata-location"]).toMatch(/^s3:\/\/slate-local-data\/iceberg\/an\/ev\/metadata\/00001-/);
      // metadata file and pointer live in R2
      const key = ct.body["metadata-location"].replace("s3://slate-local-data/", "");
      expect(yield* Effect.promise(() => E.SLATE_BUCKET.head(key))).not.toBeNull();
      const c1 = yield* api("POST", "/namespaces/an/tables/ev", commit(1, 1, null, { "slate.shard": "0", "slate.seq_from": "1", "slate.seq_to": "10" }));
      expect(c1.status).toBe(200);
      // concurrent commits from the same parent: exactly one wins
      const [a, b] = yield* Effect.all([api("POST", "/namespaces/an/tables/ev", commit(2, 2, 1)), api("POST", "/namespaces/an/tables/ev", commit(3, 2, 1))], { concurrency: "unbounded" });
      expect([a.status, b.status].sort()).toEqual([200, 409]);
      const head = (yield* api("GET", "/namespaces/an/tables/ev")).body.metadata;
      expect(head.snapshots.length).toBe(2);
      // duplicate export range rejected even when the client rebased onto the new head
      const dup = yield* api("POST", "/namespaces/an/tables/ev", commit(9, 3, head["current-snapshot-id"], { "slate.shard": "0", "slate.seq_from": "1", "slate.seq_to": "10" }));
      expect(dup.status).toBe(409);
      expect(dup.body.error.message).toMatch(/already committed/);
      expect((yield* api("GET", "/namespaces/an/tables")).body.identifiers).toEqual([{ namespace: ["an"], name: "ev" }]);
      expect((yield* api("DELETE", "/namespaces/an/tables/ev")).status).toBe(204);
      expect((yield* api("GET", "/namespaces/an/tables/ev")).status).toBe(404);
    }),
  );

  it.live("multi-table transaction + rename across per-table Durable Objects", () =>
    Effect.gen(function* () {
      yield* api("POST", "/namespaces", { namespace: ["tx"] });
      for (const n of ["a", "b"]) expect((yield* api("POST", "/namespaces/tx/tables", { name: n, schema })).status).toBe(200);
      const ident = (name: string) => ({ namespace: ["tx"], name });
      const t = yield* api("POST", "/transactions/commit", { "table-changes": [{ identifier: ident("a"), ...commit(1, 1, null) }, { identifier: ident("b"), ...commit(2, 1, null) }] });
      expect(t.status).toBe(204);
      // a conflicting single-table commit (via b's DO) and a transaction (via the root DO): CAS decides
      const [single, txn] = yield* Effect.all([
        api("POST", "/namespaces/tx/tables/b", commit(3, 2, 2)),
        api("POST", "/transactions/commit", { "table-changes": [{ identifier: ident("a"), ...commit(4, 2, 1) }, { identifier: ident("b"), ...commit(5, 2, 2) }] }),
      ], { concurrency: "unbounded" });
      const a = (yield* api("GET", "/namespaces/tx/tables/a")).body.metadata["current-snapshot-id"];
      const b = (yield* api("GET", "/namespaces/tx/tables/b")).body.metadata["current-snapshot-id"];
      if (txn.status === 204) expect([a, b]).toEqual([4, 5]);
      else expect([a, b]).toEqual([1, single.status === 200 ? 3 : 2]); // never half a transaction
      expect((yield* api("POST", "/tables/rename", { source: ident("a"), destination: ident("a2") })).status).toBe(204);
      expect((yield* api("GET", "/namespaces/tx/tables")).body.identifiers.map((i: any) => i.name)).toEqual(["a2", "b"]);
    }),
  );
});
